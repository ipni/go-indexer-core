package importhttp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipni/go-indexer-core/importer"
	"github.com/ipni/go-indexer-core/importer/importertest"
	"github.com/ipni/go-indexer-core/importer/storeutil"
	"github.com/stretchr/testify/require"
)

// testSliceSource is a Source of one kind's sorted entries in memory, with
// open parts planned by storeutil.PlanPart and every part stopped by
// storeutil.StreamPart after twice the size hint, as a store's are
type testSliceSource struct {
	entries []importer.Entry
}

// from yields the entries in [start, end); a nil end is the end of the data
func (s *testSliceSource) from(start, end []byte) iter.Seq2[importer.Entry, error] {
	return func(yield func(importer.Entry, error) bool) {
		i, _ := slices.BinarySearchFunc(s.entries, start, func(e importer.Entry, k []byte) int { return bytes.Compare(e.Key, k) })
		for _, e := range s.entries[i:] {
			if end != nil && bytes.Compare(e.Key, end) >= 0 {
				return
			}
			if !yield(e, nil) {
				return
			}
		}
	}
}

func (s *testSliceSource) OpenStream(ctx context.Context, _ importer.Kind, start, end []byte, sizeHint uint64) ([]byte, importer.Stream, error) {
	if sizeHint == 0 {
		sizeHint = 1 << 10
	}
	if end != nil {
		return end, importer.NewStream(storeutil.StreamPart(ctx, nil, s.from(start, end), 2*sizeHint), nil), nil
	}
	partEnd, head, next, err := storeutil.PlanPart(func(from []byte) iter.Seq2[importer.Entry, error] {
		return s.from(from, nil)
	}, start, sizeHint, func(key []byte) int { return len(key) })
	if err != nil {
		return nil, nil, err
	}
	var rest iter.Seq2[importer.Entry, error]
	if next != nil {
		rest = s.from(next, partEnd)
	}
	return partEnd, importer.NewStream(storeutil.StreamPart(ctx, head, rest, 2*sizeHint), nil), nil
}

// testClient returns a client of a sender of sources
func testClient(t *testing.T, sources map[importer.Kind]importer.Source, opts ...SenderOption) importer.Source {
	t.Helper()
	srv := httptest.NewServer(testNewSender(t, sources, opts...))
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL, testToken, WithHTTPClient(srv.Client()))
	require.NoError(t, err)
	return c
}

func TestClientReadsParts(t *testing.T) {
	entries := testEntries(3000)
	src := &testSliceSource{entries: entries}
	c := testClient(t, map[importer.Kind]importer.Source{importer.KindSync: src}, WithPartBytes(8<<10))

	rng := rand.New(rand.NewPCG(1, 2))
	parts := importertest.ReadParts(t, rng, c, importer.KindSync, 0)
	got := importertest.Entries(parts)
	require.Len(t, got, len(entries))
	for i := range entries {
		require.Equal(t, entries[i].Key, got[i].Key)
		require.True(t, bytes.Equal(entries[i].Value, got[i].Value), "value of %s", entries[i].Key)
	}
	require.Greater(t, len(parts), 10, "the sender's part size makes many parts")
}

// TestClientKeyLimit checks that a sender drops the keys over its limit,
// and that a client with a lower limit than its sender refuses a longer key
// or part end as a permanent error
func TestClientKeyLimit(t *testing.T) {
	long := bytes.Repeat([]byte{'b'}, 100)
	entries := []importer.Entry{{Key: []byte("a"), Value: []byte("1")}, {Key: long, Value: []byte("2")}, {Key: []byte("c"), Value: []byte("3")}}
	newClient := func(t *testing.T, src importer.Source, senderLimit, clientLimit int) importer.Source {
		srv := httptest.NewServer(testNewSender(t, map[importer.Kind]importer.Source{importer.KindSync: src}, WithSenderMaxKeyBytes(senderLimit)))
		t.Cleanup(srv.Close)
		c, err := NewClient(srv.URL, testToken, WithHTTPClient(srv.Client()), WithClientMaxKeyBytes(clientLimit))
		require.NoError(t, err)
		return c
	}

	t.Run("dropped by the sender", func(t *testing.T) {
		c := newClient(t, &testSource{entries: entries}, 50, 50)
		_, stream, err := c.OpenStream(t.Context(), importer.KindSync, nil, nil, 0)
		require.NoError(t, err)
		got, err := testReadStream(t, stream)
		require.NoError(t, err)
		require.Equal(t, []importer.Entry{entries[0], entries[2]}, got)
	})

	t.Run("key refused by the client", func(t *testing.T) {
		c := newClient(t, &testSource{entries: entries}, 200, 50)
		_, stream, err := c.OpenStream(t.Context(), importer.KindSync, nil, nil, 0)
		require.NoError(t, err)
		got, err := testReadStream(t, stream)
		require.Equal(t, entries[:1], got)
		require.ErrorContains(t, err, "over the limit of 50")
		require.True(t, importer.IsPermanent(err), "%v", err)
	})

	t.Run("end refused by the client", func(t *testing.T) {
		c := newClient(t, &testSource{entries: entries[:1], end: long}, 200, 50)
		_, _, err := c.OpenStream(t.Context(), importer.KindSync, nil, nil, 0)
		require.ErrorContains(t, err, "an end of 100 bytes, over the limit of 51")
		require.True(t, importer.IsPermanent(err), "%v", err)
	})

	t.Run("bad limits", func(t *testing.T) {
		_, err := NewSender(map[importer.Kind]importer.Source{}, testToken, WithSenderMaxKeyBytes(0))
		require.ErrorContains(t, err, "must be positive")
		_, err = NewClient("http://localhost:1", testToken, WithClientMaxKeyBytes(0))
		require.ErrorContains(t, err, "must be positive")
	})
}

// TestClientLongPartEnd checks that an open part whose planned end is a key
// over the limit is still read: the sender sends a shortened end, and only
// the long key is left out
func TestClientLongPartEnd(t *testing.T) {
	// The long key is the last key of the first part's sample, so the source
	// plans the part to end right after it
	var entries []importer.Entry
	for i := range 20 {
		entries = append(entries, importer.Entry{Key: fmt.Appendf(nil, "a%03d", i), Value: []byte("v")})
	}
	long := importer.Entry{Key: append([]byte("b"), bytes.Repeat([]byte{'x'}, 5000)...), Value: []byte("v")}
	entries = append(entries, long)
	for i := range 200 {
		entries = append(entries, importer.Entry{Key: fmt.Appendf(nil, "c%03d", i), Value: []byte("v")})
	}
	src := &testSliceSource{entries: entries}
	c := testClient(t, map[importer.Kind]importer.Source{importer.KindSync: src}, WithPartBytes(1<<10))

	// Without the shortened end, the first part ends right after the long key
	partEnd, _, err := src.OpenStream(t.Context(), importer.KindSync, nil, nil, 1<<10)
	require.NoError(t, err)
	require.Equal(t, append(bytes.Clone(long.Key), 0), partEnd)

	parts := importertest.ReadParts(t, rand.New(rand.NewPCG(1, 2)), c, importer.KindSync, 0)
	want := slices.DeleteFunc(slices.Clone(entries), func(e importer.Entry) bool { return len(e.Key) > DefaultMaxKeyBytes })
	require.Equal(t, want, importertest.Entries(parts))
}

func TestShortEnd(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  []byte
		want []byte
	}{
		{"last byte raised", []byte("abcdef"), []byte("abd")},
		{"0xff bytes dropped", []byte{'a', 0xff, 0xff, 'x'}, []byte{'b'}},
		{"0xff at the cut dropped", []byte{'a', 'b', 0xff, 0xff}, []byte{'a', 'c'}},
		{"all 0xff is an open end", []byte{0xff, 0xff, 0xff, 'x'}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := bytes.Clone(tc.end)
			got := shortEnd(end, 3)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.end, end, "the end is not changed")
			if got != nil {
				require.Positive(t, bytes.Compare(got, tc.end), "the short end is above the end")
				require.LessOrEqual(t, len(got), 3)
			}
		})
	}
}

// TestClientIdleTimeout checks that a part whose sender stops sending ends
// with a transient error after the idle timeout, and that the time the
// caller takes between entries does not count
func TestClientIdleTimeout(t *testing.T) {
	const idle = 100 * time.Millisecond

	t.Run("stalled sender", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}))
		defer srv.Close()
		c, err := NewClient(srv.URL, testToken, WithHTTPClient(srv.Client()), WithClientIdleTimeout(idle))
		require.NoError(t, err)
		_, stream, err := c.OpenStream(t.Context(), importer.KindSync, nil, nil, 0)
		require.NoError(t, err)
		start := time.Now()
		_, err = testReadStream(t, stream)
		require.ErrorContains(t, err, "the sender sent no data for 100ms")
		require.False(t, importer.IsPermanent(err))
		require.GreaterOrEqual(t, time.Since(start), idle)
	})

	t.Run("sender that sends no response", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Once the body is read, the server sees the client go away
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}))
		defer srv.Close()
		// The default HTTP client waits for the headers for the idle timeout
		c, err := NewClient(srv.URL, testToken, WithClientIdleTimeout(idle))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		start := time.Now()
		_, _, err = c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
		require.ErrorContains(t, err, "timeout awaiting response headers")
		require.False(t, importer.IsPermanent(err))
		require.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("slow caller", func(t *testing.T) {
		// Each value is larger than the client's read buffer, so the
		// client reads between entries, after the caller's pause
		entries := testRandomEntries(4, 64<<10)
		c := testClient(t, map[importer.Kind]importer.Source{importer.KindSync: &testSource{entries: entries}})
		c, err := NewClient(c.(*client).baseURL.String(), testToken, WithHTTPClient(c.(*client).httpClient), WithClientIdleTimeout(idle))
		require.NoError(t, err)
		_, stream, err := c.OpenStream(t.Context(), importer.KindSync, nil, nil, 0)
		require.NoError(t, err)
		defer stream.Close()
		var n int
		for _, err := range stream.All() {
			require.NoError(t, err)
			n++
			time.Sleep(2 * idle)
		}
		require.Equal(t, len(entries), n)
	})

	_, err := NewClient("http://localhost:1", testToken, WithClientIdleTimeout(0))
	require.ErrorContains(t, err, "idle timeout must be positive")
}

func TestClientErrors(t *testing.T) {
	sources := map[importer.Kind]importer.Source{
		importer.KindAdProcessed:  &testSource{openErr: importer.PermanentError(errors.New("frozen"))},
		importer.KindAdSkipReason: &testSource{openErr: errors.New("busy")},
		importer.KindSync:         &testSource{endErr: importer.PermanentError(errors.New("broken"))},
	}
	c := testClient(t, sources)
	ctx := t.Context()

	for _, tc := range []struct {
		name      string
		kind      importer.Kind
		permanent bool
		msg       string
	}{
		{"not served", importer.KindRecords, true, "404"},
		{"permanent refusal", importer.KindAdProcessed, true, "frozen"},
		{"transient refusal", importer.KindAdSkipReason, false, "busy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := c.OpenStream(ctx, tc.kind, nil, nil, 0)
			require.ErrorContains(t, err, tc.msg)
			require.Equal(t, tc.permanent, importer.IsPermanent(err), "%v", err)
		})
	}

	t.Run("error in the trailer", func(t *testing.T) {
		_, entries, err := c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
		require.NoError(t, err)
		_, err = testReadStream(t, entries)
		require.ErrorContains(t, err, "broken")
		require.True(t, importer.IsPermanent(err))
	})

	t.Run("sender unreachable", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		srv.Close()
		c, err := NewClient(srv.URL, testToken)
		require.NoError(t, err)
		_, _, err = c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
		require.Error(t, err)
		require.False(t, importer.IsPermanent(err))
	})

	t.Run("end that does not decode", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(endHeader, "not base64!")
		}))
		defer srv.Close()
		c, err := NewClient(srv.URL, testToken)
		require.NoError(t, err)
		_, _, err = c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
		require.True(t, importer.IsPermanent(err), "%v", err)
	})
}

// testCloseCounter is a RoundTripper that counts the response bodies
// closed
type testCloseCounter struct {
	rt     http.RoundTripper
	closed *atomic.Int64
}

func (c testCloseCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := c.rt.RoundTrip(r)
	if err == nil {
		resp.Body = testCountedBody{ReadCloser: resp.Body, closed: c.closed}
	}
	return resp, err
}

type testCountedBody struct {
	io.ReadCloser
	closed *atomic.Int64
}

func (b testCountedBody) Close() error {
	b.closed.Add(1)
	return b.ReadCloser.Close()
}

// TestClientClosesResponses checks that Close closes every response: after
// a part read whole, after a loop that breaks early, and for a stream never
// ranged; and that a refusal closes its response
func TestClientClosesResponses(t *testing.T) {
	sources := map[importer.Kind]importer.Source{
		importer.KindSync:        &testSource{entries: testEntries(100)},
		importer.KindAdProcessed: &testSource{openErr: errors.New("busy")},
	}
	srv := httptest.NewServer(testNewSender(t, sources))
	defer srv.Close()
	var closed atomic.Int64
	httpClient := &http.Client{Transport: testCloseCounter{rt: srv.Client().Transport, closed: &closed}}
	c, err := NewClient(srv.URL, testToken, WithHTTPClient(httpClient))
	require.NoError(t, err)
	ctx := t.Context()

	_, entries, err := c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
	require.NoError(t, err)
	_, err = testReadStream(t, entries)
	require.NoError(t, err)
	require.EqualValues(t, 1, closed.Load(), "after a whole part")

	_, entries, err = c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
	require.NoError(t, err)
	for range entries.All() {
		break
	}
	require.NoError(t, entries.Close())
	require.EqualValues(t, 2, closed.Load(), "after a loop that breaks")

	_, entries, err = c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
	require.NoError(t, err)
	require.NoError(t, entries.Close())
	require.EqualValues(t, 3, closed.Load(), "a stream never ranged")

	_, _, err = c.OpenStream(ctx, importer.KindAdProcessed, nil, nil, 0)
	require.Error(t, err)
	require.EqualValues(t, 4, closed.Load(), "after a refusal")
}

func TestNewClientBadURL(t *testing.T) {
	_, err := NewClient(fmt.Sprintf("http://%c", 0x7f), testToken)
	require.Error(t, err)
	// A URL that every request would fail on, with an error that is retried
	for _, u := range []string{"relayx:3000", "ftp://relayx", "http://", "/import"} {
		_, err := NewClient(u, testToken)
		require.ErrorContains(t, err, "not an http or https URL", u)
	}
	for _, u := range []string{"http://relayx:3000", "https://import.example.org/base"} {
		_, err := NewClient(u, testToken)
		require.NoError(t, err, u)
	}
}

func TestToken(t *testing.T) {
	entries := testEntries(10)
	srv := httptest.NewServer(testNewSender(t, map[importer.Kind]importer.Source{importer.KindSync: &testSource{entries: entries}}))
	defer srv.Close()
	ctx := t.Context()

	for _, tc := range []struct {
		name  string
		token string
	}{
		{"wrong token", "guess"},
		{"token prefix", testToken[:len(testToken)-1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewClient(srv.URL, tc.token)
			require.NoError(t, err)
			_, _, err = c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
			require.ErrorContains(t, err, "401")
			// A token may be changed back while the import retries
			require.False(t, importer.IsPermanent(err))
			// A kind that is not served is refused the same way
			_, _, err = c.OpenStream(ctx, importer.KindRecords, nil, nil, 0)
			require.ErrorContains(t, err, "401")
		})
	}

	t.Run("no token", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+PartPath+string(importer.KindSync), nil)
		require.NoError(t, err)
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	})

	t.Run("invalid token is refused", func(t *testing.T) {
		for _, token := range []string{"", "old\nnew", "two words", "tab\there", "nul\x00", "caf\u00e9", "del\x7f"} {
			require.Error(t, CheckToken(token), "%q", token)
			_, err := NewSender(nil, token)
			require.Error(t, err, "%q", token)
			_, err = NewClient(srv.URL, token)
			require.Error(t, err, "%q", token)
		}
		require.NotContains(t, CheckToken("secret\nother").Error(), "secret")
		for _, token := range []string{testToken, "!", "~", "dGVzdA==", "a-b_c.d~e+f/g"} {
			require.NoError(t, CheckToken(token), "%q", token)
		}
	})

	c, err := NewClient(srv.URL, testToken)
	require.NoError(t, err)
	_, seq, err := c.OpenStream(ctx, importer.KindSync, nil, nil, 0)
	require.NoError(t, err)
	got, err := testReadStream(t, seq)
	require.NoError(t, err)
	require.Equal(t, entries, got)
}

// TestClientPath checks the path of a kind's part request: the base URL's
// path, PartPath, then the kind's name with its group as a path segment
func TestClientPath(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.EscapedPath()
		http.NotFound(w, r)
	}))
	defer srv.Close()
	for base, want := range map[string]string{
		srv.URL:             "/import/v1/kinds/ds/sync",
		srv.URL + "/":       "/import/v1/kinds/ds/sync",
		srv.URL + "/prefix": "/prefix/import/v1/kinds/ds/sync",
	} {
		c, err := NewClient(base, testToken)
		require.NoError(t, err)
		_, _, err = c.OpenStream(t.Context(), importer.KindSync, nil, nil, 0)
		require.Error(t, err)
		require.Equal(t, want, path, base)
	}
}
