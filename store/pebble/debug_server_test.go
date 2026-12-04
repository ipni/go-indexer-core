package pebble

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-indexer-core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDebugToken = "0123456789abcdef0123456789abcdef"

// newTestDebugServer serves a plain pebble database, so the tests control
// every key.
func newTestDebugServer(t *testing.T, keys ...string) *debugServer {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, k := range keys {
		kb, err := hex.DecodeString(k)
		require.NoError(t, err)
		require.NoError(t, db.Set(kb, []byte("v"+k), pebble.Sync))
	}
	return newDebugServer(db, testDebugToken)
}

func debugGet(t *testing.T, s *debugServer, query, token string) (int, []DebugLine, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/pebble/debug/v0/iter?"+query, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rr := httptest.NewRecorder()
	s.serveMux().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		return rr.Code, nil, rr.Body.String()
	}
	return rr.Code, decodeDebugLines(t, rr.Body), ""
}

func decodeDebugLines(t *testing.T, body interface{ Read([]byte) (int, error) }) []DebugLine {
	t.Helper()
	var lines []DebugLine
	sc := bufio.NewScanner(body)
	for sc.Scan() {
		var l DebugLine
		require.NoError(t, json.Unmarshal(sc.Bytes(), &l))
		lines = append(lines, l)
	}
	require.NoError(t, sc.Err())
	return lines
}

func keysOf(lines []DebugLine) []string {
	keys := make([]string, 0, len(lines))
	for _, l := range lines {
		if l.More {
			keys = append(keys, "more")
			continue
		}
		keys = append(keys, l.Key)
	}
	return keys
}

func TestWithDebugServerValidation(t *testing.T) {
	_, err := New(t.TempDir(), nil, WithDebugServer(DebugServerConfig{ListenAddr: "127.0.0.1:0", Token: "short"}))
	require.ErrorContains(t, err, "token must be at least")
	_, err = New(t.TempDir(), nil, WithDebugServer(DebugServerConfig{Token: testDebugToken}))
	require.ErrorContains(t, err, "listen address is required")
	for _, token := range []string{
		testDebugToken + "\n",
		testDebugToken + " ",
		"0123456789abcdef 0123456789abcdef",
		testDebugToken + "\t",
		testDebugToken + "é",
	} {
		_, err = New(t.TempDir(), nil, WithDebugServer(DebugServerConfig{ListenAddr: "127.0.0.1:0", Token: token}))
		require.ErrorContains(t, err, "printable ASCII without spaces", "%q", token)
		require.NotContains(t, err.Error(), testDebugToken[:16], "the error must not hold the token")
	}
}

func TestDebugServerAuth(t *testing.T) {
	s := newTestDebugServer(t, "01")
	for _, token := range []string{"", "wrong", testDebugToken + "x"} {
		code, _, _ := debugGet(t, s, "", token)
		assert.Equal(t, http.StatusUnauthorized, code, "token %q", token)
	}
	code, lines, _ := debugGet(t, s, "", testDebugToken)
	require.Equal(t, http.StatusOK, code)
	require.Len(t, lines, 1)
}

func TestDebugServerIter(t *testing.T) {
	s := newTestDebugServer(t, "01", "0200", "0201", "02ff", "03", "ff", "ffff")

	tests := []struct {
		query string
		want  []string
	}{
		{"", []string{"01", "0200", "0201", "02ff", "03", "ff", "ffff"}},
		{"limit=2", []string{"01", "0200", "more"}},
		{"limit=7", []string{"01", "0200", "0201", "02ff", "03", "ff", "ffff"}},
		{"limit=3&prefix=02", []string{"0200", "0201", "02ff"}},
		{"limit=2&prefix=02", []string{"0200", "0201", "more"}},
		{"lower=02&upper=03", []string{"0200", "0201", "02ff"}},
		{"prefix=02", []string{"0200", "0201", "02ff"}},
		{"prefix=ff", []string{"ff", "ffff"}},
		{"prefix=02&reverse=true", []string{"02ff", "0201", "0200"}},
		{"seekGE=0201&limit=3", []string{"0201", "02ff", "03", "more"}},
		{"seekLT=0201", []string{"0200", "01"}},
		{"prefix=02&seekLT=03", []string{"02ff", "0201", "0200"}},
		{"reverse=true&limit=1", []string{"ffff", "more"}},
	}
	for _, tt := range tests {
		code, lines, body := debugGet(t, s, tt.query, testDebugToken)
		require.Equal(t, http.StatusOK, code, "%s: %s", tt.query, body)
		assert.Equal(t, tt.want, keysOf(lines), tt.query)
	}

	// Values are returned unless keysOnly is set.
	_, lines, _ := debugGet(t, s, "prefix=01", testDebugToken)
	require.Len(t, lines, 1)
	require.NotNil(t, lines[0].Value)
	assert.Equal(t, hex.EncodeToString([]byte("v01")), *lines[0].Value)
	_, lines, _ = debugGet(t, s, "prefix=01&keysOnly=true", testDebugToken)
	require.Len(t, lines, 1)
	assert.Nil(t, lines[0].Value)
}

func TestDebugServerIterBadArgs(t *testing.T) {
	s := newTestDebugServer(t)
	for _, query := range []string{
		"lower=zz",
		"prefx=02",
		"limt=5",
		"keyOnly=true",
		"Prefix=02",
		"lower=",
		"upper=",
		"prefix=",
		"seekGE=",
		"seekLT=",
		"lower=01&upper=",
		"limit=0",
		"limit=1000001",
		"limit=x",
		"reverse=maybe",
		"prefix=02&lower=01",
		"seekGE=01&seekLT=02",
		"seekGE=01&reverse=true",
	} {
		code, _, _ := debugGet(t, s, query, testDebugToken)
		assert.Equal(t, http.StatusBadRequest, code, query)
	}
}

// The store starts the debug server on its own listener, and closing the store
// stops it.
func TestDebugServerStore(t *testing.T) {
	s, err := New(t.TempDir(), nil, WithDebugServer(DebugServerConfig{
		ListenAddr: "127.0.0.1:0",
		Token:      testDebugToken,
	}))
	require.NoError(t, err)
	v := indexer.Value{
		ProviderID:    random.Peers(1)[0],
		ContextID:     []byte("ctx"),
		MetadataBytes: []byte("md"),
	}
	mhs := random.Multihashes(3)
	require.NoError(t, s.Put(v, mhs...))

	url := "http://" + s.(*store).debugServer.ln.Addr().String() +
		"/pebble/debug/v0/iter?keysOnly=true&prefix=" + hex.EncodeToString([]byte{byte(multihashKeyPrefix)})
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testDebugToken)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/x-ndjson", resp.Header.Get("Content-Type"))
	lines := decodeDebugLines(t, resp.Body)
	require.NoError(t, resp.Body.Close())

	// One key per multihash, holding the multihash after the prefix byte.
	require.Len(t, lines, len(mhs))
	for _, mh := range mhs {
		found := false
		for _, l := range lines {
			if strings.HasSuffix(l.Key, hex.EncodeToString(mh)) {
				found = true
			}
		}
		assert.True(t, found, "multihash %s", mh.B58String())
	}

	require.NoError(t, s.Close())
	_, err = http.DefaultClient.Do(req)
	require.Error(t, err, "the debug server must stop with the store")
	require.NoError(t, s.Close())
}

func TestDebugServerListenError(t *testing.T) {
	// Take the address first, so the listen fails without a DNS lookup.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	_, err = New(t.TempDir(), nil, WithDebugServer(DebugServerConfig{
		ListenAddr: ln.Addr().String(),
		Token:      testDebugToken,
	}))
	require.ErrorContains(t, err, "debug server")
}

func TestDebugServerStopped(t *testing.T) {
	s := newTestDebugServer(t, "01")
	s.stop()
	code, _, body := debugGet(t, s, "", testDebugToken)
	require.Equal(t, http.StatusServiceUnavailable, code, body)
}

// A scan whose request context is cancelled ends with an error line.
func TestDebugServerCancelledScan(t *testing.T) {
	s := newTestDebugServer(t, "01", "02")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/pebble/debug/v0/iter", nil)
	req.Header.Set("Authorization", "Bearer "+testDebugToken)
	rr := httptest.NewRecorder()
	s.serveMux().ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	lines := decodeDebugLines(t, rr.Body)
	require.Len(t, lines, 1)
	require.Equal(t, context.Canceled.Error(), lines[0].Error)
}
