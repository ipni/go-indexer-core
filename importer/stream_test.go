package importer_test

import (
	"errors"
	"testing"

	"github.com/ipni/go-indexer-core/importer"
	"github.com/stretchr/testify/require"
)

func TestStreamRangesOnce(t *testing.T) {
	entries := []importer.Entry{{Key: []byte("a")}, {Key: []byte("b")}, {Key: []byte("c")}}
	s := importer.NewStream(func(yield func(importer.Entry, error) bool) {
		for _, e := range entries {
			if !yield(e, nil) {
				return
			}
		}
	}, nil)

	n := 0
	for _, err := range s.All() {
		require.NoError(t, err)
		n++
		break
	}
	require.Equal(t, 1, n)

	// A second range, from the same All or a new one, yields only an error
	for _, seq := range []func(func(importer.Entry, error) bool){s.All(), s.All()} {
		var errs []error
		for e, err := range seq {
			require.Empty(t, e)
			errs = append(errs, err)
		}
		require.Len(t, errs, 1)
		require.True(t, importer.IsPermanent(errs[0]))
	}
	require.NoError(t, s.Close())
}

func TestStreamClosesOnce(t *testing.T) {
	closes := 0
	s := importer.NewStream(func(func(importer.Entry, error) bool) {}, func() error {
		closes++
		return errors.New("closed")
	})
	require.EqualError(t, s.Close(), "closed")
	require.NoError(t, s.Close())
	require.Equal(t, 1, closes)

	// A stream whose source holds nothing
	require.NoError(t, importer.NewStream(func(func(importer.Entry, error) bool) {}, nil).Close())
}

func TestStreamStopsAtClose(t *testing.T) {
	newStream := func(close func() error) importer.Stream {
		return importer.NewStream(func(yield func(importer.Entry, error) bool) {
			for _, k := range []string{"a", "b", "c"} {
				if !yield(importer.Entry{Key: []byte(k)}, nil) {
					return
				}
			}
		}, close)
	}
	// requireStops ranges s, calling Close after the first n entries, and
	// checks that the range ends with one permanent error after them
	requireStops := func(t *testing.T, s importer.Stream, n int) {
		if n == 0 {
			require.NoError(t, s.Close())
		}
		keys := []string{}
		var errs []error
		for e, err := range s.All() {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			keys = append(keys, string(e.Key))
			if len(keys) == n {
				require.NoError(t, s.Close())
			}
		}
		require.Equal(t, []string{"a", "b", "c"}[:n], keys)
		require.Len(t, errs, 1)
		require.True(t, importer.IsPermanent(errs[0]))
	}
	for _, tc := range []struct {
		name  string
		close func() error
	}{
		{"nil close", nil},
		{"close", func() error { return nil }},
	} {
		t.Run(tc.name+" before range", func(t *testing.T) { requireStops(t, newStream(tc.close), 0) })
		t.Run(tc.name+" during range", func(t *testing.T) { requireStops(t, newStream(tc.close), 1) })
	}
}
