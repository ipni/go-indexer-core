package importer

import (
	"errors"
	"iter"
	"sync/atomic"
)

// errRangedAgain is the error of a Stream's entries ranged a second time
var errRangedAgain = PermanentError(errors.New("the stream's entries were ranged before; a stream is ranged once"))

// errClosed is the error of a Stream's entries ranged after Close
var errClosed = PermanentError(errors.New("the stream was closed before its entries were ranged to their end"))

// NewStream returns a Stream of entries whose Close calls close. A nil
// close is a source that holds nothing until the entries are ranged.
//
// The entries are ranged once: a second range yields only an error, marked
// permanent, as a source may yield what it read when it opened the part,
// such as the sample that picked an open part's end, only once. Once Close
// is called, the range yields only an error, marked permanent, in place of
// its next entry and stops: what the source reads after it released the
// part, such as a read of a closed response, is not the part's data.
func NewStream(entries iter.Seq2[Entry, error], close func() error) Stream {
	return &stream{entries: entries, close: close}
}

type stream struct {
	entries iter.Seq2[Entry, error]
	ranged  atomic.Bool
	closed  atomic.Bool
	close   func() error
}

func (s *stream) All() iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		if !s.ranged.CompareAndSwap(false, true) {
			yield(Entry{}, errRangedAgain)
			return
		}
		if s.closed.Load() {
			yield(Entry{}, errClosed)
			return
		}
		for e, err := range s.entries {
			if s.closed.Load() {
				yield(Entry{}, errClosed)
				return
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

func (s *stream) Close() error {
	if !s.closed.CompareAndSwap(false, true) || s.close == nil {
		return nil
	}
	return s.close()
}
