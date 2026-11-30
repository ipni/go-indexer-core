package importer

import (
	"encoding/hex"
	"errors"
	"fmt"
)

// PermanentError marks err as one that a retry cannot fix, so the import
// stops. A Source returns it to refuse a part, for example when it is
// frozen, and a Target for an entry it cannot write. An error that is not
// marked is transient: the part is retried. PermanentError(nil) is nil.
func PermanentError(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err, or an error it wraps, was marked
// with PermanentError
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }

func (e *permanentError) Unwrap() error { return e.err }

// PartialError ends a part's entries before the part's end. The part is
// not done: the rest of it is read from Resume, up to the same end.
//
// It is the last element that a Source's entries yield when the source
// stops a part early, so that one request reads a bounded amount of data
// however unevenly the data spreads over the keys. Resume is a cursor after
// every key the entries yielded and not after any key they did not. The
// entries yield at least one entry before it, so Resume is never empty, is
// after the start of the request, and is before its end.
type PartialError struct{ Resume []byte }

func (e *PartialError) Error() string {
	return "the part stopped early; it resumes from " + ShortHex(e.Resume)
}

// shortHexBytes is how many bytes of a cursor or key ShortHex shows
const shortHexBytes = 32

// ShortHex returns b in hex for an error or a log line: whole when it has
// at most 32 bytes, and otherwise its first 32 bytes followed by "…" and its
// length, so that a long cursor or key does not fill the message
func ShortHex(b []byte) string {
	if len(b) <= shortHexBytes {
		return hex.EncodeToString(b)
	}
	return fmt.Sprintf("%x… (%d bytes)", b[:shortHexBytes], len(b))
}

// ErrWireEncoding is the error of an entry that breaks its kind's wire
// encoding. A Target wraps it, marked with PermanentError, when it refuses an
// entry.
var ErrWireEncoding = errors.New("entry breaks the wire encoding")
