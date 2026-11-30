// Package importhttp carries an indexer import's parts over HTTP: a sender
// serves a Source's parts, and a client reads them as a remote Source.
//
// A part's response body is its entries, each a uvarint key length, the
// key, a uvarint value length and the value, in the kind's wire encoding.
// Keys are never empty, so a key length of 0 ends the entries. A trailer
// follows it and ends the body:
//   - a status byte: complete, partial, transient error or permanent error;
//   - the number of entries as a uvarint;
//   - for a partial part, the Resume cursor; for an error, its message; each
//     as a uvarint length and the bytes. A complete part has no more.
//
// A body that ends before its trailer, or whose count differs from the
// entries read, was cut off, and the part is retried.
package importhttp

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"

	"github.com/ipni/go-indexer-core/importer"
)

// Trailer status bytes
const (
	statusComplete  byte = 0
	statusPartial   byte = 1
	statusTransient byte = 2
	statusPermanent byte = 3
)

// Limits on the fields of a body. The reader refuses a length over its
// limit before it allocates anything for it, as a permanent error: the
// sender would send the same body again.
const (
	// DefaultMaxKeyBytes is the default limit on the bytes of a key, on
	// the sender and on the reader. Every kind's key is far shorter: a
	// 20-byte record ID, a multihash, or a CID or peer ID as a string.
	DefaultMaxKeyBytes = 4 << 10
	// maxValueBytes is the most bytes of a value. The largest values are
	// multihashes', 20 bytes for each context the multihash is provided in:
	// 64 MiB holds more than 3 million contexts.
	maxValueBytes = 64 << 20
	// maxTrailerErrorBytes is the most bytes of an error message in a trailer;
	// the sender cuts a longer one
	maxTrailerErrorBytes = 4<<10 + 1
)

// maxTrailerFieldBytes returns the most bytes of a trailer's field with a
// key limit of maxKeyBytes: a Resume cursor, which is a key followed by one
// byte, or an error message
func maxTrailerFieldBytes(maxKeyBytes int) uint64 {
	return max(uint64(maxKeyBytes)+1, maxTrailerErrorBytes)
}

// errCutOff is the error of a body that does not end with a valid trailer
var errCutOff = errors.New("the part's body is cut off")

// writeBody writes a part's body to w: the entries that entries yields,
// then the trailer. It stops at the first error that entries yields: a
// *importer.PartialError ends the body as partial with its Resume, an error
// marked with importer.PermanentError as a permanent error, and any other
// error as a transient error, each with the number of entries written. An
// entry with an empty key, or with a value over its limit, ends it as a
// permanent error.
//
// It drops an entry whose key is over maxKeyBytes, and calls drop, when
// set, with its key: a sane store holds no such key, and the reader refuses it. When the
// source stops the part right after a dropped key, its Resume follows that
// key and may be over the limit too, so the body resumes just after the
// last key it sent instead; the next part reads the dropped key again and
// drops it again.
//
// It makes many small writes, so w is normally buffered. It returns the
// trailer's status, the number of entries written, and an error only of w;
// the body then has no trailer.
func writeBody(
	w io.Writer,
	entries iter.Seq2[importer.Entry, error],
	maxKeyBytes int,
	drop func(key []byte),
) (
	status byte,
	count uint64,
	err error,
) {
	// lenBuf holds a length varint of the current entry
	lenBuf := make([]byte, 0, binary.MaxVarintLen64)
	// lastSent is a copy of the last key sent, and droppedLast is set when
	// the source yielded a dropped key after it
	var lastSent []byte
	var droppedLast bool
	for e, err := range entries {
		if err == nil && len(e.Key) > maxKeyBytes {
			if drop != nil {
				drop(e.Key)
			}
			droppedLast = true
			continue
		}
		if err == nil {
			err = checkEntry(e)
		}
		if err != nil {
			if partial := (*importer.PartialError)(nil); droppedLast && errors.As(err, &partial) {
				err = resumeAfter(lastSent, maxKeyBytes)
			}
			status, err := writeTrailer(w, count, err, maxKeyBytes)
			return status, count, err
		}

		lenBuf = binary.AppendUvarint(lenBuf[:0], uint64(len(e.Key)))
		if err := writeAll(w, lenBuf, e.Key); err != nil {
			return 0, count, err
		}
		lenBuf = binary.AppendUvarint(lenBuf[:0], uint64(len(e.Value)))
		if err := writeAll(w, lenBuf, e.Value); err != nil {
			return 0, count, err
		}
		count++
		lastSent, droppedLast = append(lastSent[:0], e.Key...), false
	}
	status, err = writeTrailer(w, count, nil, maxKeyBytes)
	return status, count, err
}

// resumeAfter returns the partial stop of a body whose source stopped right
// after a dropped key: it resumes just after lastSent, the last key the
// body sent. With no key sent, every key before the stop was dropped, and
// the body cannot resume past them, which is a permanent error.
func resumeAfter(lastSent []byte, maxKeyBytes int) error {
	if lastSent == nil {
		return importer.PermanentError(fmt.Errorf("every key before the source stopped the part is over the limit of %d bytes", maxKeyBytes))
	}
	return &importer.PartialError{Resume: append(slices.Clone(lastSent), 0)}
}

// checkEntry returns a permanent error when e cannot be sent: its key is
// empty, or its value is over its limit
func checkEntry(e importer.Entry) error {
	switch {
	case len(e.Key) == 0:
		return importer.PermanentError(errors.New("the source sent an empty key"))
	case len(e.Value) > maxValueBytes:
		return importer.PermanentError(fmt.Errorf("the value of key %s has %d bytes, over the limit of %d", importer.ShortHex(e.Key), len(e.Value), maxValueBytes))
	}
	return nil
}

// writeTrailer writes the key length 0 and the trailer for a part that
// ended with err after count entries; a nil err is a complete part. A
// Resume may be one byte longer than maxKeyBytes. It returns the trailer's
// status and the error of w.
func writeTrailer(w io.Writer, count uint64, err error, maxKeyBytes int) (byte, error) {
	status, field := statusComplete, []byte(nil)
	var partial *importer.PartialError
	switch {
	case err == nil:
	case errors.As(err, &partial):
		status, field = statusPartial, partial.Resume
	case importer.IsPermanent(err):
		status, field = statusPermanent, []byte(err.Error())
	default:
		status, field = statusTransient, []byte(err.Error())
	}

	switch {
	case status == statusPartial && len(field) > maxKeyBytes+1:
		// A source's Resume follows a key it sent, so this is its bug
		status, field = statusPermanent, fmt.Appendf(nil, "a Resume cursor of %d bytes, over the limit of %d", len(field), maxKeyBytes+1)
	case status != statusPartial && len(field) > maxTrailerErrorBytes:
		field = field[:maxTrailerErrorBytes]
	}

	trailer := binary.AppendUvarint([]byte{0, status}, count)
	if status != statusComplete {
		trailer = binary.AppendUvarint(trailer, uint64(len(field)))
	}
	return status, writeAll(w, trailer, field)
}

// writeAll writes each of bs to w
func writeAll(w io.Writer, bs ...[]byte) error {
	for _, b := range bs {
		if _, err := w.Write(b); err != nil {
			return err
		}
	}
	return nil
}

// readBody yields the entries of a part's body that r reads, then ends as
// the trailer says:
//   - a complete part ends after its last entry, with no error;
//   - a partial part ends with a *importer.PartialError with the Resume
//     cursor that the sender wrote;
//   - a permanent error ends with an error marked with
//     importer.PermanentError, and a transient error with an unmarked
//     error, each with the sender's message.
//
// A body that ends before its trailer, has a count that differs from the
// entries read, or has bytes after its trailer ends with a transient error,
// as does a failed read. A key over maxKeyBytes, a value over its limit,
// or a trailer field over its limit ends it with a permanent error. An
// entry's slices are valid until the next iteration. It reads r through a
// bufio.Reader unless r is one.
func readBody(r io.Reader, maxKeyBytes int) iter.Seq2[importer.Entry, error] {
	return func(yield func(importer.Entry, error) bool) {
		br, ok := r.(*bufio.Reader)
		if !ok {
			br = bufio.NewReader(r)
		}
		if err := readEntries(br, maxKeyBytes, yield); err != nil {
			yield(importer.Entry{}, err)
		}
	}
}

// readEntries yields the entries of a body that br reads, and returns how the
// part ended, as readBody describes: nil for a complete part, and also when
// yield stops the loop.
func readEntries(br *bufio.Reader, maxKeyBytes int, yield func(importer.Entry, error) bool) error {
	var count uint64
	// buf holds the key and value of the current entry, shared between
	// iterations to reduce allocations
	var buf, key, value []byte
	for {
		keyLen, err := binary.ReadUvarint(br)
		if err != nil {
			return readError(err)
		}
		if keyLen == 0 {
			break
		}
		if buf, key, err = readField(buf[:0], br, keyLen, uint64(maxKeyBytes)); err != nil {
			return err
		}

		valueLen, err := binary.ReadUvarint(br)
		if err != nil {
			return readError(err)
		}
		if buf, value, err = readField(buf, br, valueLen, maxValueBytes); err != nil {
			return err
		}

		count++
		if !yield(importer.Entry{Key: key, Value: value}, nil) {
			return nil
		}
	}

	return readTrailer(br, count, maxKeyBytes)
}

// readTrailer reads the trailer of a body after count entries, and returns
// how the part ended: nil for a complete part
func readTrailer(br *bufio.Reader, count uint64, maxKeyBytes int) error {
	status, err := br.ReadByte()
	if err != nil {
		return readError(err)
	}
	sent, err := binary.ReadUvarint(br)
	if err != nil {
		return readError(err)
	}
	if sent != count {
		return fmt.Errorf("%w: the sender wrote %d entries and %d were read", errCutOff, sent, count)
	}

	var field []byte
	switch status {
	case statusComplete:
	case statusPartial, statusTransient, statusPermanent:
		n, err := binary.ReadUvarint(br)
		if err != nil {
			return readError(err)
		}
		if _, field, err = readField(nil, br, n, maxTrailerFieldBytes(maxKeyBytes)); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: unknown trailer status %d", errCutOff, status)
	}

	// The trailer ends the body
	if _, err := br.ReadByte(); err != io.EOF {
		if err != nil {
			return readError(err)
		}
		return fmt.Errorf("%w: data after the trailer", errCutOff)
	}

	switch status {
	case statusPartial:
		if len(field) > maxKeyBytes+1 {
			return importer.PermanentError(fmt.Errorf("the sender sent a Resume cursor of %d bytes, over the limit of %d", len(field), maxKeyBytes+1))
		}
		return &importer.PartialError{Resume: field}
	case statusTransient:
		return fmt.Errorf("the source failed the part: %s", field)
	case statusPermanent:
		return importer.PermanentError(fmt.Errorf("the source refused the part: %s", field))
	default:
		return nil
	}
}

// minFieldGrowBytes is how much readField's buffer grows by when it is full
// and smaller than this, unless the rest of the field is shorter. A larger
// buffer grows by its own size (see extend), so a long field starts with
// this much and doubles from there.
const minFieldGrowBytes = 1 << 20

// readField reads a field of n bytes from br and appends it to buf. It
// returns buf, which may have moved, and the field, a slice of it. A field
// read earlier into buf stays valid when buf moves, as the old array is not
// changed. A length over limit is a permanent error. buf grows as the bytes
// arrive (see extend), so a length that the sender declares and does not
// send costs at most about twice what it sent.
func readField(
	buf []byte,
	br *bufio.Reader,
	n, limit uint64,
) (
	newBuf, field []byte,
	err error,
) {
	if n > limit {
		return buf, nil, importer.PermanentError(fmt.Errorf("the sender sent a field of %d bytes, over the limit of %d", n, limit))
	}
	start := len(buf)
	for left := int(n); left > 0; {
		grown, added := extend(buf, left, minFieldGrowBytes)
		if _, err := io.ReadFull(br, added); err != nil {
			return buf, nil, readError(err)
		}
		left -= len(added)
		buf = grown
	}
	return buf, buf[start:], nil
}

// extend returns buf lengthened by at most want bytes, which may have
// moved, and added, the bytes it added, for the caller to fill. It uses
// buf's spare capacity when it has any. Otherwise buf grows by want, by at
// most minGrow, or by its capacity when that is larger: a short field takes
// what it needs, and a long one makes buf at most double per step, so it
// moves only a few times.
func extend(buf []byte, want, minGrow int) (newBuf, added []byte) {
	if cap(buf) == len(buf) {
		buf = slices.Grow(buf, max(cap(buf), min(want, minGrow)))
	}
	newSize := min(cap(buf), len(buf)+want)
	return buf[:newSize], buf[len(buf):newSize]
}

// readError returns the error of a failed read inside a body. The body
// must go on, so its end is a cut off.
func readError(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errCutOff
	}
	return err
}
