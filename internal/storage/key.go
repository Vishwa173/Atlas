package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// keyKind distinguishes a value from a deletion marker (tombstone).
type keyKind uint8

const (
	kindDelete keyKind = 0
	kindPut    keyKind = 1

	// kindSeek is the largest kind. Since kinds sort in decreasing order,
	// a lookup key built with it precedes every entry with the same user
	// key and sequence number.
	kindSeek = kindPut
)

// maxSeq is the largest sequence number; it occupies the top 56 bits of
// the trailer.
const maxSeq = 1<<56 - 1

// trailerSize is the size of the sequence number and kind appended to a
// user key.
const trailerSize = 8

var errBadInternalKey = errors.New("storage: malformed internal key")

// An internal key is a user key followed by an 8-byte trailer:
//
//	+----------+-------------------------------------------+
//	| user key | seq << 8 | kind (8B, uint64 little-endian) |
//	+----------+-------------------------------------------+
//
// Internal keys order by user key ascending, then by sequence number
// descending, then by kind descending, so the newest version of a key
// comes first.

// makeInternalKey returns the internal key for userKey at seq with kind.
// It panics if seq exceeds maxSeq.
func makeInternalKey(userKey []byte, seq uint64, kind keyKind) []byte {
	if seq > maxSeq {
		panic("storage: sequence number overflow")
	}
	buf := make([]byte, len(userKey)+trailerSize)
	copy(buf, userKey)
	binary.LittleEndian.PutUint64(buf[len(userKey):], seq<<8|uint64(kind))
	return buf
}

// parseInternalKey splits an internal key into its parts. The returned user
// key aliases ikey.
func parseInternalKey(ikey []byte) (userKey []byte, seq uint64, kind keyKind, err error) {
	if len(ikey) < trailerSize {
		return nil, 0, 0, errBadInternalKey
	}
	n := len(ikey) - trailerSize
	t := binary.LittleEndian.Uint64(ikey[n:])
	kind = keyKind(t & 0xff)
	if kind != kindDelete && kind != kindPut {
		return nil, 0, 0, errBadInternalKey
	}
	return ikey[:n], t >> 8, kind, nil
}

// compareInternal orders internal keys a and b, returning -1, 0 or +1.
// Both must be well-formed.
func compareInternal(a, b []byte) int {
	na, nb := len(a)-trailerSize, len(b)-trailerSize
	if c := bytes.Compare(a[:na], b[:nb]); c != 0 {
		return c
	}
	ta := binary.LittleEndian.Uint64(a[na:])
	tb := binary.LittleEndian.Uint64(b[nb:])
	switch {
	case ta > tb:
		return -1
	case ta < tb:
		return +1
	}
	return 0
}
