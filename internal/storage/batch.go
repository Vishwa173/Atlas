package storage

import (
	"encoding/binary"
	"errors"
)

// A batch is encoded as a header followed by its entries:
//
//	+------------------+------------+---------+-----+---------+
//	| first seq (8B)   | count (4B) | entry 1 | ... | entry N |
//	+------------------+------------+---------+-----+---------+
//
// Each entry is laid out as:
//
//	+-----------+-------------------+-----+---------------------+-------+
//	| kind (1B) | key len (uvarint) | key | value len (uvarint) | value |
//	+-----------+-------------------+-----+---------------------+-------+
//
// A delete entry has no value length or value. Entry i is assigned sequence
// number first seq + i. Integers in the header are little-endian.
const batchHeaderSize = 12

var errBadBatch = errors.New("storage: malformed batch")

// Batch is a sequence of writes that are applied atomically: after a crash,
// either all of them are recovered or none are. The zero value is an empty
// batch ready to use. A Batch is not safe for concurrent use.
type Batch struct {
	data []byte
}

// NewBatch returns an empty batch.
func NewBatch() *Batch {
	return &Batch{}
}

// Put adds a write of value to key. The batch keeps its own copy of both.
func (b *Batch) Put(key, value []byte) {
	b.appendEntry(kindPut, key, value)
}

// Delete adds a deletion of key. The batch keeps its own copy of key.
func (b *Batch) Delete(key []byte) {
	b.appendEntry(kindDelete, key, nil)
}

// Count returns the number of entries in the batch.
func (b *Batch) Count() int {
	if len(b.data) < batchHeaderSize {
		return 0
	}
	return int(binary.LittleEndian.Uint32(b.data[8:12]))
}

// Len returns the size of the encoded batch in bytes.
func (b *Batch) Len() int {
	if len(b.data) < batchHeaderSize {
		return batchHeaderSize
	}
	return len(b.data)
}

// Reset empties the batch, keeping its allocated memory for reuse.
func (b *Batch) Reset() {
	if b.data != nil {
		b.data = b.data[:0]
	}
}

func (b *Batch) appendEntry(kind keyKind, key, value []byte) {
	if len(b.data) < batchHeaderSize {
		b.data = append(b.data[:0], make([]byte, batchHeaderSize)...)
	}
	b.data = append(b.data, byte(kind))
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	if kind == kindPut {
		b.data = binary.AppendUvarint(b.data, uint64(len(value)))
		b.data = append(b.data, value...)
	}
	binary.LittleEndian.PutUint32(b.data[8:12], uint32(b.Count()+1))
}

// encoded returns the batch's encoding. The result aliases the batch.
func (b *Batch) encoded() []byte {
	if len(b.data) < batchHeaderSize {
		b.data = append(b.data[:0], make([]byte, batchHeaderSize)...)
	}
	return b.data
}

// seq returns the sequence number assigned to the first entry.
func (b *Batch) seq() uint64 {
	if len(b.data) < batchHeaderSize {
		return 0
	}
	return binary.LittleEndian.Uint64(b.data[0:8])
}

// setSeq assigns sequence numbers seq, seq+1, ... to the entries.
func (b *Batch) setSeq(seq uint64) {
	binary.LittleEndian.PutUint64(b.encoded()[0:8], seq)
}

// decodeBatch wraps an encoded batch read from the log, validating every
// entry so that a later forEach cannot fail partway through. The batch
// aliases data.
func decodeBatch(data []byte) (*Batch, error) {
	if len(data) < batchHeaderSize {
		return nil, errBadBatch
	}
	b := &Batch{data: data}
	if err := b.forEach(nil); err != nil {
		return nil, err
	}
	return b, nil
}

// forEach calls fn for each entry in order, with the entry's sequence number.
// The key and value slices alias the batch. A nil fn only validates the
// encoding.
func (b *Batch) forEach(fn func(seq uint64, kind keyKind, key, value []byte) error) error {
	if len(b.data) < batchHeaderSize {
		return nil
	}
	seq, count := b.seq(), b.Count()
	rest := b.data[batchHeaderSize:]
	n := 0
	for len(rest) > 0 {
		if n == count {
			return errBadBatch
		}
		kind := keyKind(rest[0])
		rest = rest[1:]

		var key, value []byte
		var ok bool
		if key, rest, ok = readLengthPrefixed(rest); !ok {
			return errBadBatch
		}
		switch kind {
		case kindPut:
			if value, rest, ok = readLengthPrefixed(rest); !ok {
				return errBadBatch
			}
		case kindDelete:
		default:
			return errBadBatch
		}

		if fn != nil {
			if err := fn(seq+uint64(n), kind, key, value); err != nil {
				return err
			}
		}
		n++
	}
	if n != count {
		return errBadBatch
	}
	return nil
}

// readLengthPrefixed splits a uvarint-length-prefixed field off the front of
// buf, reporting false if buf is too short.
func readLengthPrefixed(buf []byte) (field, rest []byte, ok bool) {
	n, w := binary.Uvarint(buf)
	if w <= 0 || n > uint64(len(buf)-w) {
		return nil, nil, false
	}
	buf = buf[w:]
	return buf[:n], buf[n:], true
}
