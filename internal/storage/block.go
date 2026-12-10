package storage

import "encoding/binary"

// A block holds a sequence of entries sorted by key, laid out back to back:
//
//	+-------------------+-----+---------------------+-------+
//	| key len (uvarint) | key | value len (uvarint) | value |
//	+-------------------+-----+---------------------+-------+
//
// Data blocks map internal keys to values; the index block maps the last
// internal key of each data block to that block's handle.

// blockBuilder accumulates the entries of one block.
type blockBuilder struct {
	buf     []byte
	entries int
}

// add appends an entry. Keys must be added in increasing order; the caller
// enforces this.
func (b *blockBuilder) add(key, value []byte) {
	b.buf = binary.AppendUvarint(b.buf, uint64(len(key)))
	b.buf = append(b.buf, key...)
	b.buf = binary.AppendUvarint(b.buf, uint64(len(value)))
	b.buf = append(b.buf, value...)
	b.entries++
}

// size returns the encoded size of the entries added so far.
func (b *blockBuilder) size() int {
	return len(b.buf)
}

// empty reports whether no entries have been added since the last reset.
func (b *blockBuilder) empty() bool {
	return b.entries == 0
}

// finish returns the block's contents. The result aliases the builder and is
// valid only until the next add or reset.
func (b *blockBuilder) finish() []byte {
	return b.buf
}

// reset empties the builder, keeping its memory for reuse.
func (b *blockBuilder) reset() {
	b.buf = b.buf[:0]
	b.entries = 0
}

// blockIter reads the entries of a block's contents in order. Every key in a
// table's blocks is an internal key. The key and value slices alias the
// contents.
type blockIter struct {
	rest       []byte // entries not yet read
	key, value []byte // current entry
	err        error  // set when the contents are malformed
}

// newBlockIter returns an iterator positioned before the first entry.
func newBlockIter(contents []byte) blockIter {
	return blockIter{rest: contents}
}

// next advances to the next entry. It returns false at the end of the block
// or if the entry is malformed, in which case err is set.
func (it *blockIter) next() bool {
	if it.err != nil || len(it.rest) == 0 {
		return false
	}
	key, rest, ok := readLengthPrefixed(it.rest)
	if !ok {
		it.err = errBadTable
		return false
	}
	if _, _, _, err := parseInternalKey(key); err != nil {
		it.err = errBadTable
		return false
	}
	value, rest, ok := readLengthPrefixed(rest)
	if !ok {
		it.err = errBadTable
		return false
	}
	it.key, it.value, it.rest = key, value, rest
	return true
}

// seek advances to the first entry at or after the current position whose
// key is greater than or equal to target. It returns false if there is none
// or the block is malformed.
func (it *blockIter) seek(target []byte) bool {
	for it.next() {
		if compareInternal(it.key, target) >= 0 {
			return true
		}
	}
	return false
}
