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
