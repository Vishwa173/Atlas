package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"slices"
)

// crcTable is the CRC-32C (Castagnoli) table, which has hardware support on
// modern CPUs.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// An SSTable file is laid out as:
//
//	+--------------+-----+--------------+--------------+-------------+--------+
//	| data block 0 | ... | data block N | filter block | index block | footer |
//	+--------------+-----+--------------+--------------+-------------+--------+
//
// Every block is stored as its contents followed by a trailer holding the
// crc32c of the contents (4B, little-endian).
//
// Data blocks hold the table's entries, sorted by internal key. The filter
// block is a Bloom filter over the user keys. The index block has one entry
// per data block, mapping the block's last internal key to its handle:
//
//	+------------------+------------------+
//	| offset (uvarint) | length (uvarint) |
//	+------------------+------------------+
//
// A handle's length excludes the trailer. The footer is fixed-size so that a
// reader can find it at the end of the file:
//
//	+-------------+-------------+-------------+-------------+-----------+
//	| filter off  | filter len  | index off   | index len   | magic     |
//	+-------------+-------------+-------------+-------------+-----------+
//
// with each field a uint64, little-endian.
const (
	blockTrailerSize = 4
	footerSize       = 40

	// tableMagic identifies an Atlas SSTable; its little-endian bytes spell
	// "ATLSST01".
	tableMagic uint64 = 0x3130_5453_534c_5441

	defaultBlockSize       = 4 << 10
	defaultBloomBitsPerKey = 10
)

var (
	errBadTable      = errors.New("storage: malformed table")
	errKeyOrder      = errors.New("storage: table keys not in increasing order")
	errTableFinished = errors.New("storage: table writer finished")
	errChecksum      = errors.New("storage: block checksum mismatch")
)

// blockHandle locates a block within a table file.
type blockHandle struct {
	offset, length uint64
}

// appendBlockHandle appends the encoding of h to dst.
func appendBlockHandle(dst []byte, h blockHandle) []byte {
	dst = binary.AppendUvarint(dst, h.offset)
	return binary.AppendUvarint(dst, h.length)
}

// decodeBlockHandle decodes a handle that occupies all of buf.
func decodeBlockHandle(buf []byte) (blockHandle, error) {
	off, n := binary.Uvarint(buf)
	if n <= 0 {
		return blockHandle{}, errBadTable
	}
	length, m := binary.Uvarint(buf[n:])
	if m <= 0 || n+m != len(buf) {
		return blockHandle{}, errBadTable
	}
	return blockHandle{offset: off, length: length}, nil
}

// decodeFooter returns the filter and index handles stored in a footer.
func decodeFooter(buf []byte) (filter, index blockHandle, err error) {
	if len(buf) != footerSize || binary.LittleEndian.Uint64(buf[32:]) != tableMagic {
		return blockHandle{}, blockHandle{}, errBadTable
	}
	filter = blockHandle{
		offset: binary.LittleEndian.Uint64(buf[0:]),
		length: binary.LittleEndian.Uint64(buf[8:]),
	}
	index = blockHandle{
		offset: binary.LittleEndian.Uint64(buf[16:]),
		length: binary.LittleEndian.Uint64(buf[24:]),
	}
	return filter, index, nil
}

// tableOptions controls the layout of a table.
type tableOptions struct {
	// blockSize is the target size of a data block's contents. A block is
	// cut once it reaches this size, so blocks may exceed it by one entry.
	blockSize int
	// bloomBitsPerKey sets the size of the filter, and so its false-positive
	// rate: 10 bits per key gives about 1%. A negative value writes an empty
	// filter, which readers treat as "may contain" for every key.
	bloomBitsPerKey int
}

// tableMeta describes a finished table, for recording in the manifest.
type tableMeta struct {
	smallest, largest []byte // internal keys; nil if the table is empty
	entries           int
	size              uint64 // file size in bytes
}

// tableWriter writes an SSTable from entries added in increasing order of
// internal key. It does not sync or close the underlying writer.
type tableWriter struct {
	w      *bufio.Writer
	opts   tableOptions
	offset uint64 // bytes written so far

	data  blockBuilder
	index blockBuilder
	bloom bloomBuilder

	smallest []byte
	lastKey  []byte // last internal key added
	entries  int

	handle   []byte // scratch buffer for encoding index values
	err      error  // first write error; fails every later call
	finished bool
}

// newTableWriter returns a writer that writes a table to w. Zero options
// take their defaults.
func newTableWriter(w io.Writer, opts tableOptions) *tableWriter {
	if opts.blockSize <= 0 {
		opts.blockSize = defaultBlockSize
	}
	if opts.bloomBitsPerKey == 0 {
		opts.bloomBitsPerKey = defaultBloomBitsPerKey
	}
	return &tableWriter{w: bufio.NewWriterSize(w, 64<<10), opts: opts}
}

// Add appends an entry. ikey must be a well-formed internal key greater than
// every key added before it; otherwise Add returns an error and writes
// nothing. The writer keeps its own copy of ikey and value.
func (t *tableWriter) Add(ikey, value []byte) error {
	if t.finished {
		return errTableFinished
	}
	if t.err != nil {
		return t.err
	}
	userKey, _, _, err := parseInternalKey(ikey)
	if err != nil {
		return err
	}
	if t.entries > 0 && compareInternal(ikey, t.lastKey) <= 0 {
		return errKeyOrder
	}

	// Versions of a key are adjacent, so comparing with the previous entry
	// adds each user key to the filter once.
	if t.entries == 0 || !equalUserKey(ikey, t.lastKey) {
		t.bloom.add(userKey)
	}
	if t.entries == 0 {
		t.smallest = append([]byte(nil), ikey...)
	}
	t.lastKey = append(t.lastKey[:0], ikey...)
	t.entries++

	t.data.add(ikey, value)
	if t.data.size() >= t.opts.blockSize {
		return t.flushDataBlock()
	}
	return nil
}

// Finish writes any buffered entries, the filter block, the index block and
// the footer, and flushes them to the underlying writer. The writer cannot
// be used afterwards.
func (t *tableWriter) Finish() (tableMeta, error) {
	if t.finished {
		return tableMeta{}, errTableFinished
	}
	t.finished = true
	if t.err != nil {
		return tableMeta{}, t.err
	}

	if !t.data.empty() {
		if err := t.flushDataBlock(); err != nil {
			return tableMeta{}, err
		}
	}
	var contents []byte
	if t.opts.bloomBitsPerKey > 0 {
		contents = t.bloom.finish(t.opts.bloomBitsPerKey)
	}
	filter, err := t.writeBlock(contents)
	if err != nil {
		return tableMeta{}, err
	}
	index, err := t.writeBlock(t.index.finish())
	if err != nil {
		return tableMeta{}, err
	}

	var footer [footerSize]byte
	binary.LittleEndian.PutUint64(footer[0:], filter.offset)
	binary.LittleEndian.PutUint64(footer[8:], filter.length)
	binary.LittleEndian.PutUint64(footer[16:], index.offset)
	binary.LittleEndian.PutUint64(footer[24:], index.length)
	binary.LittleEndian.PutUint64(footer[32:], tableMagic)
	if err := t.write(footer[:]); err != nil {
		return tableMeta{}, err
	}
	if err := t.w.Flush(); err != nil {
		t.err = err
		return tableMeta{}, err
	}

	meta := tableMeta{entries: t.entries, size: t.offset}
	if t.entries > 0 {
		meta.smallest = t.smallest
		meta.largest = append([]byte(nil), t.lastKey...)
	}
	return meta, nil
}

// flushDataBlock writes the pending data block and records its last key and
// handle in the index.
func (t *tableWriter) flushDataBlock() error {
	h, err := t.writeBlock(t.data.finish())
	if err != nil {
		return err
	}
	t.handle = appendBlockHandle(t.handle[:0], h)
	t.index.add(t.lastKey, t.handle)
	t.data.reset()
	return nil
}

// writeBlock writes contents followed by its checksum trailer and returns
// the block's handle.
func (t *tableWriter) writeBlock(contents []byte) (blockHandle, error) {
	h := blockHandle{offset: t.offset, length: uint64(len(contents))}
	var trailer [blockTrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[:], crc32.Checksum(contents, crcTable))
	if err := t.write(contents); err != nil {
		return blockHandle{}, err
	}
	if err := t.write(trailer[:]); err != nil {
		return blockHandle{}, err
	}
	return h, nil
}

// write writes p and advances the offset, recording the first error.
func (t *tableWriter) write(p []byte) error {
	if _, err := t.w.Write(p); err != nil {
		t.err = err
		return err
	}
	t.offset += uint64(len(p))
	return nil
}

// indexEntry locates one data block of a table.
type indexEntry struct {
	lastKey []byte // internal key of the block's last entry
	handle  blockHandle
}

// tableReader reads an SSTable. It holds the table's filter and index in
// memory and reads data blocks on demand. It is immutable once opened, so
// its methods are safe for concurrent use. It does not close the underlying
// reader.
type tableReader struct {
	r      io.ReaderAt
	size   uint64 // bytes before the footer, which bound every block
	filter []byte
	index  []indexEntry // sorted by lastKey
}

// openTable reads the footer, filter and index of the table held in r, a
// file of size bytes.
func openTable(r io.ReaderAt, size uint64) (*tableReader, error) {
	if size < footerSize {
		return nil, errBadTable
	}
	var footer [footerSize]byte
	if n, err := r.ReadAt(footer[:], int64(size-footerSize)); n < footerSize {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	filterH, indexH, err := decodeFooter(footer[:])
	if err != nil {
		return nil, err
	}

	// Every block lies before the footer.
	body := size - footerSize
	filter, err := readBlock(r, body, filterH)
	if err != nil {
		return nil, err
	}
	indexBlock, err := readBlock(r, body, indexH)
	if err != nil {
		return nil, err
	}

	var index []indexEntry
	it := newBlockIter(indexBlock)
	for it.next() {
		h, err := decodeBlockHandle(it.value)
		if err != nil {
			return nil, err
		}
		if n := len(index); n > 0 && compareInternal(index[n-1].lastKey, it.key) >= 0 {
			return nil, errBadTable
		}
		index = append(index, indexEntry{lastKey: it.key, handle: h})
	}
	if it.err != nil {
		return nil, it.err
	}
	return &tableReader{r: r, size: body, filter: filter, index: index}, nil
}

// get returns the newest version of key whose sequence number is at most seq.
// ok is false if the table holds no such version, and kind tells a value
// from a tombstone. The value belongs to the caller.
func (t *tableReader) get(key []byte, seq uint64) (value []byte, kind keyKind, ok bool, err error) {
	if !bloomMayContain(t.filter, key) {
		return nil, 0, false, nil
	}
	target := makeInternalKey(key, seq, kindSeek)

	// The first block whose last key is at or after target is the only one
	// that can hold the entry.
	i, _ := slices.BinarySearchFunc(t.index, target, func(e indexEntry, target []byte) int {
		return compareInternal(e.lastKey, target)
	})
	if i == len(t.index) {
		return nil, 0, false, nil
	}
	contents, err := readBlock(t.r, t.size, t.index[i].handle)
	if err != nil {
		return nil, 0, false, err
	}

	it := newBlockIter(contents)
	if !it.seek(target) {
		if it.err != nil {
			return nil, 0, false, it.err
		}
		// The block's last key is at or after target, so the seek cannot
		// run off its end unless the block and index disagree.
		return nil, 0, false, errBadTable
	}
	userKey, _, kind, err := parseInternalKey(it.key)
	if err != nil {
		return nil, 0, false, errBadTable
	}
	if !bytes.Equal(userKey, key) {
		return nil, 0, false, nil
	}
	return it.value, kind, true, nil
}

// estimatedSize returns the size the table would have if finished now,
// without the filter, index and footer.
func (t *tableWriter) estimatedSize() uint64 {
	return t.offset + uint64(t.data.size())
}

// tableIter is an internalIterator over a table. It reads one data block at
// a time, on demand, and moves to the following block when one runs out.
type tableIter struct {
	t     *tableReader
	i     int       // position in t.index of the loaded block
	block blockIter // entries of block i
	e     error
}

func (t *tableReader) newIter() *tableIter {
	return &tableIter{t: t, i: len(t.index)}
}

func (it *tableIter) first() bool {
	if it.e != nil || !it.loadBlock(0) {
		return false
	}
	return it.advance()
}

func (it *tableIter) seek(ikey []byte) bool {
	if it.e != nil {
		return false
	}
	// The first block whose last key is at or after ikey holds the target.
	i, _ := slices.BinarySearchFunc(it.t.index, ikey, func(e indexEntry, ikey []byte) int {
		return compareInternal(e.lastKey, ikey)
	})
	if !it.loadBlock(i) {
		return false
	}
	if it.block.seek(ikey) {
		return true
	}
	if it.e = it.block.err; it.e == nil {
		// The block's last key is at or after ikey, so the seek cannot run
		// off its end unless the block and index disagree.
		it.e = errBadTable
	}
	return false
}

func (it *tableIter) next() bool {
	if it.e != nil {
		return false
	}
	return it.advance()
}

func (it *tableIter) key() []byte   { return it.block.key }
func (it *tableIter) value() []byte { return it.block.value }
func (it *tableIter) err() error    { return it.e }

// advance moves to the next entry, loading following blocks as needed.
func (it *tableIter) advance() bool {
	for {
		if it.block.next() {
			return true
		}
		if it.block.err != nil {
			it.e = it.block.err
			return false
		}
		if !it.loadBlock(it.i + 1) {
			return false
		}
	}
}

// loadBlock reads block i and positions the block iterator before its first
// entry. It returns false past the last block or on a read error.
func (it *tableIter) loadBlock(i int) bool {
	it.block = blockIter{}
	if i >= len(it.t.index) {
		it.i = len(it.t.index)
		return false
	}
	contents, err := readBlock(it.t.r, it.t.size, it.t.index[i].handle)
	if err != nil {
		it.e = err
		return false
	}
	it.i = i
	it.block = newBlockIter(contents)
	return true
}

// readBlock reads the block at h from r, a table file of size bytes, and
// returns its contents after verifying the checksum.
func readBlock(r io.ReaderAt, size uint64, h blockHandle) ([]byte, error) {
	// Written so that no sum can overflow, since h may come from a corrupt
	// file.
	if h.length > size || h.offset > size-h.length ||
		size-h.offset-h.length < blockTrailerSize {
		return nil, errBadTable
	}
	buf := make([]byte, h.length+blockTrailerSize)
	if n, err := r.ReadAt(buf, int64(h.offset)); n < len(buf) {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	contents := buf[:h.length]
	want := binary.LittleEndian.Uint32(buf[h.length:])
	if crc32.Checksum(contents, crcTable) != want {
		return nil, errChecksum
	}
	return contents, nil
}

// equalUserKey reports whether internal keys a and b have the same user key.
// Both must be well-formed.
func equalUserKey(a, b []byte) bool {
	return string(a[:len(a)-trailerSize]) == string(b[:len(b)-trailerSize])
}
