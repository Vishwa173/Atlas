package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"testing"
)

// readBlock returns the contents of the block at h in file, verifying its
// checksum.
func readBlock(t *testing.T, file []byte, h blockHandle) []byte {
	t.Helper()
	end := h.offset + h.length + blockTrailerSize
	if end > uint64(len(file)) {
		t.Fatalf("block %+v extends past end of %d-byte file", h, len(file))
	}
	contents := file[h.offset : h.offset+h.length]
	want := binary.LittleEndian.Uint32(file[h.offset+h.length : end])
	if got := crc32.Checksum(contents, crcTable); got != want {
		t.Fatalf("block %+v: crc %#x, want %#x", h, got, want)
	}
	return contents
}

// decodedTable is a table file decoded by hand, following the format.
type decodedTable struct {
	filter     []byte
	index      []kv // last key -> encoded handle
	dataBlocks [][]kv
}

func decodeTable(t *testing.T, file []byte) decodedTable {
	t.Helper()
	if len(file) < footerSize {
		t.Fatalf("file is %d bytes, shorter than the footer", len(file))
	}
	filterH, indexH, err := decodeFooter(file[len(file)-footerSize:])
	if err != nil {
		t.Fatalf("decodeFooter: %v", err)
	}
	if indexH.offset+indexH.length+blockTrailerSize != uint64(len(file)-footerSize) {
		t.Fatalf("index block %+v does not end at the footer", indexH)
	}

	d := decodedTable{
		filter: readBlock(t, file, filterH),
		index:  parseBlock(t, readBlock(t, file, indexH)),
	}
	next := uint64(0) // data blocks must be contiguous from offset 0
	for _, e := range d.index {
		h, err := decodeBlockHandle(e.value)
		if err != nil {
			t.Fatalf("index entry %q: %v", e.key, err)
		}
		if h.offset != next {
			t.Fatalf("data block at %d, want %d", h.offset, next)
		}
		next = h.offset + h.length + blockTrailerSize
		d.dataBlocks = append(d.dataBlocks, parseBlock(t, readBlock(t, file, h)))
	}
	if next != filterH.offset {
		t.Fatalf("filter block at %d, want %d", filterH.offset, next)
	}
	return d
}

// testEntries returns n entries for distinct user keys in increasing order,
// with values of varying length.
func testEntries(n int) []kv {
	entries := make([]kv, n)
	for i := range entries {
		entries[i] = kv{
			key:   makeInternalKey(fmt.Appendf(nil, "key%06d", i), uint64(n-i), kindPut),
			value: bytes.Repeat([]byte{'v'}, 50+i%100),
		}
	}
	return entries
}

func writeTable(t *testing.T, entries []kv, opts tableOptions) ([]byte, tableMeta) {
	t.Helper()
	var buf bytes.Buffer
	w := newTableWriter(&buf, opts)
	for _, e := range entries {
		if err := w.Add(e.key, e.value); err != nil {
			t.Fatalf("Add(%q): %v", e.key, err)
		}
	}
	meta, err := w.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	return buf.Bytes(), meta
}

func TestTableWriterRoundTrip(t *testing.T) {
	entries := testEntries(5000)
	file, meta := writeTable(t, entries, tableOptions{})
	d := decodeTable(t, file)

	if len(d.dataBlocks) < 2 {
		t.Fatalf("got %d data blocks, want several", len(d.dataBlocks))
	}
	var got []kv
	for i, block := range d.dataBlocks {
		if len(block) == 0 {
			t.Fatalf("data block %d is empty", i)
		}
		if last := block[len(block)-1].key; !bytes.Equal(d.index[i].key, last) {
			t.Fatalf("index key %d = %q, want block's last key %q", i, d.index[i].key, last)
		}
		got = append(got, block...)
	}
	if len(got) != len(entries) {
		t.Fatalf("got %d entries, want %d", len(got), len(entries))
	}
	for i := range entries {
		if !bytes.Equal(got[i].key, entries[i].key) || !bytes.Equal(got[i].value, entries[i].value) {
			t.Fatalf("entry %d: got key %q, want %q", i, got[i].key, entries[i].key)
		}
	}

	for _, e := range entries {
		userKey, _, _, _ := parseInternalKey(e.key)
		if !bloomMayContain(d.filter, userKey) {
			t.Fatalf("filter reports %q absent", userKey)
		}
	}

	if meta.entries != len(entries) || meta.size != uint64(len(file)) ||
		!bytes.Equal(meta.smallest, entries[0].key) ||
		!bytes.Equal(meta.largest, entries[len(entries)-1].key) {
		t.Fatalf("meta = {entries %d, size %d, smallest %q, largest %q}, want {%d, %d, %q, %q}",
			meta.entries, meta.size, meta.smallest, meta.largest,
			len(entries), len(file), entries[0].key, entries[len(entries)-1].key)
	}
}

func TestTableWriterBlockSizes(t *testing.T) {
	const blockSize = 4096
	entries := testEntries(5000)
	file, _ := writeTable(t, entries, tableOptions{blockSize: blockSize})
	d := decodeTable(t, file)

	maxEntry := 0
	for _, e := range entries {
		maxEntry = max(maxEntry, len(e.key)+len(e.value)+4)
	}
	for i, block := range d.dataBlocks {
		size := 0
		for _, e := range block {
			size += len(binary.AppendUvarint(nil, uint64(len(e.key)))) + len(e.key) +
				len(binary.AppendUvarint(nil, uint64(len(e.value)))) + len(e.value)
		}
		last := i == len(d.dataBlocks)-1
		if !last && size < blockSize {
			t.Fatalf("block %d is %d bytes, cut before the %d-byte target", i, size, blockSize)
		}
		if size >= blockSize+maxEntry {
			t.Fatalf("block %d is %d bytes, more than one entry past the target", i, size)
		}
	}

	var payload int
	for _, e := range entries {
		payload += len(e.key) + len(e.value)
	}
	overhead := float64(len(file)-payload) / float64(payload)
	t.Logf("%d entries, %d data blocks, payload %d B, file %d B, overhead %.1f%%",
		len(entries), len(d.dataBlocks), payload, len(file), 100*overhead)
	if overhead > 0.05 {
		t.Fatalf("overhead %.1f%% exceeds 5%%", 100*overhead)
	}
}

func TestTableWriterVersionsAndTombstones(t *testing.T) {
	entries := []kv{
		{makeInternalKey([]byte("a"), 9, kindPut), []byte("new")},
		{makeInternalKey([]byte("a"), 5, kindDelete), nil},
		{makeInternalKey([]byte("a"), 2, kindPut), []byte("old")},
		{makeInternalKey([]byte("b"), 7, kindDelete), nil},
	}
	var buf bytes.Buffer
	w := newTableWriter(&buf, tableOptions{})
	for _, e := range entries {
		if err := w.Add(e.key, e.value); err != nil {
			t.Fatalf("Add(%q): %v", e.key, err)
		}
	}
	if got := len(w.bloom.hashes); got != 2 {
		t.Fatalf("filter has %d keys, want 2 distinct user keys", got)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}

	d := decodeTable(t, buf.Bytes())
	if len(d.dataBlocks) != 1 || len(d.dataBlocks[0]) != len(entries) {
		t.Fatalf("got blocks %v, want one block of %d entries", d.dataBlocks, len(entries))
	}
	for i, e := range d.dataBlocks[0] {
		if !bytes.Equal(e.key, entries[i].key) || !bytes.Equal(e.value, entries[i].value) {
			t.Fatalf("entry %d: got (%q, %q), want (%q, %q)",
				i, e.key, e.value, entries[i].key, entries[i].value)
		}
	}
}

func TestTableWriterRejectsBadKeys(t *testing.T) {
	var buf bytes.Buffer
	w := newTableWriter(&buf, tableOptions{})
	b5 := makeInternalKey([]byte("b"), 5, kindPut)
	if err := w.Add(b5, []byte("x")); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		key  []byte
		want error
	}{
		{"duplicate", b5, errKeyOrder},
		{"smaller user key", makeInternalKey([]byte("a"), 9, kindPut), errKeyOrder},
		{"same user key, newer seq", makeInternalKey([]byte("b"), 6, kindPut), errKeyOrder},
		{"short key", []byte("abc"), errBadInternalKey},
	}
	for _, tt := range tests {
		if err := w.Add(tt.key, nil); !errors.Is(err, tt.want) {
			t.Errorf("%s: Add = %v, want %v", tt.name, err, tt.want)
		}
	}

	// Rejected keys leave the writer usable.
	if err := w.Add(makeInternalKey([]byte("b"), 4, kindPut), []byte("y")); err != nil {
		t.Fatalf("Add after rejection: %v", err)
	}
	meta, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if meta.entries != 2 {
		t.Fatalf("entries = %d, want 2", meta.entries)
	}
}

func TestTableWriterEmpty(t *testing.T) {
	file, meta := writeTable(t, nil, tableOptions{})
	d := decodeTable(t, file)
	if len(d.dataBlocks) != 0 || len(d.index) != 0 {
		t.Fatalf("empty table has %d data blocks", len(d.dataBlocks))
	}
	if meta.entries != 0 || meta.smallest != nil || meta.largest != nil {
		t.Fatalf("meta = %+v, want no entries or bounds", meta)
	}
	if bloomMayContain(d.filter, []byte("x")) && bloomMayContain(d.filter, []byte("y")) {
		t.Fatal("empty filter matches arbitrary keys")
	}
}

func TestTableWriterFooterMagic(t *testing.T) {
	file, _ := writeTable(t, testEntries(10), tableOptions{})
	if got := string(file[len(file)-8:]); got != "ATLSST01" {
		t.Fatalf("magic = %q, want %q", got, "ATLSST01")
	}
	footer := bytes.Clone(file[len(file)-footerSize:])
	footer[footerSize-1] ^= 0xff
	if _, _, err := decodeFooter(footer); !errors.Is(err, errBadTable) {
		t.Fatalf("decodeFooter with bad magic = %v, want errBadTable", err)
	}
}

func TestTableWriterFinishTwice(t *testing.T) {
	var buf bytes.Buffer
	w := newTableWriter(&buf, tableOptions{})
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); !errors.Is(err, errTableFinished) {
		t.Fatalf("second Finish = %v, want errTableFinished", err)
	}
	if err := w.Add(makeInternalKey([]byte("a"), 1, kindPut), nil); !errors.Is(err, errTableFinished) {
		t.Fatalf("Add after Finish = %v, want errTableFinished", err)
	}
}

type failingWriter struct{ err error }

func (f failingWriter) Write([]byte) (int, error) { return 0, f.err }

func TestTableWriterWriteErrorIsSticky(t *testing.T) {
	errDisk := errors.New("disk full")
	w := newTableWriter(failingWriter{errDisk}, tableOptions{})

	// The first error surfaces once the 64 KiB buffer fills.
	var err error
	for _, e := range testEntries(5000) {
		if err = w.Add(e.key, e.value); err != nil {
			break
		}
	}
	if !errors.Is(err, errDisk) {
		t.Fatalf("Add = %v, want %v", err, errDisk)
	}
	if err := w.Add(makeInternalKey([]byte("zzz"), 1, kindPut), nil); !errors.Is(err, errDisk) {
		t.Fatalf("Add after error = %v, want %v", err, errDisk)
	}
	if _, err := w.Finish(); !errors.Is(err, errDisk) {
		t.Fatalf("Finish after error = %v, want %v", err, errDisk)
	}
}

// limitWriter accepts the first n bytes written to it, then fails.
type limitWriter struct {
	n   int
	err error
}

func (l *limitWriter) Write(p []byte) (int, error) {
	if len(p) > l.n {
		k := l.n
		l.n = 0
		return k, l.err
	}
	l.n -= len(p)
	return len(p), nil
}

// TestTableWriterFailAtEveryOffset fails the disk after each possible number
// of bytes, so that a write fails in every part of the file: the data
// blocks, filter, index, footer and final flush.
func TestTableWriterFailAtEveryOffset(t *testing.T) {
	errDisk := errors.New("disk full")
	entries := testEntries(20)
	full, _ := writeTable(t, entries, tableOptions{blockSize: 256})

	// A minimal buffer makes the failure surface at the write that crosses
	// the limit; the default buffer holds the whole table, so the failure
	// surfaces at the final flush.
	for _, bufSize := range []int{16, 64 << 10} {
		for limit := range len(full) {
			w := newTableWriter(nil, tableOptions{blockSize: 256})
			w.w = bufio.NewWriterSize(&limitWriter{n: limit, err: errDisk}, bufSize)

			var err error
			for _, e := range entries {
				if err = w.Add(e.key, e.value); err != nil {
					break
				}
			}
			if err == nil {
				_, err = w.Finish()
			}
			if !errors.Is(err, errDisk) {
				t.Fatalf("buffer %d, limit %d: got %v, want %v", bufSize, limit, err, errDisk)
			}
		}
	}
}

func TestDecodeBlockHandle(t *testing.T) {
	h := blockHandle{offset: 1 << 40, length: 4096}
	enc := appendBlockHandle(nil, h)
	got, err := decodeBlockHandle(enc)
	if err != nil || got != h {
		t.Fatalf("decodeBlockHandle = %+v, %v; want %+v", got, err, h)
	}
	for _, bad := range [][]byte{nil, enc[:1], append(bytes.Clone(enc), 0)} {
		if _, err := decodeBlockHandle(bad); !errors.Is(err, errBadTable) {
			t.Errorf("decodeBlockHandle(%x) = %v, want errBadTable", bad, err)
		}
	}
}
