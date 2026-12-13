package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"slices"
	"testing"
)

// rawBlock returns the contents of the block at h in file, verifying its
// checksum.
func rawBlock(t *testing.T, file []byte, h blockHandle) []byte {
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
		filter: rawBlock(t, file, filterH),
		index:  parseBlock(t, rawBlock(t, file, indexH)),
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
		d.dataBlocks = append(d.dataBlocks, parseBlock(t, rawBlock(t, file, h)))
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

func TestReadBlock(t *testing.T) {
	file, _ := writeTable(t, testEntries(500), tableOptions{})
	size := uint64(len(file))
	_, indexH, err := decodeFooter(file[len(file)-footerSize:])
	if err != nil {
		t.Fatal(err)
	}

	got, err := readBlock(bytes.NewReader(file), size, indexH)
	if err != nil {
		t.Fatalf("readBlock: %v", err)
	}
	if want := rawBlock(t, file, indexH); !bytes.Equal(got, want) {
		t.Fatal("readBlock returned different contents than the file holds")
	}

	// Flipping any byte of the contents or the trailer fails the checksum.
	for _, off := range []uint64{indexH.offset, indexH.offset + indexH.length + 1} {
		bad := bytes.Clone(file)
		bad[off] ^= 0x01
		if _, err := readBlock(bytes.NewReader(bad), size, indexH); err != errChecksum {
			t.Errorf("byte %d flipped: err = %v, want errChecksum", off, err)
		}
	}
}

func TestReadBlockBadHandle(t *testing.T) {
	file, _ := writeTable(t, testEntries(10), tableOptions{})
	size := uint64(len(file))
	for _, h := range []blockHandle{
		{offset: size, length: 0},           // starts at the end
		{offset: size - 3, length: 0},       // no room for the trailer
		{offset: 0, length: size},           // trailer past the end
		{offset: 10, length: size - 13},     // one byte past the end
		{offset: math.MaxUint64, length: 1}, // offset overflows
		{offset: 1, length: math.MaxUint64}, // length overflows
		{offset: math.MaxUint64, length: math.MaxUint64},
	} {
		if _, err := readBlock(bytes.NewReader(file), size, h); err != errBadTable {
			t.Errorf("handle %+v: err = %v, want errBadTable", h, err)
		}
	}
}

func TestReadBlockShortFile(t *testing.T) {
	file, _ := writeTable(t, testEntries(10), tableOptions{})
	_, indexH, err := decodeFooter(file[len(file)-footerSize:])
	if err != nil {
		t.Fatal(err)
	}
	// The caller claims the full size but the reader holds less, as when the
	// file was truncated after it was measured.
	short := bytes.NewReader(file[:indexH.offset+2])
	if _, err := readBlock(short, uint64(len(file)), indexH); err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
}

// craftTable assembles a table file from raw block contents, for building
// malformed tables with valid checksums. A non-nil data becomes one data
// block with handle {0, len(data)}.
func craftTable(data, filter, index []byte) []byte {
	var file []byte
	appendBlock := func(contents []byte) blockHandle {
		h := blockHandle{offset: uint64(len(file)), length: uint64(len(contents))}
		file = append(file, contents...)
		file = binary.LittleEndian.AppendUint32(file, crc32.Checksum(contents, crcTable))
		return h
	}
	if data != nil {
		appendBlock(data)
	}
	fh, ih := appendBlock(filter), appendBlock(index)
	for _, v := range []uint64{fh.offset, fh.length, ih.offset, ih.length, tableMagic} {
		file = binary.LittleEndian.AppendUint64(file, v)
	}
	return file
}

func TestOpenTable(t *testing.T) {
	file, _ := writeTable(t, testEntries(5000), tableOptions{})
	tr, err := openTable(bytes.NewReader(file), uint64(len(file)))
	if err != nil {
		t.Fatalf("openTable: %v", err)
	}

	d := decodeTable(t, file)
	if len(tr.index) != len(d.index) {
		t.Fatalf("index has %d entries, want %d", len(tr.index), len(d.index))
	}
	for i, e := range d.index {
		h, _ := decodeBlockHandle(e.value)
		if !bytes.Equal(tr.index[i].lastKey, e.key) || tr.index[i].handle != h {
			t.Fatalf("index entry %d = (%q, %+v), want (%q, %+v)",
				i, tr.index[i].lastKey, tr.index[i].handle, e.key, h)
		}
	}
	if !bytes.Equal(tr.filter, d.filter) {
		t.Fatal("filter differs from the file's filter block")
	}
	if tr.size != uint64(len(file)-footerSize) {
		t.Fatalf("size = %d, want %d", tr.size, len(file)-footerSize)
	}
}

func TestOpenTableEmpty(t *testing.T) {
	file, _ := writeTable(t, nil, tableOptions{})
	tr, err := openTable(bytes.NewReader(file), uint64(len(file)))
	if err != nil {
		t.Fatalf("openTable: %v", err)
	}
	if len(tr.index) != 0 {
		t.Fatalf("empty table has %d index entries", len(tr.index))
	}
}

func TestOpenTableCorrupt(t *testing.T) {
	file, _ := writeTable(t, testEntries(500), tableOptions{})
	filterH, indexH, _ := decodeFooter(file[len(file)-footerSize:])
	flip := func(off uint64) []byte {
		bad := bytes.Clone(file)
		bad[off] ^= 0x01
		return bad
	}

	// Point the index handle one byte later, so the block runs into the footer.
	pastFooter := bytes.Clone(file)
	binary.LittleEndian.PutUint64(pastFooter[len(file)-footerSize+16:], indexH.offset+1)

	var filter bloomBuilder
	k1 := makeInternalKey([]byte("a"), 1, kindPut)
	k2 := makeInternalKey([]byte("b"), 1, kindPut)
	handle := appendBlockHandle(nil, blockHandle{offset: 0, length: 10})
	var outOfOrder, badHandle, badEntry blockBuilder
	outOfOrder.add(k2, handle)
	outOfOrder.add(k1, handle)
	badHandle.add(k1, append(bytes.Clone(handle), 0)) // trailing byte
	badEntry.add([]byte("short"), handle)             // key shorter than a trailer

	for _, tc := range []struct {
		name string
		file []byte
		want error
	}{
		{"shorter than footer", file[:footerSize-1], errBadTable},
		{"bad magic", flip(uint64(len(file) - 1)), errBadTable},
		{"filter corrupt", flip(filterH.offset), errChecksum},
		{"index corrupt", flip(indexH.offset), errChecksum},
		{"index handle past footer", pastFooter, errBadTable},
		{"index out of order", craftTable(nil, filter.finish(10), outOfOrder.finish()), errBadTable},
		{"bad block handle", craftTable(nil, filter.finish(10), badHandle.finish()), errBadTable},
		{"malformed index entry", craftTable(nil, filter.finish(10), badEntry.finish()), errBadTable},
	} {
		_, err := openTable(bytes.NewReader(tc.file), uint64(len(tc.file)))
		if err != tc.want {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestOpenTableShortFile(t *testing.T) {
	file, _ := writeTable(t, testEntries(10), tableOptions{})
	short := bytes.NewReader(file[:len(file)-1])
	if _, err := openTable(short, uint64(len(file))); err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
}

func openTestTable(t *testing.T, file []byte) *tableReader {
	t.Helper()
	tr, err := openTable(bytes.NewReader(file), uint64(len(file)))
	if err != nil {
		t.Fatalf("openTable: %v", err)
	}
	return tr
}

func TestTableGet(t *testing.T) {
	entries := testEntries(5000)
	file, _ := writeTable(t, entries, tableOptions{})
	tr := openTestTable(t, file)

	for _, e := range entries {
		key, seq, _, _ := parseInternalKey(e.key)
		value, kind, ok, err := tr.get(key, maxSeq)
		if err != nil || !ok || kind != kindPut || !bytes.Equal(value, e.value) {
			t.Fatalf("get(%q) = (%d bytes, %d, %v, %v), want the value", key, len(value), kind, ok, err)
		}
		// Reading below the entry's sequence number must not see it.
		if _, _, ok, err := tr.get(key, seq-1); ok || err != nil {
			t.Fatalf("get(%q, %d) = (%v, %v), want not found", key, seq-1, ok, err)
		}
	}

	for _, key := range []string{"", "a", "key", "key000000x", "key002500x", "key004999x", "key005000", "zzz"} {
		if _, _, ok, err := tr.get([]byte(key), maxSeq); ok || err != nil {
			t.Errorf("get(%q) = (%v, %v), want not found", key, ok, err)
		}
	}
}

// TestTableGetVersions checks every read sequence number against a model,
// with blocks small enough that a key's versions span several of them.
func TestTableGetVersions(t *testing.T) {
	type version struct {
		seq   uint64
		kind  keyKind
		value string
	}
	model := map[string][]version{} // newest first
	var entries []kv
	for _, k := range []string{"a", "b", "c", "d"} {
		for seq := uint64(30); seq >= 1; seq-- {
			if (seq+uint64(k[0]))%4 != 0 { // a sparse set of versions
				continue
			}
			v := version{seq: seq, kind: kindPut, value: fmt.Sprintf("%s@%d", k, seq)}
			if seq%3 == 0 {
				v = version{seq: seq, kind: kindDelete}
			}
			model[k] = append(model[k], v)
			entries = append(entries, kv{makeInternalKey([]byte(k), seq, v.kind), []byte(v.value)})
		}
	}
	file, _ := writeTable(t, entries, tableOptions{blockSize: 32})
	tr := openTestTable(t, file)
	if len(tr.index) < 8 {
		t.Fatalf("got %d blocks, want versions split across many", len(tr.index))
	}

	for k, versions := range model {
		for seq := uint64(0); seq <= 31; seq++ {
			i := slices.IndexFunc(versions, func(v version) bool { return v.seq <= seq })
			value, kind, ok, err := tr.get([]byte(k), seq)
			if err != nil {
				t.Fatalf("get(%q, %d): %v", k, seq, err)
			}
			if i < 0 {
				if ok {
					t.Fatalf("get(%q, %d) found an entry, want not found", k, seq)
				}
				continue
			}
			want := versions[i]
			if !ok || kind != want.kind || string(value) != want.value {
				t.Fatalf("get(%q, %d) = (%q, %d, %v), want (%q, %d) from seq %d",
					k, seq, value, kind, ok, want.value, want.kind, want.seq)
			}
		}
	}
}

// countingReader counts the reads made through it.
type countingReader struct {
	r     io.ReaderAt
	reads int
}

func (c *countingReader) ReadAt(p []byte, off int64) (int, error) {
	c.reads++
	return c.r.ReadAt(p, off)
}

func TestTableGetReads(t *testing.T) {
	entries := testEntries(5000)
	file, _ := writeTable(t, entries, tableOptions{})
	cr := &countingReader{r: bytes.NewReader(file)}
	tr, err := openTable(cr, uint64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	if cr.reads != 3 {
		t.Fatalf("openTable made %d reads, want 3 (footer, filter, index)", cr.reads)
	}

	cr.reads = 0
	for _, e := range entries[:1000] {
		key, _, _, _ := parseInternalKey(e.key)
		if _, _, ok, err := tr.get(key, maxSeq); !ok || err != nil {
			t.Fatalf("get(%q) = (%v, %v)", key, ok, err)
		}
	}
	if cr.reads != 1000 {
		t.Fatalf("1000 hits made %d reads, want one each", cr.reads)
	}

	// Absent keys inside the table's range read a block only on a filter
	// false positive, about 1% at 10 bits per key.
	cr.reads = 0
	const misses = 10000
	for i := range misses {
		key := fmt.Appendf(nil, "key%06dx", i%5000)
		if _, _, ok, err := tr.get(key, maxSeq); ok || err != nil {
			t.Fatalf("get(%q) = (%v, %v), want not found", key, ok, err)
		}
	}
	if cr.reads > misses*3/100 {
		t.Fatalf("%d misses made %d reads, want under 3%%", misses, cr.reads)
	}
	t.Logf("%d misses made %d block reads (%.2f%%)", misses, cr.reads, 100*float64(cr.reads)/misses)
}

func TestTableGetCorrupt(t *testing.T) {
	entries := testEntries(500)
	file, _ := writeTable(t, entries, tableOptions{})
	bad := bytes.Clone(file)
	bad[0] ^= 0x01 // first data block
	tr := openTestTable(t, bad)
	key, _, _, _ := parseInternalKey(entries[0].key)
	if _, _, _, err := tr.get(key, maxSeq); err != errChecksum {
		t.Fatalf("get from corrupt block = %v, want errChecksum", err)
	}

	// An index whose last key lies beyond its block's real contents: the
	// seek runs off the block's end.
	var filter bloomBuilder
	filter.add([]byte("b"))
	var data, index blockBuilder
	data.add(makeInternalKey([]byte("a"), 1, kindPut), []byte("v"))
	index.add(makeInternalKey([]byte("c"), 1, kindPut),
		appendBlockHandle(nil, blockHandle{offset: 0, length: uint64(len(data.finish()))}))
	tr = openTestTable(t, craftTable(data.finish(), filter.finish(10), index.finish()))
	if _, _, _, err := tr.get([]byte("b"), maxSeq); err != errBadTable {
		t.Fatalf("get with mismatched index = %v, want errBadTable", err)
	}
}

func BenchmarkTableGet(b *testing.B) {
	const n = 64 << 10
	var buf bytes.Buffer
	w := newTableWriter(&buf, tableOptions{})
	value := bytes.Repeat([]byte{'v'}, 100)
	for i := range n {
		if err := w.Add(makeInternalKey(fmt.Appendf(nil, "key%08d", i), 1, kindPut), value); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := w.Finish(); err != nil {
		b.Fatal(err)
	}
	file := buf.Bytes()
	tr, err := openTable(bytes.NewReader(file), uint64(len(file)))
	if err != nil {
		b.Fatal(err)
	}

	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			if _, _, ok, _ := tr.get(fmt.Appendf(nil, "key%08d", i%n), maxSeq); !ok {
				b.Fatal("miss")
			}
		}
	})
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			tr.get(fmt.Appendf(nil, "key%08dx", i%n), maxSeq)
		}
	})
}

func TestTableWithoutFilter(t *testing.T) {
	var buf bytes.Buffer
	w := newTableWriter(&buf, tableOptions{bloomBitsPerKey: -1})
	for i := range 100 {
		if err := w.Add(makeInternalKey(fmt.Appendf(nil, "key%03d", i), 1, kindPut), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	tr := openTestTable(t, buf.Bytes())
	if len(tr.filter) != 0 {
		t.Fatalf("filter holds %d bytes, want none", len(tr.filter))
	}
	for i := range 100 {
		if _, _, ok, err := tr.get(fmt.Appendf(nil, "key%03d", i), maxSeq); !ok || err != nil {
			t.Fatalf("key%03d: ok %v, err %v", i, ok, err)
		}
	}
	if _, _, ok, err := tr.get([]byte("key050x"), maxSeq); ok || err != nil {
		t.Fatalf("absent key: ok %v, err %v", ok, err)
	}
}
