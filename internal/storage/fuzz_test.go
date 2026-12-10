package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

// FuzzDecodeBatch checks that decodeBatch never panics on arbitrary input and
// that any batch it accepts holds exactly the entries its header declares and
// survives a re-encode unchanged.
func FuzzDecodeBatch(f *testing.F) {
	seeds := []func(b *Batch){
		func(b *Batch) {},
		func(b *Batch) { b.Put([]byte("k"), []byte("v")) },
		func(b *Batch) { b.Delete([]byte("k")) },
		func(b *Batch) { b.Put(nil, nil) },
		func(b *Batch) {
			b.Put([]byte("a"), []byte("1"))
			b.Delete([]byte("b"))
			b.Put([]byte("c"), bytes.Repeat([]byte("x"), 300))
		},
	}
	for i, build := range seeds {
		b := NewBatch()
		build(b)
		b.setSeq(uint64(i) * 1000)
		f.Add(b.encoded())
	}
	f.Add([]byte{})
	f.Add([]byte("short"))

	f.Fuzz(func(t *testing.T, data []byte) {
		b, err := decodeBatch(data)
		if err != nil {
			return
		}

		entries := collect(t, b)
		if len(entries) != b.Count() {
			t.Fatalf("decoded %d entries, header says %d", len(entries), b.Count())
		}

		re := NewBatch()
		for _, e := range entries {
			switch e.kind {
			case kindPut:
				re.Put([]byte(e.key), []byte(e.value))
			case kindDelete:
				re.Delete([]byte(e.key))
			default:
				t.Fatalf("decoded unknown kind %d", e.kind)
			}
		}
		re.setSeq(b.seq())

		again, err := decodeBatch(re.encoded())
		if err != nil {
			t.Fatalf("re-encoded batch rejected: %v", err)
		}
		if got := collect(t, again); !slices.Equal(got, entries) {
			t.Fatalf("re-encode changed entries:\n got %+v\nwant %+v", got, entries)
		}
	})
}

// FuzzReplayWAL checks that ReplayWAL never panics on an arbitrary log file,
// delivers exactly the leading run of intact records, truncates the file to
// end after them, and leaves a log that replays identically.
func FuzzReplayWAL(f *testing.F) {
	var log []byte
	for _, p := range []string{"", "a", "hello", string(bytes.Repeat([]byte("x"), 300))} {
		log = append(log, encodeRecord(recFull, []byte(p))...)
		f.Add(bytes.Clone(log))
	}
	f.Add(append(bytes.Clone(log), encodeRecord(2, []byte("bad type"))...))
	f.Add(log[:len(log)-1])
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "000001.log")
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		replayAll := func() [][]byte {
			var payloads [][]byte
			err := ReplayWAL(path, func(p []byte) error {
				payloads = append(payloads, bytes.Clone(p))
				return nil
			})
			if err != nil {
				t.Fatalf("ReplayWAL: %v", err)
			}
			return payloads
		}

		payloads := replayAll()
		var valid []byte
		for _, p := range payloads {
			valid = append(valid, encodeRecord(recFull, p)...)
		}
		if !bytes.HasPrefix(data, valid) {
			t.Fatalf("delivered records are not a prefix of the file")
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, valid) {
			t.Fatalf("file is %d bytes after replay, want %d", len(got), len(valid))
		}
		if again := replayAll(); !reflect.DeepEqual(again, payloads) {
			t.Fatalf("second replay delivered %d records, first %d", len(again), len(payloads))
		}
	})
}

// FuzzDecodeVersionEdit checks that decodeVersionEdit never panics, that an
// edit it accepts re-encodes to an equal edit, and that applying it to an
// empty version fails cleanly or succeeds.
func FuzzDecodeVersionEdit(f *testing.F) {
	f.Add(fullEdit().encode())
	f.Add((&versionEdit{}).encode())
	e := &versionEdit{}
	e.setNextFileNum(10)
	e.addFile(0, testFile(3, "a", "m"))
	e.addFile(1, testFile(4, "n", "z"))
	f.Add(e.encode())
	e = &versionEdit{}
	e.deleteFile(numLevels-1, 1<<40)
	f.Add(e.encode())

	f.Fuzz(func(t *testing.T, data []byte) {
		e, err := decodeVersionEdit(data)
		if err != nil {
			if !errors.Is(err, errBadEdit) {
				t.Fatalf("unexpected error type: %v", err)
			}
			return
		}
		again, err := decodeVersionEdit(e.encode())
		if err != nil {
			t.Fatalf("re-encoded edit rejected: %v", err)
		}
		if !reflect.DeepEqual(again, e) {
			t.Fatalf("re-encode changed edit:\n got %+v\nwant %+v", again, e)
		}
		_, _ = (&Version{}).apply(e)
	})
}

// isTableError reports whether err is one a table reader may return for a
// malformed file.
func isTableError(err error) bool {
	return errors.Is(err, errBadTable) || errors.Is(err, errChecksum) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

// exerciseTable opens file as a table, scans it, and looks up and seeks to
// the keys found, failing on any error a malformed table should not produce.
func exerciseTable(t *testing.T, file []byte) {
	tr, err := openTable(bytes.NewReader(file), uint64(len(file)))
	if err != nil {
		if !isTableError(err) {
			t.Fatalf("openTable: unexpected error %v", err)
		}
		return
	}

	var keys [][]byte
	it := tr.newIter()
	for ok := it.first(); ok && len(keys) < 64; ok = it.next() {
		keys = append(keys, bytes.Clone(it.key()))
	}
	if err := it.err(); err != nil && !isTableError(err) {
		t.Fatalf("scan: unexpected error %v", err)
	}

	for _, k := range keys {
		userKey, seq, _, err := parseInternalKey(k)
		if err != nil {
			t.Fatalf("scan returned malformed key %q", k)
		}
		if _, _, _, err := tr.get(userKey, seq); err != nil && !isTableError(err) {
			t.Fatalf("get: unexpected error %v", err)
		}
		it := tr.newIter()
		it.seek(k)
		if err := it.err(); err != nil && !isTableError(err) {
			t.Fatalf("seek: unexpected error %v", err)
		}
	}
	_, _, _, _ = tr.get([]byte("missing"), maxSeq)
}

// FuzzOpenTable feeds arbitrary bytes to the table reader as a whole file.
// Mutations mostly break block checksums, so this exercises the footer,
// block handles and bounds checks.
func FuzzOpenTable(f *testing.F) {
	for _, n := range []int{0, 1, 10, 200} {
		var buf bytes.Buffer
		w := newTableWriter(&buf, tableOptions{blockSize: 256, bloomBitsPerKey: 10})
		for _, e := range testEntries(n) {
			if err := w.Add(e.key, e.value); err != nil {
				f.Fatal(err)
			}
		}
		if _, err := w.Finish(); err != nil {
			f.Fatal(err)
		}
		f.Add(buf.Bytes())
	}
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, file []byte) {
		exerciseTable(t, file)
	})
}

// FuzzTableBlocks builds a table from fuzzed data, filter and index block
// contents with valid checksums, so that mutations reach the block, index
// and filter parsers instead of stopping at a checksum mismatch.
func FuzzTableBlocks(f *testing.F) {
	entries := testEntries(20)
	var data, index blockBuilder
	var userKeys [][]byte
	for _, e := range entries {
		data.add(e.key, e.value)
		userKeys = append(userKeys, e.key[:len(e.key)-trailerSize])
	}
	h := blockHandle{offset: 0, length: uint64(data.size())}
	index.add(entries[len(entries)-1].key, appendBlockHandle(nil, h))
	filter := buildFilter(userKeys, 10)
	f.Add(data.finish(), filter, index.finish())
	f.Add([]byte{}, []byte{}, []byte{})

	f.Fuzz(func(t *testing.T, data, filter, index []byte) {
		exerciseTable(t, craftTable(data, filter, index))
	})
}
