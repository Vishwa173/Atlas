package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
)

// scan returns every key and value an iterator over r yields, as "k=v".
func scan(t *testing.T, newIter func(Range) (*Iterator, error), r Range) []string {
	t.Helper()
	it, err := newIter(r)
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	var out []string
	for ok := it.First(); ok; ok = it.Next() {
		out = append(out, fmt.Sprintf("%s=%s", it.Key(), it.Value()))
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator: %v", err)
	}
	return out
}

func mustPut(t *testing.T, db *DB, kvs ...string) {
	t.Helper()
	for i := 0; i < len(kvs); i += 2 {
		if err := db.Put([]byte(kvs[i]), []byte(kvs[i+1])); err != nil {
			t.Fatal(err)
		}
	}
}

func mustDelete(t *testing.T, db *DB, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if err := db.Delete([]byte(k)); err != nil {
			t.Fatal(err)
		}
	}
}

func checkScan(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("scan = %q, want %q", got, want)
	}
}

func TestDBIterator(t *testing.T) {
	for _, flush := range []bool{false, true} {
		t.Run(fmt.Sprintf("flush=%v", flush), func(t *testing.T) {
			db := openDB(t, t.TempDir())
			defer db.Close()

			// Spread versions over tables and the memtable: the newest
			// version of each key must win, wherever it lives.
			mustPut(t, db, "a", "1", "b", "1", "c", "1", "d", "1")
			if flush {
				forceFlush(t, db)
			}
			mustPut(t, db, "b", "2", "e", "1")
			mustDelete(t, db, "c")
			if flush {
				forceFlush(t, db)
			}
			mustPut(t, db, "b", "3")
			mustDelete(t, db, "d", "zz")

			checkScan(t, scan(t, db.NewIterator, Range{}), "a=1", "b=3", "e=1")
			checkScan(t, scan(t, db.NewIterator, Range{Start: []byte("b")}), "b=3", "e=1")
			checkScan(t, scan(t, db.NewIterator, Range{Start: []byte("bb")}), "e=1")
			checkScan(t, scan(t, db.NewIterator, Range{End: []byte("b")}), "a=1")
			checkScan(t, scan(t, db.NewIterator, Range{Start: []byte("a"), End: []byte("e")}), "a=1", "b=3")
			checkScan(t, scan(t, db.NewIterator, Range{Start: []byte("c"), End: []byte("e")}))
			checkScan(t, scan(t, db.NewIterator, Range{Start: []byte("f")}))
		})
	}
}

func TestDBIteratorSeek(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "b", "1", "d", "1", "f", "1", "h", "1")
	mustDelete(t, db, "f")

	it, err := db.NewIterator(Range{Start: []byte("c"), End: []byte("h")})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	for _, tt := range []struct{ seek, want string }{
		{"a", "d"}, // clamped to the range's start
		{"d", "d"},
		{"e", ""}, // f is deleted, h is past the end
		{"c", "d"},
	} {
		ok := it.Seek([]byte(tt.seek))
		if got := string(it.Key()); ok != (tt.want != "") || ok && got != tt.want {
			t.Fatalf("Seek(%q) = %v at %q, want %q", tt.seek, ok, got, tt.want)
		}
	}
	if it.Next() {
		t.Fatal("Next after the end found a key")
	}
}

func TestDBIteratorIgnoresLaterWrites(t *testing.T) {
	db := openDBWith(t, t.TempDir(), Options{MemTableSize: 1})
	defer db.Close()
	mustPut(t, db, "a", "1", "c", "1")

	it, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	if !it.First() || string(it.Key()) != "a" {
		t.Fatalf("First at %q", it.Key())
	}
	// Writes after the iterator was created, including a flush of the
	// memtable it reads, change nothing it sees.
	mustPut(t, db, "b", "2", "c", "2")
	mustDelete(t, db, "a")
	forceFlush(t, db)
	var got []string
	for ok := true; ok; ok = it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", it.Key(), it.Value()))
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	checkScan(t, got, "a=1", "c=1")
}

func TestDBSnapshot(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "a", "1", "b", "1", "c", "1")
	mustDelete(t, db, "c")

	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "a", "2", "c", "2", "d", "2")
	mustDelete(t, db, "b")
	forceFlush(t, db)
	mustPut(t, db, "a", "3")

	checkScan(t, scan(t, snap.NewIterator, Range{}), "a=1", "b=1")
	checkScan(t, scan(t, db.NewIterator, Range{}), "a=3", "c=2", "d=2")
	for key, want := range map[string]string{"a": "1", "b": "1", "c": "", "d": ""} {
		got, err := snap.Get([]byte(key))
		if want == "" {
			if err != ErrNotFound {
				t.Fatalf("snap.Get(%q) = %q, %v; want ErrNotFound", key, got, err)
			}
		} else if err != nil || string(got) != want {
			t.Fatalf("snap.Get(%q) = %q, %v; want %q", key, got, err, want)
		}
	}

	it, err := snap.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	snap.Release()
	snap.Release()
	if _, err := snap.Get([]byte("a")); err != ErrSnapshotReleased {
		t.Fatalf("Get after Release: err = %v", err)
	}
	if _, err := snap.NewIterator(Range{}); err != ErrSnapshotReleased {
		t.Fatalf("NewIterator after Release: err = %v", err)
	}
	if !it.First() || string(it.Value()) != "1" {
		t.Fatal("iterator created before Release stopped working")
	}
	it.Close()
	if n := db.snapshots.Len(); n != 0 {
		t.Fatalf("%d snapshots still tracked after Release", n)
	}
}

func TestDBSnapshotsTrackedOldestFirst(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	var snaps []*Snapshot
	for i := range 3 {
		mustPut(t, db, "k", fmt.Sprint(i))
		s, err := db.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps = append(snaps, s)
	}
	snaps[1].Release()
	var seqs []uint64
	for e := db.snapshots.Front(); e != nil; e = e.Next() {
		seqs = append(seqs, e.Value.(*Snapshot).seq)
	}
	if !slices.Equal(seqs, []uint64{snaps[0].seq, snaps[2].seq}) || snaps[0].seq >= snaps[2].seq {
		t.Fatalf("tracked snapshot seqs = %v", seqs)
	}
}

func TestDBIteratorSkipsTablesOutsideRange(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	for _, k := range []string{"a", "m", "x"} {
		mustPut(t, db, k+"1", "v", k+"9", "v")
		forceFlush(t, db)
	}
	for _, tt := range []struct {
		r      Range
		tables int
	}{
		{Range{}, 3},
		{Range{Start: []byte("m")}, 2},
		{Range{Start: []byte("m5"), End: []byte("m6")}, 1},
		{Range{End: []byte("m1")}, 1}, // End is exclusive
		{Range{Start: []byte("b"), End: []byte("c")}, 0},
	} {
		it, err := db.NewIterator(tt.r)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(it.merge.h.iters) - 1; got != tt.tables {
			t.Errorf("range [%q, %q) reads %d tables, want %d", tt.r.Start, tt.r.End, got, tt.tables)
		}
		it.Close()
	}
}

func TestDBIteratorCopiesRange(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "a", "1", "b", "1")
	end := []byte("b")
	it, err := db.NewIterator(Range{End: end})
	if err != nil {
		t.Fatal(err)
	}
	end[0] = 'z'
	var n int
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	if n != 1 {
		t.Fatalf("scan saw %d keys after the caller changed its End slice, want 1", n)
	}
}

func TestDBIteratorCorruptTable(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	for i := range 2000 {
		mustPut(t, db, fmt.Sprintf("k%05d", i), "value")
	}
	forceFlush(t, db)
	num := level0(db)[0]
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Flip a byte in the middle of the table, inside some data block.
	path := tableFileName(dir, num)
	file, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	file[len(file)/3] ^= 0x01
	if err := os.WriteFile(path, file, 0o644); err != nil {
		t.Fatal(err)
	}

	db = openDB(t, dir)
	defer db.Close()
	it, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	if err := it.Err(); !errors.Is(err, errChecksum) || n >= 2000 {
		t.Fatalf("scan of a corrupt table read %d keys, err = %v; want errChecksum", n, err)
	}
	if it.First() || it.Seek([]byte("k")) || it.Next() {
		t.Fatal("iterator moved after an error")
	}
	if err := it.Close(); !errors.Is(err, errChecksum) {
		t.Fatalf("Close = %v, want errChecksum", err)
	}
}

func TestDBIteratorBadKind(t *testing.T) {
	var filter bloomBuilder
	var data, index blockBuilder
	bad := makeInternalKey([]byte("a"), 1, kindPut)
	bad[len(bad)-trailerSize] = 7 // no such kind
	data.add(bad, []byte("v"))
	good := makeInternalKey([]byte("a"), 1, kindPut)
	index.add(good, appendBlockHandle(nil, blockHandle{offset: 0, length: uint64(len(data.finish()))}))
	tr := openTestTable(t, craftTable(data.finish(), filter.finish(10), index.finish()))

	it := &Iterator{merge: newMergingIter(tr.newIter()), seq: maxSeq}
	if it.First() || it.Err() != errBadTable {
		t.Fatalf("First over an entry of unknown kind: err = %v, want errBadTable", it.Err())
	}
}

func TestDBIteratorClosed(t *testing.T) {
	db := openDB(t, t.TempDir())
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, err := db.NewIterator(Range{}); err != ErrClosed {
		t.Fatalf("NewIterator on closed DB: err = %v", err)
	}
	if _, err := db.NewSnapshot(); err != ErrClosed {
		t.Fatalf("NewSnapshot on closed DB: err = %v", err)
	}
	if _, err := snap.Get([]byte("a")); err != ErrClosed {
		t.Fatalf("snap.Get on closed DB: err = %v", err)
	}
	snap.Release()
}

// TestDBIteratorConcurrent scans while writers overwrite and delete keys and
// flushes run. Run with -race. Every scan must be in order and, since each
// writer writes its keys in one batch, see each writer's keys all at the
// same version.
func TestDBIteratorConcurrent(t *testing.T) {
	db := openDBWith(t, t.TempDir(), Options{MemTableSize: 4 << 10})
	defer db.Close()

	const writers, keys, rounds = 4, 20, 100
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for r := range rounds {
				var b Batch
				for k := range keys {
					key := fmt.Appendf(nil, "w%d-%02d", w, k)
					if r%10 == 9 {
						b.Delete(key)
					} else {
						b.Put(key, fmt.Appendf(nil, "%d", r))
					}
				}
				if err := db.Write(&b); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 50 {
		it, err := db.NewIterator(Range{})
		if err != nil {
			t.Fatal(err)
		}
		var prev []byte
		values := make(map[byte]string)
		counts := make(map[byte]int)
		for ok := it.First(); ok; ok = it.Next() {
			if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
				t.Fatalf("out of order: %q then %q", prev, it.Key())
			}
			prev = bytes.Clone(it.Key())
			w := it.Key()[1]
			if v, seen := values[w]; seen && v != string(it.Value()) {
				t.Fatalf("writer %c's keys seen at versions %s and %s in one scan", w, v, it.Value())
			}
			values[w] = string(it.Value())
			counts[w]++
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
		for w, n := range counts {
			if n != keys {
				t.Fatalf("writer %c: scan saw %d of its %d keys", w, n, keys)
			}
		}
	}
	wg.Wait()
}

func TestDBIteratorOutlivesClose(t *testing.T) {
	db := openDB(t, t.TempDir())
	mustPut(t, db, "a", "1", "b", "1")
	forceFlush(t, db)
	mustPut(t, db, "c", "1")

	it, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	tables := slices.Clone(it.tables)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	var got []string
	for ok := it.First(); ok; ok = it.Next() {
		got = append(got, string(it.Key()))
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator after DB.Close: %v", err)
	}
	checkScan(t, got, "a", "b", "c")
	for _, tf := range tables {
		if _, err := tf.f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("table %s still open after the last reference was dropped", tf.path)
		}
	}
	if err := it.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestDBObsoleteTableKeptForReaders replaces a table the way compaction
// does: its file must survive until the last iterator reading it is closed.
func TestDBObsoleteTableKeptForReaders(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "a", "1")
	forceFlush(t, db)
	num := level0(db)[0]

	it1, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	it2, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	tf := db.tables[num]
	if tf.refs != 3 {
		t.Fatalf("refs = %d with two iterators open, want 3", tf.refs)
	}

	db.mu.Lock()
	e := &versionEdit{}
	e.deleteFile(0, num)
	v, err := db.version.apply(e)
	if err != nil {
		t.Fatal(err)
	}
	db.version = v
	delete(db.tables, num)
	tf.obsolete = true
	if err := db.unrefTable(tf); err != nil {
		t.Fatal(err)
	}
	db.mu.Unlock()

	if !it1.First() || string(it1.Key()) != "a" {
		t.Fatalf("iterator over an obsolete table: First at %q, err %v", it1.Key(), it1.Err())
	}
	if err := it1.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tf.path); err != nil {
		t.Fatalf("obsolete table deleted while an iterator still reads it: %v", err)
	}
	if err := it2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tf.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("obsolete table still on disk after its last reader closed: %v", err)
	}
}
