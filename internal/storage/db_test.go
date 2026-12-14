package storage

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Vishwa173/Atlas/internal/wal"
)

func openDB(t *testing.T, dir string) *DB {
	t.Helper()
	return openDBWith(t, dir, Options{})
}

func openDBWith(t *testing.T, dir string, opts Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

// checkContents verifies that db holds every pair in want, and that
// each key in gone is absent.
func checkContents(t *testing.T, db *DB, want map[string]string, gone ...string) {
	t.Helper()
	for k, v := range want {
		got, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if string(got) != v {
			t.Fatalf("Get(%q) = %q, want %q", k, got, v)
		}
	}
	for _, k := range gone {
		if _, err := db.Get([]byte(k)); err != ErrNotFound {
			t.Fatalf("Get(%q): err = %v, want ErrNotFound", k, err)
		}
	}
}

// crash abandons db without closing it, as a process crash would: nothing
// more is flushed or synced. It first waits for a running flush and
// compaction, so that the abandoned DB no longer touches the directory, then
// releases the directory lock as the operating system does when a process
// dies. The remaining file descriptors are released at the end of the test.
func crash(t *testing.T, db *DB) {
	t.Helper()
	db.mu.Lock()
	db.closed = true
	for db.imm != nil && db.bgErr == nil || db.compacting {
		db.cond.Wait()
	}
	db.mu.Unlock()
	if err := db.lock.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.wal.Close()
		db.manifest.Close()
		for _, tf := range db.tables {
			tf.f.Close()
		}
	})
}

// liveLog returns the path of the newest log in dir, which is the one an
// open or closed DB writes to.
func liveLog(t *testing.T, dir string) string {
	t.Helper()
	nums := filesOfType(t, dir, fileTypeLog)
	if len(nums) == 0 {
		t.Fatalf("no log in %s", dir)
	}
	return logFileName(dir, nums[len(nums)-1])
}

// filesOfType returns the numbers of the files of type typ in dir, in
// increasing order.
func filesOfType(t *testing.T, dir string, typ fileType) []uint64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var nums []uint64
	for _, entry := range entries {
		if ft, num, ok := parseFileName(entry.Name()); ok && ft == typ {
			nums = append(nums, num)
		}
	}
	slices.Sort(nums)
	return nums
}

func TestDBPutGetDelete(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.Get([]byte("a")); err != ErrNotFound {
		t.Fatalf("Get on empty db: err = %v, want ErrNotFound", err)
	}
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Put([]byte("a"), []byte("3"))
	db.Put([]byte("empty"), nil)
	db.Delete([]byte("b"))
	if err := db.Delete([]byte("missing")); err != nil {
		t.Fatalf("Delete of missing key: %v", err)
	}
	checkContents(t, db, map[string]string{"a": "3", "empty": ""}, "b", "missing")
}

func TestDBCopiesValues(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()

	buf := []byte("original")
	db.Put([]byte("k"), buf)
	copy(buf, "MODIFIED")

	got, _ := db.Get([]byte("k"))
	copy(got, "CHANGED!")

	checkContents(t, db, map[string]string{"k": "original"})
}

func TestDBReopenAfterClose(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Delete([]byte("a"))
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"b": "2"}, "a")
}

func TestDBReopenAfterCrash(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	want := make(map[string]string)
	for i := range 1000 {
		k, v := fmt.Sprintf("key%04d", i), fmt.Sprintf("value%d", i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		want[k] = v
	}
	var gone []string
	for i := 0; i < 1000; i += 3 {
		k := fmt.Sprintf("key%04d", i)
		db.Delete([]byte(k))
		delete(want, k)
		gone = append(gone, k)
	}
	crash(t, db)

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, want, gone...)
}

func TestDBReopenWithTornTail(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Close()

	// Simulate a crash partway through writing a third record.
	var b Batch
	b.Put([]byte("c"), []byte("3"))
	b.setSeq(3)
	rec := wal.Encode(b.encoded())
	f, err := os.OpenFile(liveLog(t, dir), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(rec[:len(rec)/2])
	f.Close()

	db = openDB(t, dir)
	checkContents(t, db, map[string]string{"a": "1", "b": "2"}, "c")

	// A write after recovery must follow the last valid record, not the
	// discarded fragment, or the next replay would stop before it.
	db.Put([]byte("d"), []byte("4"))
	db.Close()

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"a": "1", "b": "2", "d": "4"}, "c")
}

func TestDBSyncWrites(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	crash(t, db)

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"k": "v"})
}

func TestDBClosed(t *testing.T) {
	db := openDB(t, t.TempDir())
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := db.Get([]byte("k")); err != ErrClosed {
		t.Errorf("Get: err = %v, want ErrClosed", err)
	}
	if err := db.Put([]byte("k"), []byte("v")); err != ErrClosed {
		t.Errorf("Put: err = %v, want ErrClosed", err)
	}
	if err := db.Delete([]byte("k")); err != ErrClosed {
		t.Errorf("Delete: err = %v, want ErrClosed", err)
	}
	if err := db.Sync(); err != ErrClosed {
		t.Errorf("Sync: err = %v, want ErrClosed", err)
	}
	if err := db.Close(); err != ErrClosed {
		t.Errorf("second Close: err = %v, want ErrClosed", err)
	}
}

// TestDBSync syncs across MemTable switches, which replace the log Sync
// must reach. Durability itself needs a power cut to observe; this checks
// that Sync reaches the current log and that the writes are all recovered.
func TestDBSync(t *testing.T) {
	dir := t.TempDir()
	db := openDBWith(t, dir, Options{MemTableSize: 256})
	want := map[string]string{}
	for i := range 50 {
		k, v := fmt.Sprintf("k%02d", i), strings.Repeat("v", 20)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
		if i%10 == 9 {
			if err := db.Sync(); err != nil {
				t.Fatalf("Sync after %d writes: %v", i+1, err)
			}
		}
	}
	db.mu.RLock()
	flushes := db.stats.flushes
	db.mu.RUnlock()
	if flushes == 0 {
		t.Fatal("no MemTable switch happened")
	}
	crash(t, db)
	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, want)
}

func TestDBConcurrent(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)

	const writers, perWriter = 8, 200
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				k := fmt.Appendf(nil, "w%d-%d", w, i)
				if err := db.Put(k, k); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if _, err := db.Get(k); err != nil {
					t.Errorf("Get: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	db.Close()

	db = openDB(t, dir)
	defer db.Close()
	want := make(map[string]string)
	for w := range writers {
		for i := range perWriter {
			k := fmt.Sprintf("w%d-%d", w, i)
			want[k] = k
		}
	}
	checkContents(t, db, want)
}

func TestDBWriteBatch(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	db.Put([]byte("old"), []byte("x"))

	b := NewBatch()
	b.Put([]byte("a"), []byte("1"))
	b.Put([]byte("a"), []byte("2"))
	b.Put([]byte("tmp"), []byte("t"))
	b.Delete([]byte("tmp"))
	b.Delete([]byte("old"))
	b.Put([]byte("b"), nil)
	if err := db.Write(b); err != nil {
		t.Fatalf("Write: %v", err)
	}
	checkContents(t, db, map[string]string{"a": "2", "b": ""}, "tmp", "old")
	if db.seq != 7 {
		t.Fatalf("seq = %d, want 7", db.seq)
	}

	b.Reset()
	b.Put([]byte("c"), []byte("3"))
	if err := db.Write(b); err != nil {
		t.Fatalf("Write after Reset: %v", err)
	}
	checkContents(t, db, map[string]string{"a": "2", "c": "3"})
}

func TestDBWriteEmptyBatch(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	if err := db.Write(NewBatch()); err != nil {
		t.Fatalf("Write(empty): %v", err)
	}
	if db.seq != 0 {
		t.Fatalf("seq = %d after empty batch, want 0", db.seq)
	}
	db.Close()
	if size := fileSize(t, liveLog(t, dir)); size != 0 {
		t.Fatalf("log size = %d after empty batch, want 0", size)
	}
}

func TestDBSeqSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	b := NewBatch()
	b.Put([]byte("b"), []byte("2"))
	b.Delete([]byte("a"))
	db.Write(b)
	db.Close()

	db = openDB(t, dir)
	if db.seq != 3 {
		t.Fatalf("seq after reopen = %d, want 3", db.seq)
	}
	db.Put([]byte("a"), []byte("again"))
	if db.seq != 4 {
		t.Fatalf("seq after next write = %d, want 4", db.seq)
	}
	crash(t, db)

	db = openDB(t, dir)
	defer db.Close()
	if db.seq != 4 {
		t.Fatalf("seq after crash = %d, want 4", db.seq)
	}
	checkContents(t, db, map[string]string{"a": "again", "b": "2"})
}

func TestDBTornBatchIsAtomic(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("keep"), []byte("1"))
	db.Close()

	var b Batch
	b.Put([]byte("x"), []byte("1"))
	b.Put([]byte("y"), []byte("2"))
	b.Delete([]byte("keep"))
	b.setSeq(2)
	rec := wal.Encode(b.encoded())
	f, err := os.OpenFile(liveLog(t, dir), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(rec[:len(rec)-1])
	f.Close()

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"keep": "1"}, "x", "y")
	if db.seq != 1 {
		t.Fatalf("seq = %d, want 1", db.seq)
	}
}

func TestDBRejectsOversizedBatch(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("before"), []byte("1"))

	var b Batch
	b.Put([]byte("huge"), make([]byte, wal.MaxRecordSize))
	if err := db.Write(&b); err != ErrRecordTooLarge {
		t.Fatalf("Write(oversized): err = %v, want ErrRecordTooLarge", err)
	}
	if err := db.Put([]byte("after"), []byte("2")); err != nil {
		t.Fatalf("Put after rejected batch: %v", err)
	}
	if db.seq != 2 {
		t.Fatalf("seq = %d, want 2", db.seq)
	}
	db.Close()

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"before": "1", "after": "2"}, "huge")
}

func TestDBRejectsSeqGap(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	l, err := wal.Open(logFileName(dir, db.nextFileNum))
	if err != nil {
		t.Fatal(err)
	}
	for _, seq := range []uint64{1, 5} {
		var b Batch
		b.Put([]byte("k"), []byte("v"))
		b.setSeq(seq)
		if err := l.Append(b.encoded(), false); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()

	if _, err := Open(dir, Options{}); err != errSeqGap {
		t.Fatalf("Open: err = %v, want errSeqGap", err)
	}
}

func TestDBSeqExhausted(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	db.seq = maxSeq - 1

	b := NewBatch()
	b.Put([]byte("a"), nil)
	b.Put([]byte("b"), nil)
	if err := db.Write(b); err != ErrSeqExhausted {
		t.Fatalf("Write: err = %v, want ErrSeqExhausted", err)
	}
	if err := db.Put([]byte("last"), []byte("v")); err != nil {
		t.Fatalf("Put of the final sequence number: %v", err)
	}
	checkContents(t, db, map[string]string{"last": "v"}, "a", "b")
}

// TestDBModel applies random puts, deletes and multi-entry batches over a
// small key space and compares the DB against a map after every phase:
// while running, after a crash, and after more writes on the recovered DB.
// It runs once with every entry in the MemTable and once with a MemTable
// small enough to flush many tables.
func TestDBModel(t *testing.T) {
	for _, size := range []int{0, 512} {
		t.Run(fmt.Sprintf("memtable=%d", size), func(t *testing.T) {
			testDBModel(t, Options{MemTableSize: size})
		})
	}
	// Tiny tables and levels push data through every level.
	t.Run("multilevel", func(t *testing.T) {
		testDBModel(t, Options{MemTableSize: 256, TargetFileSize: 256, BaseLevelSize: 512})
	})
}

func testDBModel(t *testing.T, opts Options) {
	const keys = 40
	r := rand.New(rand.NewPCG(3, 4))
	dir := t.TempDir()
	ref := make(map[string]string)

	// Snapshots are taken every so often during writes, each with a copy of
	// the model as it was at that moment.
	type snapshot struct {
		snap *Snapshot
		ref  map[string]string
	}
	var snaps []snapshot

	randomWrites := func(db *DB, n int) {
		for i := range n {
			b := NewBatch()
			pending := make(map[string]*string)
			for range 1 + r.IntN(4) {
				key := fmt.Sprintf("k%02d", r.IntN(keys))
				if r.IntN(3) == 0 {
					b.Delete([]byte(key))
					pending[key] = nil
				} else {
					v := fmt.Sprintf("v%d", r.Uint32())
					b.Put([]byte(key), []byte(v))
					pending[key] = &v
				}
			}
			if err := db.Write(b); err != nil {
				t.Fatalf("Write: %v", err)
			}
			for k, v := range pending {
				if v == nil {
					delete(ref, k)
				} else {
					ref[k] = *v
				}
			}
			if i%250 == 0 {
				snap, err := db.NewSnapshot()
				if err != nil {
					t.Fatalf("NewSnapshot: %v", err)
				}
				snaps = append(snaps, snapshot{snap, maps.Clone(ref)})
			}
		}
	}
	check := func(db *DB, phase string) {
		t.Helper()
		checkView(t, r, phase, keys, db.Get, db.NewIterator, ref)
		for i, s := range snaps {
			checkView(t, r, fmt.Sprintf("%s, snapshot %d", phase, i), keys, s.snap.Get, s.snap.NewIterator, s.ref)
		}
	}
	releaseSnapshots := func() {
		for _, s := range snaps {
			s.snap.Release()
		}
		snaps = nil
	}

	db := openDBWith(t, dir, opts)
	randomWrites(db, 2000)
	check(db, "live")
	releaseSnapshots()
	crash(t, db)

	db = openDBWith(t, dir, opts)
	check(db, "after crash")
	randomWrites(db, 2000)
	check(db, "after more writes")
	releaseSnapshots()
	db.Close()

	db = openDBWith(t, dir, opts)
	defer db.Close()
	check(db, "after reopen")
}

// checkView checks a view of the DB, either the live DB or a snapshot,
// against ref: Get on every key, a full scan, scans over random ranges and
// random seeks.
func checkView(t *testing.T, r *rand.Rand, phase string, keys int,
	get func([]byte) ([]byte, error), newIter func(Range) (*Iterator, error), ref map[string]string) {
	t.Helper()
	for i := range keys {
		key := fmt.Sprintf("k%02d", i)
		got, err := get([]byte(key))
		want, ok := ref[key]
		switch {
		case ok && (err != nil || string(got) != want):
			t.Fatalf("%s: Get(%q) = (%q, %v), want %q", phase, key, got, err, want)
		case !ok && err != ErrNotFound:
			t.Fatalf("%s: Get(%q) = (%q, %v), want ErrNotFound", phase, key, got, err)
		}
	}

	// A bound is nil or a key that may or may not exist, sometimes falling
	// between two keys.
	bound := func() []byte {
		switch r.IntN(4) {
		case 0:
			return nil
		case 1:
			return fmt.Appendf(nil, "k%02d~", r.IntN(keys))
		}
		return fmt.Appendf(nil, "k%02d", r.IntN(keys+1))
	}
	ranges := []Range{{}}
	for range 10 {
		ranges = append(ranges, Range{Start: bound(), End: bound()})
	}
	for _, rg := range ranges {
		var want []string
		for _, k := range slices.Sorted(maps.Keys(ref)) {
			if (rg.Start == nil || k >= string(rg.Start)) && (rg.End == nil || k < string(rg.End)) {
				want = append(want, k+"="+ref[k])
			}
		}
		got := scan(t, newIter, rg)
		if !slices.Equal(got, want) {
			t.Fatalf("%s: scan [%q, %q) = %q, want %q", phase, rg.Start, rg.End, got, want)
		}

		// Seek lands on the first key in the range at or after the target.
		it, err := newIter(rg)
		if err != nil {
			t.Fatalf("%s: NewIterator: %v", phase, err)
		}
		for range 5 {
			target := bound()
			if target == nil {
				target = []byte{}
			}
			var wantKey string
			for _, e := range want {
				if k, _, _ := strings.Cut(e, "="); k >= string(target) {
					wantKey = k
					break
				}
			}
			ok := it.Seek(target)
			if got := string(it.Key()); ok != (wantKey != "") || ok && got != wantKey {
				t.Fatalf("%s: range [%q, %q): Seek(%q) = %v at %q, want %q", phase, rg.Start, rg.End, target, ok, got, wantKey)
			}
		}
		if err := it.Close(); err != nil {
			t.Fatalf("%s: iterator: %v", phase, err)
		}
	}
}

// BenchmarkDBGetAbsent looks up keys that fall inside every table's key
// range but are in none of them, so each lookup consults every overlapping
// table: the case Bloom filters exist for. Tables are in level 0 and
// deeper levels, as a store that has been written for a while would be.
func BenchmarkDBGetAbsent(b *testing.B) {
	for _, bloom := range []struct {
		name string
		bits int
	}{{"bloom=on", 0}, {"bloom=off", -1}} {
		b.Run(bloom.name, func(b *testing.B) {
			db, err := Open(b.TempDir(), Options{
				MemTableSize:    256 << 10,
				TargetFileSize:  256 << 10,
				BaseLevelSize:   1 << 20,
				BloomBitsPerKey: bloom.bits,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			const n = 100_000
			value := bytes.Repeat([]byte{'v'}, 100)
			for _, i := range rand.Perm(n) {
				if err := db.Put(fmt.Appendf(nil, "key%08d", i*2), value); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				if _, err := db.Get(fmt.Appendf(nil, "key%08d", (i%n)*2+1)); err != ErrNotFound {
					b.Fatal(err)
				}
			}
		})
	}
}
