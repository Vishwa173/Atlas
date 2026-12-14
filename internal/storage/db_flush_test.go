package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// forceFlush flushes the MemTable to a table and waits for the flush to be
// committed, whatever its size.
func forceFlush(t *testing.T, db *DB) {
	t.Helper()
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.imm != nil && db.bgErr == nil {
		db.cond.Wait()
	}
	if db.mem.Len() > 0 && db.bgErr == nil {
		if err := db.rotateMemTable(); err != nil {
			t.Fatalf("rotateMemTable: %v", err)
		}
	}
	for db.imm != nil && db.bgErr == nil {
		db.cond.Wait()
	}
	if db.bgErr != nil {
		t.Fatalf("flush: %v", db.bgErr)
	}
}

func flushCount(db *DB) int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.stats.flushes
}

func level0(db *DB) []uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return levelNums(db.version, 0)
}

func TestDBFlushAndReopen(t *testing.T) {
	for _, reopen := range []string{"close", "crash"} {
		t.Run(reopen, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{MemTableSize: 4 << 10}
			db := openDBWith(t, dir, opts)

			want := make(map[string]string)
			var gone []string
			for i := range 3000 {
				k, v := fmt.Sprintf("key%05d", i%1000), fmt.Sprintf("value%d-%d", i, i*i)
				if err := db.Put([]byte(k), []byte(v)); err != nil {
					t.Fatalf("Put: %v", err)
				}
				want[k] = v
			}
			for i := 0; i < 1000; i += 7 {
				k := fmt.Sprintf("key%05d", i)
				if err := db.Delete([]byte(k)); err != nil {
					t.Fatalf("Delete: %v", err)
				}
				delete(want, k)
				gone = append(gone, k)
			}
			if n := flushCount(db); n < 5 {
				t.Fatalf("%d flushes after writing ~150 KiB with a 4 KiB MemTable, want at least 5", n)
			}
			checkContents(t, db, want, gone...)

			if reopen == "close" {
				if err := db.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			} else {
				crash(t, db)
			}
			db = openDBWith(t, dir, opts)
			defer db.Close()
			checkContents(t, db, want, gone...)
		})
	}
}

func TestDBNewestTableWins(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()

	db.Put([]byte("k"), []byte("old"))
	db.Put([]byte("other"), []byte("1"))
	forceFlush(t, db)
	db.Put([]byte("k"), []byte("new"))
	forceFlush(t, db)
	checkContents(t, db, map[string]string{"k": "new", "other": "1"})

	db.Delete([]byte("k"))
	forceFlush(t, db)
	if got := len(level0(db)); got != 3 {
		t.Fatalf("L0 has %d tables, want 3", got)
	}
	checkContents(t, db, map[string]string{"other": "1"}, "k")

	// An entry in the MemTable shadows every table.
	db.Put([]byte("other"), []byte("2"))
	checkContents(t, db, map[string]string{"other": "2"}, "k")
}

func TestDBLocked(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	if _, err := Open(dir, Options{}); err != ErrLocked {
		t.Fatalf("second Open: err = %v, want ErrLocked", err)
	}
	db.Close()
	db = openDB(t, dir)
	db.Close()
}

// dirContents returns the names of the files in dir, sorted.
func dirContents(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestDBRemovesObsoleteFiles(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	// Two flushes plus the recovered log stay below l0CompactionTrigger, so
	// no background compaction adds tables while the directory is checked.
	for i := range l0CompactionTrigger - 2 {
		db.Put(fmt.Appendf(nil, "k%d", i), []byte("v"))
		forceFlush(t, db)
	}
	if got := filesOfType(t, dir, fileTypeLog); len(got) != 1 {
		t.Fatalf("logs after flushes = %v, want only the live one", got)
	}
	db.Put([]byte("unflushed"), []byte("v"))
	db.Close()

	db = openDB(t, dir)
	defer db.Close()
	tables := slices.Clone(level0(db))
	slices.Sort(tables)
	if got := filesOfType(t, dir, fileTypeTable); !slices.Equal(got, tables) {
		t.Fatalf("tables on disk = %v, live = %v", got, tables)
	}
	if len(tables) != l0CompactionTrigger-1 {
		t.Fatalf("%d live tables, want %d: one per flush and the recovered log",
			len(tables), l0CompactionTrigger-1)
	}
	want := []string{
		"CURRENT", "LOCK",
		fmt.Sprintf("%06d.log", db.logNum),
		fmt.Sprintf("MANIFEST-%06d", db.logNum-1),
	}
	for _, num := range tables {
		want = append(want, fmt.Sprintf("%06d.sst", num))
	}
	slices.Sort(want)
	if got := dirContents(t, dir); !slices.Equal(got, want) {
		t.Fatalf("directory holds %v, want %v", got, want)
	}
}

// TestDBIgnoresOrphanTable simulates a crash after a flush wrote its table
// but before the MANIFEST recorded it.
func TestDBIgnoresOrphanTable(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Close()

	orphan := tableFileName(dir, 999)
	if err := os.WriteFile(orphan, []byte("partial table"), 0o644); err != nil {
		t.Fatal(err)
	}
	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"a": "1"})
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan table not removed: %v", err)
	}
	if db.nextFileNum <= 999 {
		t.Fatalf("nextFileNum = %d, want past the orphan's number 999", db.nextFileNum)
	}
}

// TestDBIgnoresFlushedLog simulates a crash after a flush was recorded but
// before its log was deleted. Replaying that log would apply its entries a
// second time, so it must be skipped.
func TestDBIgnoresFlushedLog(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Close()

	db = openDB(t, dir) // flushes the log holding a=1
	db.Put([]byte("b"), []byte("2"))
	logNum := db.logNum
	db.Close()

	// A stale log numbered below the live one, holding an older write.
	stale := logFileName(dir, logNum-1)
	var b Batch
	b.Put([]byte("a"), []byte("stale"))
	b.setSeq(1)
	writeRecords(t, stale, string(b.encoded()))

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"a": "1", "b": "2"})
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("flushed log not removed: %v", err)
	}
}

// TestDBReplaysUnrecordedLogs simulates a crash after the MemTable was
// switched to a new log but before the flush of the old one was recorded:
// both logs must be replayed, in order.
func TestDBReplaysUnrecordedLogs(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("1"))
	logNum := db.logNum
	db.Close()

	// The next log, as rotateMemTable would create it, overriding a.
	var b Batch
	b.Put([]byte("a"), []byte("2"))
	b.setSeq(3)
	writeRecords(t, logFileName(dir, logNum+10), string(b.encoded()))

	db = openDB(t, dir)
	defer db.Close()
	checkContents(t, db, map[string]string{"a": "2", "b": "1"})
	if db.seq != 3 {
		t.Fatalf("seq = %d, want 3", db.seq)
	}
	if db.logNum <= logNum+10 {
		t.Fatalf("new log %d reuses a number at or below the replayed log %d", db.logNum, logNum+10)
	}
}

func TestDBBadCurrent(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	db.Close()

	if err := setCurrent(dir, 12345); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !os.IsNotExist(err) {
		t.Fatalf("Open with CURRENT naming a missing MANIFEST: err = %v, want not exist", err)
	}
	// A failed Open releases the lock.
	f, err := lockDir(dir)
	if err != nil {
		t.Fatalf("lockDir after failed Open: %v", err)
	}
	f.Close()
}

func TestDBMissingCurrent(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	if err := db.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	forceFlush(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(dir, currentFileName)); err != nil {
		t.Fatal(err)
	}
	before := dirContents(t, dir)
	if _, err := Open(dir, Options{}); !errors.Is(err, errBadManifest) {
		t.Fatalf("Open without CURRENT: err = %v, want errBadManifest", err)
	}
	if after := dirContents(t, dir); !slices.Equal(after, before) {
		t.Fatalf("failed Open changed files: before %v, after %v", before, after)
	}
}

func TestDBConcurrentWithFlushes(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemTableSize: 2 << 10}
	db := openDBWith(t, dir, opts)

	const writers, perWriter = 8, 300
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				k := fmt.Appendf(nil, "w%d-%04d", w, i)
				if err := db.Put(k, k); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				got, err := db.Get(k)
				if err != nil || string(got) != string(k) {
					t.Errorf("Get(%s) = %q, %v", k, got, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if n := flushCount(db); n < 10 {
		t.Fatalf("%d flushes, want at least 10", n)
	}
	db.Close()

	db = openDBWith(t, dir, opts)
	defer db.Close()
	want := make(map[string]string)
	for w := range writers {
		for i := range perWriter {
			k := fmt.Sprintf("w%d-%04d", w, i)
			want[k] = k
		}
	}
	checkContents(t, db, want)
}

// TestDBFlushFailure makes a background flush fail by occupying the name of
// the table it will create. Writes must then fail with the flush error, and
// every acknowledged write must survive in the logs, which a failed flush
// does not delete.
func TestDBFlushFailure(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemTableSize: 1 << 10}
	db := openDBWith(t, dir, opts)

	// rotateMemTable takes the next file number for the log, and the flush
	// the one after it for the table.
	db.mu.Lock()
	tableNum := db.nextFileNum + 1
	db.mu.Unlock()
	if err := os.Mkdir(tableFileName(dir, tableNum), 0o755); err != nil {
		t.Fatal(err)
	}

	want := make(map[string]string)
	var writeErr error
	for i := 0; i < 10000 && writeErr == nil; i++ {
		k := fmt.Sprintf("key%05d", i)
		if writeErr = db.Put([]byte(k), []byte(k)); writeErr == nil {
			want[k] = k
		}
	}
	if writeErr == nil || !os.IsExist(writeErr) {
		t.Fatalf("Put after failed flush: err = %v, want the flush's file-exists error", writeErr)
	}
	if err := db.Put([]byte("again"), []byte("x")); err != writeErr {
		t.Fatalf("second Put: err = %v, want the same error %v", err, writeErr)
	}
	checkContents(t, db, want)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = openDBWith(t, dir, opts)
	defer db.Close()
	checkContents(t, db, want, "again")
}
