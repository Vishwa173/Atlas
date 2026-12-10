package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"
)

// compactNow compacts level 0 into level 1, if level 0 holds any table. It
// first waits for a background compaction, and holds off others meanwhile.
func compactNow(t *testing.T, db *DB) {
	t.Helper()
	c := claimCompaction(db)
	err := db.compact(c)
	releaseCompaction(db)
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
}

// claimCompaction waits for any running compaction, marks one as running so
// that no background compaction starts, and picks it. It returns nil if
// level 0 is empty.
func claimCompaction(db *DB) *compaction {
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.compacting {
		db.cond.Wait()
	}
	db.compacting = true
	return db.compactionForLevel(0)
}

func releaseCompaction(db *DB) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.compacting = false
	db.cond.Broadcast()
}

// checkLevels checks that every level below 0 is sorted, that no two of its
// tables share a user key, and that every table in the version is open.
func checkLevels(t *testing.T, db *DB) {
	t.Helper()
	db.mu.RLock()
	defer db.mu.RUnlock()
	for level, files := range db.version.levels {
		for i, f := range files {
			if db.tables[f.num] == nil {
				t.Fatalf("level %d table %d is not open", level, f.num)
			}
			if level > 0 && i > 0 && bytes.Compare(files[i-1].largestUserKey(), f.smallestUserKey()) >= 0 {
				t.Fatalf("level %d: table %d [%q, %q] overlaps table %d [%q, %q]", level,
					files[i-1].num, files[i-1].smallestUserKey(), files[i-1].largestUserKey(),
					f.num, f.smallestUserKey(), f.largestUserKey())
			}
		}
	}
}

// levelEntries returns every entry stored in the given level's tables, in
// order, as "key@seq=value", with "DEL" for a tombstone.
func levelEntries(t *testing.T, db *DB, level int) []string {
	t.Helper()
	db.mu.RLock()
	defer db.mu.RUnlock()
	var out []string
	for _, f := range db.version.levels[level] {
		it := db.tables[f.num].r.newIter()
		for ok := it.first(); ok; ok = it.next() {
			key, seq, kind, _ := parseInternalKey(it.key())
			v := string(it.value())
			if kind == kindDelete {
				v = "DEL"
			}
			out = append(out, fmt.Sprintf("%s@%d=%s", key, seq, v))
		}
		if err := it.err(); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func TestCompactionMergesLevel0(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	mustPut(t, db, "a", "1", "b", "1", "c", "1")
	forceFlush(t, db)
	mustPut(t, db, "b", "2", "d", "2")
	mustDelete(t, db, "c")
	forceFlush(t, db)
	mustPut(t, db, "a", "3")
	forceFlush(t, db)
	inputs := level0(db)

	compactNow(t, db)
	checkLevels(t, db)
	if n := len(level0(db)); n != 0 {
		t.Fatalf("%d tables left in level 0", n)
	}
	// Only the newest version of each key survives, and the tombstone is
	// dropped: no deeper level holds an older c it must hide.
	checkScan(t, levelEntries(t, db, 1), "a@7=3", "b@4=2", "d@5=2")
	for _, num := range inputs {
		if _, err := os.Stat(tableFileName(dir, num)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("input table %d still on disk: %v", num, err)
		}
	}
	want := map[string]string{"a": "3", "b": "2", "d": "2"}
	checkContents(t, db, want, "c")
	checkScan(t, scan(t, db.NewIterator, Range{}), "a=3", "b=2", "d=2")

	db.Close()
	db = openDB(t, dir)
	defer db.Close()
	checkLevels(t, db)
	checkContents(t, db, want, "c")
	if n := len(levelEntries(t, db, 1)); n != 3 {
		t.Fatalf("after reopen level 1 holds %d entries, want 3", n)
	}
}

func TestCompactionMergesWithLevel1(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "a", "1", "m", "1")
	forceFlush(t, db)
	compactNow(t, db)
	mustPut(t, db, "x", "1", "y", "1")
	forceFlush(t, db)
	compactNow(t, db)
	if n := len(db.version.levels[1]); n != 2 {
		t.Fatalf("level 1 has %d tables, want 2", n)
	}

	// This level-0 table overlaps the first level-1 table only.
	mustPut(t, db, "b", "2", "m", "2")
	forceFlush(t, db)
	c := claimCompaction(db)
	defer releaseCompaction(db)
	if len(c.inputs[0]) != 1 || len(c.inputs[1]) != 1 || !bytes.Equal(c.inputs[1][0].smallestUserKey(), []byte("a")) {
		t.Fatalf("picked level-1 inputs %v, want the table starting at a", c.inputs[1])
	}
	if err := db.compact(c); err != nil {
		t.Fatal(err)
	}
	checkLevels(t, db)
	checkScan(t, levelEntries(t, db, 1), "a@1=1", "b@5=2", "m@6=2", "x@3=1", "y@4=1")
}

func TestCompactionKeepsVersionsForSnapshots(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "a", "1", "b", "1")
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "a", "2", "a", "3")
	mustDelete(t, db, "b")
	forceFlush(t, db)
	compactNow(t, db)

	// The snapshot reads at seq 2, so it needs a@1 and b@2, and the
	// tombstone b@5 must stay to hide b@2 from everyone else. a@3 is visible
	// to no reader, but only the oldest snapshot is tracked, so every
	// version newer than it is kept.
	checkScan(t, levelEntries(t, db, 1), "a@4=3", "a@3=2", "a@1=1", "b@5=DEL", "b@2=1")
	checkScan(t, scan(t, snap.NewIterator, Range{}), "a=1", "b=1")
	checkScan(t, scan(t, db.NewIterator, Range{}), "a=3")

	// Once the snapshot is released, the next compaction over these keys
	// drops what only it could see.
	snap.Release()
	mustPut(t, db, "ab", "1")
	forceFlush(t, db)
	compactNow(t, db)
	checkScan(t, levelEntries(t, db, 1), "a@4=3", "ab@6=1")
}

func TestCompactionKeepsTombstoneAboveDeeperData(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	mustPut(t, db, "k", "old")
	forceFlush(t, db)

	// Move the table to level 2, as a deeper compaction would.
	db.mu.Lock()
	f := *db.version.levels[0][0]
	e := &versionEdit{}
	e.deleteFile(0, f.num)
	e.addFile(2, f)
	v, err := db.version.apply(e)
	if err != nil {
		t.Fatal(err)
	}
	db.version = v
	db.mu.Unlock()

	mustDelete(t, db, "k")
	mustPut(t, db, "other", "v")
	forceFlush(t, db)
	compactNow(t, db)

	// The tombstone must stay: dropping it would bring back k=old from
	// level 2.
	checkScan(t, levelEntries(t, db, 1), "k@2=DEL", "other@3=v")
	if _, err := db.Get([]byte("k")); err != ErrNotFound {
		t.Fatalf("Get(k) = %v, want ErrNotFound", err)
	}
}

func TestCompactionSplitsOutputs(t *testing.T) {
	db := openDBWith(t, t.TempDir(), Options{TargetFileSize: 8 << 10})
	defer db.Close()
	want := make(map[string]string)
	for round := range 3 {
		for i := range 500 {
			k, v := fmt.Sprintf("key%04d", i), fmt.Sprintf("value-%d-%d-%s", round, i, bytes.Repeat([]byte("x"), 40))
			mustPut(t, db, k, v)
			want[k] = v
		}
		forceFlush(t, db)
	}
	// A snapshot makes many keys keep two versions, which must never be
	// split across tables.
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	for i := 0; i < 500; i += 2 {
		mustPut(t, db, fmt.Sprintf("key%04d", i), "new")
		want[fmt.Sprintf("key%04d", i)] = "new"
	}
	forceFlush(t, db)
	compactNow(t, db)
	checkLevels(t, db)

	files := db.version.levels[1]
	if len(files) < 4 {
		t.Fatalf("compaction wrote %d tables, want several", len(files))
	}
	for _, f := range files[:len(files)-1] {
		if f.size > 8<<10+4<<10 {
			t.Fatalf("table %d is %d bytes, far over the 8 KiB target", f.num, f.size)
		}
	}
	checkContents(t, db, want)
}

func TestCompactionKeepsTablesForOpenIterators(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	defer db.Close()
	mustPut(t, db, "a", "1", "b", "1")
	forceFlush(t, db)
	input := level0(db)[0]

	it, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "a", "2")
	mustDelete(t, db, "b")
	forceFlush(t, db)
	compactNow(t, db)

	if _, err := os.Stat(tableFileName(dir, input)); err != nil {
		t.Fatalf("compacted table deleted while an iterator reads it: %v", err)
	}
	var got []string
	for ok := it.First(); ok; ok = it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", it.Key(), it.Value()))
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	checkScan(t, got, "a=1", "b=1")
	if _, err := os.Stat(tableFileName(dir, input)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compacted table still on disk after its last reader closed: %v", err)
	}
	checkScan(t, scan(t, db.NewIterator, Range{}), "a=2")
}

func TestCompactionNothingToDo(t *testing.T) {
	db := openDB(t, t.TempDir())
	defer db.Close()
	c := claimCompaction(db)
	releaseCompaction(db)
	if c != nil {
		t.Fatal("picked a compaction with an empty level 0")
	}

	// Everything compacts away: the output is no table at all. Two input
	// tables make it a merge, not a move.
	mustPut(t, db, "a", "1")
	forceFlush(t, db)
	mustDelete(t, db, "a")
	forceFlush(t, db)
	compactNow(t, db)
	for level, files := range db.version.levels {
		if len(files) != 0 {
			t.Fatalf("level %d has %d tables, want none", level, len(files))
		}
	}
}

func TestCompactionFailureLeavesVersion(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	defer db.Close()
	mustPut(t, db, "a", "1")
	forceFlush(t, db)
	mustPut(t, db, "b", "1")
	forceFlush(t, db)
	before := slices.Clone(level0(db))

	// Occupy the name of the first output table, so it cannot be created.
	db.mu.RLock()
	next := db.nextFileNum
	db.mu.RUnlock()
	if err := os.Mkdir(tableFileName(dir, next), 0o755); err != nil {
		t.Fatal(err)
	}
	c := claimCompaction(db)
	defer releaseCompaction(db)
	if err := db.compact(c); err == nil {
		t.Fatal("compact succeeded with its output name taken")
	}
	if got := level0(db); !slices.Equal(got, before) {
		t.Fatalf("level 0 = %v after a failed compaction, want %v", got, before)
	}
	if tf := db.tables[before[0]]; tf.refs != 1 {
		t.Fatalf("input refs = %d after a failed compaction, want 1", tf.refs)
	}
	checkContents(t, db, map[string]string{"a": "1", "b": "1"})
}

// TestCompactionNeverSplitsAKey keeps three versions of every key alive with
// snapshots and makes every table full after one entry, so that each table
// boundary is a chance to split a key's versions apart.
func TestCompactionNeverSplitsAKey(t *testing.T) {
	db := openDBWith(t, t.TempDir(), Options{TargetFileSize: 1})
	defer db.Close()
	const keys = 20
	for round := range 3 {
		for i := range keys {
			mustPut(t, db, fmt.Sprintf("k%02d", i), fmt.Sprint(round))
		}
		snap, err := db.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Release()
		forceFlush(t, db)
	}
	compactNow(t, db)
	checkLevels(t, db)
	if n := len(db.version.levels[1]); n != keys {
		t.Fatalf("compaction wrote %d tables, want one per key (%d)", n, keys)
	}
	if n := len(levelEntries(t, db, 1)); n != 3*keys {
		t.Fatalf("level 1 holds %d entries, want every version (%d)", n, 3*keys)
	}
}

// waitIdle waits until no flush or compaction is running.
func waitIdle(t *testing.T, db *DB) {
	t.Helper()
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.imm != nil && db.bgErr == nil || db.compacting {
		db.cond.Wait()
	}
}

func TestCompactionRunsInBackground(t *testing.T) {
	db := openDBWith(t, t.TempDir(), Options{MemTableSize: 1})
	defer db.Close()
	for i := range 3 * l0CompactionTrigger {
		mustPut(t, db, fmt.Sprintf("k%03d", i), "v")
	}
	waitIdle(t, db)
	db.mu.RLock()
	compactions, l0 := db.stats.compactions, len(db.version.levels[0])
	db.mu.RUnlock()
	if compactions == 0 || l0 >= l0CompactionTrigger {
		t.Fatalf("%d compactions, %d tables left in level 0; want level 0 compacted", compactions, l0)
	}
	checkLevels(t, db)
}

func TestCompactionStallsWrites(t *testing.T) {
	db := openDBWith(t, t.TempDir(), Options{MemTableSize: 1})
	defer db.Close()
	// Hold off compaction while level 0 fills up to the stop trigger.
	claimCompaction(db)
	for i := range l0StopWritesTrigger {
		mustPut(t, db, fmt.Sprintf("k%03d", i), "v")
		forceFlush(t, db)
	}
	mustPut(t, db, "fills", "the memtable")

	done := make(chan error)
	go func() { done <- db.Put([]byte("stalled"), []byte("v")) }()
	select {
	case err := <-done:
		t.Fatalf("Put returned (%v) with %d tables in level 0, want it to wait", err, l0StopWritesTrigger)
	case <-time.After(50 * time.Millisecond):
	}

	releaseCompaction(db)
	if err := <-done; err != nil {
		t.Fatalf("stalled Put: %v", err)
	}
	db.mu.RLock()
	compactions := db.stats.compactions
	db.mu.RUnlock()
	if compactions == 0 {
		t.Fatal("the stall ended without a compaction")
	}
	checkContents(t, db, map[string]string{"k000": "v", "stalled": "v"})
}

func TestCompactionFailureStopsWrites(t *testing.T) {
	dir := t.TempDir()
	db := openDBWith(t, dir, Options{MemTableSize: 1})
	defer db.Close()
	claimCompaction(db)
	for i := range l0CompactionTrigger {
		mustPut(t, db, fmt.Sprintf("k%03d", i), "v")
		forceFlush(t, db)
	}

	// Occupy the name of the next file, which the compaction's first
	// output takes.
	db.mu.Lock()
	if err := os.Mkdir(tableFileName(dir, db.nextFileNum), 0o755); err != nil {
		t.Fatal(err)
	}
	db.compacting = false
	db.maybeScheduleCompaction()
	db.mu.Unlock()
	waitIdle(t, db)

	if err := db.Put([]byte("x"), []byte("v")); err == nil {
		t.Fatal("Put succeeded after a background compaction failed")
	}
	// Reads still work, from the tables the compaction left in place.
	checkContents(t, db, map[string]string{"k000": "v", "k003": "v"})
}

// TestDBSpaceBounded overwrites and deletes a fixed set of keys for many
// times their size. Without compaction every version would stay on disk;
// with it, the directory stays within a small multiple of the live data.
func TestDBSpaceBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	dir := t.TempDir()
	opts := Options{MemTableSize: 8 << 10, TargetFileSize: 32 << 10}
	db := openDBWith(t, dir, opts)
	r := rand.New(rand.NewPCG(7, 8))
	const keys, writes = 500, 60000
	want := make(map[string]string)
	var written, maxDir int64
	for i := range writes {
		k := fmt.Sprintf("key%04d", r.IntN(keys))
		if r.IntN(5) == 0 {
			mustDelete(t, db, k)
			delete(want, k)
			written += int64(len(k))
		} else {
			v := fmt.Sprintf("%d-%s", i, bytes.Repeat([]byte("v"), 100))
			mustPut(t, db, k, v)
			want[k] = v
			written += int64(len(k) + len(v))
		}
		if i%500 == 0 {
			maxDir = max(maxDir, dirSize(t, dir))
		}
	}
	waitIdle(t, db)
	final := dirSize(t, dir)

	var live int64
	for k, v := range want {
		live += int64(len(k) + len(v))
	}
	db.mu.RLock()
	st := db.stats
	db.mu.RUnlock()
	t.Logf("wrote %d KiB; live data %d KiB; directory peak %d KiB, final %d KiB",
		written>>10, live>>10, maxDir>>10, final>>10)
	t.Logf("%d flushes (%d KiB), %d compactions (%d KiB); write amplification %.1f",
		st.flushes, st.flushBytes>>10, st.compactions, st.compactionBytes>>10,
		float64(st.flushBytes+st.compactionBytes)/float64(written))

	if maxDir > 10*live {
		t.Fatalf("directory peaked at %d KiB for %d KiB of live data", maxDir>>10, live>>10)
	}
	checkContents(t, db, want)
	db.Close()
	db = openDBWith(t, dir, opts)
	defer db.Close()
	checkContents(t, db, want)
}

// dirSize returns the total size of the files in dir.
func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, e := range entries {
		if info, err := e.Info(); err == nil && !info.IsDir() {
			n += info.Size()
		}
	}
	return n
}

func TestCompactionTrivialMove(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	mustPut(t, db, "a", "1", "b", "2")
	forceFlush(t, db)
	num := level0(db)[0]

	compactNow(t, db)
	db.mu.RLock()
	l1, st := db.version.levels[1], db.stats
	db.mu.RUnlock()
	if len(l1) != 1 || l1[0].num != num {
		t.Fatalf("level 1 = %v, want the moved table %d", l1, num)
	}
	if st.moves != 1 || st.compactions != 0 || st.compactionBytes != 0 {
		t.Fatalf("stats = %+v, want one move and nothing rewritten", st)
	}
	checkContents(t, db, map[string]string{"a": "1", "b": "2"})

	db.Close()
	db = openDB(t, dir)
	defer db.Close()
	if got := db.version.levels[1]; len(got) != 1 || got[0].num != num {
		t.Fatalf("level 1 after reopen = %v, want table %d", got, num)
	}
	checkContents(t, db, map[string]string{"a": "1", "b": "2"})
}

func TestIsTrivialMove(t *testing.T) {
	const target = 100
	f := &fileMeta{num: 1}
	gp := func(sizes ...uint64) []*fileMeta {
		var files []*fileMeta
		for _, n := range sizes {
			files = append(files, &fileMeta{size: n})
		}
		return files
	}
	for _, tc := range []struct {
		name string
		c    compaction
		want bool
	}{
		{"one table, nothing below", compaction{inputs: [2][]*fileMeta{{f}, nil}}, true},
		{"overlaps the next level", compaction{inputs: [2][]*fileMeta{{f}, {f}}}, false},
		{"two input tables", compaction{inputs: [2][]*fileMeta{{f, f}, nil}}, false},
		{"grandparents at limit", compaction{inputs: [2][]*fileMeta{{f}, nil}, grandparents: gp(600, 400)}, true},
		{"grandparents over limit", compaction{inputs: [2][]*fileMeta{{f}, nil}, grandparents: gp(600, 401)}, false},
	} {
		if got := tc.c.isTrivialMove(target); got != tc.want {
			t.Errorf("%s: isTrivialMove = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestCompactionCutsAtGrandparentOverlap compacts keys k000..k199 over
// made-up level-2 tables of 3 MiB, each covering ten keys. The target size
// is never reached, so only grandparent overlap can cut the output: no
// output may cover more than 10 target sizes of level-2 tables.
func TestCompactionCutsAtGrandparentOverlap(t *testing.T) {
	const target = 1 << 20
	db := openDBWith(t, t.TempDir(), Options{TargetFileSize: target})
	defer db.Close()
	want := map[string]string{}
	for half := range 2 {
		for i := half; i < 200; i += 2 {
			k := fmt.Sprintf("k%03d", i)
			mustPut(t, db, k, "v")
			want[k] = "v"
		}
		forceFlush(t, db)
	}

	var grandparents []*fileMeta
	for i := 0; i < 200; i += 10 {
		grandparents = append(grandparents, &fileMeta{
			num:      uint64(1000 + i),
			size:     3 << 20,
			smallest: makeInternalKey(fmt.Appendf(nil, "k%03d", i), 1, kindPut),
			largest:  makeInternalKey(fmt.Appendf(nil, "k%03d", i+9), 1, kindPut),
		})
	}
	c := claimCompaction(db)
	c.grandparents = grandparents
	err := db.compact(c)
	releaseCompaction(db)
	if err != nil {
		t.Fatal(err)
	}

	// An output is cut once it has passed four 3 MiB tables (12 MiB > 10
	// MiB), so the twenty grandparents give five outputs.
	outputs := db.version.levels[1]
	if len(outputs) != 5 {
		t.Fatalf("compaction wrote %d tables, want 5 cut by overlap", len(outputs))
	}
	for _, o := range outputs {
		var covered uint64
		for _, g := range grandparents {
			if bytes.Compare(g.smallestUserKey(), o.smallestUserKey()) >= 0 &&
				bytes.Compare(g.largestUserKey(), o.largestUserKey()) < 0 {
				covered += g.size
			}
		}
		if covered > maxGrandparentOverlapFactor*target {
			t.Errorf("table [%s, %s] covers %d MiB of level 2, limit %d MiB", o.smallestUserKey(),
				o.largestUserKey(), covered>>20, maxGrandparentOverlapFactor*target>>20)
		}
	}
	checkLevels(t, db)
	checkContents(t, db, want)
}

func TestFindFile(t *testing.T) {
	file := func(smallest, largest string) *fileMeta {
		return &fileMeta{
			smallest: makeInternalKey([]byte(smallest), 1, kindPut),
			largest:  makeInternalKey([]byte(largest), 1, kindPut),
		}
	}
	files := []*fileMeta{file("b", "d"), file("f", "h"), file("k", "m")}
	for key, want := range map[string]int{
		"a": -1, "b": 0, "c": 0, "d": 0, "e": -1, "f": 1, "h": 1, "i": -1, "m": 2, "z": -1,
	} {
		got := findFile(files, []byte(key))
		if want < 0 && got != nil || want >= 0 && got != files[want] {
			t.Errorf("findFile(%q) = %v, want table %d", key, got, want)
		}
	}
	if findFile(nil, []byte("a")) != nil {
		t.Error("findFile on an empty level returned a table")
	}
}

// levelWorkload writes n puts of about 110 bytes to db, over keys random
// numbers below keys or, if keys is 0, in increasing order, and returns the
// expected contents and the bytes written.
func levelWorkload(t *testing.T, db *DB, n, keys int) (map[string]string, int) {
	t.Helper()
	r := rand.New(rand.NewPCG(9, 10))
	want := make(map[string]string)
	written := 0
	for i := range n {
		k := fmt.Sprintf("key%07d", i)
		if keys > 0 {
			k = fmt.Sprintf("key%07d", r.IntN(keys))
		}
		v := fmt.Sprintf("%d-%s", i, bytes.Repeat([]byte("v"), 100))
		mustPut(t, db, k, v)
		want[k] = v
		written += len(k) + len(v)
	}
	return want, written
}

// TestDBLevelsBounded writes enough to fill several levels and checks that,
// once compaction settles, every level is within its limit, the data is
// intact, and it survives a reopen. It logs the write amplification.
func TestDBLevelsBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	for _, tc := range []struct {
		name string
		keys int
	}{{"random", 20000}, {"sequential", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{MemTableSize: 8 << 10, TargetFileSize: 16 << 10, BaseLevelSize: 32 << 10}
			db := openDBWith(t, dir, opts)
			want, written := levelWorkload(t, db, 100000, tc.keys)
			waitIdle(t, db)
			checkLevels(t, db)

			db.mu.RLock()
			deepest := 0
			for level := range numLevels {
				if score := db.compactionScore(db.version, level); score >= 1 {
					t.Errorf("level %d has score %.2f after compaction settled", level, score)
				}
				if files := db.version.levels[level]; len(files) > 0 {
					deepest = level
					t.Logf("L%d: %3d tables, %5d KiB", level, len(files), totalSize(files)>>10)
				}
			}
			st := db.stats
			db.mu.RUnlock()
			if deepest < 3 {
				t.Errorf("data reached only level %d, want 3 or deeper", deepest)
			}
			t.Logf("wrote %d KiB: %d flushes (%d KiB), %d compactions (%d KiB), %d moves; write amplification %.1f",
				written>>10, st.flushes, st.flushBytes>>10, st.compactions, st.compactionBytes>>10, st.moves,
				float64(st.flushBytes+st.compactionBytes)/float64(written))

			checkContents(t, db, want)
			db.Close()
			db = openDBWith(t, dir, opts)
			defer db.Close()
			checkContents(t, db, want)
		})
	}
}
