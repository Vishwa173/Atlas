package storage

import (
	"bytes"
	"container/list"
	"errors"
	"fmt"
	"github.com/Vishwa173/Atlas/internal/wal"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
)

// defaultMemTableSize is the MemTable size at which it is flushed to a table.
const defaultMemTableSize = 4 << 20

var (
	// ErrNotFound is returned by Get when the key has no value.
	ErrNotFound = errors.New("storage: key not found")
	// ErrClosed is returned by operations on a closed DB.
	ErrClosed = errors.New("storage: db closed")
	// ErrSeqExhausted is returned by Write when a batch would need sequence
	// numbers beyond maxSeq.
	ErrSeqExhausted = errors.New("storage: sequence numbers exhausted")
	// ErrRecordTooLarge is returned by Write when a batch is too large to log
	// as one record (wal.MaxRecordSize). Nothing is written.
	ErrRecordTooLarge = wal.ErrRecordTooLarge
)

// errSeqGap reports a logged batch whose sequence numbers do not directly
// follow those of the previous batch, which indicates a bug or a damaged log.
var errSeqGap = errors.New("storage: non-contiguous sequence numbers in log")

// Options configures a DB.
type Options struct {
	// SyncWrites makes every write fsync the log before returning. Without
	// it, acknowledged writes survive a process crash but may be lost on
	// power failure or an operating system crash.
	SyncWrites bool
	// MemTableSize is the approximate size in bytes at which the MemTable
	// is flushed to a table. Zero means 4 MiB.
	MemTableSize int
	// TargetFileSize is the approximate size in bytes of the tables that
	// compaction writes. Zero means 2 MiB.
	TargetFileSize int
	// BaseLevelSize is the total size in bytes that level 1 may hold before
	// it is compacted into level 2. Each deeper level may hold ten times the
	// level above it. Zero means 10 MiB.
	BaseLevelSize int
	// BloomBitsPerKey sizes the Bloom filter written into each table: 10
	// bits per key gives about 1% false positives. Zero means 10; a
	// negative value writes no filter, so every lookup reads a block.
	BloomBitsPerKey int
}

// DB is a key-value store built as a log-structured merge tree. Writes are
// appended to a write-ahead log and inserted into a MemTable. A full
// MemTable becomes immutable and is flushed to a level-0 table in the
// background while a new MemTable and log take writes. The set of live
// tables is recorded in a MANIFEST, so that Open can rebuild it. Every entry
// is tagged with a sequence number, assigned in write order. A DB is safe for
// concurrent use, and holds a lock on its directory while open.
type DB struct {
	dir            string
	lock           *os.File
	sync           bool
	memTableSize   int
	targetFileSize uint64
	baseLevelSize  uint64
	tableOpts      tableOptions

	mu   sync.RWMutex
	cond *sync.Cond // signalled when a flush or compaction finishes; uses mu

	wal    *wal.Log
	logNum uint64 // number of wal
	mem    *MemTable

	// imm is the MemTable being flushed, or nil. immLogNum is the log that
	// holds its entries and immSeq the last sequence number in it.
	imm       *MemTable
	immLogNum uint64
	immSeq    uint64

	version     *Version
	tables      map[uint64]*tableFile // open tables by file number
	manifest    *wal.Log
	nextFileNum uint64
	seq         uint64 // sequence number of the most recent entry

	// snapshots holds the live *Snapshot values, oldest first.
	snapshots list.List

	// compactPointer holds, for each level, the largest internal key of the
	// last compaction from that level. The next one starts after it, so
	// that compactions rotate through the key space.
	compactPointer [numLevels][]byte

	compacting bool  // a compaction is running
	bgErr      error // first background error; fails every later write
	closed     bool
	stats      dbStats
}

// dbStats counts the background work a DB has done since it was opened.
type dbStats struct {
	flushes, compactions int
	// moves counts compactions that moved a table down a level unchanged.
	moves int
	// flushBytes and compactionBytes count the table bytes each wrote.
	flushBytes, compactionBytes uint64
}

// tableFile is an open table.
//
// A table is reference counted, so that a file is closed only once nothing
// reads it. The DB holds one reference to each live table, and every
// iterator holds one to each table it reads. A table that compaction has
// replaced is marked obsolete, and its file is deleted with the last
// reference. refs and obsolete are guarded by db.mu.
type tableFile struct {
	path     string
	f        *os.File
	r        *tableReader
	refs     int
	obsolete bool
}

// Open opens the database in dir, creating the directory and an empty
// database if needed. It rebuilds the set of live tables from the MANIFEST,
// replays logs that were not yet flushed and writes their contents to a new
// table, starts a new MANIFEST and log, and deletes obsolete files.
func Open(dir string, opts Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:          dir,
		lock:         lock,
		sync:         opts.SyncWrites,
		memTableSize: opts.MemTableSize,
		mem:          NewMemTable(),
		tables:       make(map[uint64]*tableFile),
	}
	if db.memTableSize <= 0 {
		db.memTableSize = defaultMemTableSize
	}
	db.targetFileSize = defaultTargetFileSize
	if opts.TargetFileSize > 0 {
		db.targetFileSize = uint64(opts.TargetFileSize)
	}
	db.baseLevelSize = defaultBaseLevelSize
	if opts.BaseLevelSize > 0 {
		db.baseLevelSize = uint64(opts.BaseLevelSize)
	}
	db.tableOpts = tableOptions{bloomBitsPerKey: opts.BloomBitsPerKey}
	db.cond = sync.NewCond(&db.mu)
	if err := db.recover(); err != nil {
		db.closeFiles()
		return nil, err
	}
	db.mu.Lock()
	db.maybeScheduleCompaction()
	db.mu.Unlock()
	return db, nil
}

// recover loads the database state from dir. See Open.
func (db *DB) recover() error {
	st, err := loadManifest(db.dir)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	// Logs created after the last flush are not recorded in the MANIFEST,
	// and must still be replayed and never reused.
	var logs []uint64
	for _, entry := range entries {
		typ, num, ok := parseFileName(entry.Name())
		if !ok {
			continue
		}
		if typ == fileTypeLog || typ == fileTypeTable || typ == fileTypeManifest {
			st.nextFileNum = max(st.nextFileNum, num+1)
		}
		if typ == fileTypeLog && num >= st.logNum {
			logs = append(logs, num)
		}
	}
	slices.Sort(logs)

	mem := NewMemTable()
	seq := st.lastSeq
	for _, num := range logs {
		if seq, err = replayLog(logFileName(db.dir, num), mem, seq); err != nil {
			return err
		}
	}

	v := st.version
	if mem.Len() > 0 {
		num := st.nextFileNum
		st.nextFileNum++
		meta, err := writeMemTable(db.dir, num, mem, db.tableOpts)
		if err != nil {
			return err
		}
		e := &versionEdit{}
		e.addFile(0, meta)
		if v, err = v.apply(e); err != nil {
			return err
		}
	}

	// A fresh MANIFEST holding a single snapshot edit replaces the old one,
	// which keeps the MANIFEST from growing without bound across restarts.
	manifestNum := st.nextFileNum
	logNum := st.nextFileNum + 1
	st.nextFileNum += 2
	snap := v.snapshotEdit()
	snap.setLogNum(logNum)
	snap.setNextFileNum(st.nextFileNum)
	snap.setLastSeq(seq)
	if db.manifest, err = wal.Open(manifestFileName(db.dir, manifestNum)); err != nil {
		return err
	}
	if err := db.manifest.Append(snap.encode(), true); err != nil {
		return err
	}
	if err := setCurrent(db.dir, manifestNum); err != nil {
		return err
	}

	if db.wal, err = wal.Open(logFileName(db.dir, logNum)); err != nil {
		return err
	}
	for _, files := range v.levels {
		for _, f := range files {
			t, err := openTableFile(db.dir, f)
			if err != nil {
				return err
			}
			db.tables[f.num] = t
		}
	}
	db.logNum = logNum
	db.version = v
	db.nextFileNum = st.nextFileNum
	db.seq = seq
	db.removeObsoleteFiles(manifestNum)
	return nil
}

// loadManifest returns the state recorded in the MANIFEST named by CURRENT,
// or the state of an empty database if there is no CURRENT.
func loadManifest(dir string) (manifestState, error) {
	num, exists, err := readCurrent(dir)
	if err != nil {
		return manifestState{}, err
	}
	if !exists {
		if err := checkNoDatabaseFiles(dir); err != nil {
			return manifestState{}, err
		}
		return manifestState{version: &Version{}, nextFileNum: 1}, nil
	}
	return replayManifest(manifestFileName(dir, num))
}

// checkNoDatabaseFiles returns errBadManifest if dir holds a log, table or
// MANIFEST. Without CURRENT such files cannot be trusted, and treating the
// directory as a new database would delete every table as obsolete.
func checkNoDatabaseFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		typ, _, ok := parseFileName(entry.Name())
		if ok && (typ == fileTypeLog || typ == fileTypeTable || typ == fileTypeManifest) {
			return fmt.Errorf("%w: CURRENT missing but %s exists", errBadManifest, entry.Name())
		}
	}
	return nil
}

// replayLog applies every batch in the log at path to mem, checking that
// sequence numbers continue from seq, and returns the last sequence number
// applied.
func replayLog(path string, mem *MemTable, seq uint64) (uint64, error) {
	err := wal.Replay(path, func(payload []byte) error {
		b, err := decodeBatch(payload)
		if err != nil {
			return err
		}
		if b.Count() == 0 {
			return nil
		}
		if b.seq() != seq+1 {
			return errSeqGap
		}
		applyBatch(mem, b)
		seq += uint64(b.Count())
		return nil
	})
	return seq, err
}

// removeObsoleteFiles deletes files that the database no longer uses: logs
// that have been flushed, tables that are not live, old MANIFESTs and
// leftover temporary files. Failures are ignored, since a file that remains
// is deleted by the next attempt.
func (db *DB) removeObsoleteFiles(manifestNum uint64) {
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		typ, num, ok := parseFileName(entry.Name())
		if !ok {
			continue
		}
		var obsolete bool
		switch typ {
		case fileTypeLog:
			obsolete = num < db.logNum
		case fileTypeTable:
			obsolete = !db.version.contains(num)
		case fileTypeManifest:
			obsolete = num != manifestNum
		case fileTypeTemp:
			obsolete = true
		}
		if obsolete {
			os.Remove(filepath.Join(db.dir, entry.Name()))
		}
	}
}

// Get returns a copy of the latest value stored for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	return db.get(key, nil)
}

// get returns a copy of the value for key as of snap, or now if snap is nil.
// It searches the MemTable, then the MemTable being flushed, then the tables
// from newest to oldest, and stops at the first visible entry for key, which
// may be a tombstone.
func (db *DB) get(key []byte, snap *Snapshot) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	seq, err := db.readSeq(snap)
	if err != nil {
		return nil, err
	}
	value, kind, ok := db.mem.Get(key, seq)
	if !ok && db.imm != nil {
		value, kind, ok = db.imm.Get(key, seq)
	}
	if !ok {
		if value, kind, ok, err = db.getFromTables(key, seq); err != nil {
			return nil, err
		}
	}
	if !ok || kind == kindDelete {
		return nil, ErrNotFound
	}
	return bytes.Clone(value), nil
}

// getFromTables looks up key in the live tables. Level 0 is searched newest
// first; within a deeper level at most one table covers the key. The caller
// must hold db.mu.
func (db *DB) getFromTables(key []byte, seq uint64) (value []byte, kind keyKind, ok bool, err error) {
	for _, f := range db.version.levels[0] {
		if !f.mayContain(key) {
			continue
		}
		value, kind, ok, err = db.tables[f.num].r.get(key, seq)
		if err != nil || ok {
			return value, kind, ok, err
		}
	}
	for _, files := range db.version.levels[1:] {
		f := findFile(files, key)
		if f == nil {
			continue
		}
		value, kind, ok, err = db.tables[f.num].r.get(key, seq)
		if err != nil || ok {
			return value, kind, ok, err
		}
	}
	return nil, 0, false, nil
}

// findFile returns the table in files, a level below 0, whose key range
// holds key, or nil if there is none. Tables in such a level are sorted and
// do not overlap, so at most one can hold the key.
func findFile(files []*fileMeta, key []byte) *fileMeta {
	i := sort.Search(len(files), func(i int) bool {
		return bytes.Compare(files[i].largestUserKey(), key) >= 0
	})
	if i < len(files) && files[i].mayContain(key) {
		return files[i]
	}
	return nil
}

// Put sets the value for key.
func (db *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return db.Write(&b)
}

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Write(&b)
}

// Write applies every entry of b atomically: after a crash, either all of
// them are recovered or none are. Entries take effect in the order they were
// added, so a later entry for the same key overrides an earlier one. Write
// assigns sequence numbers to b; the batch may be reset and reused once
// Write returns.
//
// If the MemTable is full, Write first switches to a new one, waiting for a
// previous flush to finish if necessary.
func (db *DB) Write(b *Batch) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	n := uint64(b.Count())
	if n == 0 {
		return nil
	}
	if err := db.makeRoomForWrite(); err != nil {
		return err
	}
	if db.seq > maxSeq-n {
		return ErrSeqExhausted
	}

	b.setSeq(db.seq + 1)
	if err := db.wal.Append(b.encoded(), db.sync); err != nil {
		return err
	}
	applyBatch(db.mem, b)
	db.seq += n
	return nil
}

// Sync makes every write so far durable, as if each had been made with
// SyncWrites: once it returns, they survive power failure. Only the current
// log needs syncing, since a log is synced when it is replaced and every
// table is synced when written.
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.wal.Sync()
}

// makeRoomForWrite ensures the MemTable has room for a write, switching to a
// new MemTable and log if it is full. If level 0 holds l0StopWritesTrigger
// tables, it first waits for compaction to reduce them. The caller must hold
// db.mu, which is released while waiting.
func (db *DB) makeRoomForWrite() error {
	for {
		switch {
		case db.closed:
			return ErrClosed
		case db.bgErr != nil:
			return db.bgErr
		case db.mem.ApproximateSize() < db.memTableSize:
			return nil
		case db.imm != nil:
			db.cond.Wait()
		case len(db.version.levels[0]) >= l0StopWritesTrigger:
			db.maybeScheduleCompaction()
			db.cond.Wait()
		default:
			return db.rotateMemTable()
		}
	}
}

// rotateMemTable makes the MemTable immutable, starts a new MemTable and log
// for later writes, and starts flushing the old MemTable in the background.
// The caller must hold db.mu and ensure db.imm is nil.
func (db *DB) rotateMemTable() error {
	num := db.nextFileNum
	log, err := wal.Open(logFileName(db.dir, num))
	if err != nil {
		return err
	}
	db.nextFileNum++
	if err := db.wal.Close(); err != nil {
		log.Close()
		db.bgErr = err
		return err
	}
	db.imm, db.immLogNum, db.immSeq = db.mem, db.logNum, db.seq
	db.mem, db.wal, db.logNum = NewMemTable(), log, num
	go db.flushImm()
	return nil
}

// flushImm writes db.imm to a level-0 table and records it in the MANIFEST.
// The table is written and synced before the edit is committed, and the
// MemTable's log is deleted only after, so a crash at any point leaves the
// entries in a log that will be replayed or in a live table. On failure it
// records the error in db.bgErr and keeps the MemTable, whose log stays.
func (db *DB) flushImm() {
	db.mu.Lock()
	imm, num := db.imm, db.nextFileNum
	db.nextFileNum++
	db.mu.Unlock()

	meta, err := writeMemTable(db.dir, num, imm, db.tableOpts)
	var t *tableFile
	if err == nil {
		t, err = openTableFile(db.dir, &meta)
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	defer db.cond.Broadcast()
	if err == nil {
		err = db.commitFlush(meta, t)
	}
	if err != nil {
		if t != nil {
			t.f.Close()
		}
		db.bgErr = err
		return
	}
	db.imm = nil
	db.stats.flushes++
	db.stats.flushBytes += meta.size
	os.Remove(logFileName(db.dir, db.immLogNum))
	db.maybeScheduleCompaction()
}

// commitFlush appends the edit that adds the flushed table and installs the
// resulting version. The caller must hold db.mu.
func (db *DB) commitFlush(meta fileMeta, t *tableFile) error {
	e := &versionEdit{}
	e.addFile(0, meta)
	e.setLogNum(db.logNum)
	e.setNextFileNum(db.nextFileNum)
	e.setLastSeq(db.immSeq)
	v, err := db.version.apply(e)
	if err != nil {
		return err
	}
	if err := db.manifest.Append(e.encode(), true); err != nil {
		return err
	}
	db.version = v
	db.tables[meta.num] = t
	return nil
}

// Close waits for a running flush and compaction, then closes the log, the MANIFEST and the
// tables, and releases the directory lock. Entries still in the MemTable are
// recovered from the log by the next Open. Later operations return
// ErrClosed.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	for db.imm != nil && db.bgErr == nil || db.compacting {
		db.cond.Wait()
	}
	db.cond.Broadcast()
	err := db.closeFiles()
	db.mem, db.imm = nil, nil
	return err
}

// closeFiles closes every open file and releases the lock, returning the
// first error.
func (db *DB) closeFiles() error {
	var errs []error
	if db.wal != nil {
		errs = append(errs, db.wal.Close())
	}
	if db.manifest != nil {
		errs = append(errs, db.manifest.Close())
	}
	for _, t := range db.tables {
		errs = append(errs, db.unrefTable(t))
	}
	errs = append(errs, db.lock.Close())
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// writeMemTable writes every entry of mem to a new table numbered num and
// syncs it and its directory.
func writeMemTable(dir string, num uint64, mem *MemTable, opts tableOptions) (fileMeta, error) {
	out, err := createTable(dir, num, opts)
	if err != nil {
		return fileMeta{}, err
	}
	if err := mem.forEach(out.w.Add); err != nil {
		out.abandon()
		return fileMeta{}, err
	}
	meta, err := out.finish()
	if err != nil {
		return fileMeta{}, err
	}
	if err := wal.SyncDir(dir); err != nil {
		os.Remove(out.path)
		return fileMeta{}, err
	}
	return meta, nil
}

// tableOutput is a table file being written.
type tableOutput struct {
	num  uint64
	path string
	f    *os.File
	w    *tableWriter
}

// createTable creates the file for a new table numbered num. It fails if the
// file exists.
func createTable(dir string, num uint64, opts tableOptions) (*tableOutput, error) {
	path := tableFileName(dir, num)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableOutput{num: num, path: path, f: f, w: newTableWriter(f, opts)}, nil
}

// finish completes the table, syncs and closes its file, and returns its
// metadata. On failure the file is removed. The caller syncs the directory.
func (o *tableOutput) finish() (fileMeta, error) {
	tm, err := o.w.Finish()
	if err == nil {
		err = o.f.Sync()
	}
	if cerr := o.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(o.path)
		return fileMeta{}, err
	}
	return fileMeta{num: o.num, size: tm.size, smallest: tm.smallest, largest: tm.largest}, nil
}

// abandon closes and removes an unfinished table.
func (o *tableOutput) abandon() {
	o.f.Close()
	os.Remove(o.path)
}

// openTableFile opens the table described by meta.
func openTableFile(dir string, meta *fileMeta) (*tableFile, error) {
	f, err := os.Open(tableFileName(dir, meta.num))
	if err != nil {
		return nil, err
	}
	r, err := openTable(f, meta.size)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &tableFile{path: f.Name(), f: f, r: r, refs: 1}, nil
}

// unrefTable drops a reference to t. The last one closes the file, and
// deletes it if the table is obsolete. The caller must hold db.mu.
func (db *DB) unrefTable(t *tableFile) error {
	if t.refs--; t.refs > 0 {
		return nil
	}
	err := t.f.Close()
	if t.obsolete {
		os.Remove(t.path)
	}
	return err
}

// applyBatch inserts every entry of b into mem. Replay and live writes share
// it so that both produce the same state. b must be well-formed: built with
// Put and Delete, or returned by decodeBatch.
func applyBatch(mem *MemTable, b *Batch) {
	b.forEach(func(seq uint64, kind keyKind, key, value []byte) error {
		mem.Insert(seq, kind, key, value)
		return nil
	})
}
