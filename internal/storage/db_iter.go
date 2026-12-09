package storage

import (
	"bytes"
	"container/list"
	"errors"
)

// ErrSnapshotReleased is returned by reads through a released Snapshot.
var ErrSnapshotReleased = errors.New("storage: snapshot released")

// Range is the span of user keys [Start, End). A nil Start leaves the range
// unbounded below and a nil End leaves it unbounded above.
type Range struct {
	Start, End []byte
}

// Snapshot is a read-only view of the DB as of the moment it was taken.
// Writes made afterwards are invisible through it. A Snapshot must be
// released when no longer needed, since the DB keeps the versions it can see
// for as long as it is live.
type Snapshot struct {
	db   *DB
	seq  uint64
	elem *list.Element // in db.snapshots; nil once released
}

// NewSnapshot returns a snapshot of the DB's current state.
func (db *DB) NewSnapshot() (*Snapshot, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, ErrClosed
	}
	s := &Snapshot{db: db, seq: db.seq}
	s.elem = db.snapshots.PushBack(s)
	return s, nil
}

// Get returns a copy of the value key had when the snapshot was taken, or
// ErrNotFound.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	return s.db.get(key, s)
}

// NewIterator returns an iterator over the keys in r as of the snapshot.
func (s *Snapshot) NewIterator(r Range) (*Iterator, error) {
	return s.db.newIterator(r, s)
}

// Release frees the snapshot. Later reads through it return
// ErrSnapshotReleased. Iterators already created from it stay usable.
// Releasing a snapshot twice has no effect.
func (s *Snapshot) Release() {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if s.elem != nil {
		s.db.snapshots.Remove(s.elem)
		s.elem = nil
	}
}

// readSeq returns the sequence number a read through snap sees: the
// snapshot's, or the latest if snap is nil. The caller must hold db.mu.
func (db *DB) readSeq(snap *Snapshot) (uint64, error) {
	if db.closed {
		return 0, ErrClosed
	}
	if snap == nil {
		return db.seq, nil
	}
	if snap.elem == nil {
		return 0, ErrSnapshotReleased
	}
	return snap.seq, nil
}

// Iterator walks the live keys of a DB in increasing order, as of the moment
// it was created, showing the newest value of each key and skipping deleted
// keys. It is not safe for concurrent use. An iterator keeps the tables it
// reads open, even after the DB is closed or compaction replaces them, so it
// must be closed.
//
//	it, err := db.NewIterator(Range{})
//	...
//	for ok := it.First(); ok; ok = it.Next() {
//		use(it.Key(), it.Value())
//	}
//	err = it.Close()
type Iterator struct {
	db         *DB
	tables     []*tableFile // referenced until Close
	merge      *mergingIter
	seq        uint64 // entries with larger sequence numbers are invisible
	r          Range
	key, value []byte // current entry, owned by the iterator
	valid      bool
	e          error
}

// NewIterator returns an iterator over the keys in r, as of now. Writes made
// after it is created are invisible to it.
func (db *DB) NewIterator(r Range) (*Iterator, error) {
	return db.newIterator(r, nil)
}

// newIterator returns an iterator over the memtables and every table whose
// key range overlaps r, as of snap or now.
func (db *DB) newIterator(r Range, snap *Snapshot) (*Iterator, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	seq, err := db.readSeq(snap)
	if err != nil {
		return nil, err
	}
	iters := []internalIterator{db.mem.newIter()}
	if db.imm != nil {
		iters = append(iters, db.imm.newIter())
	}
	var tables []*tableFile
	for _, files := range db.version.levels {
		for _, f := range files {
			if f.overlaps(r) {
				t := db.tables[f.num]
				t.refs++
				tables = append(tables, t)
				iters = append(iters, t.r.newIter())
			}
		}
	}
	r.Start, r.End = bytes.Clone(r.Start), bytes.Clone(r.End)
	return &Iterator{db: db, tables: tables, merge: newMergingIter(iters...), seq: seq, r: r}, nil
}

// First moves to the first key in the range. It returns false if there is
// none or an error occurred; Err tells which.
func (it *Iterator) First() bool {
	if it.r.Start != nil {
		return it.Seek(it.r.Start)
	}
	if it.e != nil {
		return false
	}
	return it.settle(it.merge.first(), false)
}

// Seek moves to the first key in the range at or after key.
func (it *Iterator) Seek(key []byte) bool {
	if it.e != nil {
		return false
	}
	if it.r.Start != nil && bytes.Compare(key, it.r.Start) < 0 {
		key = it.r.Start
	}
	// Versions newer than the iterator's sequence number sort before this
	// target, so the seek passes over them.
	return it.settle(it.merge.seek(makeInternalKey(key, it.seq, kindSeek)), false)
}

// Next moves to the following key.
func (it *Iterator) Next() bool {
	if it.e != nil || !it.valid {
		return false
	}
	return it.settle(it.merge.next(), true)
}

// Key returns the current key. It is overwritten when the iterator moves.
func (it *Iterator) Key() []byte { return it.key }

// Value returns the current value. It is overwritten when the iterator
// moves.
func (it *Iterator) Value() []byte { return it.value }

// Err returns the error that stopped the iterator, if any.
func (it *Iterator) Err() error { return it.e }

// Close releases the iterator's tables and returns its error, if any.
// Closing an iterator twice has no effect.
func (it *Iterator) Close() error {
	if it.tables != nil {
		it.db.mu.Lock()
		for _, t := range it.tables {
			if err := it.db.unrefTable(t); err != nil && it.e == nil {
				it.e = err
			}
		}
		it.db.mu.Unlock()
		it.tables = nil
	}
	it.merge, it.valid = nil, false
	return it.e
}

// settle moves the merge forward from its current entry, where ok reports
// whether it has one, to the newest visible version of the next live key.
// All versions of a key are adjacent and newest first, so the first visible
// version decides: a value is returned, a tombstone hides the key. If skip is
// set, versions of the current key are passed over first.
func (it *Iterator) settle(ok, skip bool) bool {
	it.valid = false
	for ; ok; ok = it.merge.next() {
		userKey, seq, kind, err := parseInternalKey(it.merge.key())
		if err != nil {
			it.e = err
			return false
		}
		if it.r.End != nil && bytes.Compare(userKey, it.r.End) >= 0 {
			return false
		}
		if seq > it.seq || skip && bytes.Equal(userKey, it.key) {
			continue
		}
		it.key = append(it.key[:0], userKey...)
		if kind == kindDelete {
			skip = true
			continue
		}
		it.value = append(it.value[:0], it.merge.value()...)
		it.valid = true
		return true
	}
	it.e = it.merge.err()
	return false
}
