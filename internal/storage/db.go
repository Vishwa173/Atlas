package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// walFileName is the name of the write-ahead log inside a database directory.
const walFileName = "wal.log"

var (
	// ErrNotFound is returned by Get when the key has no value.
	ErrNotFound = errors.New("storage: key not found")
	// ErrClosed is returned by operations on a closed DB.
	ErrClosed = errors.New("storage: db closed")
	// ErrSeqExhausted is returned by Write when a batch would need sequence
	// numbers beyond maxSeq.
	ErrSeqExhausted = errors.New("storage: sequence numbers exhausted")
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
}

// DB is a key-value store. Writes are appended to a write-ahead log and then
// inserted into a MemTable, which serves reads; Open rebuilds the MemTable by
// replaying the log. Every entry is tagged with a sequence number, assigned
// in write order. It is safe for concurrent use.
type DB struct {
	mu     sync.RWMutex
	wal    *WAL
	mem    *MemTable
	seq    uint64 // sequence number of the most recent entry
	sync   bool
	closed bool
}

// Open opens the database in dir, creating the directory if needed, and
// recovers its contents from the log.
func Open(dir string, opts Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, walFileName)

	mem := NewMemTable()
	var seq uint64
	err := ReplayWAL(path, func(payload []byte) error {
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
	if err != nil {
		return nil, err
	}

	wal, err := OpenWAL(path)
	if err != nil {
		return nil, err
	}
	return &DB{wal: wal, mem: mem, seq: seq, sync: opts.SyncWrites}, nil
}

// Get returns a copy of the latest value stored for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	value, kind, ok := db.mem.Get(key, db.seq)
	if !ok || kind == kindDelete {
		return nil, ErrNotFound
	}
	return bytes.Clone(value), nil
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

// Close syncs and closes the log. Later operations return ErrClosed.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	db.mem = nil
	return db.wal.Close()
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
