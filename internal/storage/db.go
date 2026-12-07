package storage

import (
	"bytes"
	"encoding/binary"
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
)

// Options configures a DB.
type Options struct {
	// SyncWrites makes every write fsync the log before returning. Without
	// it, acknowledged writes survive a process crash but may be lost on
	// power failure or an operating system crash.
	SyncWrites bool
}

// DB is a key-value store whose contents are held in memory and made durable
// by a write-ahead log. Every write is appended to the log before it is
// applied, and Open rebuilds the contents by replaying the log. It is safe
// for concurrent use.
type DB struct {
	mu     sync.RWMutex
	wal    *WAL
	data   map[string][]byte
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

	data := make(map[string][]byte)
	err := ReplayWAL(path, func(payload []byte) error {
		kind, key, value, err := decodeOp(payload)
		if err != nil {
			return err
		}
		applyOp(data, kind, key, value)
		return nil
	})
	if err != nil {
		return nil, err
	}

	wal, err := OpenWAL(path)
	if err != nil {
		return nil, err
	}
	return &DB{wal: wal, data: data, sync: opts.SyncWrites}, nil
}

// Get returns a copy of the value stored for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	value, ok := db.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	return bytes.Clone(value), nil
}

// Put sets the value for key. The DB keeps its own copy of key and value.
func (db *DB) Put(key, value []byte) error {
	return db.write(opPut, key, value)
}

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	return db.write(opDelete, key, nil)
}

// write logs an operation and then applies it. The lock is held across both
// steps so that the log order matches the order in which operations are
// applied, and replay reproduces the same state.
func (db *DB) write(kind byte, key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if err := db.wal.Append(encodeOp(kind, key, value), db.sync); err != nil {
		return err
	}
	applyOp(db.data, kind, key, value)
	return nil
}

// applyOp applies an operation to data, copying value. Replay and live
// writes share it so that both produce the same state.
func applyOp(data map[string][]byte, kind byte, key, value []byte) {
	switch kind {
	case opPut:
		data[string(key)] = bytes.Clone(value)
	case opDelete:
		delete(data, string(key))
	}
}

// Close syncs and closes the log. Later operations return ErrClosed.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	db.data = nil
	return db.wal.Close()
}

// Operation kinds stored in WAL record payloads.
const (
	opPut    byte = 1
	opDelete byte = 2
)

// errBadOp reports a WAL payload that passed its checksum but does not decode
// as an operation, which indicates a bug rather than a torn write.
var errBadOp = errors.New("storage: malformed operation record")

// An operation payload is laid out as:
//
//	+-----------+-------------------+-----+-------------------+
//	| kind (1B) | key len (uvarint) | key | value (remainder) |
//	+-----------+-------------------+-----+-------------------+
//
// A delete carries no value bytes.

// encodeOp returns the WAL payload for an operation of the given kind.
func encodeOp(kind byte, key, value []byte) []byte {
	buf := make([]byte, 0, 1+binary.MaxVarintLen64+len(key)+len(value))
	buf = append(buf, kind)
	buf = binary.AppendUvarint(buf, uint64(len(key)))
	buf = append(buf, key...)
	buf = append(buf, value...)
	return buf
}

// decodeOp parses a payload produced by encodeOp. The returned slices alias
// payload.
func decodeOp(payload []byte) (kind byte, key, value []byte, err error) {
	if len(payload) < 1 {
		return 0, nil, nil, errBadOp
	}
	kind, rest := payload[0], payload[1:]
	if kind != opPut && kind != opDelete {
		return 0, nil, nil, errBadOp
	}
	n, w := binary.Uvarint(rest)
	if w <= 0 || n > uint64(len(rest)-w) {
		return 0, nil, nil, errBadOp
	}
	rest = rest[w:]
	key, value = rest[:n], rest[n:]
	if kind == opDelete && len(value) != 0 {
		return 0, nil, nil, errBadOp
	}
	return kind, key, value, nil
}
