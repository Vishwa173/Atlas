package kv

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Vishwa173/Atlas/internal/storage"
)

var (
	// ErrNoKey is the result of a Get for a key that has no value.
	ErrNoKey = errors.New("kv: no such key")
	// ErrReservedKey is the result of an Op whose key starts with 0x00. That
	// prefix is reserved for the service's own state.
	ErrReservedKey = errors.New("kv: key uses the reserved 0x00 prefix")

	errBadState = errors.New("kv: malformed state in storage")
)

// The service keeps its own state in the same DB as user data, under keys
// that start with 0x00, so that it is updated in the same atomic batch as the
// data it describes.
const (
	// appliedKey holds the index of the last log entry whose effects are in
	// the DB, as an 8-byte big-endian integer.
	appliedKey = "\x00raft/applied"
	// clientPrefix followed by an 8-byte big-endian client ID holds the Seq
	// of that client's last applied write.
	clientPrefix = "\x00kv/client/"
	// clientEnd is the first key after every key starting with clientPrefix:
	// the prefix with its last byte, '/', incremented to '0'.
	clientEnd = "\x00kv/client0"
)

// Result is the outcome of applying an Op. Value is set for a Get that found
// its key. Err is ErrNoKey or ErrReservedKey, never a storage failure.
type Result struct {
	Value []byte
	Err   error
}

// stateMachine applies committed log entries to a DB. Every node runs one
// over the same sequence of entries and so reaches the same state. It is not
// safe for concurrent use: entries must be applied one at a time, in order.
type stateMachine struct {
	db *storage.DB

	// applied is the index of the last entry applied. It can be ahead of the
	// value stored under appliedKey, because entries that change nothing
	// (no-ops, Gets, duplicates) are not written; applying them again after
	// a restart is harmless.
	applied uint64
	// lastSeq caches the stored client table: client ID to the Seq of its
	// last applied write.
	lastSeq map[uint64]uint64
}

// newStateMachine loads the applied index and client table stored in db.
func newStateMachine(db *storage.DB) (*stateMachine, error) {
	sm := &stateMachine{db: db, lastSeq: make(map[uint64]uint64)}

	v, err := db.Get([]byte(appliedKey))
	switch {
	case err == nil:
		if len(v) != 8 {
			return nil, errBadState
		}
		sm.applied = binary.BigEndian.Uint64(v)
	case errors.Is(err, storage.ErrNotFound):
	default:
		return nil, err
	}

	it, err := db.NewIterator(storage.Range{Start: []byte(clientPrefix), End: []byte(clientEnd)})
	if err != nil {
		return nil, err
	}
	for ok := it.First(); ok; ok = it.Next() {
		k, v := it.Key(), it.Value()
		if len(k) != len(clientPrefix)+8 || len(v) != 8 {
			it.Close()
			return nil, errBadState
		}
		sm.lastSeq[binary.BigEndian.Uint64(k[len(clientPrefix):])] = binary.BigEndian.Uint64(v)
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	return sm, nil
}

// apply applies the committed entry at index, whose command is cmd, and
// returns the result for the client that submitted it.
//
// Entries at or below the applied index are already reflected in the DB;
// Raft delivers them again after a restart, and apply skips them. Otherwise
// index must directly follow the applied index. A nil cmd is a leader's
// no-op. A write whose Seq is not above its client's last applied Seq is a
// retry of a request already applied, and changes nothing.
//
// The returned error is a storage failure or a malformed command. Either
// means this node can no longer apply entries correctly.
func (sm *stateMachine) apply(index uint64, cmd []byte) (Result, error) {
	if index <= sm.applied {
		return Result{}, nil
	}
	if index != sm.applied+1 {
		return Result{}, fmt.Errorf("kv: entry %d applied after %d", index, sm.applied)
	}
	if cmd == nil {
		sm.applied = index
		return Result{}, nil
	}
	op, err := decodeOp(cmd)
	if err != nil {
		return Result{}, fmt.Errorf("kv: entry %d: %w", index, err)
	}
	if len(op.Key) > 0 && op.Key[0] == 0 {
		sm.applied = index
		return Result{Err: ErrReservedKey}, nil
	}

	if op.Kind == OpGet {
		v, err := sm.db.Get(op.Key)
		switch {
		case err == nil:
			sm.applied = index
			return Result{Value: v}, nil
		case errors.Is(err, storage.ErrNotFound):
			sm.applied = index
			return Result{Err: ErrNoKey}, nil
		default:
			return Result{}, err
		}
	}

	if op.Seq <= sm.lastSeq[op.ClientID] {
		sm.applied = index
		return Result{}, nil
	}
	b := storage.NewBatch()
	switch op.Kind {
	case OpPut:
		b.Put(op.Key, op.Value)
	case OpDelete:
		b.Delete(op.Key)
	case OpAppend:
		v, err := sm.db.Get(op.Key)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return Result{}, err
		}
		b.Put(op.Key, append(v, op.Value...))
	}
	b.Put(clientKey(op.ClientID), binary.BigEndian.AppendUint64(nil, op.Seq))
	b.Put([]byte(appliedKey), binary.BigEndian.AppendUint64(nil, index))
	if err := sm.db.Write(b); err != nil {
		return Result{}, err
	}
	sm.lastSeq[op.ClientID] = op.Seq
	sm.applied = index
	return Result{}, nil
}

// checkpoint makes the DB durable through the applied index and returns it,
// so the Raft log through that index can be discarded. It first stores the
// index itself: entries that change nothing do not, so the stored value can
// trail it, and a restart from a log compacted past the stored value would
// find a gap.
func (sm *stateMachine) checkpoint() (uint64, error) {
	b := storage.NewBatch()
	b.Put([]byte(appliedKey), binary.BigEndian.AppendUint64(nil, sm.applied))
	if err := sm.db.Write(b); err != nil {
		return 0, err
	}
	if err := sm.db.Sync(); err != nil {
		return 0, err
	}
	return sm.applied, nil
}

func clientKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(clientPrefix), id)
}
