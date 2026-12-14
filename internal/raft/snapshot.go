package raft

import "errors"

// Snapshotter is the service's side of bringing a follower that needs
// entries the leader has compacted away up to date: the leader sends the
// service's state instead of the entries. Set Config.Snapshotter to enable
// it; without one, such a follower waits forever.
type Snapshotter interface {
	// OpenSnapshot returns the service's current state, which reflects
	// every entry through some index the service has applied, read as a
	// sequence of chunks. The leader calls it without holding any lock.
	OpenSnapshot() (SnapshotReader, error)

	// ReceiveChunk stores one chunk of the leader's snapshot through index.
	// Chunk 0 starts a new snapshot, discarding any earlier one not yet
	// installed; any other chunk must directly follow the last one stored
	// for the same index, or ReceiveChunk returns an error and the leader
	// starts over. Once the chunk with done set is stored, the snapshot is
	// complete and durable, ready for the ApplyMsg that installs it.
	ReceiveChunk(index, chunk uint64, data []byte, done bool) error
}

// SnapshotReader reads one snapshot of the service's state.
type SnapshotReader interface {
	// Index is the last entry the snapshot reflects.
	Index() uint64
	// Next returns the next chunk and whether it is the last.
	Next() (data []byte, done bool, err error)
	// Close releases the snapshot.
	Close()
}

// errSnapshotReplaced fails a received snapshot that a newer one replaced
// before the applier could install it.
var errSnapshotReplaced = errors.New("raft: snapshot replaced by a newer one")

// pendingSnapshot is a snapshot a follower received in full, waiting for
// the applier to have the service install it. started is set once the
// applier takes it; err is set and done closed once it is installed or has
// failed. All fields but done are guarded by the node's mu.
type pendingSnapshot struct {
	index, term uint64
	started     bool
	done        chan struct{}
	err         error
}
