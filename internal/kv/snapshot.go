package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/Vishwa173/Atlas/internal/raft"
	"github.com/Vishwa173/Atlas/internal/storage"
	"github.com/Vishwa173/Atlas/internal/wal"
)

// A snapshot is the DB's live key-value pairs as of one applied index, read
// through a storage snapshot so writes applied meanwhile are invisible. It
// travels in chunks of about snapshotChunkBytes, each a run of
// uvarint key length | key | uvarint value length | value. The follower
// writes the pairs into a fresh DB beside its own and swaps it in by
// renaming directories:
//
//	dir       the live DB
//	dir.snap  a snapshot being received, or received in full
//	dir.old   the replaced DB, while the swap is in progress
const snapshotChunkBytes = 1 << 20

var (
	errSnapshotChunk = errors.New("kv: snapshot chunk out of order")
	errNoSnapshot    = errors.New("kv: no complete snapshot to install")
	errBadChunk      = errors.New("kv: malformed snapshot chunk")
)

// snapshotReader reads a snapshot of the DB through it, an iterator over
// snap. The applied index is left out: the follower stores index itself,
// since the DB's stored value can trail it (see checkpoint).
type snapshotReader struct {
	index uint64
	snap  *storage.Snapshot
	it    *storage.Iterator
	valid bool // it is positioned on a pair not yet sent
}

func newSnapshotReader(db *storage.DB, index uint64) (*snapshotReader, error) {
	snap, err := db.NewSnapshot()
	if err != nil {
		return nil, err
	}
	it, err := snap.NewIterator(storage.Range{})
	if err != nil {
		snap.Release()
		return nil, err
	}
	return &snapshotReader{index: index, snap: snap, it: it, valid: it.First()}, nil
}

func (r *snapshotReader) Index() uint64 { return r.index }

func (r *snapshotReader) Next() ([]byte, bool, error) {
	var chunk []byte
	for r.valid && len(chunk) < snapshotChunkBytes {
		if k := r.it.Key(); string(k) != appliedKey {
			chunk = binary.AppendUvarint(chunk, uint64(len(k)))
			chunk = append(chunk, k...)
			v := r.it.Value()
			chunk = binary.AppendUvarint(chunk, uint64(len(v)))
			chunk = append(chunk, v...)
		}
		r.valid = r.it.Next()
	}
	if !r.valid {
		if err := r.it.Err(); err != nil {
			return nil, false, err
		}
	}
	return chunk, !r.valid, nil
}

func (r *snapshotReader) Close() {
	r.it.Close()
	r.snap.Release()
}

// decodeChunk returns the batch that writes chunk's pairs.
func decodeChunk(chunk []byte) (*storage.Batch, error) {
	b := storage.NewBatch()
	for len(chunk) > 0 {
		var kv [2][]byte
		for i := range kv {
			n, w := binary.Uvarint(chunk)
			if w <= 0 || n > uint64(len(chunk)-w) {
				return nil, errBadChunk
			}
			kv[i], chunk = chunk[w:w+int(n)], chunk[w+int(n):]
		}
		b.Put(kv[0], kv[1])
	}
	return b, nil
}

// snapshotReceiver collects one snapshot from a leader into dir.snap.
type snapshotReceiver struct {
	index    uint64
	next     uint64      // chunk expected next
	db       *storage.DB // nil once complete
	complete bool
}

// receiveChunk implements raft.Snapshotter on the follower side.
func (s *Server) receiveChunk(index, chunk uint64, data []byte, done bool) error {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	if chunk == 0 {
		s.discardReceiverLocked()
		if err := os.RemoveAll(s.dir + ".snap"); err != nil {
			return err
		}
		db, err := storage.Open(s.dir+".snap", s.opts)
		if err != nil {
			return err
		}
		s.recv = &snapshotReceiver{index: index, db: db}
	}
	r := s.recv
	if r == nil || r.complete || r.index != index || r.next != chunk {
		return errSnapshotChunk
	}
	b, err := decodeChunk(data)
	if err == nil {
		err = r.db.Write(b)
	}
	if err == nil && done {
		b = storage.NewBatch()
		b.Put([]byte(appliedKey), binary.BigEndian.AppendUint64(nil, index))
		err = r.db.Write(b)
		if err == nil {
			err = r.db.Close() // syncs the log; tables are synced when written
			r.db = nil
		}
		r.complete = err == nil
	}
	if err != nil {
		s.discardReceiverLocked()
		return err
	}
	r.next++
	return nil
}

// discardReceiverLocked abandons the snapshot being received, if any.
// Caller holds recvMu.
func (s *Server) discardReceiverLocked() {
	if s.recv != nil && s.recv.db != nil {
		s.recv.db.Close()
	}
	s.recv = nil
}

// installSnapshot replaces the DB with the snapshot through index received
// in full, and reloads the state machine from it. Caller is applyLoop,
// holding stateMu. An error other than errNoSnapshot leaves the server
// without a usable DB.
func (s *Server) installSnapshot(index uint64) error {
	// recvMu is held until dir.snap has moved into place, so a new
	// snapshot's first chunk cannot remove it during the swap.
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	r := s.recv
	if r == nil || !r.complete || r.index != index {
		return errNoSnapshot
	}
	s.recv = nil

	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.db.Close(); err != nil {
		return err
	}
	if err := swapInSnapshot(s.dir); err != nil {
		return err
	}
	db, err := storage.Open(s.dir, s.opts)
	if err != nil {
		return err
	}
	sm, err := newStateMachine(db)
	if err != nil {
		db.Close()
		return err
	}
	if sm.applied != index {
		db.Close()
		return fmt.Errorf("kv: installed snapshot reflects %d, want %d", sm.applied, index)
	}
	s.db, s.sm = db, sm
	os.RemoveAll(s.dir + ".old")
	return nil
}

// swapInSnapshot makes dir.snap the live DB dir: dir moves to dir.old, then
// dir.snap to dir, and the parent directory is synced so both renames are
// durable. recoverSnapshotDirs finishes or undoes a swap a crash cut short.
func swapInSnapshot(dir string) error {
	if err := os.Rename(dir, dir+".old"); err != nil {
		return err
	}
	if err := os.Rename(dir+".snap", dir); err != nil {
		return err
	}
	return wal.SyncDir(filepath.Dir(dir))
}

// recoverSnapshotDirs restores the invariant that dir is the live DB after
// a crash. If dir.old exists, a swap was under way and dir.snap was already
// complete: finish it if dir is missing, and drop dir.old. Any dir.snap left
// over is a snapshot not yet installed, which the leader will send again.
func recoverSnapshotDirs(dir string) error {
	old, snap := dir+".old", dir+".snap"
	if exists(old) {
		if !exists(dir) {
			if err := os.Rename(snap, dir); err != nil {
				return err
			}
		}
		if err := os.RemoveAll(old); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(snap); err != nil {
		return err
	}
	return wal.SyncDir(filepath.Dir(dir))
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return !errors.Is(err, fs.ErrNotExist)
}

// snapshotter adapts a Server to raft.Snapshotter without exporting its
// methods.
type snapshotter struct{ s *Server }

func (a snapshotter) OpenSnapshot() (raft.SnapshotReader, error) { return a.s.openSnapshot() }

func (a snapshotter) ReceiveChunk(index, chunk uint64, data []byte, done bool) error {
	return a.s.receiveChunk(index, chunk, data, done)
}

// openSnapshot implements raft.Snapshotter on the leader side. Holding
// stateMu, it sees the DB between two applied entries, so the snapshot
// reflects exactly the entries through sm.applied.
func (s *Server) openSnapshot() (raft.SnapshotReader, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return newSnapshotReader(s.db, s.sm.applied)
}
