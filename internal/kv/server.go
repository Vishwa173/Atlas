package kv

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/Vishwa173/Atlas/internal/raft"
	"github.com/Vishwa173/Atlas/internal/storage"
)

var (
	// ErrWrongLeader means the node is not the leader, or lost leadership
	// before the request committed. The client should try another node.
	ErrWrongLeader = errors.New("kv: not the leader")
	// ErrTimeout means the request did not commit in time. It may still
	// commit later; a client retrying with the same Seq is applied once.
	ErrTimeout = errors.New("kv: request timed out")
	// ErrStopped means the server has been closed.
	ErrStopped = errors.New("kv: server stopped")
)

// Config configures a Server. Zero fields take defaults.
type Config struct {
	Raft raft.Config
	// RequestTimeout bounds how long Submit waits for a request to commit
	// and apply. Default: 1 s.
	RequestTimeout time.Duration
	// LogReads sends every Get through the Raft log like a write, instead
	// of serving it locally after a ReadIndex round. Both are linearizable;
	// it exists to compare the two.
	LogReads bool
	// CompactEntries, if positive, discards the Raft log through the
	// applied index each time that many entries have been applied since the
	// last time, after making the DB durable through it. A peer that then
	// needs discarded entries is sent the leader's DB instead. Default: 0,
	// never.
	CompactEntries uint64
}

// Server is one node of the replicated key-value service. It proposes each
// write to Raft, applies committed writes to its DB in log order, and
// answers a write once the entry holding it is applied. A Get is served from
// the local DB once the node has confirmed its leadership through
// Raft.ReadIndex and applied everything committed before the read began.
//
// Every node applies every committed entry, but only the leader answers
// clients: a follower's Submit returns ErrWrongLeader.
//
// The server owns its DB. A follower too far behind the leader's compacted
// log receives the leader's DB as a snapshot and replaces its own with it.
type Server struct {
	rf      *raft.Raft
	dir     string
	opts    storage.Options
	applyCh chan raft.ApplyMsg

	// stateMu is held by applyLoop while it changes the state machine, and
	// by openSnapshot, which so sees the DB exactly as of sm.applied. sm is
	// otherwise used only by applyLoop.
	stateMu sync.Mutex
	sm      *stateMachine

	// dbMu guards db, which applyLoop replaces when it installs a snapshot.
	dbMu sync.RWMutex
	db   *storage.DB

	// recvMu guards recv, the snapshot being received from a leader.
	recvMu sync.Mutex
	recv   *snapshotReceiver

	timeout  time.Duration
	logReads bool
	wg       sync.WaitGroup

	// compactEntries is Config.CompactEntries; compacted is the index the
	// Raft log was last compacted through, or where applying began. Both
	// are used only by applyLoop.
	compactEntries uint64
	compacted      uint64

	quit  chan struct{}
	close sync.Once

	mu sync.Mutex
	// waiters holds the requests this node proposed that are not yet
	// applied, by log index.
	waiters map[uint64]*waiter
	// applied is the index of the last entry applied to the DB.
	applied uint64
	// snapshots counts the snapshots installed from a leader.
	snapshots int
	// reads holds Gets waiting for applied to reach their read index.
	reads []readWaiter
	// err, once set, is returned by every later Submit: ErrStopped after
	// Close, or the failure that stopped the apply loop.
	err error
}

// waiter is a Submit call waiting for the entry it proposed at some index
// in term to be applied.
type waiter struct {
	term uint64
	done chan Result // buffered, receives exactly one Result
}

// readWaiter is a Get waiting for the DB to reflect the log through index.
type readWaiter struct {
	index uint64
	done  chan error // buffered; receives nil once applied reaches index
}

// NewServer starts node me of an n-node service. Raft sends RPCs through t
// and keeps its state in p; applied requests go to the DB in dir, opened
// with opts, which the server keeps until Close. Snapshots are received
// beside it, in dir.snap. The caller must route peers' RPCs to Raft().
func NewServer(me, n int, t raft.Transport, p raft.Persister, dir string, opts storage.Options, cfg Config) (*Server, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := recoverSnapshotDirs(dir); err != nil {
		return nil, err
	}
	db, err := storage.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	sm, err := newStateMachine(db)
	if err != nil {
		db.Close()
		return nil, err
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = time.Second
	}
	s := &Server{
		dir:      dir,
		opts:     opts,
		sm:       sm,
		db:       db,
		applyCh:  make(chan raft.ApplyMsg),
		timeout:  cfg.RequestTimeout,
		logReads: cfg.LogReads,

		compactEntries: cfg.CompactEntries,
		compacted:      sm.applied,

		quit:    make(chan struct{}),
		waiters: make(map[uint64]*waiter),
		applied: sm.applied,
	}
	cfg.Raft.Snapshotter = snapshotter{s}
	s.rf, err = raft.New(me, n, t, p, cfg.Raft, s.applyCh)
	if err != nil {
		db.Close()
		return nil, err
	}
	s.wg.Go(s.applyLoop)
	return s, nil
}

// Status describes a server's view of the cluster.
type Status struct {
	Term      uint64
	IsLeader  bool
	Applied   uint64 // index of the last log entry applied to the DB
	Snapshots int    // snapshots installed from a leader since the server started
}

// Status returns the server's current term, whether it believes it is the
// leader, how far it has applied the log, and how many snapshots it has
// installed.
func (s *Server) Status() Status {
	term, isLeader := s.rf.State()
	s.mu.Lock()
	defer s.mu.Unlock()
	return Status{Term: term, IsLeader: isLeader, Applied: s.applied, Snapshots: s.snapshots}
}

// LocalGet reads key from this node's own DB, bypassing Raft: the value may
// be stale, or missing on a follower that has not caught up. It is for
// tests and debugging; clients use Submit.
func (s *Server) LocalGet(key []byte) ([]byte, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Get(key)
}

// Raft returns the server's Raft node, which handles RPCs from its peers.
func (s *Server) Raft() *raft.Raft {
	return s.rf
}

// Submit proposes op and waits until it is applied, returning the value for
// a Get. It fails with ErrWrongLeader if this node is not the leader or the
// entry is replaced by another leader's, ErrTimeout if it is not applied
// within the request timeout or ctx ends first, ErrNoKey for a Get of a
// missing key, and ErrReservedKey for a key starting with 0x00.
func (s *Server) Submit(ctx context.Context, op Op) ([]byte, error) {
	if !op.Kind.valid() {
		return nil, fmt.Errorf("kv: invalid op kind %d", op.Kind)
	}
	if len(op.Key) > 0 && op.Key[0] == 0 {
		return nil, ErrReservedKey
	}
	if op.Kind == OpGet && !s.logReads {
		return s.read(ctx, op.Key)
	}
	if op.Kind != OpPut && op.Kind != OpAppend {
		op.Value = nil
	}
	cmd := encodeOp(op)

	// Hold mu from Start until the waiter is registered: the entry can be
	// applied as soon as Start returns, and applyLoop takes mu to find it.
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return nil, s.err
	}
	index, term, isLeader := s.rf.Start(cmd)
	if !isLeader {
		s.mu.Unlock()
		return nil, ErrWrongLeader
	}
	// A waiter already at index was proposed in an earlier term and its
	// entry has been cut from the log, or Start would not reuse the index.
	if old, ok := s.waiters[index]; ok {
		old.done <- Result{Err: ErrWrongLeader}
	}
	w := &waiter{term: term, done: make(chan Result, 1)}
	s.waiters[index] = w
	s.mu.Unlock()

	timer := time.NewTimer(s.timeout)
	defer timer.Stop()
	select {
	case r := <-w.done:
		return r.Value, r.Err
	case <-timer.C:
	case <-ctx.Done():
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.waiters[index] == w {
		delete(s.waiters, index)
		return nil, ErrTimeout
	}
	// The result arrived while the timeout fired.
	r := <-w.done
	return r.Value, r.Err
}

// applyLoop applies each committed entry Raft delivers and answers the
// waiter for its index, if this node proposed it. Every compactEntries
// entries it makes the DB durable and then lets Raft discard its log
// through the applied index, in that order: if the log went first, a crash
// in between could lose entries that were in neither.
func (s *Server) applyLoop() {
	for {
		var msg raft.ApplyMsg
		select {
		case msg = <-s.applyCh:
		case <-s.quit:
			return
		}
		if msg.Snapshot {
			if !s.applySnapshot(msg) {
				return
			}
			continue
		}
		s.stateMu.Lock()
		res, err := s.sm.apply(msg.Index, msg.Command)
		s.stateMu.Unlock()

		s.mu.Lock()
		if err != nil {
			s.failLocked(fmt.Errorf("kv: apply stopped: %w", err))
			s.mu.Unlock()
			return
		}
		s.applied = msg.Index
		s.wakeReadsLocked()
		if w, ok := s.waiters[msg.Index]; ok {
			delete(s.waiters, msg.Index)
			if msg.Term != w.term {
				// Another leader's entry took the index.
				res = Result{Err: ErrWrongLeader}
			}
			w.done <- res
		}
		s.mu.Unlock()

		if s.compactEntries > 0 && msg.Index >= s.compacted+s.compactEntries {
			s.stateMu.Lock()
			index, err := s.sm.checkpoint()
			s.stateMu.Unlock()
			if err != nil {
				s.mu.Lock()
				s.failLocked(fmt.Errorf("kv: checkpoint: %w", err))
				s.mu.Unlock()
				return
			}
			s.rf.Compact(index)
			s.compacted = index
		}
	}
}

// applySnapshot installs the snapshot msg announces and reports the outcome
// to Raft. It reports false if the server can no longer apply entries. A
// missing snapshot is not such a failure: one being received replaced it,
// and the leader will send it again.
func (s *Server) applySnapshot(msg raft.ApplyMsg) bool {
	s.stateMu.Lock()
	err := s.installSnapshot(msg.Index)
	s.stateMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	defer func() { msg.Installed <- err }()
	if errors.Is(err, errNoSnapshot) {
		return true
	}
	if err != nil {
		s.failLocked(fmt.Errorf("kv: install snapshot: %w", err))
		return false
	}
	s.applied = msg.Index
	s.compacted = msg.Index
	s.snapshots++
	s.wakeReadsLocked()
	// Entries through the snapshot's index will not be delivered. Their
	// requests committed on the leader that sent it, or were replaced
	// there; this node cannot tell which, so it reports a lost leadership
	// and the client retries, which deduplication makes safe.
	for index, w := range s.waiters {
		if index <= msg.Index {
			w.done <- Result{Err: ErrWrongLeader}
			delete(s.waiters, index)
		}
	}
	return true
}

// failLocked records err as the server's terminal error, if none is set,
// and fails every waiting request with it. Caller holds mu.
func (s *Server) failLocked(err error) {
	if s.err == nil {
		s.err = err
	}
	for index, w := range s.waiters {
		w.done <- Result{Err: s.err}
		delete(s.waiters, index)
	}
	for _, r := range s.reads {
		r.done <- s.err
	}
	s.reads = nil
}

// read serves a Get without a log entry: Raft confirms this node still
// leads and names a read index, the read waits until the DB reflects the
// log through that index, and then reads the DB directly. Every write
// committed before the read began is then visible, and the read takes
// effect between its call and its return, so it is linearizable.
func (s *Server) read(ctx context.Context, key []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	index, err := s.rf.ReadIndex(ctx)
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return nil, ErrWrongLeader
	case err != nil:
		return nil, ErrTimeout
	}

	s.mu.Lock()
	if s.err != nil {
		err := s.err
		s.mu.Unlock()
		return nil, err
	}
	if s.applied < index {
		r := readWaiter{index: index, done: make(chan error, 1)}
		s.reads = append(s.reads, r)
		s.mu.Unlock()
		select {
		case err := <-r.done:
			if err != nil {
				return nil, err
			}
		case <-ctx.Done():
			s.mu.Lock()
			s.reads = slices.DeleteFunc(s.reads, func(w readWaiter) bool { return w.done == r.done })
			s.mu.Unlock()
			return nil, ErrTimeout
		}
	} else {
		s.mu.Unlock()
	}

	v, err := s.LocalGet(key)
	switch {
	case err == nil:
		return v, nil
	case errors.Is(err, storage.ErrNotFound):
		return nil, ErrNoKey
	default:
		return nil, err
	}
}

// wakeReadsLocked releases the reads whose index has been applied. Caller
// holds mu.
func (s *Server) wakeReadsLocked() {
	s.reads = slices.DeleteFunc(s.reads, func(r readWaiter) bool {
		if r.index <= s.applied {
			r.done <- nil
			return true
		}
		return false
	})
}

// Close stops the server and its Raft node, fails pending requests with
// ErrStopped, and closes the DB. The caller should first stop routing RPCs
// to Raft(). Closing a server twice has no effect.
func (s *Server) Close() error {
	var err error
	s.close.Do(func() {
		// Refuse new requests first: Submit checks err and calls Start under
		// mu, so no Start reaches the node once it begins to stop.
		s.mu.Lock()
		if s.err == nil {
			s.err = ErrStopped
		}
		s.mu.Unlock()
		s.rf.Stop()
		close(s.quit)
		s.wg.Wait()
		s.mu.Lock()
		s.failLocked(ErrStopped)
		s.mu.Unlock()

		s.recvMu.Lock()
		s.discardReceiverLocked()
		s.recvMu.Unlock()
		s.dbMu.Lock()
		err = s.db.Close()
		s.dbMu.Unlock()
	})
	return err
}
