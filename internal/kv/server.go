package kv

import (
	"context"
	"errors"
	"fmt"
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
}

// Server is one node of the replicated key-value service. It proposes each
// client request to Raft, applies committed requests to its DB in log
// order, and answers a request once the entry holding it is applied.
//
// Every node applies every committed entry, but only the leader answers
// clients: a follower's Submit returns ErrWrongLeader.
type Server struct {
	rf      *raft.Raft
	sm      *stateMachine // used only by applyLoop
	applyCh chan raft.ApplyMsg
	timeout time.Duration
	wg      sync.WaitGroup
	quit    chan struct{}
	close   sync.Once

	mu sync.Mutex
	// waiters holds the requests this node proposed that are not yet
	// applied, by log index.
	waiters map[uint64]*waiter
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

// NewServer starts node me of an n-node service. Raft sends RPCs through t
// and keeps its state in p; applied requests go to db, which must stay open
// until Close returns and is not closed by it. The caller must route peers'
// RPCs to Raft().
func NewServer(me, n int, t raft.Transport, p raft.Persister, db *storage.DB, cfg Config) (*Server, error) {
	sm, err := newStateMachine(db)
	if err != nil {
		return nil, err
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = time.Second
	}
	s := &Server{
		sm:      sm,
		applyCh: make(chan raft.ApplyMsg),
		timeout: cfg.RequestTimeout,
		quit:    make(chan struct{}),
		waiters: make(map[uint64]*waiter),
	}
	s.rf, err = raft.New(me, n, t, p, cfg.Raft, s.applyCh)
	if err != nil {
		return nil, err
	}
	s.wg.Go(s.applyLoop)
	return s, nil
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
// waiter for its index, if this node proposed it.
func (s *Server) applyLoop() {
	for {
		var msg raft.ApplyMsg
		select {
		case msg = <-s.applyCh:
		case <-s.quit:
			return
		}
		res, err := s.sm.apply(msg.Index, msg.Command)

		s.mu.Lock()
		if err != nil {
			s.failLocked(fmt.Errorf("kv: apply stopped: %w", err))
			s.mu.Unlock()
			return
		}
		if w, ok := s.waiters[msg.Index]; ok {
			delete(s.waiters, msg.Index)
			if msg.Term != w.term {
				// Another leader's entry took the index.
				res = Result{Err: ErrWrongLeader}
			}
			w.done <- res
		}
		s.mu.Unlock()
	}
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
}

// Close stops the server and its Raft node and fails pending requests with
// ErrStopped. The caller should first stop routing RPCs to Raft(). It does
// not close the DB. Closing a server twice has no effect.
func (s *Server) Close() {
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
	})
}
