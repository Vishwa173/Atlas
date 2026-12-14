package raft

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// memSnapshotter is a Snapshotter whose state is a list of chunks. As a
// leader it sends chunks as a snapshot through index; as a follower it
// records the chunks it receives, failing them with fail if set.
type memSnapshotter struct {
	index  uint64
	chunks [][]byte

	mu       sync.Mutex
	fail     error
	received [][]byte
	recvIdx  uint64
	complete bool
}

func (s *memSnapshotter) OpenSnapshot() (SnapshotReader, error) {
	return &sliceReader{index: s.index, chunks: s.chunks}, nil
}

func (s *memSnapshotter) ReceiveChunk(index, chunk uint64, data []byte, done bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return s.fail
	}
	if chunk == 0 {
		s.received, s.recvIdx, s.complete = nil, index, false
	}
	if index != s.recvIdx || chunk != uint64(len(s.received)) {
		return errors.New("chunk out of order")
	}
	s.received = append(s.received, slices.Clone(data))
	s.complete = done
	return nil
}

type sliceReader struct {
	index  uint64
	chunks [][]byte
	next   int
}

func (r *sliceReader) Index() uint64 { return r.index }

func (r *sliceReader) Next() ([]byte, bool, error) {
	c := r.chunks[r.next]
	r.next++
	return c, r.next == len(r.chunks), nil
}

func (r *sliceReader) Close() {}

// snapshotPipe delivers InstallSnapshot RPCs straight to a node.
type snapshotPipe struct {
	deadTransport
	to *Raft
}

func (p snapshotPipe) InstallSnapshot(_ context.Context, _ int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return p.to.HandleInstallSnapshot(args), nil
}

// startFollower runs node 1 of a 3-node cluster that never starts an
// election, with snap as its Snapshotter. Snapshot messages on the returned
// channel must be answered on Installed.
func startFollower(t *testing.T, snap Snapshotter) (*Raft, chan ApplyMsg) {
	t.Helper()
	applyCh := make(chan ApplyMsg)
	cfg := Config{ElectionTimeoutMin: time.Hour, Snapshotter: snap}
	rf, err := New(1, 3, deadTransport{}, NewMemPersister(), cfg, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rf.Stop)
	return rf, applyCh
}

func TestHandleInstallSnapshotStaleTerm(t *testing.T) {
	snap := &memSnapshotter{}
	rf := newIdleNode(t)
	rf.cfg.Snapshotter = snap
	rf.currentTerm = 5
	reply := rf.HandleInstallSnapshot(&InstallSnapshotArgs{Term: 4, LastIncludedIndex: 3, LastIncludedTerm: 4, Done: true})
	if reply.Success || reply.Term != 5 {
		t.Fatalf("reply = %+v, want failure at term 5", reply)
	}
	if len(snap.received) != 0 {
		t.Fatal("chunk from a stale leader was stored")
	}
}

func TestHandleInstallSnapshotCaughtUp(t *testing.T) {
	snap := &memSnapshotter{}
	rf := newIdleNode(t)
	rf.cfg.Snapshotter = snap
	rf.currentTerm, rf.log, rf.commitIndex = 2, logOf(1, 2, 2), 3
	reply := rf.HandleInstallSnapshot(&InstallSnapshotArgs{Term: 2, LeaderID: 2, LastIncludedIndex: 3, LastIncludedTerm: 2})
	if !reply.Success || !reply.CaughtUp {
		t.Fatalf("reply = %+v, want success and caught up", reply)
	}
	if len(snap.received) != 0 {
		t.Fatal("snapshot of committed entries was stored")
	}
	if rf.leaderID != 2 {
		t.Fatalf("leaderID = %d, want 2", rf.leaderID)
	}
}

func TestHandleInstallSnapshotChunks(t *testing.T) {
	snap := &memSnapshotter{}
	rf := newIdleNode(t)
	rf.cfg.Snapshotter = snap
	rf.currentTerm, rf.state = 1, Candidate

	reply := rf.HandleInstallSnapshot(&InstallSnapshotArgs{Term: 3, LeaderID: 2, LastIncludedIndex: 9, LastIncludedTerm: 3, Data: []byte("a")})
	if !reply.Success || reply.CaughtUp || reply.Term != 3 {
		t.Fatalf("reply = %+v, want success at term 3", reply)
	}
	if rf.state != Follower || rf.currentTerm != 3 || rf.leaderID != 2 {
		t.Fatalf("node is %v at term %d following %d, want follower of 2 at term 3", rf.state, rf.currentTerm, rf.leaderID)
	}
	if !slices.EqualFunc(snap.received, [][]byte{[]byte("a")}, slices.Equal) {
		t.Fatalf("stored %q", snap.received)
	}

	// A chunk the service refuses is not acknowledged.
	reply = rf.HandleInstallSnapshot(&InstallSnapshotArgs{Term: 3, LastIncludedIndex: 9, LastIncludedTerm: 3, Chunk: 5})
	if reply.Success {
		t.Fatal("out-of-order chunk acknowledged")
	}
	if rf.pendingSnapshot != nil {
		t.Fatal("snapshot pending before its last chunk")
	}
}

// TestInstallSnapshotLog checks what remains of a follower's log once a
// snapshot through index, of term, is installed (Figure 13, rules 6-7).
func TestInstallSnapshotLog(t *testing.T) {
	cases := []struct {
		name        string
		terms       []uint64
		index, term uint64
		want        []uint64 // terms after the new base
	}{
		{name: "matching entry keeps the tail", terms: []uint64{1, 1, 2, 2, 3}, index: 3, term: 2, want: []uint64{2, 3}},
		{name: "matching last entry", terms: []uint64{1, 1, 2}, index: 3, term: 2},
		{name: "conflicting entry", terms: []uint64{1, 1, 2, 2, 3}, index: 3, term: 4},
		{name: "log ends before the snapshot", terms: []uint64{1, 1}, index: 5, term: 2},
		{name: "empty log", index: 5, term: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := NewMemPersister()
			rf := newIdleNodeFrom(t, p)
			rf.currentTerm, rf.votedFor = 4, 2
			rf.log = logOf(tc.terms...)
			rf.commitIndex, rf.lastApplied = 1, 1

			rf.installSnapshot(tc.index, tc.term)

			if b := rf.base(); b.Index != tc.index || b.Term != tc.term {
				t.Fatalf("base = %d/%d, want %d/%d", b.Index, b.Term, tc.index, tc.term)
			}
			if got := termsOf(rf.log); !slices.Equal(got, tc.want) {
				t.Fatalf("log terms after base = %v, want %v", got, tc.want)
			}
			if rf.commitIndex != tc.index || rf.lastApplied != tc.index {
				t.Fatalf("commitIndex %d lastApplied %d, want %d", rf.commitIndex, rf.lastApplied, tc.index)
			}
			if rf.durableIndex != rf.lastEntry().Index {
				t.Fatalf("durableIndex = %d, want %d", rf.durableIndex, rf.lastEntry().Index)
			}
			state, log, err := p.Load()
			if err != nil {
				t.Fatal(err)
			}
			if state.Term != 4 || state.VotedFor != 2 {
				t.Fatalf("saved state %+v, want term 4 vote 2", state)
			}
			if !slices.EqualFunc(log, rf.log, func(a, b Entry) bool { return a.Index == b.Index && a.Term == b.Term }) {
				t.Fatalf("saved log %v, want %v", log, rf.log)
			}
		})
	}
}

// TestSendSnapshot sends a three-chunk snapshot from a leader whose log is
// compacted past a follower's, and checks that the follower's service gets
// every chunk and the install message, that its log restarts at the
// snapshot, and that the leader then counts the follower as matching.
func TestSendSnapshot(t *testing.T) {
	chunks := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	leader := compactedNode(t, 4, 1, 1, 2, 2, 2)
	leader.state = Leader
	leader.cfg.Snapshotter = &memSnapshotter{index: 4, chunks: chunks}
	leader.nextIndex[1] = 1

	fsnap := &memSnapshotter{}
	follower, applyCh := startFollower(t, fsnap)
	leader.transport = snapshotPipe{to: follower}

	installed := make(chan ApplyMsg, 1)
	go func() {
		m := <-applyCh
		m.Installed <- nil
		installed <- m
	}()
	leader.snapshotting[1] = true
	leader.sendSnapshot(1, 2)

	select {
	case m := <-installed:
		if !m.Snapshot || m.Index != 4 || m.Term != 2 {
			t.Fatalf("follower applied %+v, want snapshot through 4 of term 2", m)
		}
	default:
		t.Fatal("follower never installed the snapshot")
	}
	if !slices.EqualFunc(fsnap.received, chunks, slices.Equal) || !fsnap.complete {
		t.Fatalf("follower stored %q, complete %v", fsnap.received, fsnap.complete)
	}
	follower.mu.Lock()
	base, applied, term := follower.base(), follower.lastApplied, follower.currentTerm
	follower.mu.Unlock()
	if base.Index != 4 || base.Term != 2 || applied != 4 || term != 2 {
		t.Fatalf("follower base %d/%d, applied %d, term %d", base.Index, base.Term, applied, term)
	}
	if leader.matchIndex[1] != 4 || leader.nextIndex[1] != 5 {
		t.Fatalf("leader matchIndex %d nextIndex %d, want 4 and 5", leader.matchIndex[1], leader.nextIndex[1])
	}
	if leader.snapshotting[1] {
		t.Fatal("leader still marks the follower as receiving a snapshot")
	}
}

// TestSendSnapshotRejected checks that a leader stops sending a snapshot
// the follower refuses, without counting the follower as matching.
func TestSendSnapshotRejected(t *testing.T) {
	leader := compactedNode(t, 4, 1, 1, 2, 2, 2)
	leader.state = Leader
	leader.cfg.Snapshotter = &memSnapshotter{index: 4, chunks: [][]byte{[]byte("a"), []byte("b")}}
	leader.nextIndex[1] = 1
	follower, _ := startFollower(t, &memSnapshotter{fail: errors.New("disk full")})
	leader.transport = snapshotPipe{to: follower}

	leader.sendSnapshot(1, 2)
	if leader.matchIndex[1] != 0 || leader.nextIndex[1] != 1 {
		t.Fatalf("leader matchIndex %d nextIndex %d after a refused snapshot", leader.matchIndex[1], leader.nextIndex[1])
	}
}

// TestPendingSnapshotReplaced completes two snapshots while the applier is
// busy delivering an entry, so the first is replaced before it can be
// installed. Its sender must get a failure rather than wait forever, and
// the second must still be installed.
func TestPendingSnapshotReplaced(t *testing.T) {
	follower, applyCh := startFollower(t, &memSnapshotter{})
	// Commit entries 1 and 2 and take entry 1: the applier is then blocked
	// delivering entry 2, the rest of its batch.
	follower.HandleAppendEntries(&AppendEntriesArgs{Term: 1, Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}, LeaderCommit: 2})
	if m := <-applyCh; m.Snapshot || m.Index != 1 {
		t.Fatalf("applied %+v, want entry 1", m)
	}

	send := func(index uint64) <-chan *InstallSnapshotReply {
		ch := make(chan *InstallSnapshotReply, 1)
		go func() {
			ch <- follower.HandleInstallSnapshot(&InstallSnapshotArgs{Term: 1, LastIncludedIndex: index, LastIncludedTerm: 1, Done: true})
		}()
		return ch
	}
	pending := func() uint64 {
		follower.mu.Lock()
		defer follower.mu.Unlock()
		if p := follower.pendingSnapshot; p != nil {
			return p.index
		}
		return 0
	}
	waitPending := func(index uint64) {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Second); pending() != index; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("snapshot through %d never pending", index)
			}
		}
	}

	first := send(5)
	waitPending(5)
	second := send(6)
	waitPending(6)
	select {
	case r := <-first:
		if r.Success {
			t.Fatal("replaced snapshot reported installed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sender of the replaced snapshot still waiting")
	}

	if m := <-applyCh; m.Snapshot || m.Index != 2 {
		t.Fatalf("applied %+v, want entry 2", m)
	}
	m := <-applyCh
	if !m.Snapshot || m.Index != 6 {
		t.Fatalf("applied %+v, want snapshot through 6", m)
	}
	m.Installed <- nil
	if r := <-second; !r.Success {
		t.Fatal("second snapshot not reported installed")
	}
}
