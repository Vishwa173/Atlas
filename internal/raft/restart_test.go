package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestRestartKeepsVote(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	if reply := rf.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 1}); !reply.VoteGranted {
		t.Fatal("first vote in term 5 refused")
	}

	// After a restart the node must remember it already voted in term 5.
	rf = newIdleNodeFrom(t, p)
	if rf.currentTerm != 5 || rf.votedFor != 1 {
		t.Fatalf("restarted with term %d votedFor %d, want 5 and 1", rf.currentTerm, rf.votedFor)
	}
	if reply := rf.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2}); reply.VoteGranted {
		t.Fatal("voted twice in term 5 across a restart")
	}
}

// deadTransport reaches no peer: every RPC fails.
type deadTransport struct{}

func (deadTransport) RequestVote(context.Context, int, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errors.New("unreachable")
}

func (deadTransport) AppendEntries(context.Context, int, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errors.New("unreachable")
}

func TestRestartKeepsOwnVote(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	rf.transport = deadTransport{}
	rf.mu.Lock()
	rf.startElection() // term 1, votes for itself
	rf.mu.Unlock()
	rf.wg.Wait()

	// Restarted, it must not vote for another candidate in term 1.
	rf = newIdleNodeFrom(t, p)
	if reply := rf.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: 2}); reply.VoteGranted {
		t.Fatal("candidate voted for a rival in its own term after a restart")
	}
}

func TestRestartKeepsLeaderEntries(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	rf.state, rf.currentTerm = Leader, 1
	rf.Start([]byte("x"))
	rf.Start([]byte("y"))

	rf = newIdleNodeFrom(t, p)
	if got := termsOf(rf.log); !slices.Equal(got, []uint64{1, 1}) || string(rf.log[2].Command) != "y" {
		t.Fatalf("restarted leader's log = %+v, want x and y in term 1", rf.log)
	}
}

func TestRestartKeepsTerm(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	// A heartbeat from a later term moves the node to that term, without a
	// vote; a restart must not take it back.
	rf.HandleAppendEntries(&AppendEntriesArgs{Term: 7, LeaderID: 2})
	rf = newIdleNodeFrom(t, p)
	if reply := rf.HandleAppendEntries(&AppendEntriesArgs{Term: 6, LeaderID: 1}); reply.Success || reply.Term != 7 {
		t.Fatalf("restarted node accepted a term-6 leader: %+v", reply)
	}
}

func TestRestartKeepsLog(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	rf.currentTerm = 2
	rf.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: 1, Entries: entriesFrom(1, 1, 1, 2), LeaderCommit: 1})
	// A conflict replaces entries 2..3.
	rf.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entriesFrom(2, 3)})
	want := slices.Clone(rf.log)

	rf = newIdleNodeFrom(t, p)
	if !slices.EqualFunc(rf.log, want, func(a, b Entry) bool {
		return a.Index == b.Index && a.Term == b.Term && string(a.Command) == string(b.Command)
	}) {
		t.Fatalf("restarted log = %+v, want %+v", rf.log, want)
	}
	if rf.commitIndex != 0 || rf.lastApplied != 0 || rf.state != Follower {
		t.Fatalf("restarted with commit %d applied %d state %v, want 0, 0, follower",
			rf.commitIndex, rf.lastApplied, rf.state)
	}
}

func TestRestartFollower(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader()
	c.one([]byte("a"), 3)

	follower := (leader + 1) % 3
	c.crash(follower)
	c.one([]byte("b"), 2)
	c.start(follower)
	// It recovers its log from disk, re-applies it, and catches up.
	c.one([]byte("c"), 3)
}

func TestRestartLeader(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader()
	c.one([]byte("a"), 3)

	c.crash(leader)
	c.one([]byte("b"), 2)
	c.start(leader)
	c.one([]byte("c"), 3)
}

// restartAll commits some entries, crashes every node at once, restarts
// them, and checks that each re-applies every entry committed before.
func restartAll(t *testing.T, c *cluster) {
	var last uint64
	for i := range 5 {
		last = c.one(fmt.Appendf(nil, "before-%d", i), c.n)
	}
	for i := range c.n {
		c.crash(i)
	}
	for i := range c.n {
		c.start(i)
	}
	c.one([]byte("after"), c.n)
	// Every node applied everything up to last again, and the collectors
	// checked it matches what was applied before the crash.
	if n, _ := c.nCommitted(last); n != c.n {
		t.Fatalf("index %d applied on %d nodes after restart, want %d", last, n, c.n)
	}
}

func TestRestartAll(t *testing.T) {
	restartAll(t, newCluster(t, 3))
}

func TestRestartAllOnDisk(t *testing.T) {
	restartAll(t, newDiskCluster(t, 3))
}

// TestRestartChurn submits commands while crashing and restarting random
// nodes, sometimes all of them, then checks that the cluster recovers and
// that no index ever applied two different entries.
func TestRestartChurn(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	const n = 5
	c := newCluster(t, n)
	rng := rand.New(rand.NewPCG(3, 4))
	for round := range 20 {
		for i := range n {
			if c.running[i] {
				c.nodes[i].Start(fmt.Appendf(nil, "round-%d-node-%d", round, i))
			}
		}
		switch {
		case round%7 == 6:
			for i := range n {
				c.crash(i)
			}
		default:
			c.crash(rng.IntN(n))
		}
		time.Sleep(time.Duration(rng.IntN(int(testConfig.ElectionTimeoutMax))))
		for i := range n {
			if !c.running[i] && (rng.IntN(2) == 0 || round%7 == 6) {
				c.start(i)
			}
		}
	}
	for i := range n {
		if !c.running[i] {
			c.start(i)
		}
	}
	c.one([]byte("final"), n)
}

// failingPersister loads an empty state and refuses every save.
type failingPersister struct{}

func (failingPersister) Load() (HardState, []Entry, error) {
	return HardState{VotedFor: none}, []Entry{{}}, nil
}

func (failingPersister) Save(Update) error { return errors.New("disk full") }

func TestPersistFailureStopsNode(t *testing.T) {
	rf := newIdleNodeFrom(t, failingPersister{})
	defer func() {
		if recover() == nil {
			t.Fatal("node granted a vote it could not save")
		}
	}()
	rf.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: 1})
}
