package raft

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// compactedNode returns an idle node whose entries 1, 2, ... have the given
// terms, committed and compacted through base.
func compactedNode(t *testing.T, base uint64, terms ...uint64) *Raft {
	t.Helper()
	rf := newIdleNode(t)
	rf.currentTerm = slices.Max(terms)
	rf.log = logOf(terms...)
	rf.commitIndex, rf.durableIndex = base, rf.lastEntry().Index
	rf.Compact(base)
	return rf
}

func TestCompact(t *testing.T) {
	rf := newIdleLeader(t) // entries 1..5 with terms 1, 2, 2, 2, 2
	rf.commitIndex, rf.durableIndex = 4, 5

	rf.Compact(3)
	if got := rf.base(); got.Index != 3 || got.Term != 2 || got.Command != nil {
		t.Fatalf("base = %+v, want index 3, term 2, no command", got)
	}
	if got := termsOf(rf.log); !slices.Equal(got, []uint64{2, 2}) {
		t.Fatalf("terms after base = %v, want [2 2]", got)
	}
	if e := rf.entry(4); e.Index != 4 || e.Command[0] != 4 {
		t.Fatalf("entry(4) = %+v", e)
	}
	if e := rf.lastEntry(); e.Index != 5 {
		t.Fatalf("last entry = %+v, want index 5", e)
	}

	rf.Compact(2)
	rf.Compact(3)
	if rf.base().Index != 3 || len(rf.log) != 3 {
		t.Fatalf("compacting at or below the base changed the log: %+v", rf.log)
	}

	rf.Compact(4)
	if rf.base().Index != 4 || len(rf.log) != 2 {
		t.Fatalf("after Compact(4) log = %+v", rf.log)
	}

	defer func() {
		if recover() == nil {
			t.Fatal("Compact beyond the commit index did not panic")
		}
	}()
	rf.Compact(5)
}

// TestCompactUnsavedEntries compacts a leader whose flusher has saved none
// of its entries: the rewrite saves the ones after the base, so all of them
// are durable afterwards and the leader counts itself as holding them.
func TestCompactUnsavedEntries(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	rf.state, rf.currentTerm = Leader, 2
	rf.log = entriesFrom(1, 1, 2, 2, 2, 2)
	rf.log = append([]Entry{{}}, rf.log...)
	rf.commitIndex = 4

	rf.Compact(4)
	if rf.durableIndex != 5 || rf.matchIndex[0] != 5 {
		t.Fatalf("durableIndex %d, own matchIndex %d, want 5 and 5", rf.durableIndex, rf.matchIndex[0])
	}
	checkLoad(t, p, HardState{Term: 2, VotedFor: none}, append([]Entry{{Index: 4, Term: 2}}, entriesFrom(5, 2)...))
}

// TestCompactRestart compacts a running node, restarts it on the same
// persister, and checks that it resumes from the base: the log starts there
// and applying starts just after it.
func TestCompactRestart(t *testing.T) {
	p := NewMemPersister()
	rf, applyCh := startSingle(t, p)
	var last uint64
	for i := range 10 {
		last, _, _ = rf.Start([]byte{byte(i)})
	}
	waitApplied(t, applyCh, last)
	rf.Compact(6)
	rf.Stop()

	_, log, err := p.Load()
	if err != nil {
		t.Fatal(err)
	}
	if log[0].Index != 6 || log[len(log)-1].Index != last {
		t.Fatalf("saved log runs from base %d to %d, want 6 to %d", log[0].Index, log[len(log)-1].Index, last)
	}

	rf, applyCh = startSingle(t, p)
	rf.mu.Lock()
	base, commit, applied := rf.base(), rf.commitIndex, rf.lastApplied
	rf.mu.Unlock()
	if base.Index != 6 || base.Term != 1 || commit < 6 || applied < 6 {
		t.Fatalf("restarted with base %+v, commitIndex %d, lastApplied %d", base, commit, applied)
	}
	select {
	case m := <-applyCh:
		if m.Index != 7 {
			t.Fatalf("first entry applied after restart = %d, want 7", m.Index)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nothing applied after restart")
	}
}

func TestCompactedConflictHint(t *testing.T) {
	rf := compactedNode(t, 4, 1, 1, 2, 2, 2, 2)
	rf.currentTerm = 3

	reply := rf.HandleAppendEntries(&AppendEntriesArgs{Term: 3, PrevLogIndex: 6, PrevLogTerm: 3})
	// Term 2 starts at index 3, but the follower only knows its entries
	// after the base.
	if reply.Success || reply.XTerm != 2 || reply.XIndex != 5 || reply.XLen != 7 {
		t.Fatalf("reply = %+v, want failure with XTerm 2 XIndex 5 XLen 7", reply)
	}
}

func TestHandleAppendEntriesBelowBase(t *testing.T) {
	cases := []struct {
		name         string
		prev         uint64
		terms        []uint64 // of the entries sent after prev
		leaderCommit uint64
		wantTerms    []uint64 // of the follower's entries after its base
		wantCommit   uint64
	}{
		{name: "overlaps the base", prev: 1, terms: []uint64{1, 2, 2, 3}, leaderCommit: 4,
			wantTerms: []uint64{2, 3}, wantCommit: 4},
		{name: "all below the base", prev: 0, terms: []uint64{1, 1}, leaderCommit: 9,
			wantTerms: []uint64{2}, wantCommit: 3},
		{name: "heartbeat below the base", prev: 1, leaderCommit: 9,
			wantTerms: []uint64{2}, wantCommit: 3},
		{name: "starts right after the base", prev: 3, terms: []uint64{2, 3}, leaderCommit: 5,
			wantTerms: []uint64{2, 3}, wantCommit: 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := compactedNode(t, 3, 1, 1, 2, 2)
			rf.currentTerm = 3
			leader := logOf(1, 1, 2, 2, 3)
			args := &AppendEntriesArgs{
				Term:         3,
				PrevLogIndex: tc.prev,
				PrevLogTerm:  leader[tc.prev].Term,
				Entries:      slices.Clone(leader[tc.prev+1 : tc.prev+1+uint64(len(tc.terms))]),
				LeaderCommit: tc.leaderCommit,
			}

			if reply := rf.HandleAppendEntries(args); !reply.Success {
				t.Fatalf("reply = %+v, want success", reply)
			}
			if rf.base().Index != 3 {
				t.Fatalf("base moved to %d", rf.base().Index)
			}
			if got := termsOf(rf.log); !slices.Equal(got, tc.wantTerms) {
				t.Fatalf("terms after base = %v, want %v", got, tc.wantTerms)
			}
			if rf.commitIndex != tc.wantCommit {
				t.Fatalf("commitIndex = %d, want %d", rf.commitIndex, tc.wantCommit)
			}
		})
	}
}

// TestLeaderBehindBase runs a compacted leader against followers that may
// need entries it has discarded. One that holds the base entry catches up
// through AppendEntries; one that does not is left with nextIndex at or below
// the base, and the leader never reads below its base along the way.
func TestLeaderBehindBase(t *testing.T) {
	cases := []struct {
		name             string
		leader, follower []uint64
		catchUp          bool
	}{
		{name: "follower holds the base", leader: []uint64{1, 1, 2, 2, 2}, follower: []uint64{1, 1, 2}, catchUp: true},
		{name: "follower ends before the base", leader: []uint64{1, 1, 2, 2, 2}, follower: []uint64{1}},
		{name: "empty follower", leader: []uint64{1, 1, 2, 2, 2}},
		// The follower's entries of term 3 conflict, and the leader's scan
		// for that term reaches the base, whose term 4 is no lower.
		{name: "stale follower past the base", leader: []uint64{1, 1, 4, 4, 4}, follower: []uint64{1, 1, 2, 3, 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leader := compactedNode(t, 3, tc.leader...)
			leader.state = Leader
			leader.nextIndex[1] = leader.lastEntry().Index + 1
			follower := newIdleNode(t)
			follower.currentTerm, follower.log = 1, logOf(tc.follower...)

			for range 6 {
				args := leader.appendEntriesArgs(1)
				if args.PrevLogIndex < leader.base().Index {
					t.Fatalf("anchored at %d, below the base", args.PrevLogIndex)
				}
				reply := follower.HandleAppendEntries(args)
				leader.handleAppendEntriesReply(1, args, reply)
			}
			caughtUp := slices.Equal(termsOf(follower.log), tc.leader)
			if caughtUp != tc.catchUp {
				t.Fatalf("follower log terms = %v, caught up %v, want %v", termsOf(follower.log), caughtUp, tc.catchUp)
			}
			if !tc.catchUp && leader.nextIndex[1] > leader.base().Index {
				t.Fatalf("nextIndex = %d, want at or below the base", leader.nextIndex[1])
			}
		})
	}
}

// rejectingTransport answers every AppendEntries as a follower with an empty
// log, and counts the calls.
type rejectingTransport struct {
	deadTransport
	calls atomic.Int32
}

func (t *rejectingTransport) AppendEntries(_ context.Context, _ int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	t.calls.Add(1)
	return &AppendEntriesReply{Term: args.Term, XLen: 1}, nil
}

// TestNoResendBehindBase checks that a rejection leaving a peer behind the
// base waits for the next heartbeat: retrying at once could only be
// rejected again, in a tight loop.
func TestNoResendBehindBase(t *testing.T) {
	rf := newIdleLeader(t)
	rf.commitIndex, rf.durableIndex = 5, 5
	rf.Compact(3)
	tr := &rejectingTransport{}
	rf.transport = tr
	rf.nextIndex[1] = 4
	rf.inflight[1] = 1

	rf.sendAppendEntries(1, rf.appendEntriesArgs(1))
	time.Sleep(50 * time.Millisecond)
	if n := tr.calls.Load(); n != 1 {
		t.Fatalf("%d AppendEntries sent, want 1", n)
	}
	if rf.nextIndex[1] > rf.base().Index {
		t.Fatalf("nextIndex = %d, want at or below the base", rf.nextIndex[1])
	}
}

// TestCompactDuringFlush compacts while the flusher is saving an entry to
// the file Compact is about to replace. The entry is not yet marked
// durable, so a rewrite of only the saved entries would lose it; the rewrite
// must carry every entry in the log.
func TestCompactDuringFlush(t *testing.T) {
	p := &gatePersister{MemPersister: NewMemPersister(), entered: make(chan Update), release: make(chan struct{})}
	rf, applyCh := startSingle(t, p)
	waitApplied(t, applyCh, 1) // the no-op

	p.armed.Store(true)
	index, _, _ := rf.Start([]byte("x"))
	<-p.entered // the flusher is inside Save, holding persistMu
	p.armed.Store(false)

	compacted := make(chan struct{})
	go func() {
		rf.Compact(1)
		close(compacted)
	}()
	time.Sleep(50 * time.Millisecond) // let Compact block on persistMu
	p.release <- struct{}{}
	<-compacted

	_, log, err := p.Load()
	if err != nil {
		t.Fatal(err)
	}
	if last := log[len(log)-1]; log[0].Index != 1 || last.Index != index || string(last.Command) != "x" {
		t.Fatalf("saved log = %+v, want base 1 and entry %d", log, index)
	}
	waitApplied(t, applyCh, index)
}
