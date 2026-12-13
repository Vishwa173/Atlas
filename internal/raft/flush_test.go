package raft

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingPersister is a MemPersister whose Save takes delay and counts
// its calls, standing in for a disk where every sync is slow.
type countingPersister struct {
	*MemPersister
	delay time.Duration
	saves atomic.Int64
}

func (p *countingPersister) Save(u Update) error {
	time.Sleep(p.delay)
	p.saves.Add(1)
	return p.MemPersister.Save(u)
}

// gatePersister is a MemPersister whose Save, once armed, reports each call
// on entered and waits for release before saving.
type gatePersister struct {
	*MemPersister
	armed   atomic.Bool
	entered chan Update
	release chan struct{}
}

func (p *gatePersister) Save(u Update) error {
	if p.armed.Load() {
		p.entered <- u
		<-p.release
	}
	return p.MemPersister.Save(u)
}

// startSingle runs a one-node cluster on p and waits until it leads.
func startSingle(t *testing.T, p Persister) (*Raft, chan ApplyMsg) {
	t.Helper()
	applyCh := make(chan ApplyMsg, 1000)
	rf, err := New(0, 1, deadTransport{}, p, Config{}, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rf.Stop)
	for deadline := time.Now().Add(2 * time.Second); ; {
		if _, isLeader := rf.State(); isLeader {
			return rf, applyCh
		}
		if time.Now().After(deadline) {
			t.Fatal("single node did not become leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitApplied receives from applyCh until the entry at index is delivered.
func waitApplied(t *testing.T, applyCh <-chan ApplyMsg, index uint64) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case m := <-applyCh:
			if m.Index >= index {
				return
			}
		case <-timeout:
			t.Fatalf("entry %d not applied", index)
		}
	}
}

func TestRestartKeepsCommittedLeaderEntries(t *testing.T) {
	p := NewMemPersister()
	rf, applyCh := startSingle(t, p)
	rf.Start([]byte("x"))
	index, _, _ := rf.Start([]byte("y"))
	waitApplied(t, applyCh, index)
	rf.Stop()

	// A one-node cluster commits an entry only once it is saved, so every
	// applied entry must come back after a restart.
	rf = newIdleNodeFrom(t, p)
	if rf.lastEntry().Index < index || string(rf.log[index].Command) != "y" {
		t.Fatalf("restarted leader's log = %+v, want y at %d", rf.log, index)
	}
	if rf.durableIndex != rf.lastEntry().Index {
		t.Fatalf("durableIndex = %d after restart, want last index %d", rf.durableIndex, rf.lastEntry().Index)
	}
}

func TestLeaderCountsOnlySavedEntries(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p) // stopped: no flusher runs
	rf.state, rf.currentTerm = Leader, 1
	index, _, _ := rf.Start([]byte("x"))

	if rf.durableIndex != 0 || rf.matchIndex[rf.me] != 0 {
		t.Fatalf("durableIndex, own matchIndex = %d, %d before any save, want 0, 0", rf.durableIndex, rf.matchIndex[rf.me])
	}
	if _, log, _ := p.Load(); len(log) != 1 {
		t.Fatalf("Start saved %+v, want nothing until the flusher runs", log)
	}

	// One follower and an unsaved leader copy are not a majority of three.
	args := &AppendEntriesArgs{Term: 1, Entries: []Entry{rf.log[index]}}
	rf.handleAppendEntriesReply(1, args, &AppendEntriesReply{Term: 1, Success: true})
	if rf.commitIndex != 0 {
		t.Fatalf("committed %d with one follower and an unsaved leader copy", rf.commitIndex)
	}
	// Both followers are.
	rf.handleAppendEntriesReply(2, args, &AppendEntriesReply{Term: 1, Success: true})
	if rf.commitIndex != index {
		t.Fatalf("commitIndex = %d with both followers, want %d", rf.commitIndex, index)
	}
}

func TestLeaderCommitsOnceSaved(t *testing.T) {
	rf := newIdleNode(t)
	rf.state, rf.currentTerm = Leader, 1
	index, _, _ := rf.Start([]byte("x"))
	args := &AppendEntriesArgs{Term: 1, Entries: []Entry{rf.log[index]}}
	rf.handleAppendEntriesReply(1, args, &AppendEntriesReply{Term: 1, Success: true})

	rf.persist(Update{}) // what the flusher does, without its goroutine
	if rf.durableIndex != index || rf.matchIndex[rf.me] != index || rf.commitIndex != index {
		t.Fatalf("durable, own match, commit = %d, %d, %d, want %d each",
			rf.durableIndex, rf.matchIndex[rf.me], rf.commitIndex, index)
	}
}

func TestFollowerSavesBeforeAcknowledging(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	// Entries 1 and 2 were appended while the node led term 1 and are not
	// saved yet; the term-2 leader also has them.
	rf.state, rf.currentTerm = Leader, 1
	rf.Start([]byte("a"))
	rf.Start([]byte("b"))

	// A heartbeat anchored at entry 2 carries no entries, but its success
	// tells the leader this node holds 1 and 2. Stepping down to term 2
	// saves them along with the term.
	reply := rf.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: 1, PrevLogIndex: 2, PrevLogTerm: 1})
	if !reply.Success {
		t.Fatalf("heartbeat rejected: %+v", reply)
	}
	if _, log, _ := p.Load(); !slices.Equal(termsOf(log), []uint64{1, 1}) {
		t.Fatalf("saved log terms = %v when acknowledging, want [1 1]", termsOf(log))
	}
}

func TestFollowerSavesUnsavedEntriesBeforeNew(t *testing.T) {
	p := NewMemPersister()
	rf := newIdleNodeFrom(t, p)
	rf.state, rf.currentTerm = Leader, 1
	rf.Start([]byte("a"))

	// The term-2 leader appends after the unsaved entry 1: the saved log
	// must not have a gap where it was.
	reply := rf.HandleAppendEntries(&AppendEntriesArgs{
		Term: 2, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 2, Command: []byte("c")}},
	})
	if !reply.Success {
		t.Fatalf("append rejected: %+v", reply)
	}
	_, log, err := p.Load()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(termsOf(log), []uint64{1, 2}) || rf.durableIndex != 2 {
		t.Fatalf("saved log terms = %v, durableIndex %d, want [1 2] and 2", termsOf(log), rf.durableIndex)
	}
}

func TestFlusherBatchesEntries(t *testing.T) {
	p := &countingPersister{MemPersister: NewMemPersister(), delay: 2 * time.Millisecond}
	rf, applyCh := startSingle(t, p)
	before := p.saves.Load()

	const clients, perClient = 16, 25
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			for range perClient {
				rf.Start([]byte("x"))
				time.Sleep(time.Millisecond)
			}
		})
	}
	wg.Wait()
	rf.mu.Lock()
	last := rf.lastEntry().Index
	rf.mu.Unlock()
	waitApplied(t, applyCh, last)

	saves := p.saves.Load() - before
	t.Logf("%d entries in %d saves (%.1f per save)", clients*perClient, saves, float64(clients*perClient)/float64(saves))
	if saves >= clients*perClient/2 {
		t.Fatalf("%d saves for %d entries: entries are not batched", saves, clients*perClient)
	}
}

func TestFlusherIgnoresReplacedEntries(t *testing.T) {
	p := &gatePersister{MemPersister: NewMemPersister(), entered: make(chan Update), release: make(chan struct{})}
	rf, err := New(0, 3, deadTransport{}, p, Config{ElectionTimeoutMin: time.Hour}, make(chan ApplyMsg, 10))
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Stop()

	// The node leads term 1 and appends entries 1-2; the flusher starts
	// saving them and is held inside Save.
	p.armed.Store(true)
	rf.mu.Lock()
	rf.state, rf.currentTerm = Leader, 1
	rf.mu.Unlock()
	rf.Start([]byte("a"))
	rf.Start([]byte("b"))
	if u := <-p.entered; len(u.Entries) == 0 || u.Entries[0].Index != 1 {
		t.Fatalf("flusher saves %+v, want entries from 1", u)
	}

	// Meanwhile a term-2 leader replaces them. Its save must wait for the
	// flusher's, so it lands after it on disk.
	done := make(chan *AppendEntriesReply)
	go func() {
		done <- rf.HandleAppendEntries(&AppendEntriesArgs{
			Term: 2, LeaderID: 1,
			Entries: []Entry{{Index: 1, Term: 2, Command: []byte("c")}},
		})
	}()
	select {
	case <-p.entered:
		t.Fatal("a second save started while the flusher's was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	p.release <- struct{}{} // the flusher's save completes
	<-p.entered             // then the follower's starts
	p.armed.Store(false)
	p.release <- struct{}{}
	if reply := <-done; !reply.Success {
		t.Fatalf("append rejected: %+v", reply)
	}

	rf.mu.Lock()
	durable, log := rf.durableIndex, slices.Clone(rf.log)
	rf.mu.Unlock()
	if durable != 1 || !slices.Equal(termsOf(log), []uint64{2}) {
		t.Fatalf("durableIndex %d, log terms %v, want 1 and [2]", durable, termsOf(log))
	}
	if _, saved, _ := p.Load(); !slices.Equal(termsOf(saved), []uint64{2}) {
		t.Fatalf("saved log terms = %v, want [2]", termsOf(saved))
	}
}
