package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

func readIndex(rf *Raft, d time.Duration) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return rf.ReadIndex(ctx)
}

func TestReadIndexLeader(t *testing.T) {
	c := newCluster(t, 3)
	index := c.one([]byte("a"), 3)
	c.one([]byte("b"), 3)
	leader := c.checkOneLeader()

	got, err := readIndex(c.nodes[leader], time.Second)
	if err != nil {
		t.Fatalf("ReadIndex on the leader: %v", err)
	}
	if got < index+1 {
		t.Fatalf("ReadIndex = %d, but %d is committed", got, index+1)
	}
	c.nodes[leader].mu.Lock()
	commit := c.nodes[leader].commitIndex
	c.nodes[leader].mu.Unlock()
	if got > commit {
		t.Fatalf("ReadIndex = %d, beyond commitIndex %d", got, commit)
	}

	for i := range c.nodes {
		if i == leader {
			continue
		}
		if _, err := readIndex(c.nodes[i], time.Second); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("ReadIndex on follower %d: %v, want ErrNotLeader", i, err)
		}
	}
}

func TestReadIndexSingleNode(t *testing.T) {
	c := newCluster(t, 1)
	index := c.one([]byte("a"), 1)
	got, err := readIndex(c.nodes[0], time.Second)
	if err != nil || got != index {
		t.Fatalf("ReadIndex = %d, %v; want %d", got, err, index)
	}
}

func TestReadIndexIsolatedLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	leader := c.checkOneLeader()
	c.disconnect(leader)

	start := time.Now()
	if _, err := readIndex(c.nodes[leader], 5*time.Second); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex on an isolated leader: %v, want ErrNotLeader", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("isolated leader took %v to give up", d)
	}
}

func TestReadIndexMinorityLeader(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("a"), 5)
	leader := c.checkOneLeader()
	friend := (leader + 1) % 5
	var rest []int
	for i := range 5 {
		if i != leader && i != friend {
			rest = append(rest, i)
		}
	}
	c.net.Partition([]int{leader, friend}, rest)

	// The stranded leader still believes it leads, and its friend still
	// acknowledges it, but two of five is not a majority.
	if _, isLeader := c.nodes[leader].State(); !isLeader {
		t.Fatal("leader stepped down at once")
	}
	if _, err := readIndex(c.nodes[leader], 5*time.Second); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex on a minority leader: %v, want ErrNotLeader", err)
	}

	// The majority side elects its own leader, which serves reads.
	newLeader := -1
	for deadline := time.Now().Add(checkTimeout); newLeader < 0 && time.Now().Before(deadline); time.Sleep(pollInterval) {
		for _, i := range rest {
			if _, isLeader := c.nodes[i].State(); isLeader {
				newLeader = i
			}
		}
	}
	if newLeader < 0 {
		t.Fatal("majority side elected no leader")
	}
	if _, err := readIndex(c.nodes[newLeader], 5*time.Second); err != nil {
		t.Fatalf("ReadIndex on the majority's leader: %v", err)
	}
	c.net.Heal()
}

// TestReadIndexWaitsForTermCommit checks that a new leader whose own no-op
// is not yet committed does not answer: its commitIndex could trail entries
// an earlier leader committed.
func TestReadIndexWaitsForTermCommit(t *testing.T) {
	net := NewNetwork(3) // peers 1 and 2 never come up
	applyCh := make(chan ApplyMsg, 100)
	rf, err := New(0, 3, net.Transport(0), NewMemPersister(), testConfig, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Stop()
	net.Register(0, rf)

	rf.mu.Lock()
	rf.currentTerm = 2
	rf.becomeLeader() // appends a no-op of term 2 that cannot commit
	rf.mu.Unlock()

	if _, err := readIndex(rf, 200*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReadIndex before the leader's no-op commits: %v, want DeadlineExceeded", err)
	}
}
