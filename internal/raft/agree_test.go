package raft

import (
	"fmt"
	"testing"
	"time"
)

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3)
	c.checkOneLeader()

	var prev uint64
	var total time.Duration
	const cmds = 5
	for i := range cmds {
		start := time.Now()
		index := c.one(fmt.Appendf(nil, "cmd-%d", i), 3)
		total += time.Since(start)
		if index <= prev {
			t.Fatalf("command %d got index %d, not after %d", i, index, prev)
		}
		prev = index
	}
	t.Logf("mean time to commit on all nodes: %v", (total / cmds).Round(time.Millisecond))
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.checkOneLeader()
	c.one([]byte("before"), 5)

	// Cut off three followers: the leader and one follower are a minority.
	cut := 0
	for i := range 5 {
		if i != leader && cut < 3 {
			c.disconnect(i)
			cut++
		}
	}
	index, _, isLeader := c.nodes[leader].Start([]byte("minority"))
	if !isLeader {
		t.Fatalf("node %d lost leadership with no higher term in reach", leader)
	}
	time.Sleep(settle)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("entry %d committed on %d nodes without a majority", index, n)
	}

	// With the majority back the cluster makes progress again.
	for i := range 5 {
		c.connect(i)
	}
	c.one([]byte("after"), 5)
}
