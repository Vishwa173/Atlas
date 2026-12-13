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

// submit starts n commands named prefix-0.. on node i without waiting for
// them to commit.
func (c *cluster) submit(i int, prefix string, n int) {
	for k := range n {
		c.nodes[i].Start(fmt.Appendf(nil, "%s-%d", prefix, k))
	}
}

// commitBatch commits n commands named prefix-0.. on at least want nodes:
// the first through one, which also finds the leader, the rest submitted to
// that leader at once and confirmed by committing the last.
func (c *cluster) commitBatch(prefix string, n, want int) {
	c.t.Helper()
	c.one(fmt.Appendf(nil, "%s-0", prefix), want)
	leader := c.checkOneLeader()
	for k := 1; k < n-1; k++ {
		c.nodes[leader].Start(fmt.Appendf(nil, "%s-%d", prefix, k))
	}
	c.one(fmt.Appendf(nil, "%s-%d", prefix, n-1), want)
}

func TestFollowerRejoins(t *testing.T) {
	c := newCluster(t, 5)
	leader1 := c.checkOneLeader()
	c.one([]byte("first"), 5)

	// A follower misses 100 entries; the other four still form a majority.
	behind := (leader1 + 1) % 5
	c.disconnect(behind)
	c.submit(leader1, "missed", 99)
	last := c.one([]byte("missed-99"), 4)

	// A new leader takes over. It starts with nextIndex just past its own
	// log for every follower, so it has to find where the absent one ends.
	c.disconnect(leader1)
	c.one([]byte("new-leader"), 3)

	// Back on the network the follower must catch up, and fast backup does
	// it in a few rounds rather than one per missing entry (100 rounds
	// would take 5 s).
	c.connect(behind)
	start := time.Now()
	for {
		c.checkApplied()
		c.mu.Lock()
		_, ok := c.applied[behind][last]
		c.mu.Unlock()
		if ok {
			break
		}
		if time.Since(start) > 20*testConfig.HeartbeatInterval {
			t.Fatalf("rejoined follower not caught up to index %d after %v", last, time.Since(start))
		}
		time.Sleep(pollInterval)
	}
	t.Logf("follower 100 entries behind caught up in %v", time.Since(start).Round(time.Millisecond))

	c.connect(leader1)
	c.one([]byte("after"), 5)
}

func TestFarBehindFollowerCatchesUpInBatches(t *testing.T) {
	c := newStoppedCluster(t, 3)
	c.cfg.MaxBatchBytes = 1 << 10 // about 20 of these entries per message
	for i := range 3 {
		c.persisters[i] = NewMemPersister()
		c.start(i)
	}
	leader := c.checkOneLeader()
	c.one([]byte("first"), 3)

	// The follower misses 1000 entries, about 50 capped messages' worth.
	behind := (leader + 1) % 3
	c.disconnect(behind)
	c.submit(leader, "missed", 999)
	last := c.one([]byte("missed-999"), 2)

	// Each reply sends the next batch at once, so catching up takes far
	// less than one heartbeat per batch (50 × 50 ms).
	c.connect(behind)
	start := time.Now()
	for {
		c.checkApplied()
		c.mu.Lock()
		_, ok := c.applied[behind][last]
		c.mu.Unlock()
		if ok {
			break
		}
		if time.Since(start) > 20*testConfig.HeartbeatInterval {
			t.Fatalf("follower not caught up to index %d after %v", last, time.Since(start))
		}
		time.Sleep(pollInterval)
	}
	t.Logf("follower 1000 entries behind caught up in %v", time.Since(start).Round(time.Millisecond))
}

func TestDeposedLeaderEntriesReplaced(t *testing.T) {
	c := newCluster(t, 3)
	leader1 := c.checkOneLeader()
	c.one([]byte("first"), 3)

	// The leader is cut off and keeps accepting commands nobody else sees.
	c.disconnect(leader1)
	c.submit(leader1, "lost", 5)

	// The other two elect a leader and commit different entries.
	c.one([]byte("kept-1"), 2)
	leader2 := c.checkOneLeader()

	// Swap: the new leader leaves, the old one returns. The remaining node
	// holds the committed entries, so the old leader cannot win with its
	// stale log; whoever leads must replace the old leader's lost entries.
	c.disconnect(leader2)
	c.connect(leader1)
	c.one([]byte("kept-2"), 2)

	c.connect(leader2)
	c.one([]byte("kept-3"), 3)
	for i := range c.nodes {
		c.mu.Lock()
		for _, m := range c.applied[i] {
			if len(m.Command) >= 4 && string(m.Command[:4]) == "lost" {
				c.mu.Unlock()
				t.Fatalf("node %d applied %q, an entry that was never committed", i, m.Command)
			}
		}
		c.mu.Unlock()
	}
}

// TestBackupAcrossPartitions builds logs that diverge over several terms and
// checks that every node ends with the committed ones (6.5840 lab 3B's
// TestBackup scenario, with fewer entries per phase).
func TestBackupAcrossPartitions(t *testing.T) {
	const n, batch = 5, 30
	c := newCluster(t, n)
	c.one([]byte("first"), n)

	// Leader and one follower are a minority: their entries never commit.
	leader1 := c.checkOneLeader()
	minority := []int{leader1, (leader1 + 1) % n}
	for i := range n {
		if i != minority[0] && i != minority[1] {
			c.disconnect(i)
		}
	}
	c.submit(leader1, "minority", batch)
	time.Sleep(testConfig.ElectionTimeoutMin / 2)

	// The other three form a majority and commit their own entries.
	for _, i := range minority {
		c.disconnect(i)
	}
	for i := range n {
		if i != minority[0] && i != minority[1] {
			c.connect(i)
		}
	}
	c.commitBatch("majority", batch, 3)

	// One of the three leaves; the leader's next entries can't commit.
	leader2 := c.checkOneLeader()
	other := (leader2 + 1) % n
	for other == minority[0] || other == minority[1] {
		other = (other + 1) % n
	}
	c.disconnect(other)
	c.submit(leader2, "stalled", batch)
	time.Sleep(testConfig.ElectionTimeoutMin / 2)

	// The old minority returns alongside the node holding the committed
	// entries. That node must win and overwrite both stale minority logs.
	for i := range n {
		c.disconnect(i)
	}
	c.connect(minority[0])
	c.connect(minority[1])
	c.connect(other)
	c.commitBatch("recovered", batch, 3)

	for i := range n {
		c.connect(i)
	}
	c.one([]byte("last"), n)
}
