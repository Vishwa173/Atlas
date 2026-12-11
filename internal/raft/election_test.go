package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// settle is long enough for any follower to time out and an election to
// finish: twice the longest election timeout.
const settle = 2 * 300 * time.Millisecond

func TestReElection(t *testing.T) {
	c := newCluster(t, 3)
	leader1 := c.checkOneLeader()

	// The leader fails: the other two form a majority and elect a new one.
	c.disconnect(leader1)
	leader2 := c.checkOneLeader()
	if leader2 == leader1 {
		t.Fatalf("node %d is still leader while disconnected", leader1)
	}

	// The old leader rejoins, still believing it leads an older term. It
	// must step down without disturbing the new leader's term.
	term := c.checkTerms()
	c.connect(leader1)
	if got := c.checkOneLeader(); got != leader2 {
		t.Fatalf("leader = %d after old leader rejoined, want %d", got, leader2)
	}
	time.Sleep(testConfig.HeartbeatInterval * 2)
	if got := c.checkTerms(); got != term {
		t.Fatalf("term changed from %d to %d when the old leader rejoined", term, got)
	}

	// With two of three nodes gone there is no majority: the remaining node
	// must never become leader, however many elections it starts.
	other := (leader2 + 1) % 3
	c.disconnect(leader2)
	c.disconnect(other)
	time.Sleep(settle)
	c.checkNoLeader()

	// One node back restores a majority.
	c.connect(other)
	c.checkOneLeader()

	// The last node rejoins; still exactly one leader.
	c.connect(leader2)
	c.checkOneLeader()
}

func TestManyElections(t *testing.T) {
	const n = 7
	c := newCluster(t, n)
	c.checkOneLeader()

	for range 10 {
		// Cut off three random nodes; the four left are a majority.
		cut := rand.Perm(n)[:3]
		for _, i := range cut {
			c.disconnect(i)
		}
		c.checkOneLeader()
		for _, i := range cut {
			c.connect(i)
		}
	}
	c.checkOneLeader()
}

func TestElectionUnreliable(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetReliable(false)
	c.checkOneLeader()

	for range 5 {
		leader := c.checkOneLeader()
		term, _ := c.nodes[leader].State()
		c.disconnect(leader)
		c.checkNewLeader(term)
		c.connect(leader)
	}
	c.checkOneLeader()
}

// TestSplitVote fails the leader repeatedly on a network with real latency.
// The followers' timers were all last reset by the same heartbeat, so without
// randomized timeouts they expire together, each votes for itself before the
// others' requests arrive, and the vote splits again in every term.
func TestSplitVote(t *testing.T) {
	const rounds = 10
	c := newCluster(t, 5)
	c.net.SetLatency(20 * time.Millisecond)

	var failovers []time.Duration
	for range rounds {
		leader := c.checkOneLeader()
		term, _ := c.nodes[leader].State()
		c.disconnect(leader)
		start := time.Now()
		c.checkNewLeader(term)
		failovers = append(failovers, time.Since(start))
		c.connect(leader)
	}
	slices.Sort(failovers)
	t.Logf("failover over %d rounds: min %v, median %v, max %v", rounds,
		failovers[0].Round(time.Millisecond),
		failovers[rounds/2].Round(time.Millisecond),
		failovers[rounds-1].Round(time.Millisecond))
}
