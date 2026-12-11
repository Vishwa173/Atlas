package raft

import (
	"testing"
	"time"
)

// testConfig is the timing every cluster test uses: the defaults, spelled
// out so tests can wait in multiples of them.
var testConfig = Config{
	ElectionTimeoutMin: 150 * time.Millisecond,
	ElectionTimeoutMax: 300 * time.Millisecond,
	HeartbeatInterval:  50 * time.Millisecond,
}

// checkTimeout bounds how long a check waits for the cluster to settle.
const checkTimeout = 5 * time.Second

// pollInterval is how often checks sample the nodes' state.
const pollInterval = 10 * time.Millisecond

// cluster is a test harness: n Raft nodes on one in-memory Network.
type cluster struct {
	t         *testing.T
	net       *Network
	nodes     []*Raft
	connected []bool
}

// newCluster starts n connected nodes and stops them when the test ends.
func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t:         t,
		net:       NewNetwork(n),
		nodes:     make([]*Raft, n),
		connected: make([]bool, n),
	}
	for i := range n {
		c.nodes[i] = New(i, n, c.net.Transport(i), testConfig)
		c.net.Register(i, c.nodes[i])
		c.connected[i] = true
	}
	t.Cleanup(c.stop)
	return c
}

func (c *cluster) stop() {
	for i, rf := range c.nodes {
		c.net.Register(i, nil)
		rf.Stop()
	}
}

// disconnect cuts node i off the network. It keeps running and may still
// believe it is leader; checks ignore it until it is reconnected.
func (c *cluster) disconnect(i int) {
	c.net.Disconnect(i)
	c.connected[i] = false
}

// connect puts node i back on the network.
func (c *cluster) connect(i int) {
	c.net.Connect(i)
	c.connected[i] = true
}

// checkOneLeader waits until some connected node is leader and returns the
// leader of the highest term. It fails if any term ever has two leaders.
func (c *cluster) checkOneLeader() int {
	c.t.Helper()
	deadline := time.Now().Add(checkTimeout)
	for time.Now().Before(deadline) {
		leaders := make(map[uint64][]int)
		for i, rf := range c.nodes {
			if !c.connected[i] {
				continue
			}
			if term, isLeader := rf.State(); isLeader {
				leaders[term] = append(leaders[term], i)
			}
		}
		var newest uint64
		for term, ids := range leaders {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
			}
			newest = max(newest, term)
		}
		if len(leaders) > 0 {
			return leaders[newest][0]
		}
		time.Sleep(pollInterval)
	}
	c.t.Fatal("no leader elected")
	return none
}

// checkTerms fails unless all connected nodes are in the same term, and
// returns that term.
func (c *cluster) checkTerms() uint64 {
	c.t.Helper()
	var term uint64
	seen := false
	for i, rf := range c.nodes {
		if !c.connected[i] {
			continue
		}
		t, _ := rf.State()
		if seen && t != term {
			c.t.Fatalf("connected nodes disagree on term: %d and %d", term, t)
		}
		term, seen = t, true
	}
	return term
}

// checkNoLeader fails if any connected node believes it is leader.
func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for i, rf := range c.nodes {
		if !c.connected[i] {
			continue
		}
		if term, isLeader := rf.State(); isLeader {
			c.t.Fatalf("node %d is leader in term %d, want no leader", i, term)
		}
	}
}

// checkNewLeader waits until a connected node leads a term later than
// oldTerm and returns it. Unlike checkOneLeader, it is not satisfied by a
// reconnected node that still believes it leads an older term.
func (c *cluster) checkNewLeader(oldTerm uint64) int {
	c.t.Helper()
	deadline := time.Now().Add(checkTimeout)
	for time.Now().Before(deadline) {
		leader := c.checkOneLeader()
		if term, _ := c.nodes[leader].State(); term > oldTerm {
			return leader
		}
		time.Sleep(pollInterval)
	}
	c.t.Fatalf("no leader elected after term %d", oldTerm)
	return none
}
