package raft

import (
	"bytes"
	"fmt"
	"sync"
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

// cluster is a test harness: n Raft nodes on one in-memory Network. A
// collector goroutine per node records what the node applies and checks
// that entries arrive in order and that no two nodes apply different
// entries at the same index.
type cluster struct {
	t         *testing.T
	net       *Network
	nodes     []*Raft
	connected []bool

	done       chan struct{}
	collectors sync.WaitGroup

	mu       sync.Mutex
	applied  []map[uint64]ApplyMsg // per node: index -> entry applied there
	applyErr error                 // first ordering or agreement violation
}

// newCluster starts n connected nodes and stops them when the test ends.
func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t:         t,
		net:       NewNetwork(n),
		nodes:     make([]*Raft, n),
		connected: make([]bool, n),
		done:      make(chan struct{}),
		applied:   make([]map[uint64]ApplyMsg, n),
	}
	for i := range n {
		applyCh := make(chan ApplyMsg)
		c.applied[i] = make(map[uint64]ApplyMsg)
		c.collectors.Go(func() { c.collect(i, applyCh) })
		c.nodes[i] = New(i, n, c.net.Transport(i), testConfig, applyCh)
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
	close(c.done)
	c.collectors.Wait()
	c.checkApplied()
}

// collect records node i's applied entries until the cluster stops.
func (c *cluster) collect(i int, applyCh <-chan ApplyMsg) {
	var last uint64
	for {
		select {
		case <-c.done:
			return
		case m := <-applyCh:
			c.mu.Lock()
			if m.Index != last+1 && c.applyErr == nil {
				c.applyErr = fmt.Errorf("node %d applied index %d after %d", i, m.Index, last)
			}
			last = m.Index
			for j, other := range c.applied {
				prev, ok := other[m.Index]
				if ok && (prev.Term != m.Term || !bytes.Equal(prev.Command, m.Command)) && c.applyErr == nil {
					c.applyErr = fmt.Errorf("index %d: node %d applied %+v, node %d applied %+v", m.Index, i, m, j, prev)
				}
			}
			c.applied[i][m.Index] = m
			c.mu.Unlock()
		}
	}
}

// checkApplied fails the test if any collector saw a violation.
func (c *cluster) checkApplied() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyErr != nil {
		c.t.Fatal(c.applyErr)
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

// nCommitted returns how many nodes have applied index and the command
// there. It fails if any node applied out of order or two nodes disagree.
func (c *cluster) nCommitted(index uint64) (int, []byte) {
	c.t.Helper()
	c.checkApplied()
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var cmd []byte
	for _, applied := range c.applied {
		if m, ok := applied[index]; ok {
			count++
			cmd = m.Command
		}
	}
	return count, cmd
}

// one submits cmd to whichever connected node is leader and waits until at
// least want nodes have committed it, retrying with another leader if the
// entry is lost. It returns the entry's index.
func (c *cluster) one(cmd []byte, want int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(2 * checkTimeout)
	for start := 0; time.Now().Before(deadline); start++ {
		for k := range c.nodes {
			i := (start + k) % len(c.nodes)
			if !c.connected[i] {
				continue
			}
			index, _, isLeader := c.nodes[i].Start(cmd)
			if !isLeader {
				continue
			}
			for wait := time.Now().Add(2 * time.Second); time.Now().Before(wait); {
				n, got := c.nCommitted(index)
				if n >= want && bytes.Equal(got, cmd) {
					return index
				}
				time.Sleep(pollInterval)
			}
			break
		}
		time.Sleep(testConfig.HeartbeatInterval)
	}
	c.t.Fatalf("command %q not committed on %d nodes", cmd, want)
	return 0
}
