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

// cluster is a test harness: n Raft nodes on one in-memory Network, each
// keeping its state in its own persister so it can be crashed and
// restarted. A collector goroutine per running node records what it applies
// and checks that entries arrive in order from index 1 and that nothing
// applied at an index, by any node at any time, ever differs.
type cluster struct {
	t          *testing.T
	n          int
	cfg        Config // every node's config; testConfig unless a test changes it before starting nodes
	net        *Network
	nodes      []*Raft
	persisters []Persister
	dirs       []string // per node data directory; nil for in-memory state
	connected  []bool
	running    []bool

	done       chan struct{}
	collectors sync.WaitGroup

	mu       sync.Mutex
	applied  []map[uint64]ApplyMsg // per node, since its last restart
	history  map[uint64]ApplyMsg   // first entry applied at each index
	applyErr error                 // first ordering or agreement violation
}

// newCluster starts n connected nodes whose state lives in memory and stops
// them when the test ends.
func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := newStoppedCluster(t, n)
	for i := range n {
		c.persisters[i] = NewMemPersister()
		c.start(i)
	}
	return c
}

// newDiskCluster is newCluster with each node's state in a FilePersister in
// its own directory.
func newDiskCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := newStoppedCluster(t, n)
	c.dirs = make([]string, n)
	for i := range n {
		c.dirs[i] = t.TempDir()
		c.start(i)
	}
	return c
}

func newStoppedCluster(t *testing.T, n int) *cluster {
	c := &cluster{
		t:          t,
		n:          n,
		cfg:        testConfig,
		net:        NewNetwork(n),
		nodes:      make([]*Raft, n),
		persisters: make([]Persister, n),
		connected:  make([]bool, n),
		running:    make([]bool, n),
		done:       make(chan struct{}),
		applied:    make([]map[uint64]ApplyMsg, n),
		history:    make(map[uint64]ApplyMsg),
	}
	t.Cleanup(c.stop)
	return c
}

// start runs node i from its persisted state, with a fresh collector, and
// connects it. On disk, it first reopens the node's files, as a restarted
// process would.
func (c *cluster) start(i int) {
	c.t.Helper()
	if c.dirs != nil {
		p, err := OpenFilePersister(c.dirs[i])
		if err != nil {
			c.t.Fatalf("node %d: %v", i, err)
		}
		c.persisters[i] = p
	}
	applyCh := make(chan ApplyMsg)
	c.mu.Lock()
	c.applied[i] = make(map[uint64]ApplyMsg)
	c.mu.Unlock()
	c.collectors.Go(func() { c.collect(i, applyCh) })

	rf, err := New(i, c.n, c.net.Transport(i), c.persisters[i], c.cfg, applyCh)
	if err != nil {
		c.t.Fatalf("node %d: %v", i, err)
	}
	c.nodes[i] = rf
	c.net.Register(i, rf)
	c.running[i] = true
	c.connect(i)
}

// crash stops node i as if its process died: it leaves the network, its
// goroutines stop, and only what it persisted remains.
func (c *cluster) crash(i int) {
	c.t.Helper()
	if !c.running[i] {
		return
	}
	c.disconnect(i)
	c.net.Register(i, nil)
	c.nodes[i].Stop()
	c.running[i] = false
	if fp, ok := c.persisters[i].(*FilePersister); ok {
		if err := fp.Close(); err != nil {
			c.t.Fatalf("node %d: %v", i, err)
		}
	}
}

func (c *cluster) stop() {
	for i := range c.nodes {
		c.crash(i)
	}
	close(c.done)
	c.collectors.Wait()
	c.checkApplied()
}

// collect records the entries one run of node i applies until the cluster
// stops. A restarted node gets a new collector, starting again at index 1.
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
			if prev, ok := c.history[m.Index]; !ok {
				c.history[m.Index] = m
			} else if (prev.Term != m.Term || !bytes.Equal(prev.Command, m.Command)) && c.applyErr == nil {
				c.applyErr = fmt.Errorf("index %d: node %d applied %+v, but %+v was applied there before", m.Index, i, m, prev)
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
