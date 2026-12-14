package kv

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Vishwa173/Atlas/internal/raft"
	"github.com/Vishwa173/Atlas/internal/storage"
)

// testCluster is n Servers on one in-memory raft.Network. Each keeps its
// Raft state in its own MemPersister and its data in its own DB directory,
// so it can be crashed and restarted from what it saved. Clerks reach the
// servers through conns, which fail while a server is down or disconnected
// and, when the cluster is unreliable, drop requests and replies.
type testCluster struct {
	t          *testing.T
	n          int
	cfg        Config
	net        *raft.Network
	dirs       []string
	persisters []*raft.MemPersister

	// mu guards the fields below, which conns read from client goroutines.
	// Tests that do not restart servers may read servers directly.
	mu         sync.Mutex
	servers    []*Server
	running    []bool
	connected  []bool
	unreliable bool
	// snapshots counts the snapshots installed by servers since crashed.
	snapshots int
}

func newTestCluster(t *testing.T, n int, cfg Config) *testCluster {
	t.Helper()
	c := &testCluster{
		t:          t,
		n:          n,
		cfg:        cfg,
		net:        raft.NewNetwork(n),
		dirs:       make([]string, n),
		persisters: make([]*raft.MemPersister, n),
		servers:    make([]*Server, n),
		running:    make([]bool, n),
		connected:  make([]bool, n),
	}
	for i := range n {
		c.dirs[i] = t.TempDir()
		c.persisters[i] = raft.NewMemPersister()
		c.connected[i] = true
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range n {
			c.crash(i)
		}
	})
	return c
}

// start runs server i from its saved Raft state and DB directory.
func (c *testCluster) start(i int) {
	c.t.Helper()
	s, err := NewServer(i, c.n, c.net.Transport(i), c.persisters[i], c.dirs[i], storage.Options{}, c.cfg)
	if err != nil {
		c.t.Fatalf("server %d: %v", i, err)
	}
	c.mu.Lock()
	c.servers[i], c.running[i] = s, true
	c.mu.Unlock()
	c.net.Register(i, s.Raft())
}

// crash stops server i as if its process died: it leaves the network and
// only its persisted Raft state and DB files remain.
func (c *testCluster) crash(i int) {
	c.t.Helper()
	c.mu.Lock()
	if !c.running[i] {
		c.mu.Unlock()
		return
	}
	c.running[i] = false
	s := c.servers[i]
	c.mu.Unlock()

	c.net.Register(i, nil)
	if err := s.Close(); err != nil {
		c.t.Fatalf("server %d: %v", i, err)
	}
	c.mu.Lock()
	c.snapshots += s.Status().Snapshots
	c.mu.Unlock()
}

// snapshotsInstalled returns how many snapshots servers have installed from
// a leader since the cluster started.
func (c *testCluster) snapshotsInstalled() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.snapshots
	for i, s := range c.servers {
		if c.running[i] {
			n += s.Status().Snapshots
		}
	}
	return n
}

// disconnect cuts server i off from its peers and from clients.
func (c *testCluster) disconnect(i int) {
	c.mu.Lock()
	c.connected[i] = false
	c.mu.Unlock()
	c.net.Disconnect(i)
}

func (c *testCluster) connect(i int) {
	c.mu.Lock()
	c.connected[i] = true
	c.mu.Unlock()
	c.net.Connect(i)
}

// partition splits the servers into groups that cannot reach each other.
// Clients still reach every running, connected server, on either side.
func (c *testCluster) partition(groups ...[]int) {
	c.net.Partition(groups...)
}

func (c *testCluster) heal() {
	c.net.Heal()
}

// setUnreliable makes the network drop and delay messages, between servers
// and between clients and servers.
func (c *testCluster) setUnreliable(unreliable bool) {
	c.mu.Lock()
	c.unreliable = unreliable
	c.mu.Unlock()
	c.net.SetReliable(!unreliable)
}

// currentLeader returns a running node that believes it is the leader, or
// -1 if none does right now.
func (c *testCluster) currentLeader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, s := range c.servers {
		if c.running[i] {
			if _, isLeader := s.Raft().State(); isLeader {
				return i
			}
		}
	}
	return -1
}

// leader waits for a running node other than those in except to believe it
// is the leader, and returns its index.
func (c *testCluster) leader(except ...int) int {
	c.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		c.mu.Lock()
		for i, s := range c.servers {
			if !c.running[i] || slices.Contains(except, i) {
				continue
			}
			if _, isLeader := s.Raft().State(); isLeader {
				c.mu.Unlock()
				return i
			}
		}
		c.mu.Unlock()
	}
	c.t.Fatal("no leader elected")
	return -1
}

var errUnreachable = errors.New("test: server unreachable")

// lossRate is the chance that an unreliable client link drops a request, and
// separately its reply.
const lossRate = 0.1

// testConn is a client link to whichever server currently runs as node i.
type testConn struct {
	c *testCluster
	i int
}

func (tc testConn) Submit(ctx context.Context, op Op) ([]byte, error) {
	c := tc.c
	c.mu.Lock()
	s, up, unreliable := c.servers[tc.i], c.running[tc.i] && c.connected[tc.i], c.unreliable
	c.mu.Unlock()
	if !up || unreliable && rand.Float64() < lossRate {
		return nil, errUnreachable
	}
	v, err := s.Submit(ctx, op)
	if unreliable && rand.Float64() < lossRate {
		// The request may have been applied; the client cannot tell.
		return nil, errUnreachable
	}
	return v, err
}

func (c *testCluster) clerk() *Clerk {
	conns := make([]Conn, c.n)
	for i := range conns {
		conns[i] = testConn{c, i}
	}
	return NewClerk(conns)
}

// waitReplicas waits until every running server's DB holds want for key.
// Followers apply an entry only after the leader has, so they may lag.
func (c *testCluster) waitReplicas(key, want []byte) {
	c.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		c.mu.Lock()
		var bad int
		var got []byte
		var err error
		for i, s := range c.servers {
			if !c.running[i] {
				continue
			}
			if got, err = s.LocalGet(key); err != nil || string(got) != string(want) {
				bad++
				break
			}
		}
		c.mu.Unlock()
		if bad == 0 {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("replicas never converged on %q: one holds %q, %v", want, got, err)
		}
	}
}
