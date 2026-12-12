package raft

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// The Figure 8 tests (after the 6.5840 Raft lab) keep electing short-lived
// leaders, each of which appends entries and is then crashed or cut off
// before it can replicate them. Logs end up diverging over many terms, which
// is the situation in the Raft paper's Figure 8 where committing an old-term
// entry by counting replicas loses data. The collectors check throughout
// that no index ever applies two different entries; at the end the cluster
// must still commit on every node.

// figure8Sleep waits a short random time, occasionally long enough for an
// election to start.
func figure8Sleep(rng *rand.Rand) {
	if rng.IntN(1000) < 100 {
		time.Sleep(time.Duration(rng.Int64N(int64(testConfig.ElectionTimeoutMax / 2))))
	} else {
		time.Sleep(time.Duration(rng.Int64N(int64(13 * time.Millisecond))))
	}
}

// startOnLeaders submits cmd to every node in the given set that thinks it
// leads, and returns one that accepted it, or none.
func (c *cluster) startOnLeaders(cmd []byte, eligible func(int) bool) int {
	leader := none
	for i := range c.nodes {
		if eligible(i) {
			if _, _, isLeader := c.nodes[i].Start(cmd); isLeader {
				leader = i
			}
		}
	}
	return leader
}

func TestFigure8(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	const n = 5
	c := newCluster(t, n)
	rng := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	c.one([]byte("first"), 1)

	up := n
	for iter := range 400 {
		leader := c.startOnLeaders(fmt.Appendf(nil, "cmd-%d", iter), func(i int) bool { return c.running[i] })
		figure8Sleep(rng)
		if leader != none {
			c.crash(leader)
			up--
		}
		if up < 3 {
			if i := rng.IntN(n); !c.running[i] {
				c.start(i)
				up++
			}
		}
	}
	for i := range n {
		if !c.running[i] {
			c.start(i)
		}
	}
	c.one([]byte("final"), n)
}

func TestFigure8Unreliable(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	const n = 5
	c := newCluster(t, n)
	c.net.SetReliable(false)
	rng := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	c.one([]byte("first"), 1)

	up := n
	for iter := range 1000 {
		if iter == 200 {
			c.net.SetReordering(true)
		}
		leader := c.startOnLeaders(fmt.Appendf(nil, "cmd-%d", iter), func(i int) bool { return c.connected[i] })
		figure8Sleep(rng)
		if leader != none && rng.IntN(2) == 0 {
			c.disconnect(leader)
			up--
		}
		if up < 3 {
			if i := rng.IntN(n); !c.connected[i] {
				c.connect(i)
				up++
			}
		}
	}
	for i := range n {
		c.connect(i)
	}
	c.net.SetReordering(false)
	c.net.SetReliable(true)
	c.one([]byte("final"), n)
}
