package kv

import (
	"context"
	"testing"
	"time"
)

// TestCompaction runs clients with log compaction on and Gets through the
// log, then a run of Gets alone, so compactions also land on entries that
// write nothing to the DB. It checks that every node's saved Raft log stays
// bounded and was compacted, then restarts the whole cluster, so every node
// recovers from its compacted log and its DB alone, and checks that every
// append survived exactly once.
func TestCompaction(t *testing.T) {
	const every = 50
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout, CompactEntries: every, LogReads: true})
	key := []byte("k")

	stop := make(chan struct{})
	done := make(chan []int)
	go func() { done <- workload(t, c, key, 3, stop) }()
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	counts := <-done
	if t.Failed() {
		return
	}
	ck := c.clerk()
	for range every + every/2 {
		ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
		if _, err := ck.Get(ctx, key); err != nil {
			t.Fatalf("Get: %v", err)
		}
		cancel()
	}
	v := finalValue(t, c, key)
	c.waitReplicas(key, v)

	for i := range c.n {
		_, log, err := c.persisters[i].Load()
		if err != nil {
			t.Fatal(err)
		}
		base, last := log[0].Index, log[len(log)-1].Index
		t.Logf("server %d: raft log holds %d..%d", i, base+1, last)
		if base == 0 {
			t.Fatalf("server %d never compacted its log", i)
		}
		if len(log)-1 > 2*every {
			t.Fatalf("server %d keeps %d entries, want at most %d", i, len(log)-1, 2*every)
		}
	}

	for i := range c.n {
		c.crash(i)
	}
	for i := range c.n {
		c.start(i)
	}
	checkAppends(t, finalValue(t, c, key), counts)
	c.waitReplicas(key, v)
	for i, s := range c.servers {
		s.mu.Lock()
		err := s.err
		s.mu.Unlock()
		if err != nil {
			t.Fatalf("server %d after restart: %v", i, err)
		}
	}
	t.Logf("%d appends", sum(counts))
}
