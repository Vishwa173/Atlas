package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Vishwa173/Atlas/internal/kv"
	"github.com/Vishwa173/Atlas/internal/storage"
	"github.com/Vishwa173/Atlas/internal/transport"
)

// testCluster is n Nodes on localhost TCP ports, each with its own
// directory, so that nodes can be stopped and restarted in place.
type testCluster struct {
	t     *testing.T
	addrs []string
	dirs  []string
	nodes []*Node // nil while stopped
	cfg   kv.Config
}

func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	return newTestClusterWith(t, n, kv.Config{RequestTimeout: 500 * time.Millisecond})
}

// newTestClusterWith is newTestCluster with every node's KV configured by cfg.
func newTestClusterWith(t *testing.T, n int, cfg kv.Config) *testCluster {
	t.Helper()
	c := &testCluster{t: t, addrs: make([]string, n), dirs: make([]string, n), nodes: make([]*Node, n), cfg: cfg}
	listeners := make([]net.Listener, n)
	for i := range n {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = lis
		c.addrs[i] = lis.Addr().String()
		c.dirs[i] = t.TempDir()
	}
	for i := range n {
		c.start(i, listeners[i])
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	return c
}

// start runs node i; lis may be nil to listen on its address again.
func (c *testCluster) start(i int, lis net.Listener) {
	c.t.Helper()
	n, err := Start(Config{
		ID:       i,
		Addrs:    c.addrs,
		Dir:      c.dirs[i],
		Listener: lis,
		KV:       c.cfg,
	})
	if err != nil {
		c.t.Fatalf("node %d: %v", i, err)
	}
	c.nodes[i] = n
}

func (c *testCluster) stop(i int) {
	c.t.Helper()
	if c.nodes[i] == nil {
		return
	}
	if err := c.nodes[i].Close(); err != nil {
		c.t.Errorf("node %d: Close: %v", i, err)
	}
	c.nodes[i] = nil
}

func (c *testCluster) leader() int {
	c.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for i, n := range c.nodes {
			if n == nil {
				continue
			}
			if _, isLeader := n.KV().Raft().State(); isLeader {
				return i
			}
		}
	}
	c.t.Fatal("no leader elected")
	return -1
}

func (c *testCluster) clerk() *kv.Clerk {
	c.t.Helper()
	conns := make([]kv.Conn, len(c.addrs))
	for i, addr := range c.addrs {
		conn, err := transport.DialKV(addr, 0)
		if err != nil {
			c.t.Fatal(err)
		}
		c.t.Cleanup(func() { conn.Close() })
		conns[i] = conn
	}
	return kv.NewClerk(conns)
}

// waitValue waits until node i's DB holds want for key.
func (c *testCluster) waitValue(i int, key, want string) {
	c.t.Helper()
	var got []byte
	var err error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if got, err = c.nodes[i].KV().LocalGet([]byte(key)); err == nil && string(got) == want {
			return
		}
	}
	c.t.Fatalf("node %d: %q = %q, %v; want %q", i, key, got, err, want)
}

func TestClusterServesOverGRPC(t *testing.T) {
	c := newTestCluster(t, 3)
	ck := c.clerk()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := ck.Get(ctx, []byte("a")); !errors.Is(err, kv.ErrNoKey) {
		t.Fatalf("Get of a missing key: %v, want ErrNoKey", err)
	}
	if err := ck.Put(ctx, []byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := ck.Append(ctx, []byte("a"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if v, err := ck.Get(ctx, []byte("a")); err != nil || string(v) != "12" {
		t.Fatalf("Get = %q, %v; want 12", v, err)
	}
	if err := ck.Put(ctx, []byte("\x00raft/applied"), nil); !errors.Is(err, kv.ErrReservedKey) {
		t.Fatalf("Put of a reserved key: %v, want ErrReservedKey", err)
	}
	if err := ck.Delete(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := ck.Get(ctx, []byte("a")); !errors.Is(err, kv.ErrNoKey) {
		t.Fatalf("Get after Delete: %v, want ErrNoKey", err)
	}
}

func TestClusterSurvivesLeaderRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	ck := c.clerk()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	want := ""
	write := func(n int) {
		t.Helper()
		for range n {
			tok := fmt.Sprintf("[%d]", len(want))
			if err := ck.Append(ctx, []byte("k"), []byte(tok)); err != nil {
				t.Fatal(err)
			}
			want += tok
		}
	}

	write(10)
	old := c.leader()
	c.stop(old)
	start := time.Now()
	write(1)
	t.Logf("first write after killing the leader took %v", time.Since(start).Round(time.Millisecond))
	write(10)

	c.start(old, nil)
	write(1)
	for i := range c.nodes {
		c.waitValue(i, "k", want)
	}

	// Restart every node: all state comes back from disk.
	for i := range c.nodes {
		c.stop(i)
	}
	for i := range c.nodes {
		c.start(i, nil)
	}
	if v, err := ck.Get(ctx, []byte("k")); err != nil || string(v) != want {
		t.Fatalf("after a full restart, Get = %q, %v; want %q", v, err, want)
	}
}

func TestStartFailsCleanly(t *testing.T) {
	dir := t.TempDir()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	if _, err := Start(Config{ID: 3, Addrs: []string{lis.Addr().String()}, Dir: dir}); err == nil {
		t.Fatal("Start accepted an out-of-range id")
	}
	// The address is taken, so Start must fail and release the files it
	// opened: a second Start on the same directory must not find them locked.
	if _, err := Start(Config{ID: 0, Addrs: []string{lis.Addr().String()}, Dir: dir}); err == nil {
		t.Fatal("Start succeeded on an address in use")
	}
	db, err := storage.Open(dir+"/data", storage.Options{})
	if err != nil {
		t.Fatalf("data directory still locked after a failed Start: %v", err)
	}
	db.Close()
}

func TestStatusReportsOneLeader(t *testing.T) {
	c := newTestCluster(t, 3)
	ck := c.clerk()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := ck.Put(ctx, []byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	leader := c.leader()

	leaders := 0
	for i, addr := range c.addrs {
		conn, err := transport.DialKV(addr, 0)
		if err != nil {
			t.Fatal(err)
		}
		st, err := conn.Status(ctx)
		conn.Close()
		if err != nil {
			t.Fatalf("node %d: Status: %v", i, err)
		}
		if int(st.Id) != i || st.Term == 0 {
			t.Fatalf("node %d: status %v", i, st)
		}
		if st.IsLeader {
			leaders++
			if i != leader {
				t.Fatalf("node %d reports leading, but node %d leads", i, leader)
			}
			if st.Applied < 2 {
				t.Fatalf("leader applied %d, want at least 2 (no-op and Put)", st.Applied)
			}
		}
	}
	if leaders != 1 {
		t.Fatalf("%d nodes report leading, want 1", leaders)
	}
}

// TestClusterSnapshotOverGRPC stops a follower while the others write
// enough to compact their logs past it, then restarts it: it can catch up
// only through a snapshot sent over gRPC, in several chunks.
func TestClusterSnapshotOverGRPC(t *testing.T) {
	c := newTestClusterWith(t, 3, kv.Config{RequestTimeout: 500 * time.Millisecond, CompactEntries: 20})
	ck := c.clerk()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	f := (c.leader() + 1) % 3
	c.stop(f)
	value := strings.Repeat("v", 16<<10)
	const keys = 150
	for i := range keys {
		if err := ck.Put(ctx, fmt.Appendf(nil, "k%03d", i), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	c.start(f, nil)
	c.waitValue(f, fmt.Sprintf("k%03d", keys-1), value)
	if n := c.nodes[f].KV().Status().Snapshots; n == 0 {
		t.Fatal("restarted node caught up without a snapshot")
	}
	for i := range keys {
		if v, err := c.nodes[f].KV().LocalGet(fmt.Appendf(nil, "k%03d", i)); err != nil || string(v) != value {
			t.Fatalf("k%03d = %d bytes, %v", i, len(v), err)
		}
	}
}
