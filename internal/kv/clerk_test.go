package kv

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"
)

// testRequestTimeout is short so clerks give up quickly on a server that
// lost leadership and move on.
const testRequestTimeout = 500 * time.Millisecond

// opTimeout bounds one clerk operation in tests: long enough to ride out
// several elections and restarts.
const opTimeout = 20 * time.Second

func token(client, n int) string {
	return fmt.Sprintf("[%d.%d]", client, n)
}

// workload runs clients clerks, each appending token(client, n) for
// n = 0, 1, ... to key until stop is closed, and checking now and then that
// a Get sees its own latest append. It returns how many appends each client
// completed.
func workload(t *testing.T, c *testCluster, key []byte, clients int, stop <-chan struct{}) []int {
	t.Helper()
	counts := make([]int, clients)
	var wg sync.WaitGroup
	for id := range clients {
		wg.Go(func() {
			ck := c.clerk()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
				err := ck.Append(ctx, key, []byte(token(id, n)))
				if err != nil {
					cancel()
					t.Errorf("client %d: Append %d: %v", id, n, err)
					return
				}
				counts[id] = n + 1
				if n%5 == 0 {
					v, err := ck.Get(ctx, key)
					if err != nil || !strings.Contains(string(v), token(id, n)) {
						cancel()
						t.Errorf("client %d: Get after Append %d = %q, %v", id, n, v, err)
						return
					}
				}
				cancel()
			}
		})
	}
	wg.Wait()
	return counts
}

// checkAppends checks that value holds every token client id appended,
// counts[id] of them, each exactly once and in order, and nothing else.
func checkAppends(t *testing.T, value []byte, counts []int) {
	t.Helper()
	v := string(value)
	total := 0
	for id, n := range counts {
		last := -1
		for i := range n {
			tok := token(id, i)
			pos := strings.Index(v, tok)
			if pos < 0 {
				t.Fatalf("client %d: append %d lost", id, i)
			}
			if strings.Count(v, tok) != 1 {
				t.Fatalf("client %d: append %d applied %d times", id, i, strings.Count(v, tok))
			}
			if pos < last {
				t.Fatalf("client %d: append %d out of order", id, i)
			}
			last = pos
			total += len(tok)
		}
	}
	if total != len(v) {
		t.Fatalf("value holds %d bytes beyond the appends made", len(v)-total)
	}
}

// finalValue reads key through a fresh clerk.
func finalValue(t *testing.T, c *testCluster, key []byte) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	v, err := c.clerk().Get(ctx, key)
	if err != nil {
		t.Fatalf("final Get: %v", err)
	}
	return v
}

func TestClerkBasic(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout})
	ck := c.clerk()
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	if _, err := ck.Get(ctx, []byte("a")); !errors.Is(err, ErrNoKey) {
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
	if err := ck.Delete(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := ck.Get(ctx, []byte("a")); !errors.Is(err, ErrNoKey) {
		t.Fatalf("Get after Delete: %v, want ErrNoKey", err)
	}
	if err := ck.Put(ctx, []byte("\x00raft/applied"), nil); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("Put of a reserved key: %v, want ErrReservedKey", err)
	}
}

func TestClerkGivesUpWhenContextEnds(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout})
	for i := range c.n {
		c.disconnect(i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := c.clerk().Put(ctx, []byte("a"), []byte("1")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put with no server reachable: %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Put returned after %v, want about 200ms", d)
	}
}

func TestClerkConcurrent(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout})
	key := []byte("k")
	stop := make(chan struct{})
	time.AfterFunc(2*time.Second, func() { close(stop) })
	counts := workload(t, c, key, 5, stop)
	v := finalValue(t, c, key)
	checkAppends(t, v, counts)
	c.waitReplicas(key, v)
	t.Logf("%d appends", sum(counts))
}

func TestClerkUnreliable(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout})
	c.setUnreliable(true)
	key := []byte("k")
	stop := make(chan struct{})
	time.AfterFunc(3*time.Second, func() { close(stop) })
	counts := workload(t, c, key, 5, stop)
	c.setUnreliable(false)
	v := finalValue(t, c, key)
	checkAppends(t, v, counts)
	c.waitReplicas(key, v)
	t.Logf("%d appends", sum(counts))
}

func TestClerkLeaderPartitioned(t *testing.T) {
	c := newTestCluster(t, 5, Config{RequestTimeout: testRequestTimeout})
	key := []byte("k")
	stop := make(chan struct{})
	var counts []int
	done := make(chan struct{})
	go func() {
		counts = workload(t, c, key, 5, stop)
		close(done)
	}()
	for range 4 {
		time.Sleep(500 * time.Millisecond)
		l := c.leader()
		c.disconnect(l)
		time.Sleep(time.Second)
		c.connect(l)
	}
	close(stop)
	<-done
	v := finalValue(t, c, key)
	checkAppends(t, v, counts)
	c.waitReplicas(key, v)
	t.Logf("%d appends", sum(counts))
}

func TestClerkCrashRestart(t *testing.T) {
	for _, unreliable := range []bool{false, true} {
		t.Run(fmt.Sprintf("unreliable=%v", unreliable), func(t *testing.T) {
			if testing.Short() && unreliable {
				t.Skip("long test")
			}
			testCrashRestart(t, unreliable)
		})
	}
}

// testCrashRestart runs rounds of clients, each appending to its own key,
// while crashing and restarting one server at a time. After each round it
// restarts the whole cluster, so every server recovers from disk alone, and
// checks that every round's appends so far were applied exactly once, in
// order, on every server.
func testCrashRestart(t *testing.T, unreliable bool) {
	c := newTestCluster(t, 3, Config{RequestTimeout: testRequestTimeout})
	c.setUnreliable(unreliable)

	var counts [][]int
	for round := range 3 {
		key := []byte(fmt.Sprintf("k%d", round))
		stop := make(chan struct{})
		done := make(chan []int)
		go func() { done <- workload(t, c, key, 5, stop) }()
		for range 3 {
			i := rand.N(c.n)
			time.Sleep(time.Duration(200+rand.N(300)) * time.Millisecond)
			c.crash(i)
			time.Sleep(time.Duration(200+rand.N(500)) * time.Millisecond)
			c.start(i)
		}
		close(stop)
		counts = append(counts, <-done)
		if t.Failed() {
			return
		}

		for i := range c.n {
			c.crash(i)
		}
		for i := range c.n {
			c.start(i)
		}

		for r := range counts {
			key := []byte(fmt.Sprintf("k%d", r))
			v := finalValue(t, c, key)
			checkAppends(t, v, counts[r])
			c.waitReplicas(key, v)
		}
		t.Logf("round %d: %d appends", round, sum(counts[round]))
	}
}

func sum(xs []int) int {
	s := 0
	for _, x := range xs {
		s += x
	}
	return s
}
