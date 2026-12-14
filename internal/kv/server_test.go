package kv

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Vishwa173/Atlas/internal/storage"
)

func submit(s *Server, op Op) ([]byte, error) {
	return s.Submit(context.Background(), op)
}

func TestServerSingleNode(t *testing.T) {
	s := newTestCluster(t, 1, Config{}).servers[0]
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := submit(s, Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a"), Value: []byte("1")}); err == nil {
			break
		} else if !errors.Is(err, ErrWrongLeader) || time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	if v, err := submit(s, Op{Kind: OpGet, ClientID: 1, Seq: 2, Key: []byte("a")}); err != nil || string(v) != "1" {
		t.Fatalf("Get = %q, %v; want 1", v, err)
	}
	if _, err := submit(s, Op{Kind: OpDelete, ClientID: 1, Seq: 3, Key: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(s, Op{Kind: OpGet, ClientID: 1, Seq: 4, Key: []byte("a")}); !errors.Is(err, ErrNoKey) {
		t.Fatalf("Get after Delete: %v, want ErrNoKey", err)
	}
}

func TestServerRejectsBadRequests(t *testing.T) {
	s := newTestCluster(t, 1, Config{}).servers[0]
	if _, err := submit(s, Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("\x00raft/applied")}); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("reserved key: %v, want ErrReservedKey", err)
	}
	if _, err := submit(s, Op{Kind: 0, ClientID: 1, Seq: 1, Key: []byte("a")}); err == nil {
		t.Fatal("invalid kind accepted")
	}
}

func TestServerReplicates(t *testing.T) {
	c := newTestCluster(t, 3, Config{})
	l := c.leader()
	for i := range c.servers {
		if i == l {
			continue
		}
		if _, err := submit(c.servers[i], Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a"), Value: []byte("1")}); !errors.Is(err, ErrWrongLeader) {
			t.Fatalf("follower %d: %v, want ErrWrongLeader", i, err)
		}
	}
	if _, err := submit(c.servers[l], Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a"), Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	// Followers apply on a later heartbeat.
	for i, s := range c.servers {
		for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			v, err := s.LocalGet([]byte("a"))
			if err == nil && string(v) == "1" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d never applied the Put: %q, %v", i, v, err)
			}
		}
	}
}

func TestServerTimesOutWithoutMajority(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: 300 * time.Millisecond})
	l := c.leader()
	for i := range c.servers {
		if i != l {
			c.net.Disconnect(i)
		}
	}
	start := time.Now()
	_, err := submit(c.servers[l], Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a"), Value: []byte("1")})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("Put without a majority: %v, want ErrTimeout", err)
	}
	if d := time.Since(start); d < 300*time.Millisecond || d > time.Second {
		t.Fatalf("timed out after %v, want about 300ms", d)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.servers[l].Submit(ctx, Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a")}); !errors.Is(err, ErrTimeout) {
		t.Fatalf("Put with a cancelled context: %v, want ErrTimeout", err)
	}
	c.servers[l].mu.Lock()
	n := len(c.servers[l].waiters)
	c.servers[l].mu.Unlock()
	if n != 0 {
		t.Fatalf("%d waiters left after timeouts", n)
	}
}

func TestServerDeposedLeaderAnswersWrongLeader(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: 5 * time.Second})
	old := c.leader()
	c.net.Disconnect(old)

	// The old leader accepts the request but cannot commit it.
	errc := make(chan error, 1)
	go func() {
		_, err := submit(c.servers[old], Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a"), Value: []byte("lost")})
		errc <- err
	}()

	// The majority elects a new leader and commits other entries over the
	// old leader's index.
	l := c.leader(old)
	for seq := uint64(1); seq <= 3; seq++ {
		if _, err := submit(c.servers[l], Op{Kind: OpPut, ClientID: 2, Seq: seq, Key: []byte("b"), Value: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}

	c.net.Connect(old)
	select {
	case err := <-errc:
		if !errors.Is(err, ErrWrongLeader) {
			t.Fatalf("old leader's request: %v, want ErrWrongLeader", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("old leader's request never answered")
	}
	if _, err := c.servers[old].LocalGet([]byte("a")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("lost write applied on the old leader: %v", err)
	}
}

func TestServerClose(t *testing.T) {
	c := newTestCluster(t, 3, Config{RequestTimeout: 5 * time.Second})
	l := c.leader()
	for i := range c.servers {
		if i != l {
			c.net.Disconnect(i)
		}
	}
	errc := make(chan error, 1)
	go func() {
		_, err := submit(c.servers[l], Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a")})
		errc <- err
	}()
	time.Sleep(100 * time.Millisecond)
	c.net.Register(l, nil)
	c.servers[l].Close()
	if err := <-errc; !errors.Is(err, ErrStopped) {
		t.Fatalf("pending request after Close: %v, want ErrStopped", err)
	}
	if _, err := submit(c.servers[l], Op{Kind: OpGet, Key: []byte("a")}); !errors.Is(err, ErrStopped) {
		t.Fatalf("Submit after Close: %v, want ErrStopped", err)
	}
}

// TestServerReadWaitsForApply checks that a Get is not served until the DB
// reflects the log through the read index. On a new leader the commit index
// can run ahead of what has been applied, briefly; the test widens that gap
// by rewinding the server's applied index.
func TestServerReadWaitsForApply(t *testing.T) {
	s := newTestCluster(t, 1, Config{}).servers[0]
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := submit(s, Op{Kind: OpPut, ClientID: 1, Seq: 1, Key: []byte("a"), Value: []byte("1")}); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}

	s.mu.Lock()
	s.applied = 0
	s.mu.Unlock()
	got := make(chan string, 1)
	go func() {
		v, err := submit(s, Op{Kind: OpGet, Key: []byte("a")})
		got <- fmt.Sprintf("%s %v", v, err)
	}()
	select {
	case r := <-got:
		t.Fatalf("Get answered %q before the DB caught up with the read index", r)
	case <-time.After(200 * time.Millisecond):
	}

	// The next applied entry moves applied past the read index.
	if _, err := submit(s, Op{Kind: OpPut, ClientID: 1, Seq: 2, Key: []byte("b"), Value: []byte("2")}); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		if r != "1 <nil>" {
			t.Fatalf("Get = %q, want 1", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get never answered after the DB caught up")
	}
}
