package raft

import (
	"fmt"
	"testing"
	"time"
)

// newSoloNode starts a one-node cluster, which elects itself and commits
// each entry as soon as it is appended, and waits until it leads.
func newSoloNode(t *testing.T, applyCh chan ApplyMsg) *Raft {
	t.Helper()
	net := NewNetwork(1)
	rf, err := New(0, 1, net.Transport(0), NewMemPersister(), testConfig, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	net.Register(0, rf)
	t.Cleanup(rf.Stop)
	deadline := time.Now().Add(checkTimeout)
	for {
		if _, isLeader := rf.State(); isLeader {
			return rf
		}
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(pollInterval)
	}
}

func TestApplyInOrder(t *testing.T) {
	applyCh := make(chan ApplyMsg, 16)
	rf := newSoloNode(t, applyCh)

	const cmds = 200
	for i := range cmds {
		if _, _, isLeader := rf.Start(fmt.Appendf(nil, "cmd-%d", i)); !isLeader {
			t.Fatal("single node lost leadership")
		}
	}
	// Index 1 is the no-op; commands follow at 2, 3, ...
	for want := uint64(1); want <= cmds+1; want++ {
		select {
		case m := <-applyCh:
			if m.Index != want {
				t.Fatalf("applied index %d, want %d", m.Index, want)
			}
			wantCmd := fmt.Sprintf("cmd-%d", want-2)
			if want == 1 {
				if m.Command != nil {
					t.Fatalf("index 1 = %q, want the no-op", m.Command)
				}
			} else if string(m.Command) != wantCmd {
				t.Fatalf("index %d = %q, want %q", want, m.Command, wantCmd)
			}
		case <-time.After(checkTimeout):
			t.Fatalf("index %d never applied", want)
		}
	}
	select {
	case m := <-applyCh:
		t.Fatalf("extra entry applied: %+v", m)
	case <-time.After(2 * testConfig.HeartbeatInterval):
	}
}

func TestApplierCallsBackIntoNode(t *testing.T) {
	applyCh := make(chan ApplyMsg)
	rf := newSoloNode(t, applyCh)

	// Each applied entry triggers the next Start from the receiving side,
	// which deadlocks if the applier sends while holding the node's lock.
	rf.Start([]byte("0"))
	for i := 1; i <= 20; i++ {
		select {
		case <-applyCh:
			rf.State()
			rf.Start(fmt.Appendf(nil, "%d", i))
		case <-time.After(checkTimeout):
			t.Fatalf("stalled after %d entries", i)
		}
	}
}

func TestStopWithBlockedApply(t *testing.T) {
	applyCh := make(chan ApplyMsg) // nobody receives
	net := NewNetwork(1)
	rf, err := New(0, 1, net.Transport(0), NewMemPersister(), testConfig, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	net.Register(0, rf)
	time.Sleep(testConfig.ElectionTimeoutMax + 2*pollInterval)
	rf.Start([]byte("x"))

	stopped := make(chan struct{})
	go func() {
		rf.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(checkTimeout):
		t.Fatal("Stop hung on an apply nobody receives")
	}
}
