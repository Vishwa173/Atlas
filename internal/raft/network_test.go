package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// echoHandler records the calls it receives and grants every vote.
type echoHandler struct {
	votes   atomic.Int64
	appends atomic.Int64
	lastAE  atomic.Pointer[AppendEntriesArgs]
	lastIS  atomic.Pointer[InstallSnapshotArgs]
}

func (h *echoHandler) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	h.votes.Add(1)
	return &RequestVoteReply{Term: args.Term, VoteGranted: true}
}

func (h *echoHandler) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	h.appends.Add(1)
	h.lastAE.Store(args)
	return &AppendEntriesReply{Term: args.Term, Success: true}
}

func (h *echoHandler) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	h.lastIS.Store(args)
	return &InstallSnapshotReply{Term: args.Term, Success: true}
}

func newTestNetwork(n int) (*Network, []*echoHandler) {
	net := NewNetwork(n)
	hs := make([]*echoHandler, n)
	for i := range hs {
		hs[i] = &echoHandler{}
		net.Register(i, hs[i])
	}
	return net, hs
}

func TestNetworkDelivers(t *testing.T) {
	net, hs := newTestNetwork(2)
	ctx := context.Background()

	reply, err := net.Transport(0).RequestVote(ctx, 1, &RequestVoteArgs{Term: 7, CandidateID: 0})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Term != 7 || !reply.VoteGranted {
		t.Fatalf("reply = %+v", reply)
	}
	if _, err := net.Transport(1).AppendEntries(ctx, 0, &AppendEntriesArgs{Term: 7}); err != nil {
		t.Fatal(err)
	}
	if hs[1].votes.Load() != 1 || hs[0].appends.Load() != 1 {
		t.Fatalf("votes at 1 = %d, appends at 0 = %d", hs[1].votes.Load(), hs[0].appends.Load())
	}
	if got := net.RPCCount(); got != 2 {
		t.Fatalf("RPCCount = %d, want 2", got)
	}
}

func TestNetworkUnreachable(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		setup func(net *Network)
	}{
		{"receiver disconnected", func(net *Network) { net.Disconnect(1) }},
		{"sender disconnected", func(net *Network) { net.Disconnect(0) }},
		{"receiver down", func(net *Network) { net.Register(1, nil) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			net, hs := newTestNetwork(2)
			tc.setup(net)
			_, err := net.Transport(0).RequestVote(ctx, 1, &RequestVoteArgs{Term: 1})
			if !errors.Is(err, ErrUnreachable) {
				t.Fatalf("err = %v, want ErrUnreachable", err)
			}
			if hs[1].votes.Load() != 0 {
				t.Fatal("handler ran although the call failed")
			}
		})
	}

	net, _ := newTestNetwork(2)
	if _, err := net.Transport(0).RequestVote(ctx, 5, &RequestVoteArgs{}); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("unknown peer: err = %v, want ErrUnreachable", err)
	}
}

func TestNetworkReconnect(t *testing.T) {
	net, _ := newTestNetwork(2)
	ctx := context.Background()
	net.Disconnect(1)
	if _, err := net.Transport(0).RequestVote(ctx, 1, &RequestVoteArgs{}); err == nil {
		t.Fatal("call to disconnected node succeeded")
	}
	net.Connect(1)
	if _, err := net.Transport(0).RequestVote(ctx, 1, &RequestVoteArgs{}); err != nil {
		t.Fatalf("after reconnect: %v", err)
	}
}

// TestNetworkReplyLost checks that a request can be executed while its reply
// is lost: the case where a caller must not assume the call had no effect.
func TestNetworkReplyLost(t *testing.T) {
	net := NewNetwork(2)
	h := &disconnectingHandler{net: net, id: 1}
	net.Register(1, h)

	_, err := net.Transport(0).RequestVote(context.Background(), 1, &RequestVoteArgs{})
	if !errors.Is(err, ErrUnreachable) {
		t.Fatalf("err = %v, want ErrUnreachable", err)
	}
	if !h.ran.Load() {
		t.Fatal("handler did not run")
	}
}

// disconnectingHandler disconnects its own node while handling a call.
type disconnectingHandler struct {
	echoHandler
	net *Network
	id  int
	ran atomic.Bool
}

func (h *disconnectingHandler) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	h.ran.Store(true)
	h.net.Disconnect(h.id)
	return &RequestVoteReply{Term: args.Term}
}

func TestNetworkUnreliable(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	net, hs := newTestNetwork(2)
	net.SetReliable(false)
	ctx := context.Background()

	const calls = 500
	results := make(chan error, calls)
	for range calls {
		go func() {
			_, err := net.Transport(0).RequestVote(ctx, 1, &RequestVoteArgs{})
			results <- err
		}()
	}
	failed := 0
	for range calls {
		if err := <-results; err != nil {
			if !errors.Is(err, ErrUnreachable) {
				t.Fatal(err)
			}
			failed++
		}
	}

	// Each call survives two independent 10% drops: expected failure rate
	// 1 - 0.9*0.9 = 19%, so 95 of 500. The bounds are loose to avoid flakes.
	if failed < 50 || failed > 150 {
		t.Fatalf("%d of %d calls failed, want about 95", failed, calls)
	}
	// Requests dropped on the way out never reach the handler.
	if ran := hs[1].votes.Load(); ran == calls || ran < int64(calls-failed) {
		t.Fatalf("handler ran %d times with %d failures", ran, failed)
	}
}

func TestNetworkCopiesArgs(t *testing.T) {
	net, hs := newTestNetwork(2)
	args := &AppendEntriesArgs{
		Term:    1,
		Entries: []Entry{{Index: 1, Term: 1, Command: []byte("put a 1")}},
	}
	if _, err := net.Transport(0).AppendEntries(context.Background(), 1, args); err != nil {
		t.Fatal(err)
	}
	args.Entries[0].Command[0] = 'X'
	args.Entries[0].Term = 99

	got := hs[1].lastAE.Load()
	if got == args {
		t.Fatal("handler received the sender's pointer")
	}
	if e := got.Entries[0]; e.Term != 1 || string(e.Command) != "put a 1" {
		t.Fatalf("handler's entry changed with the sender's: %+v", e)
	}
}

func TestNetworkContextCancel(t *testing.T) {
	net, _ := newTestNetwork(2)
	net.SetLongDelays(true)
	net.Disconnect(1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	start := time.Now()
	for range 20 {
		_, err := net.Transport(0).RequestVote(ctx, 1, &RequestVoteArgs{})
		if err == nil {
			t.Fatal("call to disconnected node succeeded")
		}
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("20 calls took %v after the context expired; want prompt failure", d)
	}
}

func TestNetworkLatency(t *testing.T) {
	net, _ := newTestNetwork(2)
	const d = 20 * time.Millisecond
	net.SetLatency(d)

	start := time.Now()
	if _, err := net.Transport(0).RequestVote(context.Background(), 1, &RequestVoteArgs{}); err != nil {
		t.Fatal(err)
	}
	if rtt := time.Since(start); rtt < 2*d {
		t.Fatalf("round trip took %v, want at least %v", rtt, 2*d)
	}
}

func TestNetworkCrashDuringFlight(t *testing.T) {
	net, hs := newTestNetwork(2)
	net.SetLatency(50 * time.Millisecond)

	errc := make(chan error, 1)
	go func() {
		_, err := net.Transport(0).RequestVote(context.Background(), 1, &RequestVoteArgs{Term: 1})
		errc <- err
	}()
	time.Sleep(10 * time.Millisecond) // the request is now in flight
	net.Register(1, nil)

	if err := <-errc; err == nil {
		t.Fatal("call to a node that crashed mid-flight succeeded")
	}
	if n := hs[1].votes.Load(); n != 0 {
		t.Fatalf("crashed node handled %d requests", n)
	}
}

// blockingHandler holds every RequestVote until release is closed.
type blockingHandler struct {
	echoHandler
	started chan struct{}
	release chan struct{}
}

func (h *blockingHandler) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	close(h.started)
	<-h.release
	return h.echoHandler.HandleRequestVote(args)
}

func TestNetworkUnregisterWaitsForHandler(t *testing.T) {
	net := NewNetwork(2)
	h := &blockingHandler{started: make(chan struct{}), release: make(chan struct{})}
	net.Register(1, h)
	go net.Transport(0).RequestVote(context.Background(), 1, &RequestVoteArgs{Term: 1})
	<-h.started

	unregistered := make(chan struct{})
	go func() {
		net.Register(1, nil)
		close(unregistered)
	}()
	select {
	case <-unregistered:
		t.Fatal("Register(nil) returned while a handler was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(h.release)
	select {
	case <-unregistered:
	case <-time.After(time.Second):
		t.Fatal("Register(nil) did not return after the handler finished")
	}
}

func TestNetworkReordering(t *testing.T) {
	net, _ := newTestNetwork(2)
	net.SetReordering(true)

	const calls = 200
	slow := atomic.Int64{}
	done := make(chan struct{}, calls)
	for range calls {
		go func() {
			start := time.Now()
			if _, err := net.Transport(0).RequestVote(context.Background(), 1, &RequestVoteArgs{}); err == nil &&
				time.Since(start) >= reorderMinDelay {
				slow.Add(1)
			}
			done <- struct{}{}
		}()
	}
	for range calls {
		<-done
	}
	// Each call is held back with probability 1 - (1-0.3)^2 = 0.51 (request
	// or reply); allow generous slack either side.
	if got := slow.Load(); got < calls/4 || got > calls*3/4 {
		t.Fatalf("%d of %d calls held back, want about half", got, calls)
	}
}

func TestNetworkPartition(t *testing.T) {
	net, _ := newTestNetwork(5)
	ctx := context.Background()
	reaches := func(from, to int) bool {
		_, err := net.Transport(from).RequestVote(ctx, to, &RequestVoteArgs{})
		return err == nil
	}
	net.Partition([]int{0, 1}, []int{2, 3})
	for _, c := range []struct {
		from, to int
		want     bool
	}{
		{0, 1, true}, {1, 0, true}, {2, 3, true},
		{0, 2, false}, {3, 1, false},
		{4, 0, false}, {2, 4, false}, // node 4 is in no group
	} {
		if got := reaches(c.from, c.to); got != c.want {
			t.Errorf("%d -> %d delivered = %v, want %v", c.from, c.to, got, c.want)
		}
	}

	net.Disconnect(1)
	if reaches(0, 1) {
		t.Error("disconnect ignored inside a partition")
	}
	net.Connect(1)

	net.Heal()
	for from := range 5 {
		for to := range 5 {
			if from != to && !reaches(from, to) {
				t.Errorf("%d -> %d not delivered after Heal", from, to)
			}
		}
	}
}

func TestNetworkCopiesSnapshotData(t *testing.T) {
	net, hs := newTestNetwork(2)
	data := []byte("chunk")
	args := &InstallSnapshotArgs{Term: 1, Data: data, Done: true}
	if _, err := net.Transport(0).InstallSnapshot(context.Background(), 1, args); err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	if got := hs[1].lastIS.Load(); string(got.Data) != "chunk" || got == args {
		t.Fatalf("handler saw %q; want its own copy of the data", got.Data)
	}
}
