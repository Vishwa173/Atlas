package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ErrUnreachable is returned by the in-memory network when a request or its
// reply was not delivered.
var ErrUnreachable = errors.New("raft: peer unreachable")

// Fault-injection parameters of the in-memory network.
const (
	unreliableDropRate = 0.1                    // per message, request and reply separately
	unreliableMaxDelay = 27 * time.Millisecond  // added to each delivered request
	unreachableMaxWait = 100 * time.Millisecond // how long a failed call takes to fail
	longDelayMaxWait   = 2 * time.Second        // the same, with long delays enabled

	reorderRate     = 0.3                    // per delivered message, with reordering on
	reorderMinDelay = 200 * time.Millisecond // a held-back message waits at least this
	reorderMaxDelay = 2 * time.Second        // and at most this
)

// Network is an in-memory network connecting nodes 0..n-1 in one process.
// It can disconnect nodes, drop and delay messages, and stand in for crashed
// nodes, so tests can exercise Raft under faults without real sockets.
//
// Arguments are deep-copied before delivery, as a real network would
// serialize them, so a handler can never alias the sender's memory.
//
// Unregistering a node behaves like a crash: no handler of the old instance
// runs once Register(id, nil) returns, even for a request already in flight.
type Network struct {
	mu        sync.Mutex
	idle      *sync.Cond // on mu; signalled when a handler call finishes
	handlers  []Handler  // nil while the node is down
	inflight  []int      // handler calls running on each node
	connected []bool
	group     []int // nodes reach each other only within the same group
	settings  settings
	rpcs      atomic.Int64
}

// settings are the network's adjustable fault and delay parameters.
type settings struct {
	reliable   bool          // false: random loss and delay
	longDelays bool          // failed calls take up to longDelayMaxWait
	reordering bool          // some messages are held back for a long time
	latency    time.Duration // fixed one-way delay of every delivered message
}

// delay returns how long one message waits before delivery.
func (s settings) delay(request bool) time.Duration {
	d := s.latency
	if !s.reliable && request {
		d += rand.N(unreliableMaxDelay)
	}
	if s.reordering && rand.Float64() < reorderRate {
		d += reorderMinDelay + rand.N(reorderMaxDelay-reorderMinDelay)
	}
	return d
}

// NewNetwork returns a reliable network of n nodes, all connected and none
// registered.
func NewNetwork(n int) *Network {
	net := &Network{
		handlers:  make([]Handler, n),
		inflight:  make([]int, n),
		connected: make([]bool, n),
		group:     make([]int, n),
		settings:  settings{reliable: true},
	}
	net.idle = sync.NewCond(&net.mu)
	for i := range net.connected {
		net.connected[i] = true
	}
	return net
}

// Register sets the handler that receives RPCs addressed to node id.
// A nil handler marks the node as down: calls to it fail, and Register waits
// for handler calls already running on the old handler to return.
func (net *Network) Register(id int, h Handler) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.handlers[id] = h
	for h == nil && net.inflight[id] > 0 {
		net.idle.Wait()
	}
}

// begin claims delivery of a call routed to h at node to. It fails if h is
// no longer the registered handler or either end has been disconnected
// since the call was routed. A successful begin must be paired with end.
func (net *Network) begin(from, to int, h Handler) bool {
	net.mu.Lock()
	defer net.mu.Unlock()
	if net.handlers[to] != h || !net.reachable(from, to) {
		return false
	}
	net.inflight[to]++
	return true
}

// end releases a delivery claimed by begin.
func (net *Network) end(to int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.inflight[to]--
	net.idle.Broadcast()
}

// reachable reports whether a message from -> to can be delivered: both
// ends connected and on the same side of any partition. Caller holds mu.
func (net *Network) reachable(from, to int) bool {
	return net.connected[from] && net.connected[to] && net.group[from] == net.group[to]
}

// Partition splits the network: nodes in the same group reach each other,
// and no message crosses between groups. A node in no group is cut off from
// every other node. Partition replaces any earlier partition; Connect and
// Disconnect apply on top of it.
func (net *Network) Partition(groups ...[]int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	for i := range net.group {
		net.group[i] = len(groups) + i + 1 // a group of its own
	}
	for g, members := range groups {
		for _, id := range members {
			net.group[id] = g
		}
	}
}

// Heal removes any partition, so every connected node reaches every other.
func (net *Network) Heal() {
	net.mu.Lock()
	defer net.mu.Unlock()
	clear(net.group)
}

// Connect reattaches node id to the network.
func (net *Network) Connect(id int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.connected[id] = true
}

// Disconnect detaches node id: it can neither send nor receive until
// reconnected. Its handler keeps running.
func (net *Network) Disconnect(id int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.connected[id] = false
}

// SetReliable turns random message loss and delay off (true) or on (false).
func (net *Network) SetReliable(reliable bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.settings.reliable = reliable
}

// SetLongDelays makes failed calls take up to longDelayMaxWait instead of
// unreachableMaxWait before returning, like a slow TCP timeout.
func (net *Network) SetLongDelays(long bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.settings.longDelays = long
}

// SetReordering holds back a random share of requests and replies for a
// long time (reorderMinDelay to reorderMaxDelay), so they arrive after
// messages sent well after them.
func (net *Network) SetReordering(on bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.settings.reordering = on
}

// SetLatency gives every delivered request and reply a fixed one-way delay,
// so a call that succeeds takes at least 2*d.
func (net *Network) SetLatency(d time.Duration) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.settings.latency = d
}

// RPCCount returns the number of calls attempted so far, delivered or not.
func (net *Network) RPCCount() int64 {
	return net.rpcs.Load()
}

// Transport returns the Transport through which node from sends RPCs.
func (net *Network) Transport(from int) Transport {
	return &netTransport{net: net, from: from}
}

// route reports the handler for a call from -> to, or nil if either end is
// disconnected or the destination is down, along with the current settings.
func (net *Network) route(from, to int) (Handler, settings) {
	net.mu.Lock()
	defer net.mu.Unlock()
	var h Handler
	if to >= 0 && to < len(net.handlers) && net.reachable(from, to) {
		h = net.handlers[to]
	}
	return h, net.settings
}

// netTransport is the Transport of one node on a Network.
type netTransport struct {
	net  *Network
	from int
}

func (t *netTransport) RequestVote(ctx context.Context, peer int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	a := *args
	return call(ctx, t.net, t.from, peer, func(h Handler) *RequestVoteReply {
		return h.HandleRequestVote(&a)
	})
}

func (t *netTransport) AppendEntries(ctx context.Context, peer int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	a := cloneAppendEntriesArgs(args)
	return call(ctx, t.net, t.from, peer, func(h Handler) *AppendEntriesReply {
		return h.HandleAppendEntries(a)
	})
}

func (t *netTransport) InstallSnapshot(ctx context.Context, peer int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	a := *args
	a.Data = slices.Clone(args.Data)
	return call(ctx, t.net, t.from, peer, func(h Handler) *InstallSnapshotReply {
		return h.HandleInstallSnapshot(&a)
	})
}

// call delivers one RPC from -> to through net, applying the network's
// current faults. The handler runs on the caller's goroutine.
func call[R any](ctx context.Context, net *Network, from, to int, handle func(Handler) *R) (*R, error) {
	net.rpcs.Add(1)

	h, s := net.route(from, to)
	if h == nil || (!s.reliable && rand.Float64() < unreliableDropRate) {
		return nil, failAfterTimeout(ctx, s.longDelays)
	}
	if err := sleepCtx(ctx, s.delay(true)); err != nil {
		return nil, err
	}

	// The destination may have crashed or been cut off while the request
	// was in flight; then it never arrives.
	if !net.begin(from, to, h) {
		return nil, failAfterTimeout(ctx, s.longDelays)
	}
	reply := handle(h)
	net.end(to)

	// The reply travels back over the network too: it is lost if either end
	// was disconnected while the handler ran, or by random loss.
	h, s = net.route(from, to)
	if h == nil || (!s.reliable && rand.Float64() < unreliableDropRate) {
		return nil, failAfterTimeout(ctx, s.longDelays)
	}
	if err := sleepCtx(ctx, s.delay(false)); err != nil {
		return nil, err
	}
	return reply, nil
}

// failAfterTimeout waits a random time, as a caller would before giving up
// on a lost message, and returns ErrUnreachable or the context's error.
func failAfterTimeout(ctx context.Context, longDelays bool) error {
	limit := unreachableMaxWait
	if longDelays {
		limit = longDelayMaxWait
	}
	if err := sleepCtx(ctx, rand.N(limit)); err != nil {
		return err
	}
	return ErrUnreachable
}

// sleepCtx sleeps for d or until ctx is done, whichever comes first.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// cloneAppendEntriesArgs deep-copies args, including every entry's command.
func cloneAppendEntriesArgs(args *AppendEntriesArgs) *AppendEntriesArgs {
	a := *args
	a.Entries = slices.Clone(args.Entries)
	for i := range a.Entries {
		a.Entries[i].Command = slices.Clone(a.Entries[i].Command)
	}
	return &a
}
