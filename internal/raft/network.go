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
)

// Network is an in-memory network connecting nodes 0..n-1 in one process.
// It can disconnect nodes, drop and delay messages, and stand in for crashed
// nodes, so tests can exercise Raft under faults without real sockets.
//
// Arguments are deep-copied before delivery, as a real network would
// serialize them, so a handler can never alias the sender's memory.
type Network struct {
	mu        sync.Mutex
	handlers  []Handler // nil while the node is down
	connected []bool
	settings  settings
	rpcs      atomic.Int64
}

// settings are the network's adjustable fault and delay parameters.
type settings struct {
	reliable   bool          // false: random loss and delay
	longDelays bool          // failed calls take up to longDelayMaxWait
	latency    time.Duration // fixed one-way delay of every delivered message
}

// NewNetwork returns a reliable network of n nodes, all connected and none
// registered.
func NewNetwork(n int) *Network {
	net := &Network{
		handlers:  make([]Handler, n),
		connected: make([]bool, n),
		settings:  settings{reliable: true},
	}
	for i := range net.connected {
		net.connected[i] = true
	}
	return net
}

// Register sets the handler that receives RPCs addressed to node id.
// A nil handler marks the node as down: calls to it fail.
func (net *Network) Register(id int, h Handler) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.handlers[id] = h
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
	if to >= 0 && to < len(net.handlers) && net.connected[from] && net.connected[to] {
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

// call delivers one RPC from -> to through net, applying the network's
// current faults. The handler runs on the caller's goroutine.
func call[R any](ctx context.Context, net *Network, from, to int, handle func(Handler) *R) (*R, error) {
	net.rpcs.Add(1)

	h, s := net.route(from, to)
	if h == nil || (!s.reliable && rand.Float64() < unreliableDropRate) {
		return nil, failAfterTimeout(ctx, s.longDelays)
	}
	delay := s.latency
	if !s.reliable {
		delay += rand.N(unreliableMaxDelay)
	}
	if err := sleepCtx(ctx, delay); err != nil {
		return nil, err
	}

	reply := handle(h)

	// The reply travels back over the network too: it is lost if either end
	// was disconnected while the handler ran, or by random loss.
	h, s = net.route(from, to)
	if h == nil || (!s.reliable && rand.Float64() < unreliableDropRate) {
		return nil, failAfterTimeout(ctx, s.longDelays)
	}
	if err := sleepCtx(ctx, s.latency); err != nil {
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
