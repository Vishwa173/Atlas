package kv

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Conn is a Clerk's connection to one server. *Server implements it
// directly; a network client implements it by forwarding to a remote
// server. Any error other than ErrNoKey or ErrReservedKey means the request
// may or may not have been applied.
type Conn interface {
	Submit(ctx context.Context, op Op) ([]byte, error)
}

// retryInterval is how long a Clerk waits after every server has failed a
// request before trying them all again, so that it does not spin while the
// cluster elects a leader.
const retryInterval = 20 * time.Millisecond

// Clerk is a client of the key-value service. It finds the leader by trying
// servers in turn, and retries each request, under the same ClientID and
// Seq, until it gets an answer, so that a request is applied at most once
// even when it is sent many times.
//
// A Clerk issues one request at a time and is not safe for concurrent use:
// a server remembers only the latest Seq applied for each client, so a
// client must not start request n+1 while request n could still be applied.
type Clerk struct {
	servers []Conn
	id      uint64
	seq     uint64
	leader  int // server that last answered
}

// NewClerk returns a Clerk with a random client ID that sends requests to
// servers.
func NewClerk(servers []Conn) *Clerk {
	return &Clerk{servers: servers, id: rand.Uint64()}
}

// Get returns the value of key, or ErrNoKey.
func (ck *Clerk) Get(ctx context.Context, key []byte) ([]byte, error) {
	return ck.do(ctx, Op{Kind: OpGet, Key: key})
}

// Put sets key to value.
func (ck *Clerk) Put(ctx context.Context, key, value []byte) error {
	_, err := ck.do(ctx, Op{Kind: OpPut, Key: key, Value: value})
	return err
}

// Append appends value to the value of key.
func (ck *Clerk) Append(ctx context.Context, key, value []byte) error {
	_, err := ck.do(ctx, Op{Kind: OpAppend, Key: key, Value: value})
	return err
}

// Delete removes key.
func (ck *Clerk) Delete(ctx context.Context, key []byte) error {
	_, err := ck.do(ctx, Op{Kind: OpDelete, Key: key})
	return err
}

// do sends op to one server after another, starting with the last one that
// answered, until one gives a definite answer or ctx ends. If ctx ends
// first, it returns ctx's error and op may or may not have been applied.
func (ck *Clerk) do(ctx context.Context, op Op) ([]byte, error) {
	ck.seq++
	op.ClientID, op.Seq = ck.id, ck.seq
	for {
		for range ck.servers {
			v, err := ck.servers[ck.leader].Submit(ctx, op)
			if err == nil || errors.Is(err, ErrNoKey) || errors.Is(err, ErrReservedKey) {
				return v, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			ck.leader = (ck.leader + 1) % len(ck.servers)
		}
		select {
		case <-time.After(retryInterval):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
