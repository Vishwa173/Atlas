// Package transport carries Atlas's RPCs over gRPC: Raft messages between
// nodes, and key-value requests from clients to nodes.
package transport

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Vishwa173/Atlas/internal/raft"
	pb "github.com/Vishwa173/Atlas/proto"
)

// DefaultRPCTimeout bounds one Raft RPC. A peer that does not answer in
// time is treated like a lost message, which Raft already tolerates.
const DefaultRPCTimeout = time.Second

// snapshotRPCTimeout bounds one InstallSnapshot RPC. The reply to the last
// chunk waits until the follower has installed the snapshot, which replaces
// its whole database, so it gets longer than other RPCs.
const snapshotRPCTimeout = 10 * time.Second

var errNoPeer = errors.New("transport: no connection to peer")

// RaftClient sends Raft RPCs to peers over gRPC. It implements
// raft.Transport.
type RaftClient struct {
	conns           []*grpc.ClientConn // indexed by node id; nil for the node itself
	clients         []pb.RaftClient
	timeout         time.Duration
	snapshotTimeout time.Duration
}

// NewRaftClient prepares connections from node me to every other node in
// addrs, indexed by node id. Connections are made lazily and re-established
// automatically, so peers need not be up yet.
func NewRaftClient(me int, addrs []string, timeout time.Duration) (*RaftClient, error) {
	if timeout == 0 {
		timeout = DefaultRPCTimeout
	}
	c := &RaftClient{
		conns:           make([]*grpc.ClientConn, len(addrs)),
		clients:         make([]pb.RaftClient, len(addrs)),
		timeout:         timeout,
		snapshotTimeout: max(timeout, snapshotRPCTimeout),
	}
	for i, addr := range addrs {
		if i == me {
			continue
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns[i] = conn
		c.clients[i] = pb.NewRaftClient(conn)
	}
	return c, nil
}

// Close closes every connection.
func (c *RaftClient) Close() error {
	var errs []error
	for _, conn := range c.conns {
		if conn != nil {
			errs = append(errs, conn.Close())
		}
	}
	return errors.Join(errs...)
}

func (c *RaftClient) client(peer int) (pb.RaftClient, error) {
	if peer < 0 || peer >= len(c.clients) || c.clients[peer] == nil {
		return nil, errNoPeer
	}
	return c.clients[peer], nil
}

// RequestVote implements raft.Transport.
func (c *RaftClient) RequestVote(ctx context.Context, peer int, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	resp, err := cl.RequestVote(ctx, &pb.RequestVoteRequest{
		Term:         args.Term,
		CandidateId:  int32(args.CandidateID),
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: resp.Term, VoteGranted: resp.VoteGranted}, nil
}

// AppendEntries implements raft.Transport.
func (c *RaftClient) AppendEntries(ctx context.Context, peer int, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	entries := make([]*pb.Entry, len(args.Entries))
	for i, e := range args.Entries {
		entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Command: e.Command}
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	resp, err := cl.AppendEntries(ctx, &pb.AppendEntriesRequest{
		Term:         args.Term,
		LeaderId:     int32(args.LeaderID),
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: args.LeaderCommit,
	})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{
		Term:    resp.Term,
		Success: resp.Success,
		XTerm:   resp.XTerm,
		XIndex:  resp.XIndex,
		XLen:    resp.XLen,
	}, nil
}

// InstallSnapshot implements raft.Transport.
func (c *RaftClient) InstallSnapshot(ctx context.Context, peer int, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.snapshotTimeout)
	defer cancel()
	resp, err := cl.InstallSnapshot(ctx, &pb.InstallSnapshotRequest{
		Term:              args.Term,
		LeaderId:          int32(args.LeaderID),
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Chunk:             args.Chunk,
		Data:              args.Data,
		Done:              args.Done,
	})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: resp.Term, Success: resp.Success, CaughtUp: resp.CaughtUp}, nil
}

// RaftService receives Raft RPCs over gRPC and passes them to a node. It
// implements pb.RaftServer.
type RaftService struct {
	pb.UnimplementedRaftServer
	h raft.Handler
}

// NewRaftService returns a service that delivers RPCs to h.
func NewRaftService(h raft.Handler) *RaftService {
	return &RaftService{h: h}
}

// RequestVote implements pb.RaftServer.
func (s *RaftService) RequestVote(_ context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	reply := s.h.HandleRequestVote(&raft.RequestVoteArgs{
		Term:         req.Term,
		CandidateID:  int(req.CandidateId),
		LastLogIndex: req.LastLogIndex,
		LastLogTerm:  req.LastLogTerm,
	})
	return &pb.RequestVoteResponse{Term: reply.Term, VoteGranted: reply.VoteGranted}, nil
}

// AppendEntries implements pb.RaftServer.
//
// Protobuf does not distinguish a nil byte slice from an empty one: both
// arrive as nil, which Raft reads as a leader's no-op. That is safe because
// the key-value service never proposes an empty command.
func (s *RaftService) AppendEntries(_ context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	entries := make([]raft.Entry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = raft.Entry{Index: e.Index, Term: e.Term, Command: e.Command}
	}
	reply := s.h.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term:         req.Term,
		LeaderID:     int(req.LeaderId),
		PrevLogIndex: req.PrevLogIndex,
		PrevLogTerm:  req.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: req.LeaderCommit,
	})
	return &pb.AppendEntriesResponse{
		Term:    reply.Term,
		Success: reply.Success,
		XTerm:   reply.XTerm,
		XIndex:  reply.XIndex,
		XLen:    reply.XLen,
	}, nil
}

// InstallSnapshot implements pb.RaftServer.
func (s *RaftService) InstallSnapshot(_ context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	reply := s.h.HandleInstallSnapshot(&raft.InstallSnapshotArgs{
		Term:              req.Term,
		LeaderID:          int(req.LeaderId),
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Chunk:             req.Chunk,
		Data:              req.Data,
		Done:              req.Done,
	})
	return &pb.InstallSnapshotResponse{Term: reply.Term, Success: reply.Success, CaughtUp: reply.CaughtUp}, nil
}
