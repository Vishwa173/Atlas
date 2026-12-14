package raft

import "context"

// Transport sends RPCs from one node to its peers. Implementations must be
// safe for concurrent use.
//
// A non-nil error means no reply arrived. The request itself may or may not
// have been delivered and executed, so callers must not assume either.
type Transport interface {
	RequestVote(ctx context.Context, peer int, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Handler is the receiving side of a Transport: the RPC handlers a node
// exposes to its peers. Implementations must be safe for concurrent use.
type Handler interface {
	HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply
	HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply
}
