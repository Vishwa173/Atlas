package raft

// Entry is one slot of the replicated log. Index starts at 1; index 0 is
// reserved to mean "before the first entry". A nil Command marks the no-op
// a leader appends when it is elected; it carries nothing to apply.
type Entry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// RequestVoteArgs is sent by a candidate to ask a peer for its vote
// (Raft §5.2, Figure 2).
type RequestVoteArgs struct {
	Term         uint64 // candidate's term
	CandidateID  int    // candidate requesting the vote
	LastLogIndex uint64 // index of the candidate's last log entry
	LastLogTerm  uint64 // term of the candidate's last log entry
}

// RequestVoteReply is a peer's answer to RequestVoteArgs.
type RequestVoteReply struct {
	Term        uint64 // responder's current term, for the candidate to update itself
	VoteGranted bool   // true means the candidate received the vote
}

// AppendEntriesArgs is sent by the leader to replicate log entries; with no
// entries it serves as a heartbeat (Raft §5.3, Figure 2).
type AppendEntriesArgs struct {
	Term         uint64  // leader's term
	LeaderID     int     // so followers can redirect clients
	PrevLogIndex uint64  // index of the entry immediately preceding Entries
	PrevLogTerm  uint64  // term of the entry at PrevLogIndex
	Entries      []Entry // entries to store; empty for a heartbeat
	LeaderCommit uint64  // leader's commit index
}

// AppendEntriesReply is a follower's answer to AppendEntriesArgs.
type AppendEntriesReply struct {
	Term    uint64 // responder's current term, for the leader to update itself
	Success bool   // true if the follower held an entry matching PrevLogIndex and PrevLogTerm
}
