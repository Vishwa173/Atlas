package raft

import (
	"context"
	"log"
	"math/rand/v2"
	"os"
	"sync"
	"time"
)

// State is the role a node currently plays.
type State int

// The three Raft roles (Raft §5.1).
const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// none is the value of votedFor and leaderID when no node is chosen.
const none = -1

// tickInterval is how often the ticker checks the election deadline.
const tickInterval = 10 * time.Millisecond

// Config holds a node's timing parameters. Zero fields take defaults.
type Config struct {
	// ElectionTimeoutMin and ElectionTimeoutMax bound the randomized time a
	// follower waits without hearing from a leader before starting an
	// election. Defaults: 150 ms and 300 ms (Raft §5.2).
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration

	// HeartbeatInterval is how often a leader contacts each follower. It must
	// be well below ElectionTimeoutMin. Default: 50 ms.
	HeartbeatInterval time.Duration
}

func (c Config) withDefaults() Config {
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if c.ElectionTimeoutMax == 0 {
		c.ElectionTimeoutMax = 2 * c.ElectionTimeoutMin
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	return c
}

// debug enables per-node event logging; set RAFT_DEBUG=1.
var debug = os.Getenv("RAFT_DEBUG") != ""

// Raft is one node of a Raft cluster of n nodes numbered 0..n-1.
//
// All fields below mu are guarded by it. No method holds mu while sending an
// RPC: replies are handled by re-acquiring mu and re-checking that the term
// and role they were sent under still hold.
type Raft struct {
	me        int
	n         int
	transport Transport
	cfg       Config

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu sync.Mutex

	// Persistent state (Figure 2). Not yet written to disk.
	currentTerm uint64
	votedFor    int
	log         []Entry // log[0] is a sentinel with Index 0 and Term 0

	state            State
	leaderID         int
	electionDeadline time.Time
}

// New starts node me of an n-node cluster, sending RPCs through t. The node
// starts as a follower in term 0 and runs until Stop.
func New(me, n int, t Transport, cfg Config) *Raft {
	ctx, cancel := context.WithCancel(context.Background())
	rf := &Raft{
		me:        me,
		n:         n,
		transport: t,
		cfg:       cfg.withDefaults(),
		ctx:       ctx,
		cancel:    cancel,
		votedFor:  none,
		log:       []Entry{{}},
		state:     Follower,
		leaderID:  none,
	}
	rf.mu.Lock()
	rf.resetElectionTimer()
	rf.mu.Unlock()

	rf.wg.Go(rf.ticker)
	return rf
}

// Stop shuts the node down and waits for its goroutines to exit. RPC
// handlers may still be called afterwards; the caller should detach the node
// from its transport first.
func (rf *Raft) Stop() {
	rf.cancel()
	rf.wg.Wait()
}

// State returns the node's current term and whether it believes it is the
// leader.
func (rf *Raft) State() (term uint64, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// ticker starts an election whenever a non-leader's election deadline
// passes without it hearing from a leader or granting a vote.
func (rf *Raft) ticker() {
	t := time.NewTicker(tickInterval)
	defer t.Stop()
	for {
		select {
		case <-rf.ctx.Done():
			return
		case <-t.C:
		}
		rf.mu.Lock()
		if rf.state != Leader && time.Now().After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// resetElectionTimer picks a new random deadline. Randomization makes it
// unlikely that several followers time out together and split the vote
// (Raft §5.2). Caller holds mu.
func (rf *Raft) resetElectionTimer() {
	lo, hi := rf.cfg.ElectionTimeoutMin, rf.cfg.ElectionTimeoutMax
	timeout := lo
	if hi > lo {
		timeout += rand.N(hi - lo)
	}
	rf.electionDeadline = time.Now().Add(timeout)
}

// startElection becomes a candidate in a new term, votes for itself and asks
// every peer for its vote. Caller holds mu.
func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.leaderID = none
	rf.resetElectionTimer()
	rf.logf("starts election")

	term := rf.currentTerm
	last := rf.lastEntry()
	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.me,
		LastLogIndex: last.Index,
		LastLogTerm:  last.Term,
	}

	votes := 1 // its own; guarded by mu
	if votes > rf.n/2 {
		rf.becomeLeader()
		return
	}
	for peer := range rf.n {
		if peer == rf.me {
			continue
		}
		rf.wg.Go(func() {
			reply, err := rf.transport.RequestVote(rf.ctx, peer, &args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
				return
			}
			// The reply may arrive after this election is over: ignore it
			// unless the node is still a candidate in the term it asked for.
			if rf.state != Candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > rf.n/2 {
				rf.becomeLeader()
			}
		})
	}
}

// becomeLeader takes leadership of the current term and starts sending
// heartbeats. Caller holds mu.
func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.leaderID = rf.me
	rf.logf("becomes leader")

	term := rf.currentTerm
	rf.wg.Go(func() { rf.heartbeatLoop(term) })
}

// stepDown returns to follower. A higher term also clears the vote, since
// votedFor is per term.
//
// A follower's or candidate's election timer is not reset here: only hearing
// from a current leader or granting a vote does that. A leader's is, because
// it stopped counting while the node led and its deadline is long past;
// without a fresh one, a deposed leader would start an election at once and
// unseat the leader that just replaced it. Caller holds mu.
func (rf *Raft) stepDown(term uint64) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = none
		rf.leaderID = none
	}
	if rf.state == Leader {
		rf.resetElectionTimer()
	}
	if rf.state != Follower {
		rf.logf("steps down")
	}
	rf.state = Follower
}

// heartbeatLoop sends an empty AppendEntries to every peer each
// HeartbeatInterval while the node is leader of term. Heartbeats assert
// leadership so followers do not start elections (Raft §5.2).
func (rf *Raft) heartbeatLoop(term uint64) {
	t := time.NewTicker(rf.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		rf.mu.Lock()
		if rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		last := rf.lastEntry()
		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: last.Index,
			PrevLogTerm:  last.Term,
		}
		for peer := range rf.n {
			if peer != rf.me {
				rf.wg.Go(func() { rf.sendHeartbeat(peer, &args) })
			}
		}
		rf.mu.Unlock()

		select {
		case <-rf.ctx.Done():
			return
		case <-t.C:
		}
	}
}

// sendHeartbeat sends one heartbeat and steps down if the follower reports
// a newer term.
func (rf *Raft) sendHeartbeat(peer int, args *AppendEntriesArgs) {
	reply, err := rf.transport.AppendEntries(rf.ctx, peer, args)
	if err != nil {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
	}
}

// HandleRequestVote implements the receiver side of RequestVote (Figure 2).
func (rf *Raft) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.stepDown(args.Term)
	}
	reply := &RequestVoteReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		return reply
	}
	if (rf.votedFor == none || rf.votedFor == args.CandidateID) && rf.candidateUpToDate(args) {
		rf.votedFor = args.CandidateID
		rf.resetElectionTimer()
		reply.VoteGranted = true
		rf.logf("votes for %d", args.CandidateID)
	}
	return reply
}

// candidateUpToDate reports whether the candidate's log is at least as
// up-to-date as this node's: a later last term wins, and with equal last
// terms the longer log wins (Raft §5.4.1). Caller holds mu.
func (rf *Raft) candidateUpToDate(args *RequestVoteArgs) bool {
	last := rf.lastEntry()
	if args.LastLogTerm != last.Term {
		return args.LastLogTerm > last.Term
	}
	return args.LastLogIndex >= last.Index
}

// HandleAppendEntries implements the receiver side of AppendEntries. For
// now it handles heartbeats only; log matching and appending come with log
// replication.
func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.stepDown(args.Term)
	}
	reply := &AppendEntriesReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		return reply
	}
	// args.Term == currentTerm: the sender is this term's leader. A
	// candidate in the same term has lost and returns to follower.
	rf.stepDown(args.Term)
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	reply.Success = true
	return reply
}

// lastEntry returns the last log entry, or the sentinel if the log is
// empty. Caller holds mu.
func (rf *Raft) lastEntry() Entry {
	return rf.log[len(rf.log)-1]
}

// logf prints a debug line prefixed with the node's id, term and role.
// Caller holds mu.
func (rf *Raft) logf(format string, args ...any) {
	if !debug {
		return
	}
	log.Printf("[%d t%d %s] "+format, append([]any{rf.me, rf.currentTerm, rf.state}, args...)...)
}
