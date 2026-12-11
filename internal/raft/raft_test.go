package raft

import (
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)

	start := time.Now()
	c.checkOneLeader()
	t.Logf("leader elected after %v", time.Since(start).Round(time.Millisecond))

	// Followers learn the leader's term from its first heartbeat.
	time.Sleep(testConfig.HeartbeatInterval)
	term1 := c.checkTerms()
	if term1 < 1 {
		t.Fatalf("term = %d after an election, want >= 1", term1)
	}

	// With no failures, heartbeats must keep every follower from starting
	// a new election.
	time.Sleep(2 * testConfig.ElectionTimeoutMax)
	if term2 := c.checkTerms(); term2 != term1 {
		t.Fatalf("term changed from %d to %d with no failures", term1, term2)
	}
	c.checkOneLeader()
}

// newIdleNode returns a node with its goroutines already stopped, so it
// never starts an election or sends an RPC and tests can drive its handlers
// directly.
func newIdleNode(t *testing.T) *Raft {
	t.Helper()
	rf := New(0, 3, nil, Config{})
	rf.Stop()
	return rf
}

func TestHandleRequestVote(t *testing.T) {
	logOf := func(terms ...uint64) []Entry {
		log := []Entry{{}}
		for i, term := range terms {
			log = append(log, Entry{Index: uint64(i + 1), Term: term})
		}
		return log
	}
	cases := []struct {
		name string
		// node state before the call
		term     uint64
		votedFor int
		state    State
		log      []Entry
		// request and expected result
		args        RequestVoteArgs
		wantGranted bool
		wantTerm    uint64
		wantVoted   int
	}{
		{name: "stale term", term: 5, votedFor: none, args: RequestVoteArgs{Term: 4, CandidateID: 1},
			wantTerm: 5, wantVoted: none},
		{name: "first vote in term", term: 5, votedFor: none, args: RequestVoteArgs{Term: 5, CandidateID: 1},
			wantGranted: true, wantTerm: 5, wantVoted: 1},
		{name: "already voted for another", term: 5, votedFor: 2, args: RequestVoteArgs{Term: 5, CandidateID: 1},
			wantTerm: 5, wantVoted: 2},
		{name: "same candidate asks again", term: 5, votedFor: 1, args: RequestVoteArgs{Term: 5, CandidateID: 1},
			wantGranted: true, wantTerm: 5, wantVoted: 1},
		{name: "higher term clears old vote", term: 5, votedFor: 2, args: RequestVoteArgs{Term: 6, CandidateID: 1},
			wantGranted: true, wantTerm: 6, wantVoted: 1},
		{name: "leader steps down for higher term", term: 5, votedFor: 0, state: Leader,
			args:        RequestVoteArgs{Term: 6, CandidateID: 1},
			wantGranted: true, wantTerm: 6, wantVoted: 1},
		{name: "candidate last term older", term: 5, votedFor: none, log: logOf(1, 3),
			args:     RequestVoteArgs{Term: 6, CandidateID: 1, LastLogIndex: 10, LastLogTerm: 2},
			wantTerm: 6, wantVoted: none},
		{name: "same last term, candidate shorter", term: 5, votedFor: none, log: logOf(3, 3),
			args:     RequestVoteArgs{Term: 6, CandidateID: 1, LastLogIndex: 1, LastLogTerm: 3},
			wantTerm: 6, wantVoted: none},
		{name: "same last term, same length", term: 5, votedFor: none, log: logOf(3, 3),
			args:        RequestVoteArgs{Term: 6, CandidateID: 1, LastLogIndex: 2, LastLogTerm: 3},
			wantGranted: true, wantTerm: 6, wantVoted: 1},
		{name: "candidate last term newer, shorter log", term: 5, votedFor: none, log: logOf(1, 1, 1),
			args:        RequestVoteArgs{Term: 6, CandidateID: 1, LastLogIndex: 1, LastLogTerm: 2},
			wantGranted: true, wantTerm: 6, wantVoted: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := newIdleNode(t)
			rf.mu.Lock()
			rf.currentTerm, rf.votedFor, rf.state = tc.term, tc.votedFor, tc.state
			if tc.log != nil {
				rf.log = tc.log
			}
			rf.electionDeadline = time.Time{}
			rf.mu.Unlock()

			reply := rf.HandleRequestVote(&tc.args)

			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.VoteGranted != tc.wantGranted || reply.Term != tc.wantTerm {
				t.Fatalf("reply = %+v, want granted=%v term=%d", reply, tc.wantGranted, tc.wantTerm)
			}
			if rf.currentTerm != tc.wantTerm || rf.votedFor != tc.wantVoted {
				t.Fatalf("node term=%d votedFor=%d, want %d and %d",
					rf.currentTerm, rf.votedFor, tc.wantTerm, tc.wantVoted)
			}
			if tc.args.Term > tc.term && rf.state != Follower {
				t.Fatalf("state = %v after a higher term, want follower", rf.state)
			}
			// Only granting a vote resets the election timer.
			if reset := !rf.electionDeadline.IsZero(); reset != tc.wantGranted {
				t.Fatalf("election timer reset = %v, want %v", reset, tc.wantGranted)
			}
		})
	}
}

func TestHandleAppendEntriesHeartbeat(t *testing.T) {
	cases := []struct {
		name        string
		term        uint64
		votedFor    int
		state       State
		args        AppendEntriesArgs
		wantSuccess bool
		wantTerm    uint64
		wantVoted   int
	}{
		{name: "stale leader", term: 5, votedFor: 1, args: AppendEntriesArgs{Term: 4, LeaderID: 2},
			wantTerm: 5, wantVoted: 1},
		{name: "current leader", term: 5, votedFor: 1, args: AppendEntriesArgs{Term: 5, LeaderID: 1},
			wantSuccess: true, wantTerm: 5, wantVoted: 1},
		{name: "candidate loses to leader of same term", term: 5, votedFor: 0, state: Candidate,
			args:        AppendEntriesArgs{Term: 5, LeaderID: 2},
			wantSuccess: true, wantTerm: 5, wantVoted: 0},
		{name: "newer term", term: 5, votedFor: 1, state: Leader, args: AppendEntriesArgs{Term: 7, LeaderID: 2},
			wantSuccess: true, wantTerm: 7, wantVoted: none},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := newIdleNode(t)
			rf.mu.Lock()
			rf.currentTerm, rf.votedFor, rf.state = tc.term, tc.votedFor, tc.state
			rf.leaderID = none
			rf.electionDeadline = time.Time{}
			rf.mu.Unlock()

			reply := rf.HandleAppendEntries(&tc.args)

			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Success != tc.wantSuccess || reply.Term != tc.wantTerm {
				t.Fatalf("reply = %+v, want success=%v term=%d", reply, tc.wantSuccess, tc.wantTerm)
			}
			if rf.currentTerm != tc.wantTerm || rf.votedFor != tc.wantVoted {
				t.Fatalf("node term=%d votedFor=%d, want %d and %d",
					rf.currentTerm, rf.votedFor, tc.wantTerm, tc.wantVoted)
			}
			if !tc.wantSuccess {
				if rf.state != tc.state || rf.leaderID != none || !rf.electionDeadline.IsZero() {
					t.Fatalf("stale heartbeat changed state=%v leaderID=%d timer reset=%v",
						rf.state, rf.leaderID, !rf.electionDeadline.IsZero())
				}
				return
			}
			if rf.state != Follower || rf.leaderID != tc.args.LeaderID || rf.electionDeadline.IsZero() {
				t.Fatalf("state=%v leaderID=%d timer reset=%v, want follower of %d with timer reset",
					rf.state, rf.leaderID, !rf.electionDeadline.IsZero(), tc.args.LeaderID)
			}
		})
	}
}

func TestStepDownTimer(t *testing.T) {
	cases := []struct {
		from      State
		wantReset bool
	}{
		{Follower, false},
		{Candidate, false},
		{Leader, true}, // its deadline went stale while it led
	}
	for _, tc := range cases {
		t.Run(tc.from.String(), func(t *testing.T) {
			rf := newIdleNode(t)
			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.currentTerm, rf.state = 3, tc.from
			rf.electionDeadline = time.Time{}

			rf.stepDown(4)

			if rf.state != Follower || rf.currentTerm != 4 {
				t.Fatalf("state=%v term=%d, want follower in term 4", rf.state, rf.currentTerm)
			}
			if reset := !rf.electionDeadline.IsZero(); reset != tc.wantReset {
				t.Fatalf("election timer reset = %v, want %v", reset, tc.wantReset)
			}
		})
	}
}
