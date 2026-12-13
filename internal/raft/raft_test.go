package raft

import (
	"slices"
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
	return newIdleNodeFrom(t, NewMemPersister())
}

// newIdleNodeFrom is newIdleNode starting from the state saved in p.
func newIdleNodeFrom(t *testing.T, p Persister) *Raft {
	t.Helper()
	rf, err := New(0, 3, nil, p, Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rf.Stop()
	return rf
}

// logOf returns a log, sentinel included, whose entries 1, 2, ... have the
// given terms.
func logOf(terms ...uint64) []Entry {
	log := []Entry{{}}
	for i, term := range terms {
		log = append(log, Entry{Index: uint64(i + 1), Term: term})
	}
	return log
}

// termsOf returns the terms of log's entries after the sentinel.
func termsOf(log []Entry) []uint64 {
	var terms []uint64
	for _, e := range log[1:] {
		terms = append(terms, e.Term)
	}
	return terms
}

func TestHandleRequestVote(t *testing.T) {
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

func TestStart(t *testing.T) {
	rf := newIdleNode(t)

	if _, _, isLeader := rf.Start([]byte("x")); isLeader {
		t.Fatal("follower accepted a command")
	}
	if len(rf.log) != 1 {
		t.Fatalf("follower log has %d entries, want only the sentinel", len(rf.log))
	}

	rf.state = Leader
	rf.currentTerm = 3
	cmd := []byte("a")
	for want := uint64(1); want <= 2; want++ {
		index, term, isLeader := rf.Start(cmd)
		if !isLeader || index != want || term != 3 {
			t.Fatalf("Start = (%d, %d, %v), want (%d, 3, true)", index, term, isLeader, want)
		}
	}
	cmd[0] = 'z'
	for i, e := range rf.log[1:] {
		if e.Index != uint64(i+1) || e.Term != 3 || string(e.Command) != "a" {
			t.Fatalf("log[%d] = %+v, want index %d term 3 command \"a\"", i+1, e, i+1)
		}
	}
}

func TestLeaderAppendsNoOp(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.nodes[c.checkOneLeader()]

	leader.mu.Lock()
	defer leader.mu.Unlock()
	if leader.state != Leader {
		t.Skip("leadership changed before the check")
	}
	var first *Entry
	for i := range leader.log[1:] {
		if e := &leader.log[i+1]; e.Term == leader.currentTerm {
			first = e
			break
		}
	}
	if first == nil || first.Command != nil {
		t.Fatalf("first entry of term %d = %+v, want a no-op", leader.currentTerm, first)
	}
	if got, want := leader.matchIndex[leader.me], leader.durableIndex; got != want {
		t.Fatalf("leader matchIndex for itself = %d, want its durable index %d", got, want)
	}
}

// newIdleLeader returns an idle node that leads term 2 with log entries
// 1..5 and believes peer 1 is fully caught up but unconfirmed.
func newIdleLeader(t *testing.T) *Raft {
	t.Helper()
	rf := newIdleNode(t)
	rf.state = Leader
	rf.currentTerm = 2
	for i := uint64(1); i <= 5; i++ {
		rf.log = append(rf.log, Entry{Index: i, Term: min(i, 2), Command: []byte{byte(i)}})
	}
	rf.nextIndex[1] = 6
	rf.matchIndex[0] = 5
	return rf
}

func TestAppendEntriesArgs(t *testing.T) {
	rf := newIdleLeader(t)
	rf.nextIndex[1] = 3

	args := rf.appendEntriesArgs(1)
	if args.Term != 2 || args.LeaderID != 0 || args.PrevLogIndex != 2 || args.PrevLogTerm != 2 {
		t.Fatalf("args = %+v, want term 2 leader 0 prev (2, 2)", args)
	}
	if len(args.Entries) != 3 || args.Entries[0].Index != 3 || args.Entries[2].Index != 5 {
		t.Fatalf("entries = %+v, want indexes 3..5", args.Entries)
	}
	rf.log[3].Term = 9
	if args.Entries[0].Term == 9 {
		t.Fatal("args.Entries shares memory with the log")
	}

	rf.nextIndex[1] = 6
	if args := rf.appendEntriesArgs(1); args.PrevLogIndex != 5 || len(args.Entries) != 0 {
		t.Fatalf("caught-up peer got prev %d and %d entries, want 5 and none", args.PrevLogIndex, len(args.Entries))
	}
	rf.nextIndex[1] = 1
	if args := rf.appendEntriesArgs(1); args.PrevLogIndex != 0 || len(args.Entries) != 5 {
		t.Fatalf("empty peer got prev %d and %d entries, want 0 and 5", args.PrevLogIndex, len(args.Entries))
	}
}

func TestHandleAppendEntriesReply(t *testing.T) {
	cases := []struct {
		name string
		// peer 1's state before the reply
		next, match uint64
		// what was sent and what came back
		argsTerm, prev uint64
		sent           int
		reply          AppendEntriesReply
		// expected state after
		wantNext, wantMatch uint64
		wantState           State
		wantTerm            uint64
	}{
		{name: "success with entries", next: 4, argsTerm: 2, prev: 3, sent: 2,
			reply: AppendEntriesReply{Term: 2, Success: true}, wantNext: 6, wantMatch: 5},
		{name: "heartbeat success confirms match", next: 6, argsTerm: 2, prev: 5,
			reply: AppendEntriesReply{Term: 2, Success: true}, wantNext: 6, wantMatch: 5},
		{name: "late success never moves backwards", next: 6, match: 5, argsTerm: 2, prev: 1, sent: 1,
			reply: AppendEntriesReply{Term: 2, Success: true}, wantNext: 6, wantMatch: 5},
		{name: "short follower resumes at its end", next: 6, argsTerm: 2, prev: 5,
			reply: AppendEntriesReply{Term: 2, XLen: 3}, wantNext: 3},
		{name: "unknown term resumes at its start", next: 6, argsTerm: 2, prev: 5,
			reply: AppendEntriesReply{Term: 2, XTerm: 9, XIndex: 4, XLen: 6}, wantNext: 4},
		{name: "known term resumes after leader's last", next: 6, argsTerm: 2, prev: 5,
			reply: AppendEntriesReply{Term: 2, XTerm: 1, XIndex: 1, XLen: 6}, wantNext: 2},
		{name: "hint never moves forward", next: 4, argsTerm: 2, prev: 3,
			reply: AppendEntriesReply{Term: 2, XLen: 9}, wantNext: 3},
		{name: "duplicate failure ignored", next: 3, argsTerm: 2, prev: 5,
			reply: AppendEntriesReply{Term: 2, XLen: 1}, wantNext: 3},
		{name: "failure never goes below match", next: 4, match: 3, argsTerm: 2, prev: 3,
			reply: AppendEntriesReply{Term: 2, XLen: 1}, wantNext: 4, wantMatch: 3},
		{name: "reply from older term ignored", next: 6, argsTerm: 1, prev: 0, sent: 5,
			reply: AppendEntriesReply{Term: 2, Success: true}, wantNext: 6},
		{name: "higher term steps down", next: 6, argsTerm: 2, prev: 5,
			reply: AppendEntriesReply{Term: 3}, wantNext: 6, wantState: Follower, wantTerm: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := newIdleLeader(t)
			rf.nextIndex[1], rf.matchIndex[1] = tc.next, tc.match
			args := &AppendEntriesArgs{Term: tc.argsTerm, PrevLogIndex: tc.prev, Entries: make([]Entry, tc.sent)}

			rf.handleAppendEntriesReply(1, args, &tc.reply)

			if rf.nextIndex[1] != tc.wantNext || rf.matchIndex[1] != tc.wantMatch {
				t.Errorf("next, match = %d, %d, want %d, %d", rf.nextIndex[1], rf.matchIndex[1], tc.wantNext, tc.wantMatch)
			}
			wantState, wantTerm := Leader, uint64(2)
			if tc.wantTerm != 0 {
				wantState, wantTerm = tc.wantState, tc.wantTerm
			}
			if rf.state != wantState || rf.currentTerm != wantTerm {
				t.Errorf("state, term = %v, %d, want %v, %d", rf.state, rf.currentTerm, wantState, wantTerm)
			}
		})
	}
}

func TestHandleAppendEntriesLog(t *testing.T) {
	// entriesAt returns entries starting at index first with the given terms.
	entriesAt := func(first uint64, terms ...uint64) []Entry {
		var es []Entry
		for i, term := range terms {
			es = append(es, Entry{Index: first + uint64(i), Term: term})
		}
		return es
	}
	cases := []struct {
		name string
		// follower state before the call; its term is 2
		log    []uint64
		commit uint64
		// request
		prevIndex, prevTerm uint64
		entries             []Entry
		leaderCommit        uint64
		// expected result
		wantSuccess bool
		wantLog     []uint64
		wantCommit  uint64
	}{
		{name: "prev beyond log", log: []uint64{1, 1}, prevIndex: 3, prevTerm: 1,
			wantLog: []uint64{1, 1}},
		{name: "prev term differs", log: []uint64{1, 1}, prevIndex: 2, prevTerm: 2,
			wantLog: []uint64{1, 1}},
		{name: "failed check leaves commit", log: []uint64{1, 1}, prevIndex: 2, prevTerm: 2, leaderCommit: 2,
			wantLog: []uint64{1, 1}},
		{name: "heartbeat matches", log: []uint64{1, 1}, prevIndex: 2, prevTerm: 1,
			wantSuccess: true, wantLog: []uint64{1, 1}},
		{name: "append to empty log", prevIndex: 0, prevTerm: 0, entries: entriesAt(1, 1),
			wantSuccess: true, wantLog: []uint64{1}},
		{name: "append at end", log: []uint64{1, 1}, prevIndex: 2, prevTerm: 1, entries: entriesAt(3, 2, 2),
			wantSuccess: true, wantLog: []uint64{1, 1, 2, 2}},
		{name: "old message does not truncate", log: []uint64{1, 1, 2, 2}, prevIndex: 1, prevTerm: 1,
			entries: entriesAt(2, 1), wantSuccess: true, wantLog: []uint64{1, 1, 2, 2}},
		{name: "conflict cuts log", log: []uint64{1, 1, 1, 1}, prevIndex: 1, prevTerm: 1,
			entries: entriesAt(2, 1, 2), wantSuccess: true, wantLog: []uint64{1, 1, 2}},
		{name: "commit up to leader's", log: []uint64{1, 1}, prevIndex: 2, prevTerm: 1, entries: entriesAt(3, 2),
			leaderCommit: 2, wantSuccess: true, wantLog: []uint64{1, 1, 2}, wantCommit: 2},
		{name: "commit capped at last new entry", log: []uint64{1, 1}, prevIndex: 2, prevTerm: 1,
			entries: entriesAt(3, 2), leaderCommit: 10, wantSuccess: true, wantLog: []uint64{1, 1, 2}, wantCommit: 3},
		{name: "unverified tail not committed", log: []uint64{1, 1, 1, 1}, prevIndex: 1, prevTerm: 1,
			leaderCommit: 4, wantSuccess: true, wantLog: []uint64{1, 1, 1, 1}, wantCommit: 1},
		{name: "commit never decreases", log: []uint64{1, 1}, commit: 2, prevIndex: 1, prevTerm: 1,
			leaderCommit: 1, wantSuccess: true, wantLog: []uint64{1, 1}, wantCommit: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := newIdleNode(t)
			rf.currentTerm = 2
			rf.log = logOf(tc.log...)
			rf.commitIndex = tc.commit

			reply := rf.HandleAppendEntries(&AppendEntriesArgs{
				Term: 2, LeaderID: 1, PrevLogIndex: tc.prevIndex, PrevLogTerm: tc.prevTerm,
				Entries: tc.entries, LeaderCommit: tc.leaderCommit,
			})

			if reply.Success != tc.wantSuccess {
				t.Errorf("success = %v, want %v", reply.Success, tc.wantSuccess)
			}
			if got := termsOf(rf.log); !slices.Equal(got, tc.wantLog) {
				t.Errorf("log terms = %v, want %v", got, tc.wantLog)
			}
			for i, e := range rf.log {
				if e.Index != uint64(i) {
					t.Errorf("log[%d].Index = %d", i, e.Index)
				}
			}
			if rf.commitIndex != tc.wantCommit {
				t.Errorf("commitIndex = %d, want %d", rf.commitIndex, tc.wantCommit)
			}
			if rf.state != Follower || rf.leaderID != 1 {
				t.Errorf("state, leader = %v, %d, want follower of 1 even when the check fails", rf.state, rf.leaderID)
			}
		})
	}
}

func TestHandleAppendEntriesRefusesToOverwriteCommitted(t *testing.T) {
	rf := newIdleNode(t)
	rf.currentTerm = 2
	rf.log = logOf(1, 1, 1)
	rf.commitIndex = 3

	defer func() {
		if recover() == nil {
			t.Fatal("overwriting a committed entry did not panic")
		}
	}()
	rf.HandleAppendEntries(&AppendEntriesArgs{
		Term: 2, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{{Index: 2, Term: 2}},
	})
}

func TestAdvanceCommitIndex(t *testing.T) {
	cases := []struct {
		name      string
		log       []uint64 // the leader leads term 2
		matchPeer [2]uint64
		want      uint64
	}{
		{name: "no majority", log: []uint64{2, 2}, want: 0},
		{name: "one follower is a majority of three", log: []uint64{2, 2, 2}, matchPeer: [2]uint64{2, 0}, want: 2},
		{name: "highest majority index wins", log: []uint64{2, 2, 2}, matchPeer: [2]uint64{1, 3}, want: 3},
		{name: "old term on every node is not committed", log: []uint64{1, 1}, matchPeer: [2]uint64{2, 2}, want: 0},
		{name: "current-term entry commits older ones", log: []uint64{1, 1, 2}, matchPeer: [2]uint64{3, 0}, want: 3},
		{name: "old entries wait for a current-term majority", log: []uint64{1, 1, 2}, matchPeer: [2]uint64{2, 2}, want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := newIdleNode(t)
			rf.state, rf.currentTerm = Leader, 2
			rf.log = logOf(tc.log...)
			rf.matchIndex = []uint64{uint64(len(tc.log)), tc.matchPeer[0], tc.matchPeer[1]}

			rf.advanceCommitIndex()

			if rf.commitIndex != tc.want {
				t.Fatalf("commitIndex = %d, want %d", rf.commitIndex, tc.want)
			}
		})
	}
}

func TestConflictHint(t *testing.T) {
	cases := []struct {
		name                       string
		log                        []uint64
		prevIndex, prevTerm        uint64
		wantXTerm, wantXIndex, len uint64
	}{
		{name: "log too short", log: []uint64{1, 1}, prevIndex: 5, prevTerm: 1, len: 3},
		{name: "term differs mid-term", log: []uint64{1, 1, 2, 2, 2}, prevIndex: 4, prevTerm: 3,
			wantXTerm: 2, wantXIndex: 3, len: 6},
		{name: "term differs at its first entry", log: []uint64{1, 3}, prevIndex: 2, prevTerm: 2,
			wantXTerm: 3, wantXIndex: 2, len: 3},
		{name: "term starts at index 1", log: []uint64{2, 2, 2}, prevIndex: 3, prevTerm: 3,
			wantXTerm: 2, wantXIndex: 1, len: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rf := newIdleNode(t)
			rf.currentTerm = 3
			rf.log = logOf(tc.log...)

			reply := rf.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 1, PrevLogIndex: tc.prevIndex, PrevLogTerm: tc.prevTerm})

			if reply.Success || reply.XTerm != tc.wantXTerm || reply.XIndex != tc.wantXIndex || reply.XLen != tc.len {
				t.Fatalf("reply = %+v, want failure with XTerm %d XIndex %d XLen %d",
					reply, tc.wantXTerm, tc.wantXIndex, tc.len)
			}
		})
	}
}

// TestFastBackup runs the leader and follower sides against each other until
// the follower's log matches, and checks how many rejections that took: one
// per kind of divergence (too short, then each conflicting term the leader
// cannot skip in one step), never one per entry.
func TestFastBackup(t *testing.T) {
	cases := []struct {
		name          string
		leader        []uint64
		follower      []uint64
		wantRejection int
	}{
		{name: "leader lacks follower's term", leader: []uint64{4, 6, 6, 6}, follower: []uint64{4, 5, 5}, wantRejection: 2},
		{name: "leader has follower's term", leader: []uint64{4, 4, 4, 6, 6}, follower: []uint64{4, 4, 4, 4}, wantRejection: 2},
		{name: "same length, leader lacks term", leader: []uint64{4, 6, 6}, follower: []uint64{4, 5, 5}, wantRejection: 1},
		{name: "same length, leader has term", leader: []uint64{4, 4, 4, 6}, follower: []uint64{4, 4, 4, 4}, wantRejection: 1},
		{name: "follower too short", leader: []uint64{4, 6, 6, 6}, follower: []uint64{4}, wantRejection: 1},
		{name: "empty follower", leader: []uint64{1, 1, 2}, wantRejection: 1},
		{name: "several stale terms", leader: []uint64{1, 1, 7, 7, 7},
			follower: []uint64{1, 1, 2, 2, 3, 3, 4, 4, 5, 6}, wantRejection: 2},
		{name: "1000 entries behind", leader: slices.Repeat([]uint64{1}, 1000), follower: []uint64{1}, wantRejection: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			term := slices.Max(tc.leader)
			leader := newIdleNode(t)
			leader.state, leader.currentTerm, leader.log = Leader, term, logOf(tc.leader...)
			leader.nextIndex[1] = leader.lastEntry().Index + 1
			follower := newIdleNode(t)
			follower.currentTerm, follower.log = term, logOf(tc.follower...)

			rejections := 0
			for {
				args := leader.appendEntriesArgs(1)
				reply := follower.HandleAppendEntries(args)
				leader.handleAppendEntriesReply(1, args, reply)
				if reply.Success {
					break
				}
				if rejections++; rejections > len(tc.leader)+1 {
					t.Fatalf("no match after %d rejections", rejections)
				}
			}
			if got, want := termsOf(follower.log), tc.leader; !slices.Equal(got, want) {
				t.Fatalf("follower log terms = %v, want %v", got, want)
			}
			if rejections != tc.wantRejection {
				t.Fatalf("took %d rejections, want %d", rejections, tc.wantRejection)
			}
		})
	}
}

func TestAppendEntriesArgsCapsBatch(t *testing.T) {
	rf := newIdleNode(t)
	rf.state, rf.currentTerm = Leader, 1
	big := make([]byte, 1000)
	for i := uint64(1); i <= 10; i++ {
		cmd := make([]byte, 100)
		if i == 5 {
			cmd = big
		}
		rf.log = append(rf.log, Entry{Index: i, Term: 1, Command: cmd})
	}
	rf.cfg.MaxBatchBytes = 300 // two 100-byte entries with overhead, not three

	for _, tc := range []struct {
		next, wantFirst, wantLast uint64
	}{
		{1, 1, 2},
		{3, 3, 4},  // stops before the 1000-byte entry
		{5, 5, 5},  // an entry over the cap still goes out, alone
		{9, 9, 10}, // the rest of the log
		{11, 0, 0}, // caught up: a heartbeat
	} {
		rf.nextIndex[1] = tc.next
		args := rf.appendEntriesArgs(1)
		var first, last uint64
		if n := len(args.Entries); n > 0 {
			first, last = args.Entries[0].Index, args.Entries[n-1].Index
		}
		if first != tc.wantFirst || last != tc.wantLast || args.PrevLogIndex != tc.next-1 {
			t.Errorf("next %d: prev %d, entries %d..%d, want prev %d, entries %d..%d",
				tc.next, args.PrevLogIndex, first, last, tc.next-1, tc.wantFirst, tc.wantLast)
		}
	}
}
