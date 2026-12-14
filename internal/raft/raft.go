package raft

import (
	"context"
	"errors"
	"log"
	"math/rand/v2"
	"os"
	"slices"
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

	// MaxBatchBytes bounds the approximate size of the entries in one
	// AppendEntries, so a follower far behind catches up in several
	// messages rather than one too large for the transport. A message
	// always carries at least one entry it needs. Default: 1 MiB.
	MaxBatchBytes int

	// Snapshotter, if set, lets a leader send its service's state to a
	// follower that needs compacted entries, and lets a follower install
	// one. Default: none.
	Snapshotter Snapshotter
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
	if c.MaxBatchBytes == 0 {
		c.MaxBatchBytes = 1 << 20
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
//
// The leader appends new entries in memory and a flusher goroutine saves
// them in batches, one sync for every entry appended since the last one
// (group commit). Every other change is saved before the node acts on it.
// persistMu orders all saves: it is taken while holding mu, and mu is never
// taken while holding it, so the saved records follow the order of the
// changes in memory even though the flusher writes without holding mu.
type Raft struct {
	me        int
	n         int
	transport Transport
	cfg       Config

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	persistMu sync.Mutex // serializes persister.Save; see above
	persister Persister

	// flush wakes the flusher to save entries after durableIndex. It holds
	// at most one wake-up, so entries appended during a save go out together
	// in the next one.
	flush chan struct{}

	mu sync.Mutex

	// Persistent state (Figure 2). Term and vote are saved before the node
	// acts on them; log entries before they count toward a majority or are
	// acknowledged to a leader.
	currentTerm uint64
	votedFor    int
	// log[0] is the base: the last entry compacted away, of which only Index
	// and Term are kept (Index 0 and Term 0 before any compaction). The entry
	// with index i is log[i-base.Index]; use entry and slice, not log[i].
	log []Entry

	// durableIndex is the last log index that survives a crash: saved by
	// persister or, through the base, held by the service (see Compact). It
	// is never below the base. Entries after it are only in memory and are
	// lost if the node crashes. It is not itself saved: after a restart
	// every entry loaded is durable.
	durableIndex uint64

	state            State
	leaderID         int
	electionDeadline time.Time

	// commitIndex is the highest log index known to be committed. A leader
	// advances it by counting replicas; a follower learns it from the
	// leader's LeaderCommit. lastApplied is the highest index handed to
	// applyCh. applyCond, on mu, wakes the applier when commitIndex moves.
	commitIndex uint64
	lastApplied uint64
	applyCh     chan<- ApplyMsg
	applyCond   *sync.Cond

	// Leader state (Figure 2), reinitialized on every election win. Both
	// are indexed by node id; the leader's own slot in matchIndex tracks its
	// durableIndex, so it counts itself toward a majority only for entries
	// it has saved.
	nextIndex  []uint64 // index of the next entry to send to each node
	matchIndex []uint64 // highest index known to be replicated on each node

	// inflight counts each peer's AppendEntries sent in this term and not
	// yet answered. New entries go to a peer only when it has none, and the
	// next batch leaves when the reply comes back, so a follower saves the
	// entries appended meanwhile in one sync instead of one per message.
	inflight []int

	// replicate wakes the leader's replicateLoop to send new entries at
	// once rather than at the next heartbeat. It holds at most one wake-up,
	// so entries appended in quick succession go out in one round.
	replicate chan struct{}

	// snapshotting marks the peers a snapshot is being sent to, one at a
	// time per peer.
	snapshotting []bool
	// pendingSnapshot is a snapshot this node received in full and the
	// applier has yet to install, or nil.
	pendingSnapshot *pendingSnapshot
}

// New starts node me of an n-node cluster, sending RPCs through t, keeping
// its term, vote and log in p, and delivering committed entries on applyCh.
// The node resumes from whatever p holds; a node that never saved anything
// starts as a follower in term 0. It runs until Stop. The caller must keep
// receiving from applyCh: while a send blocks, later entries wait, though
// the node itself keeps running. After a restart, committed entries are
// delivered again from just after the base, the last index compacted away,
// or from index 1 if the log was never compacted.
func New(me, n int, t Transport, p Persister, cfg Config, applyCh chan<- ApplyMsg) (*Raft, error) {
	saved, entries, err := p.Load()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	rf := &Raft{
		me:          me,
		n:           n,
		transport:   t,
		cfg:         cfg.withDefaults(),
		ctx:         ctx,
		cancel:      cancel,
		currentTerm: saved.Term,
		votedFor:    saved.VotedFor,
		log:         entries,
		persister:   p,
		flush:       make(chan struct{}, 1),
		state:       Follower,
		leaderID:    none,

		applyCh:    applyCh,
		nextIndex:  make([]uint64, n),
		matchIndex: make([]uint64, n),
		inflight:   make([]int, n),
		replicate:  make(chan struct{}, 1),

		snapshotting: make([]bool, n),
	}
	rf.durableIndex = rf.lastEntry().Index
	// Entries through the base were committed and their effects are in the
	// service's state; the rest are delivered once known committed again.
	rf.commitIndex = rf.base().Index
	rf.lastApplied = rf.base().Index
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.mu.Lock()
	rf.resetElectionTimer()
	rf.mu.Unlock()

	rf.wg.Go(rf.ticker)
	rf.wg.Go(rf.applier)
	rf.wg.Go(rf.flusher)
	return rf, nil
}

// persist saves u and returns only once it is durable. A term or vote is
// saved together with any entries not yet saved.
//
// Only a leader appends without saving, and a leader stops leading only by
// moving to a higher term, which it saves here. So a node that is not
// leader of its current term holds no unsaved entries: everything a
// follower acknowledges to a leader is durable, and entries it saves follow
// a saved log without a gap. Afterwards durableIndex is the last entry
// saved; a caller that saves entries must make rf.log match them before
// releasing mu. Caller holds mu.
func (rf *Raft) persist(u Update) {
	if len(u.Entries) == 0 && rf.durableIndex < rf.lastEntry().Index {
		u.Entries = slices.Clone(rf.slice(rf.durableIndex+1, rf.lastEntry().Index+1))
	}
	rf.persistMu.Lock()
	rf.save(u)
	rf.persistMu.Unlock()
	if n := len(u.Entries); n > 0 {
		rf.setDurable(u.Entries[n-1].Index)
	}
}

// save writes u through the persister. A node that cannot save its state
// must not keep running: it could forget a vote or lose entries it
// acknowledged, so save panics rather than continue. Caller holds
// persistMu.
func (rf *Raft) save(u Update) {
	if err := rf.persister.Save(u); err != nil {
		log.Panicf("raft: node %d: cannot persist state: %v", rf.me, err)
	}
}

// setDurable records that the log is saved through index. A leader counts
// itself toward a majority for those entries, which may commit them.
// Caller holds mu.
func (rf *Raft) setDurable(index uint64) {
	rf.durableIndex = index
	if rf.state == Leader {
		rf.matchIndex[rf.me] = index
		rf.advanceCommitIndex()
	}
}

// flusher saves the entries the leader appended since the last save, all
// with one sync, until the node stops. It writes without holding mu, so
// Start, heartbeats and replies are not held up by the disk; it takes
// persistMu before releasing mu, so no other save can come between taking
// the entries and writing them.
func (rf *Raft) flusher() {
	for {
		select {
		case <-rf.ctx.Done():
			return
		case <-rf.flush:
		}
		rf.mu.Lock()
		if rf.durableIndex >= rf.lastEntry().Index {
			rf.mu.Unlock()
			continue
		}
		entries := slices.Clone(rf.slice(rf.durableIndex+1, rf.lastEntry().Index+1))
		rf.persistMu.Lock()
		rf.mu.Unlock()

		rf.save(Update{Entries: entries})
		rf.persistMu.Unlock()

		// While saving, the log may have been cut by a new leader and saved
		// again by persist, which already moved durableIndex. The saved
		// entries still stand only if the log holds the last of them with
		// the same term: by Log Matching it then holds all of them.
		rf.mu.Lock()
		last := entries[len(entries)-1]
		if last.Index > rf.durableIndex && last.Index <= rf.lastEntry().Index && rf.entry(last.Index).Term == last.Term {
			rf.setDurable(last.Index)
		}
		rf.mu.Unlock()
	}
}

// persistState saves the current term and vote. Caller holds mu.
func (rf *Raft) persistState() {
	rf.persist(Update{State: &HardState{Term: rf.currentTerm, VotedFor: rf.votedFor}})
}

// Stop shuts the node down and waits for its goroutines to exit. RPC
// handlers may still be called afterwards; the caller should detach the node
// from its transport first. applyCh is not closed.
func (rf *Raft) Stop() {
	rf.cancel()
	// Wake the applier so it sees the cancellation. Taking mu ensures it is
	// either already waiting or will check ctx before it next waits.
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
	rf.wg.Wait()
}

// applier sends each newly committed entry to applyCh, in order, until the
// node stops, and has the service install snapshots received from a leader
// between them. It sends without holding mu, so the receiver may call back
// into the node (Start, State) without deadlocking.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for {
		for rf.lastApplied >= rf.commitIndex && rf.pendingSnapshot == nil && rf.ctx.Err() == nil {
			rf.applyCond.Wait()
		}
		if rf.ctx.Err() != nil {
			return
		}
		if p := rf.pendingSnapshot; p != nil {
			if !rf.applySnapshot(p) {
				return
			}
			continue
		}
		msgs := make([]ApplyMsg, 0, rf.commitIndex-rf.lastApplied)
		for _, e := range rf.slice(rf.lastApplied+1, rf.commitIndex+1) {
			msgs = append(msgs, ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Command})
		}
		rf.mu.Unlock()
		for _, m := range msgs {
			select {
			case rf.applyCh <- m:
			case <-rf.ctx.Done():
				rf.mu.Lock()
				return
			}
		}
		rf.mu.Lock()
		// Only the applier moves lastApplied, so nothing raced with it.
		rf.lastApplied = msgs[len(msgs)-1].Index
	}
}

// applySnapshot has the service install p and, once it has, makes the
// snapshot this node's base. It reports false if the node stopped meanwhile.
// Caller is the applier and holds mu, which is released while the service
// installs.
func (rf *Raft) applySnapshot(p *pendingSnapshot) bool {
	p.started = true
	if p.index > rf.lastApplied {
		installed := make(chan error, 1)
		rf.mu.Unlock()
		msg := ApplyMsg{Index: p.index, Term: p.term, Snapshot: true, Installed: installed}
		var err error
		select {
		case rf.applyCh <- msg:
			select {
			case err = <-installed:
			case <-rf.ctx.Done():
			}
		case <-rf.ctx.Done():
		}
		rf.mu.Lock()
		if rf.ctx.Err() != nil {
			return false
		}
		if err == nil {
			rf.installSnapshot(p.index, p.term)
		}
		p.err = err
	}
	if rf.pendingSnapshot == p {
		rf.pendingSnapshot = nil
	}
	close(p.done)
	return true
}

// installSnapshot makes the entry at index, of term, the base once the
// service's state reflects every entry through it. Entries after it stay if
// the log holds that entry itself: by Log Matching they follow it. Otherwise
// the log holds nothing beyond the snapshot. Only then is the new base
// saved, so a crash in between leaves the service ahead of the log, whose
// entries it skips, never behind it. Caller holds mu.
func (rf *Raft) installSnapshot(index, term uint64) {
	var tail []Entry
	if last := rf.lastEntry().Index; index >= rf.base().Index && index <= last && rf.entry(index).Term == term {
		tail = rf.slice(index+1, last+1)
	}
	rf.log = append([]Entry{{Index: index, Term: term}}, tail...)
	rf.persistMu.Lock()
	err := rf.persister.Compact(HardState{Term: rf.currentTerm, VotedFor: rf.votedFor}, rf.log)
	rf.persistMu.Unlock()
	if err != nil {
		log.Panicf("raft: node %d: cannot save snapshot base: %v", rf.me, err)
	}
	rf.setDurable(rf.lastEntry().Index)
	rf.commitIndex = max(rf.commitIndex, index)
	rf.lastApplied = index
	rf.logf("installed snapshot through %d", index)
}

// State returns the node's current term and whether it believes it is the
// leader.
func (rf *Raft) State() (term uint64, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// Start proposes command for the replicated log. If the node is the leader
// it appends the command to its own log and returns the entry's index and
// term; otherwise it returns isLeader false and does nothing. Start returns
// at once: the entry is not yet committed and may still be lost if the node
// loses leadership. The caller learns it committed only when the entry at
// index with the same term is applied.
func (rf *Raft) Start(command []byte) (index, term uint64, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return 0, rf.currentTerm, false
	}
	e := rf.appendEntry(append([]byte(nil), command...))
	select {
	case rf.replicate <- struct{}{}:
	default: // a round is already due and will carry this entry
	}
	return e.Index, e.Term, true
}

// Compact discards the log through index, in memory and in the persister.
// The service calls it once its own state reflects every entry through
// index and is durable, so the log no longer needs them: after a restart the
// node resumes from that state and delivers entries from index+1 on. The
// entry at index becomes the base, of which only the index and term are
// kept, to check the entries after it. index must be committed; an index at
// or below the current base changes nothing. The persister rewrites the
// whole remaining log while the node's lock is held, so the service should
// compact after many entries, not after each one.
//
// A peer that still needs a discarded entry cannot get it from this node by
// AppendEntries; it must be sent the service's state instead.
func (rf *Raft) Compact(index uint64) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.base().Index {
		return
	}
	if index > rf.commitIndex {
		log.Panicf("raft: node %d: compact through %d beyond commit index %d", rf.me, index, rf.commitIndex)
	}
	base := Entry{Index: index, Term: rf.entry(index).Term}
	// A new array, so the discarded entries can be garbage collected.
	rf.log = append([]Entry{base}, rf.slice(index+1, rf.lastEntry().Index+1)...)

	// The rewrite holds every entry in the log, including any a leader has
	// not saved yet. It must: the flusher may have just saved entries to the
	// file being replaced, without yet marking them durable. Writing them
	// all also counts as the flusher's next save.
	rf.persistMu.Lock()
	err := rf.persister.Compact(HardState{Term: rf.currentTerm, VotedFor: rf.votedFor}, rf.log)
	rf.persistMu.Unlock()
	if err != nil {
		log.Panicf("raft: node %d: cannot compact log: %v", rf.me, err)
	}
	if last := rf.lastEntry().Index; last > rf.durableIndex {
		rf.setDurable(last)
	}
	rf.logf("compacts log through %d", index)
}

// ErrNotLeader is returned by ReadIndex when the node is not the leader,
// or could not confirm that it still is.
var ErrNotLeader = errors.New("raft: not the leader")

// readIndexPoll is how often ReadIndex checks whether a new leader has
// committed an entry of its own term yet.
const readIndexPoll = 5 * time.Millisecond

// ReadIndex returns an index at which a linearizable read can be served
// without adding an entry to the log (Raft dissertation §6.4). Once the
// state machine has applied every entry through the returned index, its
// state reflects every write committed before ReadIndex was called, so a
// local read at that point is linearizable.
//
// Only the leader can answer. It first waits until it has committed an entry
// of its own term, since until then its commitIndex may trail entries an
// earlier leader committed. It takes its commitIndex as the read index, then
// confirms it is still the leader by exchanging AppendEntries with a
// majority in its term: a newer leader cannot have been elected without one
// of them, so no write can have committed elsewhere after the read index.
// It returns ErrNotLeader if the node is not leader or loses leadership,
// and ctx's error if ctx ends first.
func (rf *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	rf.mu.Lock()
	for rf.state == Leader && rf.entry(rf.commitIndex).Term != rf.currentTerm {
		rf.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(readIndexPoll):
		}
		rf.mu.Lock()
	}
	// Stop cancels ctx before taking mu to wait for goroutines, so checking
	// it here keeps any started below from racing with that wait.
	if rf.state != Leader || rf.ctx.Err() != nil {
		rf.mu.Unlock()
		return 0, ErrNotLeader
	}
	term, readIndex := rf.currentTerm, rf.commitIndex

	// Confirm leadership with a round of AppendEntries, which also
	// replicates whatever peers are missing. Any reply in our term counts,
	// even a rejected one: the peer still recognizes this leader.
	acks := make(chan bool, rf.n)
	for peer := range rf.n {
		if peer == rf.me {
			continue
		}
		args := rf.appendEntriesArgs(peer)
		rf.wg.Go(func() {
			reply, err := rf.transport.AppendEntries(rf.ctx, peer, args)
			if err != nil {
				acks <- false
				return
			}
			rf.mu.Lock()
			rf.handleAppendEntriesReply(peer, args, reply)
			ok := reply.Term == term && rf.state == Leader && rf.currentTerm == term
			rf.mu.Unlock()
			acks <- ok
		})
	}
	rf.mu.Unlock()

	confirmed, answered := 1, 1 // the leader counts itself
	for confirmed <= rf.n/2 {
		if answered == rf.n {
			return 0, ErrNotLeader
		}
		select {
		case ok := <-acks:
			answered++
			if ok {
				confirmed++
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.currentTerm != term {
		return 0, ErrNotLeader
	}
	return readIndex, nil
}

// appendEntry appends command to the leader's log in the current term and
// returns the new entry. The entry is not yet saved: the flusher saves it,
// and only then does the leader count itself as holding it. Caller holds mu
// and is leader.
func (rf *Raft) appendEntry(command []byte) Entry {
	e := Entry{
		Index:   rf.lastEntry().Index + 1,
		Term:    rf.currentTerm,
		Command: command,
	}
	rf.log = append(rf.log, e)
	rf.logf("appends entry %d", e.Index)
	select {
	case rf.flush <- struct{}{}:
	default: // a save is already due and will include this entry
	}
	return e
}

// advanceCommitIndex moves the leader's commitIndex to the highest index N
// that a majority of nodes hold and whose entry is from the current term
// (Figure 2, Rules for Servers). Entries from earlier terms are never
// committed by counting replicas: an old entry on a majority can still be
// overwritten by a later leader (Raft §5.4.2, Figure 8). They commit along
// with the first current-term entry after them. Caller holds mu and is
// leader.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastEntry().Index; n > rf.commitIndex; n-- {
		// Terms never decrease along a log, so every entry below this one
		// is from an earlier term too.
		if rf.entry(n).Term != rf.currentTerm {
			return
		}
		count := 0
		for _, m := range rf.matchIndex {
			if m >= n {
				count++
			}
		}
		if count > rf.n/2 {
			rf.commitIndex = n
			rf.applyCond.Signal()
			rf.logf("commits through %d", n)
			return
		}
	}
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
	rf.persistState()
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

// becomeLeader takes leadership of the current term and starts
// replicating its log. Caller holds mu.
func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.leaderID = rf.me
	rf.logf("becomes leader")

	// Assume every follower already matches the leader's log; the first
	// AppendEntries that fails its consistency check walks nextIndex back.
	// matchIndex starts at 0 because nothing is known to be replicated yet,
	// except on the leader itself, which holds its saved entries.
	next := rf.lastEntry().Index + 1
	for i := range rf.n {
		rf.nextIndex[i] = next
		rf.matchIndex[i] = 0
		rf.inflight[i] = 0
	}
	rf.matchIndex[rf.me] = rf.durableIndex

	// A leader may commit only entries from its own term (Raft §5.4.2), so
	// it appends an empty one at once: when that commits, every earlier
	// entry commits with it, without waiting for a client command.
	rf.appendEntry(nil)

	term := rf.currentTerm
	rf.wg.Go(func() { rf.replicateLoop(term) })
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
		rf.persistState()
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

// replicateLoop sends AppendEntries to every peer each HeartbeatInterval,
// while the node is leader of term, and to every idle peer as soon as Start
// appends an entry. Each message carries the entries that peer is missing,
// or none if it is caught up, in which case it is just a heartbeat
// asserting leadership so the peer does not start an election
// (Raft §5.2–5.3). Heartbeats go out even to busy peers, so a lost message
// delays a peer by at most one interval.
func (rf *Raft) replicateLoop(term uint64) {
	t := time.NewTicker(rf.cfg.HeartbeatInterval)
	defer t.Stop()
	heartbeat := true
	for {
		rf.mu.Lock()
		if rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		for peer := range rf.n {
			if peer != rf.me && (heartbeat || rf.inflight[peer] == 0) {
				rf.sendTo(peer)
			}
		}
		rf.mu.Unlock()

		select {
		case <-rf.ctx.Done():
			return
		case <-t.C:
			heartbeat = true
		case <-rf.replicate:
			heartbeat = false
		}
	}
}

// sendTo sends peer an AppendEntries with every entry it is missing. If
// those are compacted away, it also starts sending peer a snapshot, unless
// one is already on its way. Caller holds mu and is leader.
func (rf *Raft) sendTo(peer int) {
	if rf.nextIndex[peer] <= rf.base().Index && rf.cfg.Snapshotter != nil && !rf.snapshotting[peer] {
		rf.snapshotting[peer] = true
		term := rf.currentTerm
		rf.wg.Go(func() { rf.sendSnapshot(peer, term) })
	}
	args := rf.appendEntriesArgs(peer)
	rf.inflight[peer]++
	rf.wg.Go(func() { rf.sendAppendEntries(peer, args) })
}

// sendSnapshot sends peer the service's current state, chunk by chunk,
// while the node leads term. Any failure ends the attempt; the next
// heartbeat that finds peer still behind the base starts a new one from
// chunk 0. On success peer's log matches through the snapshot's index.
func (rf *Raft) sendSnapshot(peer int, term uint64) {
	defer func() {
		rf.mu.Lock()
		rf.snapshotting[peer] = false
		rf.mu.Unlock()
	}()
	src, err := rf.cfg.Snapshotter.OpenSnapshot()
	if err != nil {
		return
	}
	defer src.Close()

	rf.mu.Lock()
	index := src.Index()
	// The snapshot reflects only applied entries, so index is in the log
	// unless the log was compacted past it since.
	if rf.state != Leader || rf.currentTerm != term || index < rf.base().Index || index > rf.lastEntry().Index {
		rf.mu.Unlock()
		return
	}
	lastTerm := rf.entry(index).Term
	rf.logf("sends snapshot through %d to %d", index, peer)
	rf.mu.Unlock()

	for chunk := uint64(0); ; chunk++ {
		data, done, err := src.Next()
		if err != nil {
			return
		}
		args := &InstallSnapshotArgs{
			Term:              term,
			LeaderID:          rf.me,
			LastIncludedIndex: index,
			LastIncludedTerm:  lastTerm,
			Chunk:             chunk,
			Data:              data,
			Done:              done,
		}
		reply, err := rf.transport.InstallSnapshot(rf.ctx, peer, args)
		if err != nil {
			return
		}
		rf.mu.Lock()
		if reply.Term > rf.currentTerm {
			rf.stepDown(reply.Term)
		}
		if rf.state != Leader || rf.currentTerm != term || !reply.Success {
			rf.mu.Unlock()
			return
		}
		if done || reply.CaughtUp {
			rf.matchIndex[peer] = max(rf.matchIndex[peer], index)
			rf.nextIndex[peer] = max(rf.nextIndex[peer], index+1)
			rf.advanceCommitIndex()
			rf.mu.Unlock()
			return
		}
		rf.mu.Unlock()
	}
}

// entryOverhead approximates the bytes an entry takes in a message
// besides its command: index, term and framing.
const entryOverhead = 32

// appendEntriesArgs builds the AppendEntries for peer: the entries from
// nextIndex[peer] on, up to MaxBatchBytes, anchored at the entry just
// before them. Entries is a copy, so the message is unaffected by later
// changes to the log.
//
// If the entries peer needs are compacted away, the message carries none and
// is anchored at the base. It still asserts leadership, so the peer does not
// start elections, and if the peer holds the base entry its success moves
// nextIndex past the base. Otherwise the peer waits for the service's state.
// Caller holds mu and is leader.
func (rf *Raft) appendEntriesArgs(peer int) *AppendEntriesArgs {
	if base := rf.base(); rf.nextIndex[peer] <= base.Index {
		return &AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderID:     rf.me,
			PrevLogIndex: base.Index,
			PrevLogTerm:  base.Term,
			LeaderCommit: rf.commitIndex,
		}
	}
	prev := rf.entry(rf.nextIndex[peer] - 1)
	end, size := prev.Index+1, 0
	for end <= rf.lastEntry().Index {
		size += len(rf.entry(end).Command) + entryOverhead
		if size > rf.cfg.MaxBatchBytes && end > prev.Index+1 {
			break
		}
		end++
	}
	return &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: prev.Index,
		PrevLogTerm:  prev.Term,
		Entries:      slices.Clone(rf.slice(prev.Index+1, end)),
		LeaderCommit: rf.commitIndex,
	}
}

// sendAppendEntries sends args to peer and handles the reply. If that
// leaves the peer idle and still missing entries, because more were
// appended or the batch was capped, the next batch goes out at once. A
// failed send waits for the next heartbeat instead, so an unreachable peer
// is not retried in a tight loop; so does a peer that needs compacted
// entries, which no retry can give it.
func (rf *Raft) sendAppendEntries(peer int, args *AppendEntriesArgs) {
	reply, err := rf.transport.AppendEntries(rf.ctx, peer, args)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.currentTerm == args.Term {
		rf.inflight[peer]--
	}
	if err != nil {
		return
	}
	rf.handleAppendEntriesReply(peer, args, reply)
	if rf.state == Leader && rf.currentTerm == args.Term && rf.inflight[peer] == 0 &&
		rf.nextIndex[peer] > rf.base().Index && rf.nextIndex[peer] <= rf.lastEntry().Index {
		rf.sendTo(peer)
	}
}

// handleAppendEntriesReply updates the leader's view of peer's log from its
// answer to args. Replies can arrive late, twice or out of order, so a
// reply only ever moves matchIndex forward and only moves nextIndex back if
// nextIndex is still where args left it. Caller holds mu.
func (rf *Raft) handleAppendEntriesReply(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
		return
	}
	// Ignore replies to messages sent in an earlier term or role.
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}
	if reply.Success {
		// The peer's log now matches the leader's through the last entry sent.
		match := args.PrevLogIndex + uint64(len(args.Entries))
		rf.matchIndex[peer] = max(rf.matchIndex[peer], match)
		rf.nextIndex[peer] = max(rf.nextIndex[peer], match+1)
		rf.advanceCommitIndex()
		return
	}
	// The peer has no entry matching PrevLogIndex and PrevLogTerm. Unless an
	// earlier reply already moved nextIndex, jump back using its hint.
	if rf.nextIndex[peer] == args.PrevLogIndex+1 {
		rf.nextIndex[peer] = rf.backupIndex(args.PrevLogIndex, reply)
		rf.nextIndex[peer] = max(rf.nextIndex[peer], rf.matchIndex[peer]+1)
	}
}

// backupIndex returns the next index to try for a follower that rejected an
// AppendEntries anchored at prevIndex, from the hint in its reply:
//
//   - Its log is too short (XTerm 0): resume just past its last entry.
//   - The leader holds entries of XTerm: resume after the leader's last one.
//     Both logs agree up to some entry of that term, so only the entries
//     after it need checking.
//   - The leader holds no entry of XTerm: every follower entry of that term
//     conflicts, so resume at the first of them.
//
// The result is at most prevIndex, so each rejection makes progress.
// Caller holds mu.
func (rf *Raft) backupIndex(prevIndex uint64, reply *AppendEntriesReply) uint64 {
	next := reply.XLen
	if reply.XTerm != 0 {
		next = reply.XIndex
		// Terms never decrease along a log: scan back from prevIndex while
		// entries are at least XTerm.
		for i := min(prevIndex, rf.lastEntry().Index); i > rf.base().Index && rf.entry(i).Term >= reply.XTerm; i-- {
			if rf.entry(i).Term == reply.XTerm {
				next = i + 1
				break
			}
		}
	}
	return max(min(next, prevIndex), 1)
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
		rf.persistState()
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

// HandleAppendEntries implements the receiver side of AppendEntries
// (Figure 2). It accepts the entries only if its log holds the entry the
// leader anchored them to, which keeps every log a prefix-consistent copy
// of the leader's (Log Matching, Raft §5.3).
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
	// candidate in the same term has lost and returns to follower. The timer
	// is reset even if the log check below fails: the leader is alive.
	rf.stepDown(args.Term)
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()

	entries := args.Entries
	if base := rf.base().Index; args.PrevLogIndex < base {
		// Entries through the base were committed, so they match the
		// leader's (Leader Completeness, Raft §5.4). Skip them: the rest
		// follow the base.
		entries = entries[min(base-args.PrevLogIndex, uint64(len(entries))):]
	} else if args.PrevLogIndex > rf.lastEntry().Index || rf.entry(args.PrevLogIndex).Term != args.PrevLogTerm {
		rf.conflictHint(args.PrevLogIndex, reply)
		return reply
	}
	rf.appendFromLeader(entries)

	// Only entries up to the last one this message covers are known to match
	// the leader; anything after them may be left over from an older leader.
	if args.LeaderCommit > rf.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		if commit := min(args.LeaderCommit, lastNew); commit > rf.commitIndex {
			rf.commitIndex = commit
			rf.applyCond.Signal()
		}
	}
	reply.Success = true
	return reply
}

// HandleInstallSnapshot implements the receiver side of InstallSnapshot
// (Raft §7, Figure 13). Each chunk goes to the service; once the last is
// stored, the applier has the service install the snapshot between two
// entries, and the reply waits for that, so the leader's next AppendEntries
// finds the log already starting at the snapshot.
func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rf.mu.Lock()
	if args.Term > rf.currentTerm {
		rf.stepDown(args.Term)
	}
	reply := &InstallSnapshotReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		rf.mu.Unlock()
		return reply
	}
	rf.stepDown(args.Term)
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	snap := rf.cfg.Snapshotter
	if snap == nil {
		rf.mu.Unlock()
		return reply
	}
	// Everything the snapshot reflects is committed here already, so this
	// node holds those entries or their effects.
	if args.LastIncludedIndex <= rf.commitIndex {
		rf.mu.Unlock()
		reply.Success, reply.CaughtUp = true, true
		return reply
	}
	rf.mu.Unlock()

	// The service stores the chunk without mu: it may be large, and the
	// node keeps answering heartbeats meanwhile.
	if err := snap.ReceiveChunk(args.LastIncludedIndex, args.Chunk, args.Data, args.Done); err != nil {
		return reply
	}
	if !args.Done {
		reply.Success = true
		return reply
	}

	rf.mu.Lock()
	p := rf.pendingSnapshot
	if p == nil || p.index != args.LastIncludedIndex {
		if p != nil && !p.started {
			// The service has replaced the snapshot p announced with this
			// one, so p can no longer be installed.
			p.err = errSnapshotReplaced
			close(p.done)
		}
		p = &pendingSnapshot{index: args.LastIncludedIndex, term: args.LastIncludedTerm, done: make(chan struct{})}
		rf.pendingSnapshot = p
		rf.applyCond.Signal()
	}
	rf.mu.Unlock()
	select {
	case <-p.done:
		reply.Success = p.err == nil
	case <-rf.ctx.Done():
	}
	return reply
}

// conflictHint fills in reply's X fields after the log check for prevIndex
// failed: the term of this node's entry there and where that term starts,
// or only its log length if it has no entry there. Caller holds mu.
func (rf *Raft) conflictHint(prevIndex uint64, reply *AppendEntriesReply) {
	reply.XLen = rf.lastEntry().Index + 1
	if prevIndex >= reply.XLen {
		return
	}
	reply.XTerm = rf.entry(prevIndex).Term
	reply.XIndex = prevIndex
	for reply.XIndex > rf.base().Index+1 && rf.entry(reply.XIndex-1).Term == reply.XTerm {
		reply.XIndex--
	}
}

// appendFromLeader stores entries, which follow an entry the log already
// matches. An entry the log already holds with the same term is skipped; the
// first one whose term differs marks a conflict, and the log is cut there
// before the rest are appended. The log is never cut for any other reason,
// since a delayed message must not erase entries a later one added.
// Caller holds mu.
func (rf *Raft) appendFromLeader(entries []Entry) {
	for i, e := range entries {
		if e.Index <= rf.lastEntry().Index {
			if rf.entry(e.Index).Term == e.Term {
				continue
			}
			if e.Index <= rf.commitIndex {
				log.Panicf("raft: node %d: leader overwrites committed entry %d", rf.me, e.Index)
			}
		}
		// One record replaces any cut entries and adds the new ones.
		rf.persist(Update{Entries: entries[i:]})
		rf.log = append(rf.log[:e.Index-rf.base().Index], entries[i:]...)
		rf.logf("log now ends at %d", rf.lastEntry().Index)
		return
	}
}

// lastEntry returns the last log entry, or the base if the log holds no
// entries after it. Caller holds mu.
func (rf *Raft) lastEntry() Entry {
	return rf.log[len(rf.log)-1]
}

// base returns the last entry compacted away, or Index 0 and Term 0 if
// nothing has been. Its Command is always nil. Caller holds mu.
func (rf *Raft) base() Entry {
	return rf.log[0]
}

// entry returns the entry at index, which must be between base().Index and
// lastEntry().Index. Caller holds mu.
func (rf *Raft) entry(index uint64) Entry {
	return rf.log[index-rf.base().Index]
}

// slice returns the entries with indexes in [lo, hi), which must lie in
// (base().Index, lastEntry().Index+1]. The result shares rf.log's array:
// clone it before keeping it past releasing mu. Caller holds mu.
func (rf *Raft) slice(lo, hi uint64) []Entry {
	b := rf.base().Index
	return rf.log[lo-b : hi-b]
}

// logf prints a debug line prefixed with the node's id, term and role.
// Caller holds mu.
func (rf *Raft) logf(format string, args ...any) {
	if !debug {
		return
	}
	log.Printf("[%d t%d %s] "+format, append([]any{rf.me, rf.currentTerm, rf.state}, args...)...)
}
