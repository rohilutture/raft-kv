// Package raft implements Raft leader election and log replication with persistence.
// Not yet implemented: snapshots/log compaction, membership changes, a leader no-op on election.
package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

const (
	heartbeatInterval  = 50 * time.Millisecond
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 500 * time.Millisecond
	tickInterval       = 10 * time.Millisecond
)

type LogEntry struct {
	Term    int
	Command interface{}
}

// ApplyMsg is delivered on applyCh, in log order, once an entry is committed.
type ApplyMsg struct {
	Index   int
	Command interface{}
}

type RequestVoteArgs struct {
	Term, CandidateID, LastLogIndex, LastLogTerm int
}
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term, LeaderID, PrevLogIndex, PrevLogTerm int
	Entries                                   []LogEntry
	LeaderCommit                              int
}
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int // follower's hint for where the leader should retry from
}

// Persister stores the durable Raft state across crashes.
type Persister interface {
	Save(state []byte)
	Load() []byte
}

type MemPersister struct {
	mu    sync.Mutex
	state []byte
}

func (p *MemPersister) Save(s []byte) {
	p.mu.Lock()
	p.state = append([]byte(nil), s...)
	p.mu.Unlock()
}
func (p *MemPersister) Load() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.state...)
}

// Transport sends an RPC to peer `to`. It returns false if the RPC or its reply was lost;
// the reply must not be inspected in that case.
type Transport interface {
	Call(to int, method string, args, reply interface{}) bool
}

type Raft struct {
	mu        sync.Mutex
	id, n     int
	tr        Transport
	persister Persister
	applyCh   chan ApplyMsg
	applyCond *sync.Cond
	done      chan struct{}
	killOnce  sync.Once

	// persistent
	currentTerm int
	votedFor    int
	log         []LogEntry // log[0] is a sentinel; real entries start at index 1

	// volatile
	commitIndex, lastApplied int
	role                     Role
	lastHeard                time.Time
	electionTimeout          time.Duration
	lastBroadcast            time.Time

	// leader only
	nextIndex, matchIndex []int
}

func Make(id, n int, tr Transport, p Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		id: id, n: n, tr: tr, persister: p, applyCh: applyCh,
		done:     make(chan struct{}),
		votedFor: -1,
		log:      []LogEntry{{}},
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(p.Load())
	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

func (rf *Raft) Kill() {
	rf.killOnce.Do(func() {
		close(rf.done)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	})
}

func (rf *Raft) killed() bool {
	select {
	case <-rf.done:
		return true
	default:
		return false
	}
}

func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// Start proposes a command. It returns immediately; the command is committed only if it
// appears later on applyCh at the returned index.
func (rf *Raft) Start(cmd interface{}) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader || rf.killed() {
		return 0, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: cmd})
	rf.persist()
	idx := len(rf.log) - 1
	rf.matchIndex[rf.id] = idx
	rf.nextIndex[rf.id] = idx + 1
	rf.lastBroadcast = time.Now()
	rf.broadcast()
	return idx, rf.currentTerm, true
}

// Handle dispatches an incoming RPC (called by the network).
func (rf *Raft) Handle(method string, args, reply interface{}) {
	switch method {
	case "Raft.RequestVote":
		rf.requestVote(args.(*RequestVoteArgs), reply.(*RequestVoteReply))
	case "Raft.AppendEntries":
		rf.appendEntries(args.(*AppendEntriesArgs), reply.(*AppendEntriesReply))
	}
}

// ---- persistence ----------------------------------------------------------------------------

func (rf *Raft) persist() {
	var buf bytes.Buffer
	e := gob.NewEncoder(&buf)
	if err := e.Encode(rf.currentTerm); err != nil {
		panic(err)
	}
	if err := e.Encode(rf.votedFor); err != nil {
		panic(err)
	}
	if err := e.Encode(rf.log); err != nil {
		panic(err)
	}
	rf.persister.Save(buf.Bytes())
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	d := gob.NewDecoder(bytes.NewReader(data))
	var term, votedFor int
	var log []LogEntry
	if d.Decode(&term) != nil || d.Decode(&votedFor) != nil || d.Decode(&log) != nil {
		panic("raft: corrupt persisted state")
	}
	rf.currentTerm, rf.votedFor, rf.log = term, votedFor, log
}

// ---- helpers (call with rf.mu held) ---------------------------------------------------------

func (rf *Raft) lastIndex() int { return len(rf.log) - 1 }
func (rf *Raft) lastTerm() int  { return rf.log[len(rf.log)-1].Term }

func (rf *Raft) resetElectionTimer() {
	rf.lastHeard = time.Now()
	rf.electionTimeout = electionTimeoutMin + time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
}

func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
	rf.role = Follower
}

// ---- ticker: elections and heartbeats -------------------------------------------------------

func (rf *Raft) ticker() {
	for {
		select {
		case <-rf.done:
			return
		case <-time.After(tickInterval):
		}
		rf.mu.Lock()
		switch {
		case rf.role == Leader:
			if time.Since(rf.lastBroadcast) >= heartbeatInterval {
				rf.lastBroadcast = time.Now()
				rf.broadcast()
			}
		case time.Since(rf.lastHeard) >= rf.electionTimeout:
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) startElection() {
	rf.currentTerm++
	rf.role = Candidate
	rf.votedFor = rf.id
	rf.persist()
	rf.resetElectionTimer()

	term := rf.currentTerm
	votes := 1
	args := RequestVoteArgs{Term: term, CandidateID: rf.id, LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm()}
	for peer := 0; peer < rf.n; peer++ {
		if peer == rf.id {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			a := args
			if !rf.tr.Call(peer, "Raft.RequestVote", &a, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				return
			}
			if rf.role != Candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > rf.n/2 {
				rf.becomeLeader()
			}
		}(peer)
	}
}

func (rf *Raft) becomeLeader() {
	rf.role = Leader
	rf.nextIndex = make([]int, rf.n)
	rf.matchIndex = make([]int, rf.n)
	for i := range rf.nextIndex {
		rf.nextIndex[i] = rf.lastIndex() + 1
	}
	rf.matchIndex[rf.id] = rf.lastIndex()
	rf.lastBroadcast = time.Now()
	rf.broadcast()
}

// ---- replication ----------------------------------------------------------------------------

func (rf *Raft) broadcast() {
	for peer := 0; peer < rf.n; peer++ {
		if peer != rf.id {
			go rf.replicate(peer)
		}
	}
}

func (rf *Raft) replicate(peer int) {
	rf.mu.Lock()
	if rf.role != Leader || rf.killed() {
		rf.mu.Unlock()
		return
	}
	next := rf.nextIndex[peer]
	prev := next - 1
	args := &AppendEntriesArgs{
		Term: rf.currentTerm, LeaderID: rf.id,
		PrevLogIndex: prev, PrevLogTerm: rf.log[prev].Term,
		Entries:      append([]LogEntry(nil), rf.log[next:]...),
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !rf.tr.Call(peer, "Raft.AppendEntries", args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.role != Leader || rf.currentTerm != args.Term {
		return
	}
	if reply.Success {
		if m := args.PrevLogIndex + len(args.Entries); m > rf.matchIndex[peer] {
			rf.matchIndex[peer] = m
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommit()
		return
	}
	// Log mismatch: back up using the follower's hint and retry right away.
	if rf.nextIndex[peer] == next { // ignore if another reply already moved it
		ni := reply.ConflictIndex
		if ni < 1 {
			ni = 1
		}
		if ni >= next {
			ni = next - 1
		}
		if ni < 1 {
			ni = 1
		}
		rf.nextIndex[peer] = ni
	}
	go rf.replicate(peer)
}

// advanceCommit moves commitIndex to the highest index replicated on a majority whose entry is
// from the current term (Raft section 5.4.2).
func (rf *Raft) advanceCommit() {
	for N := rf.lastIndex(); N > rf.commitIndex; N-- {
		if rf.log[N].Term != rf.currentTerm {
			break
		}
		count := 0
		for _, m := range rf.matchIndex {
			if m >= N {
				count++
			}
		}
		if count > rf.n/2 {
			rf.commitIndex = N
			rf.applyCond.Broadcast()
			break
		}
	}
}

func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		if rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msg := ApplyMsg{Index: rf.lastApplied, Command: rf.log[rf.lastApplied].Command}
			rf.mu.Unlock()
			select {
			case rf.applyCh <- msg:
			case <-rf.done:
			}
			rf.mu.Lock()
		} else {
			rf.applyCond.Wait()
		}
	}
}

// ---- RPC handlers ---------------------------------------------------------------------------

func (rf *Raft) requestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		return
	}
	upToDate := args.LastLogTerm > rf.lastTerm() ||
		(args.LastLogTerm == rf.lastTerm() && args.LastLogIndex >= rf.lastIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		rf.persist()
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
}

func (rf *Raft) appendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term > rf.currentTerm || (args.Term == rf.currentTerm && rf.role != Follower) {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.Success = false
	if args.Term < rf.currentTerm {
		return
	}
	rf.resetElectionTimer()

	if args.PrevLogIndex > rf.lastIndex() {
		reply.ConflictIndex = rf.lastIndex() + 1
		return
	}
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		ct := rf.log[args.PrevLogIndex].Term
		ci := args.PrevLogIndex
		for ci > 1 && rf.log[ci-1].Term == ct {
			ci--
		}
		reply.ConflictIndex = ci
		return
	}

	changed := false
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.lastIndex() {
			if rf.log[idx].Term == e.Term {
				continue
			}
			rf.log = rf.log[:idx]
		}
		rf.log = append(rf.log, args.Entries[i:]...)
		changed = true
		break
	}
	if changed {
		rf.persist()
	}
	if last := args.PrevLogIndex + len(args.Entries); args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, last)
		rf.applyCond.Broadcast()
	}
	reply.Success = true
}
