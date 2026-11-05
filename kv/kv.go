// Package kv is a linearizable key-value store replicated with Raft.
// Every operation (including Get) goes through the log; duplicate client retries are detected by
// (ClientID, Seq) so a retried Put/Append is applied at most once.
package kv

import (
	"encoding/gob"
	"sync"
	"time"

	"raftkv/raft"
)

const (
	OK             = "OK"
	ErrWrongLeader = "ErrWrongLeader"
	ErrTimeout     = "ErrTimeout"
)

type Op struct {
	Kind     string // "Get", "Put", "Append"
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

func init() { gob.Register(Op{}) }

type OpArgs struct{ Op Op }
type OpReply struct {
	Err   string
	Value string
}

type result struct {
	op    Op
	value string
}

type Server struct {
	mu      sync.Mutex
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	data    map[string]string
	lastSeq map[int64]int64
	waiters map[int]chan result
	done    chan struct{}
}

func NewServer(rf *raft.Raft, applyCh chan raft.ApplyMsg) *Server {
	s := &Server{
		rf: rf, applyCh: applyCh,
		data: map[string]string{}, lastSeq: map[int64]int64{},
		waiters: map[int]chan result{}, done: make(chan struct{}),
	}
	go s.applyLoop()
	return s
}

func (s *Server) Kill() {
	select {
	case <-s.done:
	default:
		close(s.done)
	}
	s.rf.Kill()
}

// Handle routes RPCs: "KV.Op" to the store, everything else to Raft.
func (s *Server) Handle(method string, args, reply interface{}) {
	if method == "KV.Op" {
		r := reply.(*OpReply)
		r.Err, r.Value = s.execute(args.(*OpArgs).Op)
		return
	}
	s.rf.Handle(method, args, reply)
}

func (s *Server) execute(op Op) (string, string) {
	index, _, isLeader := s.rf.Start(op)
	if !isLeader {
		return ErrWrongLeader, ""
	}
	ch := make(chan result, 1)
	s.mu.Lock()
	s.waiters[index] = ch
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if s.waiters[index] == ch {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
	}()

	select {
	case r := <-ch:
		// A different op at our index means our entry was overwritten after a leadership change.
		if r.op.ClientID != op.ClientID || r.op.Seq != op.Seq {
			return ErrWrongLeader, ""
		}
		return OK, r.value
	case <-time.After(1 * time.Second):
		return ErrTimeout, ""
	case <-s.done:
		return ErrWrongLeader, ""
	}
}

func (s *Server) applyLoop() {
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			op, ok := m.Command.(Op)
			if !ok {
				continue
			}
			s.mu.Lock()
			var val string
			switch op.Kind {
			case "Get":
				val = s.data[op.Key]
			case "Put", "Append":
				if op.Seq > s.lastSeq[op.ClientID] { // otherwise: duplicate of an applied retry
					if op.Kind == "Put" {
						s.data[op.Key] = op.Value
					} else {
						s.data[op.Key] += op.Value
					}
					s.lastSeq[op.ClientID] = op.Seq
				}
			}
			if ch, ok := s.waiters[m.Index]; ok {
				ch <- result{op: op, value: val}
				delete(s.waiters, m.Index)
			}
			s.mu.Unlock()
		}
	}
}

// ---- client ---------------------------------------------------------------------------------

type Clerk struct {
	tr       raft.Transport
	n        int
	id       int64
	seq      int64
	leader   int
	Deadline time.Duration // per-operation budget; 0 means 5s
}

var clientIDs struct {
	sync.Mutex
	next int64
}

func NewClerk(tr raft.Transport, nServers int) *Clerk {
	clientIDs.Lock()
	clientIDs.next++
	id := clientIDs.next
	clientIDs.Unlock()
	return &Clerk{tr: tr, n: nServers, id: id}
}

// Do retries across servers until the op commits or the deadline passes.
// ok == false means the outcome is unknown: a write may or may not have been applied.
func (c *Clerk) Do(kind, key, value string) (val string, ok bool) {
	c.seq++
	op := Op{Kind: kind, Key: key, Value: value, ClientID: c.id, Seq: c.seq}
	budget := c.Deadline
	if budget == 0 {
		budget = 5 * time.Second
	}
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		for i := 0; i < c.n && time.Now().Before(deadline); i++ {
			srv := (c.leader + i) % c.n
			var reply OpReply
			if c.tr.Call(srv, "KV.Op", &OpArgs{Op: op}, &reply) && reply.Err == OK {
				c.leader = srv
				return reply.Value, true
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return "", false
}

func (c *Clerk) Get(key string) (string, bool)  { return c.Do("Get", key, "") }
func (c *Clerk) Put(key, v string) bool         { _, ok := c.Do("Put", key, v); return ok }
func (c *Clerk) Append(key, v string) bool      { _, ok := c.Do("Append", key, v); return ok }
