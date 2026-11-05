package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type cluster struct {
	t         *testing.T
	n         int
	net       *Network
	rafts     []*Raft
	persists  []*MemPersister
	mu        sync.Mutex
	applied   []map[int]interface{} // per server: index -> command
	connected []bool
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{
		t: t, n: n, net: NewNetwork(),
		rafts: make([]*Raft, n), persists: make([]*MemPersister, n),
		applied: make([]map[int]interface{}, n), connected: make([]bool, n),
	}
	for i := 0; i < n; i++ {
		c.persists[i] = &MemPersister{}
		c.applied[i] = map[int]interface{}{}
		c.start(i)
	}
	t.Cleanup(func() {
		for _, rf := range c.rafts {
			rf.Kill()
		}
	})
	return c
}

func (c *cluster) start(i int) {
	applyCh := make(chan ApplyMsg, 128)
	rf := Make(i, c.n, c.net.Endpoint(i), c.persists[i], applyCh)
	c.mu.Lock()
	c.rafts[i] = rf
	c.connected[i] = true
	c.mu.Unlock()
	c.net.Register(i, rf)
	c.net.SetDown(i, false)
	go func() {
		for {
			select {
			case m := <-applyCh:
				c.mu.Lock()
				// A restarted server replays from index 1; replayed commands must match what it applied before.
				if old, ok := c.applied[i][m.Index]; ok && old != m.Command {
					c.t.Errorf("server %d index %d: applied %v then %v", i, m.Index, old, m.Command)
				}
				for j := 0; j < c.n; j++ {
					if v, ok := c.applied[j][m.Index]; ok && v != m.Command {
						c.t.Errorf("divergence at index %d: server %d has %v, server %d has %v", m.Index, j, v, i, m.Command)
					}
				}
				c.applied[i][m.Index] = m.Command
				c.mu.Unlock()
			case <-rf.done:
				return
			}
		}
	}()
}

func (c *cluster) crash(i int) {
	c.net.SetDown(i, true)
	c.rafts[i].Kill()
	c.mu.Lock()
	c.connected[i] = false
	c.mu.Unlock()
}

func (c *cluster) restart(i int) { c.start(i) }

func (c *cluster) disconnect(i int) {
	c.net.SetDown(i, true)
	c.mu.Lock()
	c.connected[i] = false
	c.mu.Unlock()
}

func (c *cluster) reconnect(i int) {
	c.net.SetDown(i, false)
	c.mu.Lock()
	c.connected[i] = true
	c.mu.Unlock()
}

// checkOneLeader waits for exactly one leader among connected servers and returns it.
func (c *cluster) checkOneLeader() int {
	for iter := 0; iter < 20; iter++ {
		time.Sleep(300 * time.Millisecond)
		leaders := map[int][]int{} // term -> leaders
		for i := 0; i < c.n; i++ {
			c.mu.Lock()
			up := c.connected[i]
			rf := c.rafts[i]
			c.mu.Unlock()
			if !up {
				continue
			}
			if term, isLeader := rf.GetState(); isLeader {
				leaders[term] = append(leaders[term], i)
			}
		}
		last := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			if term > last {
				last = term
			}
		}
		if last >= 0 {
			return leaders[last][0]
		}
	}
	c.t.Fatal("no leader elected")
	return -1
}

func (c *cluster) nCommitted(index int) (int, interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var cmd interface{}
	for i := 0; i < c.n; i++ {
		if v, ok := c.applied[i][index]; ok {
			if count > 0 && v != cmd {
				c.t.Fatalf("servers disagree at index %d: %v vs %v", index, cmd, v)
			}
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one submits cmd and waits until at least `expected` servers have committed it, retrying across leaders.
func (c *cluster) one(cmd interface{}, expected int) int {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < c.n; i++ {
			c.mu.Lock()
			up := c.connected[i]
			rf := c.rafts[i]
			c.mu.Unlock()
			if !up {
				continue
			}
			idx, _, ok := rf.Start(cmd)
			if !ok {
				continue
			}
			for t0 := time.Now(); time.Since(t0) < 2*time.Second; time.Sleep(20 * time.Millisecond) {
				if n, got := c.nCommitted(idx); n >= expected && got == cmd {
					return idx
				}
			}
			break // leader may have lost leadership; retry with whoever is leader now
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("command %v not committed on %d servers", cmd, expected)
	return -1
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	l := c.checkOneLeader()
	term1, _ := c.rafts[l].GetState()
	time.Sleep(1 * time.Second)
	term2, _ := c.rafts[l].GetState()
	if term1 != term2 {
		t.Fatalf("term changed with no failures: %d -> %d", term1, term2)
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3)
	l1 := c.checkOneLeader()
	c.disconnect(l1)
	l2 := c.checkOneLeader()
	if l2 == l1 {
		t.Fatal("old leader re-elected while disconnected")
	}
	c.reconnect(l1)
	c.checkOneLeader() // stable after the old leader rejoins
}

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3)
	c.checkOneLeader()
	for i := 1; i <= 5; i++ {
		idx := c.one(i*100, 3)
		if idx != i {
			t.Fatalf("expected index %d, got %d", i, idx)
		}
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3)
	l := c.checkOneLeader()
	c.one(1, 3)
	f := (l + 1) % 3
	c.disconnect(f)
	c.one(2, 2)
	c.one(3, 2)
	c.reconnect(f)
	c.one(4, 3)
}

func TestMinorityLeaderCannotCommit(t *testing.T) {
	c := newCluster(t, 5)
	l := c.checkOneLeader()
	c.one(1, 5)

	// Isolate the leader with one follower; the other three form a majority.
	buddy := (l + 1) % 5
	var majority []int
	for i := 0; i < 5; i++ {
		if i != l && i != buddy {
			majority = append(majority, i)
		}
	}
	c.net.Partition([]int{l, buddy}, majority)

	// The stale leader accepts commands but must not commit them.
	var staleIdx int
	for i := 0; i < 3; i++ {
		idx, _, ok := c.rafts[l].Start(fmt.Sprintf("lost-%d", i))
		if !ok {
			t.Fatal("old leader should still believe it leads")
		}
		staleIdx = idx
	}
	time.Sleep(1 * time.Second)
	if n, _ := c.nCommitted(staleIdx); n > 0 {
		t.Fatalf("minority partition committed index %d", staleIdx)
	}

	// The majority elects a new leader and makes progress.
	for _, i := range []int{l, buddy} {
		c.disconnect(i)
	}
	c.net.Heal()
	c.one(2, 3)
	c.one(3, 3)

	// Heal: the stale leader's uncommitted entries must be overwritten, and all servers converge.
	c.reconnect(l)
	c.reconnect(buddy)
	c.one(4, 5)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, v := range c.applied {
		for _, cmd := range v {
			if s, ok := cmd.(string); ok {
				t.Fatalf("uncommitted entry %v was applied", s)
			}
		}
	}
}

func TestPersistence(t *testing.T) {
	c := newCluster(t, 3)
	c.one(11, 3)
	c.one(12, 3)
	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		c.restart(i)
	}
	c.one(13, 3)
	for idx, want := range map[int]int{1: 11, 2: 12, 3: 13} {
		if n, got := c.nCommitted(idx); n != 3 || got != want {
			t.Fatalf("index %d: %d servers, command %v (want %d)", idx, n, got, want)
		}
	}
}

func TestUnreliableNetworkAgreement(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetUnreliable(0.15, 20*time.Millisecond)
	c.checkOneLeader()
	for i := 1; i <= 20; i++ {
		c.one(i, 3)
	}
	c.net.SetUnreliable(0, 0)
	c.one(99, 5)
}
