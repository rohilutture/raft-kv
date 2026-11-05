package kv

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"raftkv/raft"
)

const clientBase = 1000 // client network ids live above server ids

type cluster struct {
	t        *testing.T
	n        int
	net      *raft.Network
	servers  []*Server
	persists []*raft.MemPersister
	mu       sync.Mutex
	nextCli  int
}

func newCluster(t testing.TB, n int) *cluster {
	c := &cluster{n: n, net: raft.NewNetwork(), servers: make([]*Server, n), persists: make([]*raft.MemPersister, n)}
	if tt, ok := t.(*testing.T); ok {
		c.t = tt
	}
	for i := 0; i < n; i++ {
		c.persists[i] = &raft.MemPersister{}
		c.start(i)
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.Kill()
		}
	})
	return c
}

func (c *cluster) start(i int) {
	applyCh := make(chan raft.ApplyMsg, 128)
	rf := raft.Make(i, c.n, c.net.Endpoint(i), c.persists[i], applyCh)
	s := NewServer(rf, applyCh)
	c.mu.Lock()
	c.servers[i] = s
	c.mu.Unlock()
	c.net.Register(i, s)
	c.net.SetDown(i, false)
}

func (c *cluster) crash(i int) {
	c.net.SetDown(i, true)
	c.servers[i].Kill()
}

func (c *cluster) clerk() *Clerk {
	c.mu.Lock()
	id := clientBase + c.nextCli
	c.nextCli++
	c.mu.Unlock()
	return NewClerk(c.net.Endpoint(id), c.n)
}

func TestBasicPutGetAppend(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	if !ck.Put("a", "x") || !ck.Append("a", "y") {
		t.Fatal("writes failed")
	}
	if v, ok := ck.Get("a"); !ok || v != "xy" {
		t.Fatalf("Get(a) = %q, %v; want xy", v, ok)
	}
	if v, ok := ck.Get("missing"); !ok || v != "" {
		t.Fatalf("Get(missing) = %q, %v", v, ok)
	}
}

func TestSurvivesLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	ck.Put("k", "1")
	for i := 0; i < c.n; i++ {
		if _, isLeader := c.servers[i].rf.GetState(); isLeader {
			c.crash(i)
			break
		}
	}
	if !ck.Append("k", "2") {
		t.Fatal("no progress after leader crash")
	}
	if v, _ := ck.Get("k"); v != "12" {
		t.Fatalf("got %q want 12", v)
	}
}

func TestRetriedAppendAppliedOnce(t *testing.T) {
	// Lossy network forces client retries; each Append must still land exactly once.
	c := newCluster(t, 3)
	c.net.SetUnreliable(0.3, 10*time.Millisecond)
	ck := c.clerk()
	const n = 15
	for i := 0; i < n; i++ {
		if !ck.Append("log", fmt.Sprintf("<%d>", i)) {
			t.Fatalf("append %d did not complete", i)
		}
	}
	c.net.SetUnreliable(0, 0)
	v, _ := ck.Get("log")
	want := ""
	for i := 0; i < n; i++ {
		want += fmt.Sprintf("<%d>", i)
	}
	if v != want {
		t.Fatalf("duplicated or lost append:\n got %q\nwant %q", v, want)
	}
}

// ---- Jepsen-style: concurrent clients + a nemesis, then check the history is linearizable ----

type kvInput struct {
	kind, key, value string
}

var kvModel = porcupine.Model{
	// Operations on different keys are independent, which keeps the search tractable.
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).key
			byKey[k] = append(byKey[k], op)
		}
		var parts [][]porcupine.Operation
		for _, h := range byKey {
			parts = append(parts, h)
		}
		return parts
	},
	Init: func() interface{} { return "" },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st, in := state.(string), input.(kvInput)
		switch in.kind {
		case "Get":
			return output.(string) == st, st
		case "Put":
			return true, in.value
		default: // Append
			return true, st + in.value
		}
	},
	Equal: func(a, b interface{}) bool { return a == b },
}

func TestLinearizableUnderFaults(t *testing.T) {
	c := newCluster(t, 5)
	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Nemesis: random partitions, heals, and crash/restarts of one server at a time.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		crashed := -1
		for {
			select {
			case <-stop:
				c.net.Heal()
				if crashed >= 0 {
					c.start(crashed)
				}
				return
			case <-time.After(time.Duration(300+rng.Intn(500)) * time.Millisecond):
			}
			switch rng.Intn(3) {
			case 0:
				perm := rng.Perm(5)
				c.net.Partition(perm[:2], perm[2:])
			case 1:
				c.net.Heal()
			case 2:
				if crashed >= 0 {
					c.start(crashed)
					crashed = -1
				} else {
					crashed = rng.Intn(5)
					c.crash(crashed)
				}
			}
		}
	}()

	var histMu sync.Mutex
	var history []porcupine.Operation
	var clock int64
	now := func() int64 { return atomic.AddInt64(&clock, 1) }
	record := func(cli int, in kvInput, out string, call, ret int64) {
		histMu.Lock()
		history = append(history, porcupine.Operation{ClientId: cli, Input: in, Output: out, Call: call, Return: ret})
		histMu.Unlock()
	}

	var cwg sync.WaitGroup
	for cli := 0; cli < 4; cli++ {
		cwg.Add(1)
		go func(cli int) {
			defer cwg.Done()
			ck := c.clerk()
			ck.Deadline = 2 * time.Second
			rng := rand.New(rand.NewSource(int64(cli)))
			deadline := time.Now().Add(8 * time.Second)
			for i := 0; time.Now().Before(deadline); i++ {
				key := fmt.Sprintf("k%d", rng.Intn(3))
				call := now()
				switch rng.Intn(3) {
				case 0:
					v, ok := ck.Get(key)
					if ok { // a failed read has no effect, so it can simply be dropped
						record(cli, kvInput{"Get", key, ""}, v, call, now())
					}
				case 1:
					val := fmt.Sprintf("%d.%d;", cli, i)
					ok := ck.Put(key, val)
					ret := now()
					if !ok {
						ret = 1 << 60 // outcome unknown: may take effect at any later time
					}
					record(cli, kvInput{"Put", key, val}, "", call, ret)
				default:
					val := fmt.Sprintf("%d.%d;", cli, i)
					ok := ck.Append(key, val)
					ret := now()
					if !ok {
						ret = 1 << 60
					}
					record(cli, kvInput{"Append", key, val}, "", call, ret)
				}
			}
		}(cli)
	}
	cwg.Wait()
	close(stop)
	wg.Wait()

	if len(history) == 0 {
		t.Fatal("no operations completed")
	}
	if !porcupine.CheckOperations(kvModel, history) {
		t.Fatalf("history of %d operations is NOT linearizable", len(history))
	}
	t.Logf("%d operations, linearizable", len(history))
}

func BenchmarkPut(b *testing.B) {
	c := newCluster(b, 3)
	b.SetParallelism(4)
	b.RunParallel(func(pb *testing.PB) {
		ck := c.clerk()
		i := 0
		for pb.Next() {
			if !ck.Put(fmt.Sprintf("k%d", i%64), "v") {
				b.Error("put failed")
				return
			}
			i++
		}
	})
}
