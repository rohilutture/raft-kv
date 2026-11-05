package raft

import (
	"math/rand"
	"sync"
	"time"
)

// Handler is anything that can serve RPCs (a Raft node, or a KV server wrapping one).
type Handler interface {
	Handle(method string, args, reply interface{})
}

// Network is an in-process simulated network with fault injection: node crashes, directed link
// cuts, partitions, random message loss and delay. Calls run the handler synchronously in the
// caller's goroutine, so callers must never hold a lock the handler needs.
type Network struct {
	mu       sync.Mutex
	handlers map[int]Handler
	down     map[int]bool    // crashed / unplugged nodes
	cut      map[[2]int]bool // directed links that drop everything
	dropRate float64
	maxDelay time.Duration
	rng      *rand.Rand
}

func NewNetwork() *Network {
	return &Network{
		handlers: map[int]Handler{},
		down:     map[int]bool{},
		cut:      map[[2]int]bool{},
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (n *Network) Register(id int, h Handler) {
	n.mu.Lock()
	n.handlers[id] = h
	n.mu.Unlock()
}

func (n *Network) SetDown(id int, down bool) {
	n.mu.Lock()
	n.down[id] = down
	n.mu.Unlock()
}

// SetUnreliable makes each message drop with probability p and delay up to maxDelay.
func (n *Network) SetUnreliable(p float64, maxDelay time.Duration) {
	n.mu.Lock()
	n.dropRate, n.maxDelay = p, maxDelay
	n.mu.Unlock()
}

// Partition cuts every link between different groups. Nodes in no group are unaffected.
func (n *Network) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = map[[2]int]bool{}
	for i, g1 := range groups {
		for j, g2 := range groups {
			if i == j {
				continue
			}
			for _, a := range g1 {
				for _, b := range g2 {
					n.cut[[2]int{a, b}] = true
				}
			}
		}
	}
}

func (n *Network) Heal() {
	n.mu.Lock()
	n.cut = map[[2]int]bool{}
	n.mu.Unlock()
}

type endpoint struct {
	net  *Network
	from int
}

// Endpoint returns a Transport that sends as node `from`.
func (n *Network) Endpoint(from int) Transport { return &endpoint{n, from} }

func (n *Network) linkUp(a, b int) bool {
	return !n.down[a] && !n.down[b] && !n.cut[[2]int{a, b}]
}

// pass decides, under the lock, whether a message over a->b survives and how long it is delayed.
func (n *Network) pass(a, b int) (bool, time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.linkUp(a, b) || (n.dropRate > 0 && n.rng.Float64() < n.dropRate) {
		return false, 0
	}
	var d time.Duration
	if n.maxDelay > 0 {
		d = time.Duration(n.rng.Int63n(int64(n.maxDelay)))
	}
	return true, d
}

func (e *endpoint) Call(to int, method string, args, reply interface{}) bool {
	n := e.net
	ok, d := n.pass(e.from, to)
	if !ok {
		return false
	}
	time.Sleep(d)
	n.mu.Lock()
	h := n.handlers[to]
	n.mu.Unlock()
	if h == nil {
		return false
	}
	h.Handle(method, args, reply)
	// The reply travels back over the reverse link and can be lost too.
	ok, d = n.pass(to, e.from)
	if !ok {
		return false
	}
	time.Sleep(d)
	return true
}
