package sim

import (
	"fmt"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// ElectionSafety checks Raft's election safety property (paper figure 3):
// at most one leader is elected in any given term. Attach Observe to a World;
// the first violation is kept in Err.
type ElectionSafety struct {
	leaders map[raft.Term]raft.ID
	Err     error
}

// Attach installs the checker as the world's observer.
func (c *ElectionSafety) Attach(w *World) {
	c.leaders = map[raft.Term]raft.ID{}
	w.Observe = c.check
}

func (c *ElectionSafety) check(w *World) {
	for _, id := range w.IDs() {
		n, ok := w.Process(id).(*raft.Node)
		if !ok || n.Role() != raft.Leader {
			continue
		}
		if prev, seen := c.leaders[n.Term()]; seen && prev != id && c.Err == nil {
			c.Err = fmt.Errorf("t=%d: servers %d and %d both lead term %d", w.Now(), prev, id, n.Term())
		}
		c.leaders[n.Term()] = id
	}
}

// LeaderCount returns how many live servers currently believe they lead.
func LeaderCount(w *World) (count int, leader raft.ID) {
	for _, id := range w.IDs() {
		if n, ok := w.Process(id).(*raft.Node); ok && n.Role() == raft.Leader {
			count, leader = count+1, id
		}
	}
	return
}
