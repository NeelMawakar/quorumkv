package sim

import (
	"bytes"
	"fmt"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// view is what the checker needs to know about one live server.
type view struct {
	id     raft.ID
	leader bool
	term   raft.Term
	commit raft.Index
	log    []raft.Entry
}

// Safety checks Raft's safety properties (paper figure 3) after every step:
//
//   - Election safety: at most one leader per term.
//   - Leader append-only: a leader never overwrites or deletes its own entries.
//   - Log matching: if two logs have an entry with the same index and term,
//     the logs are identical up to there.
//   - Leader completeness: a leader's log holds every entry committed before
//     its term.
//   - State machine safety: no two servers commit different entries at one index.
//
// The first violation is kept in Err. Attach it to a World.
type Safety struct {
	Err error

	leaders   map[raft.Term]raft.ID
	committed map[raft.Index]raft.Entry
	ledLogs   map[raft.Term][]raft.Entry // the leader's log as last seen
	steps     int
}

// Attach installs the checker as the world's observer.
func (c *Safety) Attach(w *World) {
	c.leaders = map[raft.Term]raft.ID{}
	c.committed = map[raft.Index]raft.Entry{}
	c.ledLogs = map[raft.Term][]raft.Entry{}
	w.Observe = func(w *World) {
		var vs []view
		for _, id := range w.IDs() {
			if n, ok := w.Process(id).(*raft.Node); ok {
				vs = append(vs, view{id, n.Role() == raft.Leader, n.Term(), n.CommitIndex(),
					n.Log().Entries(1, n.Log().LastIndex(), 1<<30)})
			}
		}
		c.steps++
		if err := c.Check(vs); err != nil && c.Err == nil {
			c.Err = fmt.Errorf("t=%d: %w", w.Now(), err)
		}
	}
}

// Steps is how many observations the checker has made; tests use it to be
// sure a run was actually checked.
func (c *Safety) Steps() int { return c.steps }

// Committed returns how many distinct indexes have been seen committed.
func (c *Safety) Committed() int { return len(c.committed) }

func same(a, b raft.Entry) bool {
	return a.Term == b.Term && a.Index == b.Index && bytes.Equal(a.Data, b.Data) && (a.Data == nil) == (b.Data == nil)
}

// Check examines one snapshot of the live servers.
func (c *Safety) Check(vs []view) error {
	for _, v := range vs {
		if v.commit > raft.Index(len(v.log)) {
			return fmt.Errorf("server %d commit index %d is beyond its log (%d)", v.id, v.commit, len(v.log))
		}
		// State machine safety.
		for i := raft.Index(1); i <= v.commit; i++ {
			e := v.log[i-1]
			if prev, ok := c.committed[i]; ok && !same(prev, e) {
				return fmt.Errorf("state machine safety: index %d committed as %v and as %v (server %d)", i, prev, e, v.id)
			}
			c.committed[i] = e
		}
	}
	for _, v := range vs {
		if !v.leader {
			continue
		}
		// Election safety.
		if prev, seen := c.leaders[v.term]; seen && prev != v.id {
			return fmt.Errorf("election safety: servers %d and %d both lead term %d", prev, v.id, v.term)
		}
		c.leaders[v.term] = v.id
		// Leader completeness: everything ever seen committed in an earlier
		// term must be present. (Entries committed in this term are the
		// leader's own and are covered by append-only below.)
		for i, e := range c.committed {
			if e.Term < v.term && (i > raft.Index(len(v.log)) || !same(v.log[i-1], e)) {
				return fmt.Errorf("leader completeness: leader %d of term %d lacks committed entry %v", v.id, v.term, e)
			}
		}
		// Leader append-only.
		if old := c.ledLogs[v.term]; len(v.log) < len(old) {
			return fmt.Errorf("leader append-only: leader %d of term %d shrank its log from %d to %d", v.id, v.term, len(old), len(v.log))
		} else {
			for i := range old {
				if !same(old[i], v.log[i]) {
					return fmt.Errorf("leader append-only: leader %d of term %d rewrote index %d", v.id, v.term, i+1)
				}
			}
		}
		c.ledLogs[v.term] = append([]raft.Entry(nil), v.log...)
	}
	// Log matching.
	for a := 0; a < len(vs); a++ {
		for b := a + 1; b < len(vs); b++ {
			x, y := vs[a].log, vs[b].log
			for i := min(len(x), len(y)) - 1; i >= 0; i-- {
				if x[i].Term != y[i].Term {
					continue
				}
				if !same(x[i], y[i]) {
					return fmt.Errorf("log matching: servers %d and %d disagree at index %d despite equal term %d", vs[a].id, vs[b].id, i+1, x[i].Term)
				}
				if i > 0 && x[i-1].Term != y[i-1].Term {
					return fmt.Errorf("log matching: servers %d and %d share index %d but differ before it", vs[a].id, vs[b].id, i+1)
				}
			}
		}
	}
	return nil
}
