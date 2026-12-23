package sim

import (
	"bytes"
	"fmt"
	"slices"
	"sort"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// view is what the checker needs to know about one live server.
type view struct {
	id     raft.ID
	leader bool
	term   raft.Term
	commit raft.Index
	log    []raft.Entry // the entries after base
	base   raft.Index   // entries through base were compacted into a snapshot
}

func (v view) last() raft.Index { return v.base + raft.Index(len(v.log)) }

// at returns the entry at absolute index i, if the server still holds it.
func (v view) at(i raft.Index) (raft.Entry, bool) {
	if i <= v.base || i > v.last() {
		return raft.Entry{}, false
	}
	return v.log[i-v.base-1], true
}

type ledLog struct {
	base raft.Index
	log  []raft.Entry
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

	leaders    map[raft.Term]raft.ID
	committed  map[raft.Index]raft.Entry
	ledLogs    map[raft.Term]ledLog // the leader's log as last seen
	steps      int
	lastCommit map[raft.ID]raft.Index
	procs      map[raft.ID]Process      // to notice restarts
	confs      map[raft.Index][]raft.ID // committed configuration entries
}

// Attach installs the checker as the world's observer.
func (c *Safety) Attach(w *World) {
	c.leaders = map[raft.Term]raft.ID{}
	c.committed = map[raft.Index]raft.Entry{}
	c.ledLogs = map[raft.Term]ledLog{}
	c.lastCommit = map[raft.ID]raft.Index{}
	c.procs = map[raft.ID]Process{}
	c.confs = map[raft.Index][]raft.ID{}
	w.Observe = func(w *World) {
		var vs []view
		for _, id := range w.IDs() {
			if n, ok := w.Process(id).(*raft.Node); ok {
				vs = append(vs, view{id, n.Role() == raft.Leader, n.Term(), n.CommitIndex(),
					n.Log().Entries(1, n.Log().LastIndex(), 1<<30), n.Log().Offset()})
			}
		}
		c.steps++
		err := c.Check(vs)
		for _, id := range w.IDs() {
			if p := w.Process(id); p == nil || c.procs[id] != p {
				delete(c.lastCommit, id) // a restarted server legitimately starts again at 0
				c.procs[id] = p
			}
		}
		for _, v := range vs {
			if err == nil {
				err = c.CheckServer(v.id, v.commit, w.AppliedBase(v.id), w.Applied(v.id))
			}
		}
		if err == nil {
			err = w.SMErr
		}
		if err != nil && c.Err == nil {
			c.Err = fmt.Errorf("t=%d: %w", w.Now(), err)
		}
	}
}

// CheckServer checks, for one live server, that its commit index never moves
// backwards and that the entries handed to its state machine since it last
// started or loaded a snapshot (base is the index that snapshot covered, 0 if
// none) are exactly the committed log's next entries: in order, with no gaps,
// no repeats and nothing beyond its commit index.
func (c *Safety) CheckServer(id raft.ID, commit, base raft.Index, applied []raft.Entry) error {
	if last, ok := c.lastCommit[id]; ok && commit < last {
		return fmt.Errorf("server %d commit index fell from %d to %d", id, last, commit)
	}
	c.lastCommit[id] = commit
	if base+raft.Index(len(applied)) > commit {
		return fmt.Errorf("server %d applied through %d but its commit index is %d", id, base+raft.Index(len(applied)), commit)
	}
	for i, e := range applied {
		if e.Index != base+raft.Index(i+1) {
			return fmt.Errorf("server %d applied index %d at position %d after snapshot %d", id, e.Index, i+1, base)
		}
		if ref, ok := c.committed[e.Index]; ok && !same(ref, e) {
			return fmt.Errorf("server %d applied %v but index %d committed as %v", id, e, e.Index, ref)
		}
	}
	return nil
}

// Steps is how many observations the checker has made; tests use it to be
// sure a run was actually checked.
func (c *Safety) Steps() int { return c.steps }

// Committed returns how many distinct indexes have been seen committed.
func (c *Safety) Committed() int { return len(c.committed) }

func same(a, b raft.Entry) bool {
	return a.Term == b.Term && a.Index == b.Index && bytes.Equal(a.Data, b.Data) && (a.Data == nil) == (b.Data == nil) && slices.Equal(a.Conf, b.Conf)
}

// noteConf checks membership safety for a committed configuration entry:
// configurations that are neighbours in the committed log differ by exactly one
// server, which is what makes any two consecutive majorities overlap.
func (c *Safety) noteConf(i raft.Index, conf []raft.ID) error {
	if _, seen := c.confs[i]; seen {
		return nil
	}
	c.confs[i] = conf
	var at []raft.Index
	for k := range c.confs {
		at = append(at, k)
	}
	sort.Slice(at, func(a, b int) bool { return at[a] < at[b] })
	for k := 1; k < len(at); k++ {
		if at[k-1] == i || at[k] == i {
			if d := confDistance(c.confs[at[k-1]], c.confs[at[k]]); d != 1 {
				return fmt.Errorf("membership: committed configurations at %d and %d differ by %d servers", at[k-1], at[k], d)
			}
		}
	}
	return nil
}

// confDistance is the number of servers in one list and not the other.
func confDistance(a, b []raft.ID) (d int) {
	for _, x := range a {
		if !slices.Contains(b, x) {
			d++
		}
	}
	for _, x := range b {
		if !slices.Contains(a, x) {
			d++
		}
	}
	return d
}

// Check examines one snapshot of the live servers.
func (c *Safety) Check(vs []view) error {
	for _, v := range vs {
		if v.commit > v.last() {
			return fmt.Errorf("server %d commit index %d is beyond its log (%d)", v.id, v.commit, v.last())
		}
		if v.commit < v.base {
			return fmt.Errorf("server %d snapshot at %d is beyond its commit index %d", v.id, v.base, v.commit)
		}
		// State machine safety. (Entries inside a snapshot are not visible
		// here; the state-hash check covers them.)
		for i := v.base + 1; i <= v.commit; i++ {
			e, _ := v.at(i)
			if prev, ok := c.committed[i]; ok && !same(prev, e) {
				return fmt.Errorf("state machine safety: index %d committed as %v and as %v (server %d)", i, prev, e, v.id)
			}
			c.committed[i] = e
			if len(e.Conf) > 0 {
				if err := c.noteConf(i, e.Conf); err != nil {
					return err
				}
			}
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
		// leader's own and are covered by append-only below; entries inside the
		// leader's snapshot were committed by definition and are covered by
		// the state-hash check.)
		for i, e := range c.committed {
			if i <= v.base || e.Term >= v.term {
				continue
			}
			if got, ok := v.at(i); !ok || !same(got, e) {
				return fmt.Errorf("leader completeness: leader %d of term %d lacks committed entry %v", v.id, v.term, e)
			}
		}
		// Leader append-only: nothing it still holds changes, and it never
		// loses the tail. (Compaction may drop the front.)
		if old, seen := c.ledLogs[v.term]; seen {
			oldLast := old.base + raft.Index(len(old.log))
			if v.last() < oldLast {
				return fmt.Errorf("leader append-only: leader %d of term %d shrank its log from %d to %d", v.id, v.term, oldLast, v.last())
			}
			for i := max(old.base, v.base) + 1; i <= oldLast; i++ {
				got, _ := v.at(i)
				if !same(old.log[i-old.base-1], got) {
					return fmt.Errorf("leader append-only: leader %d of term %d rewrote index %d", v.id, v.term, i)
				}
			}
		}
		c.ledLogs[v.term] = ledLog{v.base, append([]raft.Entry(nil), v.log...)}
	}
	// Log matching, over the indexes both servers still hold.
	for a := 0; a < len(vs); a++ {
		for b := a + 1; b < len(vs); b++ {
			lo := max(vs[a].base, vs[b].base)
			for i := min(vs[a].last(), vs[b].last()); i > lo; i-- {
				x, _ := vs[a].at(i)
				y, _ := vs[b].at(i)
				if x.Term != y.Term {
					continue
				}
				if !same(x, y) {
					return fmt.Errorf("log matching: servers %d and %d disagree at index %d despite equal term %d", vs[a].id, vs[b].id, i, x.Term)
				}
				if i-1 > lo {
					px, _ := vs[a].at(i - 1)
					py, _ := vs[b].at(i - 1)
					if px.Term != py.Term {
						return fmt.Errorf("log matching: servers %d and %d share index %d but differ before it", vs[a].id, vs[b].id, i)
					}
				}
			}
		}
	}
	return nil
}
