package sim

import (
	"fmt"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// A Timeline is a structured record of a run, meant for the replay viewer
// (cmd/quorumkv replay). It is separate from the text trace, which is what
// Digest hashes, so turning it on cannot change a run: it only reads state
// and never touches the random generator.
type Timeline struct {
	Servers []raft.ID `json:"servers"`
	End     int64     `json:"end"`
	Events  []Event   `json:"events"`
	Frames  []Frame   `json:"frames"`
}

// Event is one thing that happened. Kinds: "send" (a message left From and
// will reach To at Arrive), "lost" (the network dropped it when sent),
// "deliver", "cut" (dropped at delivery by a partition), "dead" (arrived at a crashed server), "crash", "restart",
// "partition" (Detail lists the groups), "heal" and "do" (a client or test
// handed an event to server To; Detail names it).
type Event struct {
	T       int64     `json:"t"`
	Kind    string    `json:"kind"`
	From    raft.ID   `json:"from,omitempty"`
	To      raft.ID   `json:"to,omitempty"`
	Msg     string    `json:"msg,omitempty"`
	Term    raft.Term `json:"term,omitempty"`
	Entries int       `json:"entries,omitempty"` // Append: how many log entries it carries (0: a heartbeat)
	Arrive  int64     `json:"arrive,omitempty"`
	Detail  string    `json:"detail,omitempty"`
}

// Frame is every server's state from time T until the next frame. A frame is
// stored only when something changed.
type Frame struct {
	T     int64       `json:"t"`
	Nodes []NodeState `json:"nodes"`
}

// NodeState is what the viewer shows for one server.
type NodeState struct {
	ID     raft.ID    `json:"id"`
	Up     bool       `json:"up"`
	Role   string     `json:"role"`
	Term   raft.Term  `json:"term"`
	Commit raft.Index `json:"commit"`
	Last   raft.Index `json:"last"`
	Leader raft.ID    `json:"leader"`
	Group  int        `json:"group"` // partition group; equal numbers can talk
}

// Timeline returns the recording, or nil unless Options.Timeline was set.
func (w *World) Timeline() *Timeline {
	if w.tl != nil {
		w.tl.End = w.now
	}
	return w.tl
}

func (w *World) emit(e Event) {
	if w.tl != nil {
		e.T = w.now
		w.tl.Events = append(w.tl.Events, e)
	}
}

// snap records a frame if any server's state differs from the last one.
func (w *World) snap() {
	if w.tl == nil {
		return
	}
	ns := make([]NodeState, 0, len(w.ids))
	for _, id := range w.ids {
		st := NodeState{ID: id, Up: w.servers[id].up, Group: w.group[id]}
		if n, ok := w.servers[id].proc.(*raft.Node); ok && st.Up {
			st.Role, st.Term, st.Commit = n.Role().String(), n.Term(), n.CommitIndex()
			st.Last, st.Leader = n.Log().LastIndex(), n.Leader()
		}
		ns = append(ns, st)
	}
	if f := w.tl.Frames; len(f) > 0 && sameNodes(f[len(f)-1].Nodes, ns) {
		return
	}
	w.tl.Frames = append(w.tl.Frames, Frame{T: w.now, Nodes: ns})
}

func sameNodes(a, b []NodeState) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return len(a) == len(b)
}

func groupsText(groups [][]raft.ID) string { return fmt.Sprint(groups) }
