// Package lin checks whether a recorded history of concurrent operations is
// linearizable: whether the operations can be put in one order that respects
// real time (an operation that returned before another began comes first) and
// in which a single sequential copy of the object gives every reply that was
// actually seen. Herlihy and Wing, "Linearizability: A Correctness Condition
// for Concurrent Objects", 1990.
//
// The search is the one of Wing and Gong, "Testing and Verifying Concurrent
// Objects", 1993, with the memoisation of Lowe, "Testing for Linearizability",
// 2017: depth-first, try each operation that could go next, and never explore
// the same (set of operations placed, object state) twice. Histories are split
// into independent parts (one per key for a key-value store) because
// linearizability is local: a history is linearizable if each object's part is
// (Herlihy and Wing, theorem 1; Horn and Kroening, 2015, for the use as a
// speed-up).
package lin

import (
	"fmt"
	"sort"
	"strings"
)

// Op is one client operation. Call and Return are stamps from any clock that
// never runs backwards for events one observer saw in sequence; only their
// order matters, and Call must be less than Return. An operation whose reply
// never arrived has Pending set: it may have taken effect at any time after
// Call, or not at all, and its Output is ignored.
type Op struct {
	Client  uint64
	Call    int64
	Return  int64
	Pending bool
	Input   any
	Output  any
}

// Model is the sequential specification of one object.
type Model struct {
	// Init is the state of a fresh object.
	Init func() any
	// Apply runs an input on a state and returns the next state and the reply
	// a correct sequential object would give. It must be deterministic and
	// must not change the state it is given.
	Apply func(state, input any) (next, output any)
	// Equal compares a recorded reply with the expected one.
	Equal func(got, want any) bool
	// Key names a state: equal keys must mean equal states.
	Key func(state any) string
	// Partition names the independent object an input belongs to.
	Partition func(input any) string
}

// Result says whether a history is linearizable. When it is not, Partition
// names the object whose operations cannot be ordered, and Stuck shows the
// furthest the search got: the operations it placed (in order) and the ones it
// could not place next.
type Result struct {
	OK        bool
	Partition string
	Placed    []Op
	Blocked   []Op
	Truncated bool // the search gave up at the step limit; OK is then false but not a proof
}

func (r Result) String() string {
	if r.OK {
		return "linearizable"
	}
	var b strings.Builder
	if r.Truncated {
		fmt.Fprintf(&b, "undecided (step limit) on %q", r.Partition)
	} else {
		fmt.Fprintf(&b, "not linearizable: object %q", r.Partition)
	}
	b.WriteString("\n  placed:")
	for _, o := range r.Placed {
		fmt.Fprintf(&b, "\n    %s", describe(o))
	}
	b.WriteString("\n  could not place next:")
	for _, o := range r.Blocked {
		fmt.Fprintf(&b, "\n    %s", describe(o))
	}
	return b.String()
}

func describe(o Op) string {
	if o.Pending {
		return fmt.Sprintf("client %d [%d, pending] %v", o.Client, o.Call, o.Input)
	}
	return fmt.Sprintf("client %d [%d, %d] %v -> %v", o.Client, o.Call, o.Return, o.Input, o.Output)
}

// MaxSteps bounds the search per object, so a pathological history cannot
// hang a test. It is far above what the histories here need.
const MaxSteps = 20_000_000

// Check decides linearizability of history under m.
func Check(m Model, history []Op) Result {
	parts := map[string][]Op{}
	var names []string
	for _, o := range history {
		p := m.Partition(o.Input)
		if _, ok := parts[p]; !ok {
			names = append(names, p)
		}
		parts[p] = append(parts[p], o)
	}
	sort.Strings(names)
	for _, p := range names {
		if r := checkPart(m, p, parts[p]); !r.OK {
			return r
		}
	}
	return Result{OK: true}
}

func checkPart(m Model, name string, ops []Op) Result {
	sort.SliceStable(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
	n := len(ops)
	for _, o := range ops {
		if !o.Pending && o.Return <= o.Call {
			panic(fmt.Sprintf("lin: operation returns before it is called: %s", describe(o)))
		}
	}
	s := &search{m: m, ops: ops, done: make([]bool, n), seen: map[string]struct{}{}}
	for _, o := range ops {
		if !o.Pending {
			s.open++
		}
	}
	if s.dfs(m.Init(), 0) {
		return Result{OK: true}
	}
	r := Result{Partition: name, Truncated: s.steps >= MaxSteps}
	for _, i := range s.bestOrder {
		r.Placed = append(r.Placed, ops[i])
	}
	for _, i := range s.bestNext {
		r.Blocked = append(r.Blocked, ops[i])
	}
	return r
}

type search struct {
	m     Model
	ops   []Op // sorted by Call
	done  []bool
	open  int // completed operations not yet placed
	order []int
	seen  map[string]struct{}
	steps int

	bestOrder []int // deepest partial order reached
	bestNext  []int // operations that were candidates there and all failed
}

// dfs reports whether the remaining operations can be placed after the ones
// already in s.order, which have left the object in state.
func (s *search) dfs(state any, placedCount int) bool {
	if s.open == 0 {
		return true // pending operations may simply not have happened
	}
	if s.steps++; s.steps >= MaxSteps {
		return false
	}
	key := s.memoKey(state)
	if _, dup := s.seen[key]; dup {
		return false
	}
	s.seen[key] = struct{}{}

	// An unplaced operation can go next only if no unplaced completed
	// operation returned before it was called.
	minReturn := int64(1<<62 - 1)
	for i, o := range s.ops {
		if !s.done[i] && !o.Pending && o.Return < minReturn {
			minReturn = o.Return
		}
	}
	var cands []int
	for i, o := range s.ops {
		if s.done[i] || o.Call > minReturn {
			continue
		}
		cands = append(cands, i)
	}
	for _, i := range cands {
		o := s.ops[i]
		next, want := s.m.Apply(state, o.Input)
		if !o.Pending && !s.m.Equal(o.Output, want) {
			continue
		}
		s.done[i] = true
		s.order = append(s.order, i)
		if !o.Pending {
			s.open--
		}
		ok := s.dfs(next, placedCount+1)
		if ok {
			return true
		}
		s.done[i] = false
		s.order = s.order[:len(s.order)-1]
		if !o.Pending {
			s.open++
		}
	}
	if len(s.order) >= len(s.bestOrder) {
		s.bestOrder = append(s.bestOrder[:0], s.order...)
		s.bestNext = append(s.bestNext[:0], cands...)
	}
	return false
}

func (s *search) memoKey(state any) string {
	b := make([]byte, 0, len(s.done)/8+1)
	var cur byte
	for i, d := range s.done {
		if d {
			cur |= 1 << (i % 8)
		}
		if i%8 == 7 {
			b = append(b, cur)
			cur = 0
		}
	}
	b = append(b, cur)
	return string(b) + "|" + s.m.Key(state)
}
