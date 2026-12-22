package lin

import (
	"math/rand/v2"
	"strings"
	"testing"
)

// A register: the textbook object. Input is wr{write, v}; a read replies with
// the value (0 before any write).
type wr struct {
	write bool
	v     int
}

var register = Model{
	Init: func() any { return 0 },
	Apply: func(s, in any) (any, any) {
		i := in.(wr)
		if i.write {
			return i.v, nil
		}
		return s, s
	},
	Equal:     func(got, want any) bool { return got == want },
	Key:       func(s any) string { return string(rune('0' + s.(int))) },
	Partition: func(any) string { return "r" },
}

func w(c uint64, call, ret int64, v int) Op {
	return Op{Client: c, Call: call, Return: ret, Input: wr{true, v}}
}
func r(c uint64, call, ret int64, v int) Op {
	return Op{Client: c, Call: call, Return: ret, Input: wr{false, 0}, Output: v}
}
func pendingW(c uint64, call int64, v int) Op {
	return Op{Client: c, Call: call, Pending: true, Input: wr{true, v}}
}

func TestKnownHistories(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    []Op
		ok   bool
	}{
		{"empty", nil, true},
		{"read of the initial value", []Op{r(1, 1, 2, 0)}, true},
		{"sequential write then read", []Op{w(1, 1, 2, 5), r(1, 3, 4, 5)}, true},
		{"read of a value never written", []Op{w(1, 1, 2, 5), r(1, 3, 4, 7)}, false},
		{"stale read after a completed write", []Op{w(1, 1, 2, 5), r(2, 3, 4, 0)}, false},
		{"read overlapping a write may see either value", []Op{w(1, 1, 10, 5), r(2, 2, 3, 0), r(3, 4, 5, 5)}, true},
		{"but not new then old", []Op{w(1, 1, 10, 5), r(2, 2, 3, 5), r(2, 4, 5, 0)}, false},
		{"two readers disagree on the order of two concurrent writes",
			[]Op{w(1, 1, 20, 1), w(2, 2, 21, 2), r(3, 3, 4, 1), r(3, 5, 6, 2), r(4, 3, 4, 2), r(4, 5, 6, 1)}, false},
		{"two readers agree",
			[]Op{w(1, 1, 20, 1), w(2, 2, 21, 2), r(3, 3, 4, 1), r(3, 5, 6, 2), r(4, 3, 4, 1), r(4, 5, 6, 2)}, true},
		{"a pending write that later reads saw", []Op{pendingW(1, 1, 9), r(2, 2, 3, 9)}, true},
		{"a pending write that nobody saw", []Op{pendingW(1, 1, 9), r(2, 2, 3, 0), r(2, 4, 5, 0)}, true},
		{"a pending write seen and then unseen", []Op{pendingW(1, 1, 9), r(2, 2, 3, 9), r(2, 4, 5, 0)}, false},
		{"a pending write cannot take effect before it was called", []Op{r(2, 1, 2, 9), pendingW(1, 3, 9)}, false},
	} {
		if got := Check(register, tc.h); got.OK != tc.ok {
			t.Errorf("%s: OK=%v, want %v\n%s", tc.name, got.OK, tc.ok, got)
		}
	}
}

func TestFailureNamesTheBlockedOperations(t *testing.T) {
	res := Check(register, []Op{w(1, 1, 2, 5), r(2, 3, 4, 0)})
	if res.OK || res.Partition != "r" || len(res.Blocked) == 0 {
		t.Fatalf("%+v", res)
	}
	if s := res.String(); !strings.Contains(s, "not linearizable") || !strings.Contains(s, "-> 0") {
		t.Fatalf("report does not show the offending read:\n%s", s)
	}
}

func TestPartitionsAreChecked(t *testing.T) {
	m := register
	m.Partition = func(in any) string { return string(rune('a' + in.(wr).v%2)) }
	// Each part alone is fine; the whole is checked part by part.
	h := []Op{w(1, 1, 2, 2), r(1, 3, 4, 0), w(2, 1, 2, 3)}
	// reads have v=0 so land in part "a" with write 2; read of 0 after write 2 is stale
	if Check(m, h).OK {
		t.Fatal("stale read in a part went unnoticed")
	}
}

// bruteForce tries every order. Only for tiny histories.
func bruteForce(m Model, h []Op) bool {
	n := len(h)
	used := make([]bool, n)
	var rec func(state any, placed int) bool
	rec = func(state any, placed int) bool {
		done := true
		for i := range h {
			if !used[i] && !h[i].Pending {
				done = false
			}
		}
		if done {
			return true
		}
		for i := range h {
			if used[i] {
				continue
			}
			blocked := false
			for j := range h {
				if !used[j] && j != i && !h[j].Pending && h[j].Return < h[i].Call {
					blocked = true
				}
			}
			if blocked {
				continue
			}
			next, want := m.Apply(state, h[i].Input)
			if !h[i].Pending && !m.Equal(h[i].Output, want) {
				continue
			}
			used[i] = true
			if rec(next, placed+1) {
				used[i] = false
				return true
			}
			used[i] = false
		}
		return false
	}
	return rec(m.Init(), 0)
}

// The checker must agree with exhaustive search on thousands of random
// histories, including pending operations.
func TestAgreesWithBruteForce(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 7))
	okCount := 0
	const trials = 4000
	for trial := 0; trial < trials; trial++ {
		n := 1 + rng.IntN(6)
		var h []Op
		for i := 0; i < n; i++ {
			call := int64(rng.IntN(12))
			o := Op{Client: uint64(i), Call: call, Return: call + 1 + int64(rng.IntN(8))}
			if rng.IntN(2) == 0 {
				o.Input = wr{true, 1 + rng.IntN(3)}
			} else {
				o.Input, o.Output = wr{false, 0}, rng.IntN(4)
			}
			if o.Input.(wr).write && rng.IntN(5) == 0 {
				o.Pending = true
			}
			h = append(h, o)
		}
		want := bruteForce(register, h)
		if got := Check(register, append([]Op(nil), h...)); got.OK != want {
			t.Fatalf("trial %d: Check=%v brute force=%v\n%+v", trial, got.OK, want, h)
		}
		if want {
			okCount++
		}
	}
	if okCount < trials/10 || okCount > trials*9/10 {
		t.Fatalf("%d of %d histories linearizable: the test is not exercising both outcomes", okCount, trials)
	}
}

func TestReturnBeforeCallPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	Check(register, []Op{w(1, 5, 5, 1)})
}

// Sixteen concurrent identical writes are 16! (2e13) orders but only 2^16
// sets of placed operations, which memoisation visits once each.
func TestMemoisationKeepsWideHistoriesFast(t *testing.T) {
	var h []Op
	for i := 0; i < 16; i++ {
		h = append(h, w(uint64(i), 1, 100, 1))
	}
	h = append(h, r(99, 101, 102, 2)) // impossible: no write of 2
	res := Check(register, h)
	if res.OK || res.Truncated {
		t.Fatalf("OK=%v truncated=%v", res.OK, res.Truncated)
	}
}
