package kv

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
	"github.com/neelmawakar/quorumkv/internal/sim"
)

// harness runs a simulated cluster with a state machine on every server and
// clients that retry until they get an answer.
type harness struct {
	t        *testing.T
	w        *sim.World
	safety   *sim.Safety
	machines map[raft.ID]*Machine
	fed      map[raft.ID]int
	replies  map[[2]uint64]Result // first reply seen for (client, seq)
	byIndex  map[raft.Index]Applied
	dups     int // log entries that repeated an already applied command
}

func newHarness(t *testing.T, seed uint64, n int, drop float64) *harness {
	var ids []raft.ID
	for i := 1; i <= n; i++ {
		ids = append(ids, raft.ID(i))
	}
	inc := map[raft.ID]uint64{}
	factory := func(id raft.ID, d raft.Durable) sim.Process {
		inc[id]++
		r := rand.New(rand.NewPCG(seed^uint64(id)<<32, inc[id]))
		nd, err := raft.New(raft.Config{ID: id, Peers: ids, Durable: d, Rand: r.IntN})
		if err != nil {
			panic(err)
		}
		return nd
	}
	w, err := sim.NewWorld(sim.Options{Seed: seed, IDs: ids, New: factory,
		MinDelay: 1, MaxDelay: 3, DropRate: drop, DupRate: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, w: w, safety: &sim.Safety{}, machines: map[raft.ID]*Machine{}, fed: map[raft.ID]int{},
		replies: map[[2]uint64]Result{}, byIndex: map[raft.Index]Applied{}}
	h.safety.Attach(w)
	for _, id := range ids {
		h.machines[id] = New()
	}
	return h
}

// pump feeds each server's newly committed entries to its machine. A restarted
// server re-learns the same committed prefix, so continuing from the old count
// is right. Every server must give the same reply at the same log index.
func (h *harness) pump() {
	for _, id := range h.w.IDs() {
		ap := h.w.Applied(id)
		if len(ap) <= h.fed[id] {
			continue
		}
		for _, a := range h.machines[id].Apply(ap[h.fed[id]:]) {
			if prev, ok := h.byIndex[a.Index]; ok {
				if prev.Duplicate != a.Duplicate || !sameResult(prev.Result, a.Result) {
					h.t.Fatalf("servers disagree at index %d: %+v vs %+v", a.Index, prev, a)
				}
			} else {
				h.byIndex[a.Index] = a
				if a.Duplicate {
					h.dups++
				}
			}
			k := [2]uint64{a.Command.Client, a.Command.Seq}
			if first, ok := h.replies[k]; !ok {
				h.replies[k] = a.Result
			} else if !sameResult(first, a.Result) {
				h.t.Fatalf("command %v got two different replies: %+v and %+v", k, first, a.Result)
			}
		}
		h.fed[id] = len(ap)
	}
}

func sameResult(a, b Result) bool {
	return a.Found == b.Found && a.OK == b.OK && a.Stale == b.Stale && a.Invalid == b.Invalid &&
		bytes.Equal(a.Value, b.Value) && (a.Value == nil) == (b.Value == nil)
}

func (h *harness) leader() (raft.ID, bool) {
	for _, id := range h.w.IDs() {
		if nd, ok := h.w.Process(id).(*raft.Node); ok && nd.Role() == raft.Leader {
			return id, true
		}
	}
	return 0, false
}

// model is what a lone client expects from a store only it uses.
type model map[string][]byte

func (m model) result(c Command) Result {
	cur, present := m[c.Key]
	switch c.Op {
	case Get:
		return Result{Found: present, Value: cloneBytes(cur, present)}
	case Put:
		m[c.Key] = c.Value
		return Result{OK: true}
	case Delete:
		delete(m, c.Key)
		return Result{Found: present, OK: true}
	default:
		if (c.ExpectAbsent && !present) || (!c.ExpectAbsent && present && bytes.Equal(cur, c.Expect)) {
			m[c.Key] = c.Value
			return Result{OK: true}
		}
		return Result{Found: present, Value: cloneBytes(cur, present)}
	}
}

type client struct {
	id      uint64
	seq     uint64
	cur     Command
	want    Result
	sentAt  int64
	sent    bool
	done    int
	model   model
	rng     *rand.Rand
	target  int
	started bool
}

func (c *client) next() {
	c.seq++
	key := fmt.Sprintf("c%d/k%d", c.id, c.rng.IntN(3))
	val := []byte(fmt.Sprintf("v%d", c.rng.IntN(4)))
	cmd := Command{Client: c.id, Seq: c.seq, Key: key}
	switch c.rng.IntN(5) {
	case 0:
		cmd.Op = Get
	case 1:
		cmd.Op, cmd.Value = Put, val
	case 2:
		cmd.Op = Delete
	default:
		cmd.Op, cmd.Value = CAS, val
		switch cur, present := c.model[key]; c.rng.IntN(3) {
		case 0:
			cmd.ExpectAbsent = true
		case 1:
			if present {
				cmd.Expect = cur // will succeed
			} else {
				cmd.ExpectAbsent = true
			}
		default:
			cmd.Expect = []byte("never-written")
		}
	}
	c.cur, c.want, c.sent = cmd, c.model.result(cmd), false
}

// A command must be applied once however often it is sent. Clients here time
// out quickly on purpose, so the same command often sits in the log twice.
func TestRetriesApplyOnceUnderFaults(t *testing.T) {
	const retryAfter = 10
	totalDups, totalOps := 0, 0
	for seed := uint64(1); seed <= 25; seed++ {
		h := newHarness(t, seed, 5, 0.1)
		rng := rand.New(rand.NewPCG(seed, 99))
		var clients []*client
		for i := uint64(1); i <= 3; i++ {
			c := &client{id: i, model: model{}, rng: rand.New(rand.NewPCG(seed, i))}
			c.next()
			clients = append(clients, c)
		}
		const opsPerClient = 25
		finished := func() bool {
			for _, c := range clients {
				if c.done < opsPerClient {
					return false
				}
			}
			return true
		}
		faults := true
		for tick := int64(0); tick < 6000 && !finished(); tick++ {
			if tick == 1500 { // stop the chaos so the clients can finish
				faults = false
				h.w.Heal()
				for _, id := range h.w.IDs() {
					h.w.Restart(id)
				}
			}
			if faults {
				switch r := rng.IntN(200); {
				case r == 0:
					h.w.Crash(h.w.IDs()[rng.IntN(5)])
				case r < 8:
					h.w.Restart(h.w.IDs()[rng.IntN(5)])
				case r == 8:
					ids := h.w.IDs()
					rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
					h.w.Partition(ids[:2], ids[2:])
				case r == 9:
					h.w.Heal()
				}
			}
			for _, c := range clients {
				if c.done >= opsPerClient {
					continue
				}
				if got, ok := h.replies[[2]uint64{c.id, c.seq}]; ok {
					if !sameResult(got, c.want) {
						t.Fatalf("seed %d client %d op %d (%+v): got %+v, want %+v", seed, c.id, c.seq, c.cur, got, c.want)
					}
					c.done++
					if c.done < opsPerClient {
						c.next()
					}
					continue
				}
				if !c.sent || h.w.Now()-c.sentAt >= retryAfter {
					if l, ok := h.leader(); ok {
						h.w.Do(l, raft.Propose{Data: c.cur.Encode()})
						c.sent, c.sentAt = true, h.w.Now()
					}
				}
			}
			h.w.RunUntil(h.w.Now() + 1)
			h.pump()
		}
		if h.safety.Err != nil {
			t.Fatalf("seed %d: %v", seed, h.safety.Err)
		}
		if !finished() {
			t.Fatalf("seed %d: clients did not finish", seed)
		}
		// Let every server catch up, then they must hold identical state.
		h.w.Heal()
		for _, id := range h.w.IDs() {
			h.w.Restart(id)
		}
		h.w.RunUntil(h.w.Now() + 300)
		h.pump()
		want := h.machines[1].Digest()
		for _, id := range h.w.IDs() {
			if got := h.machines[id].Digest(); got != want {
				t.Fatalf("seed %d: server %d state differs from server 1 (applied %d vs %d, up=%v)", seed, id, len(h.w.Applied(id)), len(h.w.Applied(1)), h.w.Process(id) != nil)
			}
		}
		// Each client's keys hold exactly what its own sequential model says.
		for _, c := range clients {
			for k, v := range c.model {
				if got, ok := h.machines[1].Read(k); !ok || !bytes.Equal(got, v) {
					t.Fatalf("seed %d: %s = %q, model has %q", seed, k, got, v)
				}
			}
		}
		totalDups += h.dups
		totalOps += 3 * opsPerClient
	}
	// The test is only meaningful if retries really reached the log.
	if totalDups == 0 {
		t.Fatal("no duplicate was ever committed, so the dedup path went untested")
	}
	t.Logf("%d commands, %d duplicate log entries suppressed", totalOps, totalDups)
}
