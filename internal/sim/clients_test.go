package sim

import (
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// TestWaiters_AnsweredByIndexAndTerm covers pitfall P15: a waiter is keyed
// by the (index, term) Propose returned. If the entry applied at its index
// has a different term, a new leader's entry took the index and the
// waiter's command was not applied there, so the reply is a retry, never
// the other entry's result.
func TestWaiters_AnsweredByIndexAndTerm(t *testing.T) {
	res := kv.Result{Value: []byte("v"), Found: true}
	ok := clientsm.Response{Status: clientsm.StatusOK, Value: []byte("v"), Found: true}
	retry := clientsm.Response{Status: clientsm.StatusRetry}
	type applied struct{ index, term uint64 }
	tests := []struct {
		name    string
		waiting []waiter
		apply   applied
		want    []answer
		left    int
	}{
		{"same index and term gets the result", []waiter{{index: 5, term: 2, client: 1, attempt: 9}},
			applied{5, 2}, []answer{{waiter{5, 2, 1, 9}, ok}}, 0},
		{"a different term at the waited index gets a retry", []waiter{{index: 5, term: 2, client: 1, attempt: 9}},
			applied{5, 3}, []answer{{waiter{5, 2, 1, 9}, retry}}, 0},
		{"an older term at the waited index gets a retry", []waiter{{index: 5, term: 4, client: 1, attempt: 9}},
			applied{5, 3}, []answer{{waiter{5, 4, 1, 9}, retry}}, 0},
		{"an earlier index leaves later waiters waiting", []waiter{{index: 5, term: 2}, {index: 6, term: 2}},
			applied{4, 2}, nil, 2},
		{"only waiters up to the applied index are answered", []waiter{{index: 5, term: 2, client: 1}, {index: 6, term: 2, client: 2}},
			applied{5, 2}, []answer{{waiter{5, 2, 1, 0}, ok}}, 1},
		{"a skipped waiter below the applied index gets a retry", []waiter{{index: 5, term: 2, client: 1}, {index: 6, term: 2, client: 2}},
			applied{6, 2}, []answer{{waiter{5, 2, 1, 0}, retry}, {waiter{6, 2, 2, 0}, ok}}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var l waiters
			for _, w := range tt.waiting {
				l.add(w)
			}
			got := l.onApply(tt.apply.index, tt.apply.term, res)
			if len(got) != len(tt.want) {
				t.Fatalf("answers %+v, want %+v", got, tt.want)
			}
			for i := range got {
				g, w := got[i], tt.want[i]
				if g.w != w.w || g.resp.Status != w.resp.Status || string(g.resp.Value) != string(w.resp.Value) || g.resp.Found != w.resp.Found {
					t.Fatalf("answer %d = %+v, want %+v", i, g, w)
				}
			}
			if l.len() != tt.left {
				t.Fatalf("%d waiters left, want %d", l.len(), tt.left)
			}
		})
	}
}

func TestWaiters_FailAllAnswersRetry(t *testing.T) {
	var l waiters
	l.add(waiter{index: 3, term: 1, client: 0, attempt: 1})
	l.add(waiter{index: 4, term: 1, client: 1, attempt: 2})
	got := l.failAll()
	if len(got) != 2 || l.len() != 0 {
		t.Fatalf("failAll answered %d, left %d; want 2 and 0", len(got), l.len())
	}
	for _, a := range got {
		if a.resp.Status != clientsm.StatusRetry {
			t.Fatalf("answer %+v, want a retry", a)
		}
	}
}

func TestWaiters_ResultResponse(t *testing.T) {
	tests := []struct {
		res  kv.Result
		want clientsm.Status
	}{
		{kv.Result{Value: []byte("x"), Found: true}, clientsm.StatusOK},
		{kv.Result{Err: kv.ErrStale}, clientsm.StatusRetry},
		{kv.Result{Err: kv.ErrBadCommand}, clientsm.StatusRetry},
	}
	for _, tt := range tests {
		if got := resultResponse(tt.res); got.Status != tt.want {
			t.Fatalf("resultResponse(%+v) = %+v, want status %v", tt.res, got, tt.want)
		}
	}
}

// runClients runs a new cluster with the given workload until the clients
// are idle and the replicas converged, after running setup (which may
// schedule faults). It returns the sim.
func runClients(t *testing.T, seed uint64, p Profile, w Workload, setup func(s *Sim)) *Sim {
	t.Helper()
	s, err := New(Config{Seed: seed, Profile: p})
	if err != nil {
		t.Fatal(err)
	}
	runWorkload(t, s, w, setup)
	return s
}

// runWorkload is runClients on an existing sim.
func runWorkload(t *testing.T, s *Sim, w Workload, setup func(s *Sim)) {
	t.Helper()
	if err := s.AddClients(w); err != nil {
		t.Fatal(err)
	}
	if setup != nil {
		setup(s)
	}
	if err := s.RunUntil(w.Stop); err != nil {
		t.Fatalf("%s: %v", s.ReproArgs(), err)
	}
	ok, err := s.RunUntilCond(s.Now()+30*second, func() bool {
		lead, ok := s.Leader()
		if !ok || !s.ClientsIdle() {
			return false
		}
		commit := s.Status(lead).Commit
		for _, id := range s.IDs() {
			if a, _ := s.Applied(id); !s.Alive(id) || a != commit {
				return false
			}
		}
		return true
	})
	if err != nil || !ok {
		t.Fatalf("%s: did not settle (err %v)", s.ReproArgs(), err)
	}
	if err := s.CheckConvergence(); err != nil {
		t.Fatalf("%s: %v", s.ReproArgs(), err)
	}
}

// checkHistoryShape checks the §7.4 rules on a recorded history: unknown
// operations are writes with Return = Infinity (unknown Gets are dropped),
// known ones return after their call, and each client's operations have
// increasing sequence numbers and do not overlap (one at a time).
func checkHistoryShape(t *testing.T, s *Sim) (ok, unknown int) {
	t.Helper()
	last := make(map[int]HistoryOp)
	for _, op := range s.History() {
		if op.Unknown {
			unknown++
			if op.Kind == clientsm.Get || op.Return != Infinity {
				t.Fatalf("unknown op %+v: want a write with Return = Infinity", op)
			}
		} else {
			ok++
			if op.Return < op.Call || op.Return == Infinity {
				t.Fatalf("op %+v returns before its call or never", op)
			}
		}
		if prev, seen := last[op.Client]; seen {
			if op.Seq <= prev.Seq || op.Call < prev.Return && !prev.Unknown {
				t.Fatalf("client %d: op %+v after %+v", op.Client, op, prev)
			}
		}
		last[op.Client] = op
	}
	return ok, unknown
}

var testWorkload = Workload{
	Clients: 5, Keys: 10,
	Start: second / 2, Stop: 4 * second,
	ThinkMax: 10_000, GetPercent: 40, DeletePercent: 10,
	OpTimeout: 5 * second,
}

// TestClients_HealthyClusterCompletesEveryOp: with no faults, every client
// operation completes OK.
func TestClients_HealthyClusterCompletesEveryOp(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		s := runClients(t, seed, mustProfile(t, "calm"), testWorkload, nil)
		ok, unknown := checkHistoryShape(t, s)
		if unknown != 0 || s.UnknownOps() != 0 || ok < 100 {
			t.Fatalf("seed %d: %d ok, %d unknown in history, %d unknown in total; want only completed ops (at least 100)", seed, ok, unknown, s.UnknownOps())
		}
	}
}

// TestClients_UnknownOutcomesAreRecordedPerPlan: a majority is down longer
// than the operation deadline, so operations end Unknown. Unknown writes
// stay in the history with Return = Infinity; unknown Gets are dropped
// (docs/PLAN.md §7.4).
func TestClients_UnknownOutcomesAreRecordedPerPlan(t *testing.T) {
	w := testWorkload
	w.OpTimeout = second
	w.Stop = 5 * second
	var gotWrites, gotDropped bool
	for seed := uint64(1); seed <= 10 && !(gotWrites && gotDropped); seed++ {
		s := runClients(t, seed, mustProfile(t, "calm"), w, func(s *Sim) {
			s.Schedule(second, "crash-majority", func() {
				for _, id := range s.IDs()[:3] {
					if _, err := s.Crash(id, storage.CrashLoseUnsynced); err != nil {
						t.Fatal(err)
					}
				}
			})
			s.Schedule(3*second, "restart", func() {
				for _, id := range s.IDs()[:3] {
					if err := s.Restart(id); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
		_, unknown := checkHistoryShape(t, s)
		if s.UnknownOps() == 0 {
			t.Fatalf("seed %d: no operation ended unknown with a majority down for 2s", seed)
		}
		gotWrites = gotWrites || unknown > 0
		gotDropped = gotDropped || s.UnknownOps() > unknown
	}
	if !gotWrites || !gotDropped {
		t.Fatalf("unknown writes recorded: %v, unknown Gets dropped: %v; want both seen", gotWrites, gotDropped)
	}
}

// TestClients_MessagesTravelThroughSimNet: client requests and replies get
// the network weather (loss, duplication, delay), and the clients still
// complete their operations.
func TestClients_MessagesTravelThroughSimNet(t *testing.T) {
	s := runClients(t, 1, mustProfile(t, "lossy"), testWorkload, nil)
	n := s.clientNet
	if n.sent == 0 || n.dropped == 0 || n.duplicated == 0 {
		t.Fatalf("client messages: %+v; want some dropped and some duplicated", n)
	}
	if ok, _ := checkHistoryShape(t, s); ok == 0 {
		t.Fatal("no operation completed")
	}
}

// dupHeavy is the calm profile with heavy duplication and long, uneven
// delays, so duplicates of client requests arrive long after the client
// moved on.
func dupHeavy(t *testing.T) Profile {
	p := mustProfile(t, "calm")
	p.Name = "dup-heavy-test"
	p.Net.DupPercent = 40
	p.Net.Delay = Latency{MinMicros: 1_000, MaxMicros: 30_000, SpikePercent: 10, SpikeMinMicros: 100_000, SpikeMaxMicros: 400_000}
	return p
}

// TestClients_StaleDuplicatesAreNotExecuted exercises pitfall P21 end to
// end: duplicated client requests commit after their client moved on to a
// later Seq. Every replica applies them as ErrStale (no panic, no
// execution), and the replicas still converge.
func TestClients_StaleDuplicatesAreNotExecuted(t *testing.T) {
	w := testWorkload
	w.GetPercent, w.DeletePercent = 0, 0
	stale := 0
	for seed := uint64(1); seed <= 5; seed++ {
		s := runClients(t, seed, dupHeavy(t), w, nil)
		stale += s.staleApplies
	}
	if stale == 0 {
		t.Fatal("no stale duplicate was applied; the test does not exercise P21")
	}
	t.Logf("stale duplicates applied (and not executed): %d", stale)
}

// TestClients_AddClientsValidates rejects bad workloads and a second call.
func TestClients_AddClientsValidates(t *testing.T) {
	bad := []Workload{
		{Clients: 0, Keys: 1},
		{Clients: 1, Keys: 0},
		{Clients: 1, Keys: 1, Start: 5, Stop: 1},
		{Clients: 1, Keys: 1, ThinkMin: 5, ThinkMax: 1},
		{Clients: 1, Keys: 1, GetPercent: 80, DeletePercent: 30},
	}
	for _, w := range bad {
		if err := newSim(t, 1, "calm").AddClients(w); err == nil {
			t.Fatalf("AddClients(%+v) succeeded", w)
		}
	}
	s := newSim(t, 1, "calm")
	if err := s.AddClients(testWorkload); err != nil {
		t.Fatal(err)
	}
	if err := s.AddClients(testWorkload); err == nil {
		t.Fatal("a second AddClients succeeded")
	}
}

// TestClients_LeaderCrashLosesRequestsAndClientsRecover: requests that
// reach a crashed leader, and the waiters it held, are lost without a
// reply; the clients time out, retry the same Seq elsewhere, and every
// operation still completes.
func TestClients_LeaderCrashLosesRequestsAndClientsRecover(t *testing.T) {
	lost := 0
	for seed := uint64(1); seed <= 5; seed++ {
		s := runClients(t, seed, mustProfile(t, "calm"), testWorkload, func(s *Sim) {
			s.Schedule(second, "crash-leader", func() {
				id, ok := s.Leader()
				if !ok {
					return
				}
				if _, err := s.Crash(id, storage.CrashLoseUnsynced); err != nil {
					t.Fatal(err)
				}
				s.Schedule(s.Now()+second, "restart", func() {
					if err := s.Restart(id); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
		lost += s.clientNet.toDownNode
		if ok, unknown := checkHistoryShape(t, s); ok == 0 || unknown != 0 {
			t.Fatalf("seed %d: %d ok, %d unknown; want every op to complete after retrying elsewhere", seed, ok, unknown)
		}
	}
	if lost == 0 {
		t.Fatal("no request reached the crashed leader; the test does not exercise the loss")
	}
}
