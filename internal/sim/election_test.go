package sim

import (
	"errors"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
)

const second = int64(1_000_000) // virtual microseconds

// statusView is an invariants.NodeView of a node with an empty log.
type statusView struct{ st raft.Status }

func (v statusView) Status() raft.Status { return v.st }

func (v statusView) Entries(lo, hi uint64) ([]raft.Entry, error) {
	if lo != hi {
		return nil, errors.New("statusView has no entries")
	}
	return nil, nil
}

func newSim(t *testing.T, seed uint64, profile string) *Sim {
	t.Helper()
	s, err := New(Config{Seed: seed, Profile: mustProfile(t, profile)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// waitLeader runs until a quorum-acknowledged leader exists or the deadline
// passes. Invariants are checked after every step throughout.
func waitLeader(t *testing.T, s *Sim, deadline int64, cond func(raft.ID) bool) raft.ID {
	t.Helper()
	var lead raft.ID
	ok, err := s.RunUntilCond(deadline, func() bool {
		id, ok := s.Leader()
		if ok && (cond == nil || cond(id)) {
			lead = id
			return true
		}
		return false
	})
	if err != nil {
		t.Fatalf("%s: %v", s.ReproArgs(), err)
	}
	if !ok {
		t.Fatalf("%s: no leader by t=%dus", s.ReproArgs(), deadline)
	}
	return lead
}

// TestElection_LeaderElectedInAllSeeds: a leader is elected in each of 200
// seeds, per profile, with the invariants checked after every step.
func TestElection_LeaderElectedInAllSeeds(t *testing.T) {
	for _, profile := range []string{"calm", "lossy"} {
		t.Run(profile, func(t *testing.T) {
			for seed := uint64(1); seed <= 200; seed++ {
				s := newSim(t, seed, profile)
				waitLeader(t, s, 10*second, nil)
				// Keep running: the leader's heartbeats must hold the cluster
				// together without invariant violations.
				if err := s.RunFor(2 * second); err != nil {
					t.Fatalf("%s: %v", s.ReproArgs(), err)
				}
			}
		})
	}
}

// TestElection_IsolatedLeaderIsReplaced: isolating the leader produces a new
// leader on the majority side in a higher term; after healing, the old
// leader steps down.
func TestElection_IsolatedLeaderIsReplaced(t *testing.T) {
	for _, profile := range []string{"calm", "lossy"} {
		t.Run(profile, func(t *testing.T) {
			for seed := uint64(1); seed <= 50; seed++ {
				s := newSim(t, seed, profile)
				old := waitLeader(t, s, 10*second, nil)
				oldTerm := s.Status(old).Term
				s.Isolate(old)
				next := waitLeader(t, s, s.Now()+10*second, func(id raft.ID) bool { return id != old })
				if term := s.Status(next).Term; term <= oldTerm {
					t.Fatalf("%s: new leader %d has term %d, want > %d", s.ReproArgs(), next, term, oldTerm)
				}
				s.Heal()
				ok, err := s.RunUntilCond(s.Now()+10*second, func() bool {
					st := s.Status(old)
					return st.Role == raft.RoleFollower && st.Term > oldTerm
				})
				if err != nil || !ok {
					t.Fatalf("%s: old leader %d did not step down after heal (err %v): %+v", s.ReproArgs(), old, err, s.Status(old))
				}
			}
		})
	}
}

// TestSim_MessagesLeaveOnlyAfterSyncCompletes checks the driver contract
// with simulated disk latency (docs/PLAN.md §4.2, P20): a candidate's
// MsgVotes leave only once the sync of its new term and vote completed.
func TestSim_MessagesLeaveOnlyAfterSyncCompletes(t *testing.T) {
	const diskLatency = 50_000
	p := mustProfile(t, "calm")
	p.Name = "slow-disk"
	p.Disk = Latency{MinMicros: diskLatency, MaxMicros: diskLatency}
	type key struct {
		id   raft.ID
		term uint64
	}
	firstVote := make(map[key]int64)
	var sends int
	s, err := New(Config{Seed: 7, Profile: p, OnSend: func(now int64, m raft.Message) {
		sends++
		k := key{m.From, m.Term}
		if _, ok := firstVote[k]; !ok && m.Type == raft.MsgVote {
			firstVote[k] = now
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	campaignAt := make(map[key]int64)
	prevTerm := make([]uint64, p.Nodes)
	_, err = s.RunUntilCond(5*second, func() bool {
		for i, id := range s.IDs() {
			st := s.Status(id)
			if st.Term > prevTerm[i] && st.Role == raft.RoleCandidate {
				campaignAt[key{id, st.Term}] = s.Now()
			}
			prevTerm[i] = st.Term
		}
		return false
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(campaignAt) == 0 || sends == 0 {
		t.Fatal("no election happened")
	}
	for k, at := range campaignAt {
		sent, ok := firstVote[k]
		if !ok {
			continue // the node may have stepped down before its sync completed
		}
		if sent-at < diskLatency {
			t.Fatalf("node %d sent MsgVote for term %d %dus after campaigning, before its %dus sync completed",
				k.id, k.term, sent-at, diskLatency)
		}
	}
}

// TestDeterminism: the same seed run twice gives the same trace hash, for
// 20 seeds x 2 profiles (docs/PLAN.md §7.2), in four scenarios: elections
// under an isolate-leader partition and a heal; the crash/restart scenario
// (replication with steady proposals, crashes in both modes, restarts,
// settle) without and with simulated clients; and the isolate-leader
// scenario with simulated clients. The trace hash
// covers every event (client events included), every node's resulting
// state and its KV state hash.
func TestDeterminism(t *testing.T) {
	scenarios := []struct {
		name string
		run  func(t *testing.T, s *Sim)
	}{
		{"partition", func(t *testing.T, s *Sim) {
			s.Schedule(1*second, "isolate-leader", func() {
				if id, ok := s.Leader(); ok {
					s.Isolate(id)
				}
			})
			s.Schedule(2*second, "heal", s.Heal)
			if err := s.RunUntil(3 * second); err != nil {
				t.Fatalf("%s: %v", s.ReproArgs(), err)
			}
		}},
		{"crash-restart", func(t *testing.T, s *Sim) { runCrashRestart(t, s, nil) }},
		{"crash-restart-clients", func(t *testing.T, s *Sim) { runCrashRestart(t, s, &crashWorkload) }},
		{"isolate-leader-clients", func(t *testing.T, s *Sim) { runIsolateLeader(t, s, isolateWorkload) }},
	}
	for _, sc := range scenarios {
		for _, profile := range []string{"calm", "lossy"} {
			t.Run(sc.name+"/"+profile, func(t *testing.T) {
				seen := make(map[string]uint64)
				seeds := uint64(20)
				if testing.Short() {
					seeds = 5 // the -race pass of make check; the full count runs without -race
				}
				for seed := uint64(1); seed <= seeds; seed++ {
					var hashes [2]string
					for i := range hashes {
						s := newSim(t, seed, profile)
						sc.run(t, s)
						hashes[i] = s.TraceHash()
					}
					if hashes[0] != hashes[1] {
						t.Fatalf("seed %d profile %s: trace hashes differ: %s vs %s", seed, profile, hashes[0], hashes[1])
					}
					if prev, dup := seen[hashes[0]]; dup {
						t.Fatalf("seeds %d and %d produced the same trace hash", prev, seed)
					}
					seen[hashes[0]] = seed
				}
			})
		}
	}
}

// TestSim_InvariantViolationStopsTheRun checks the wiring end to end: the
// checker's history is forged so that node 5 already led terms 1..100; the
// first other node to win an election then breaks Election Safety, and the
// run must stop with that violation.
func TestSim_InvariantViolationStopsTheRun(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		s := newSim(t, seed, "calm")
		for term := uint64(1); term <= 100; term++ {
			if err := s.inv.AfterStep(0, statusView{raft.Status{ID: 5, Role: raft.RoleLeader, Term: term}}); err != nil {
				t.Fatal(err)
			}
		}
		// Start node 5's lifetime term over, so only Election Safety can fire.
		if err := s.inv.OnRestart(0, 5, raft.RestoredState{}); err != nil {
			t.Fatal(err)
		}
		err := s.RunUntil(10 * second)
		if err == nil {
			continue // node 5 won every election of this seed; try another
		}
		var v *invariants.Violation
		if !errors.As(err, &v) || v.Property != invariants.ElectionSafety {
			t.Fatalf("err = %v, want an ElectionSafety violation", err)
		}
		before := s.Now()
		if _, err2 := s.Step(); err2 == nil || s.Now() != before {
			t.Fatal("the run continued after a violation")
		}
		return
	}
	t.Fatal("no seed produced a leader other than node 5")
}
