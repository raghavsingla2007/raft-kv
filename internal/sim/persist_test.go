package sim

import (
	"errors"
	"fmt"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

func TestPersist_CheckDurableBeforeSend(t *testing.T) {
	// durable: term 3, vote 2, entries 1..4; pending: nothing.
	durable := func(t *testing.T) *storage.MemStorage {
		st := storage.NewMemStorage()
		ents := []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 3}, {Index: 4, Term: 3}}
		if err := st.Save(&raft.HardState{Term: 3, Vote: 2}, 0, ents, nil); err != nil {
			t.Fatal(err)
		}
		if err := st.CompleteSync(); err != nil {
			t.Fatal(err)
		}
		return st
	}
	app := func(prev uint64, n int) []raft.Entry {
		var out []raft.Entry
		for i := range n {
			out = append(out, raft.Entry{Index: prev + 1 + uint64(i), Term: 3})
		}
		return out
	}
	tests := []struct {
		name    string
		pending bool
		m       raft.Message
		wantErr bool
	}{
		{"heartbeat in the durable term", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 4, PrevLogTerm: 3}, false},
		{"any message while a sync is pending", true, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 4, PrevLogTerm: 3}, true},
		{"term above the durable term (P2)", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 4}, true},
		{"older term is covered", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 5, Term: 2, VoteGranted: true}, false},
		{"vote request without a durable self-vote (P1)", false, raft.Message{Type: raft.MsgVote, From: 1, To: 3, Term: 3}, true},
		{"vote request with a durable self-vote", false, raft.Message{Type: raft.MsgVote, From: 2, To: 3, Term: 3}, false},
		{"grant matching the durable vote", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 2, Term: 3, VoteGranted: true}, false},
		{"grant not matching the durable vote (P1)", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 3, Term: 3, VoteGranted: true}, true},
		{"rejection needs no durable vote", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 3, Term: 3}, false},
		{"append of durable entries", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: app(2, 2)}, false},
		{"append of entries not yet durable", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 3, PrevLogTerm: 3, Entries: app(3, 2)}, true},
		{"ack of durable entries", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, Success: true, MatchIndex: 4}, false},
		{"ack of entries not yet durable", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, Success: true, MatchIndex: 5}, true},
		{"reject needs no durable entries", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, ConflictIndex: 9}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := durable(t)
			if tt.pending {
				if err := st.Save(nil, 0, app(4, 1), nil); err != nil {
					t.Fatal(err)
				}
			}
			err := checkDurableBeforeSend(st, tt.m)
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			var v *invariants.Violation
			if !errors.As(err, &v) || v.Property != invariants.PersistenceOrdering {
				t.Fatalf("err = %v, want a PersistenceOrdering violation", err)
			}
		})
	}
}

// TestSim_UnsafeReleaseAtSaveIsCaught: a driver that sends a Ready's
// messages at Save, before the sync completes, breaks the contract on the
// first election, and the run stops with a PersistenceOrdering violation.
func TestSim_UnsafeReleaseAtSaveIsCaught(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		s := newSim(t, seed, "calm")
		s.unsafeReleaseAtSave = true
		err := s.RunUntil(5 * second)
		var v *invariants.Violation
		if !errors.As(err, &v) || v.Property != invariants.PersistenceOrdering {
			t.Fatalf("seed %d: err = %v, want a PersistenceOrdering violation", seed, err)
		}
	}
}

// crashNode simulates a power loss at node position i: its volatile state
// and outstanding Ready are gone, and MemStorage resolves pending writes
// according to mode.
func crashNode(s *Sim, i int, mode storage.CrashMode) storage.CrashReport {
	nd := s.nodes[i]
	rep := nd.st.Crash(mode, s.rng)
	nd.alive = false
	nd.pending = nil
	nd.incarnation++
	return rep
}

// restartNode restarts node position i from its durable state. It reports
// whether the node was down.
func restartNode(t *testing.T, s *Sim, i int) bool {
	t.Helper()
	nd := s.nodes[i]
	if nd.alive {
		return false
	}
	rs, err := nd.st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.inv.OnRestart(s.Now(), nd.id, rs.HardState); err != nil {
		s.fail(err)
		return true
	}
	if err := s.start(i); err != nil {
		t.Fatal(err)
	}
	return true
}

// TestPersist_CrashBetweenSaveAndSyncLosesNothingAcknowledged crashes
// leaders and followers exactly while a Save's sync is in progress, in both
// crash modes, with commands proposed at a steady rate. It checks that:
//
//   - a crashed node sends nothing more (its Ready's messages are lost with
//     it);
//   - after the crash, every index the node acknowledged in its durable
//     term is still in its durable log;
//   - every entry applied anywhere is applied, at the same index, by every
//     node at the end: nothing that was acknowledged is lost.
func TestPersist_CrashBetweenSaveAndSyncLosesNothingAcknowledged(t *testing.T) {
	for _, mode := range []storage.CrashMode{storage.CrashLoseUnsynced, storage.CrashKeepPrefix} {
		t.Run(mode.String(), func(t *testing.T) {
			inWindow, crashes := 0, 0
			for seed := uint64(1); seed <= 50; seed++ {
				w, c := runCrashBetweenSaveAndSync(t, seed, mode)
				inWindow += w
				crashes += c
			}
			// Coverage: the scenario really lands crashes inside the
			// Save-to-sync window.
			if inWindow < 250 || inWindow != crashes {
				t.Fatalf("%d of %d crashes landed between Save and sync completion; want all, and at least 250", inWindow, crashes)
			}
		})
	}
}

func runCrashBetweenSaveAndSync(t *testing.T, seed uint64, mode storage.CrashMode) (inWindow, crashes int) {
	p := mustProfile(t, "calm")
	p.Name = "slow-disk"
	p.Disk = Latency{MinMicros: 2_000, MaxMicros: 20_000}

	down := make(map[raft.ID]bool)
	nDown := 0
	acked := make(map[raft.ID]map[uint64]uint64) // node -> term -> highest acknowledged index
	everApplied := make(map[uint64]raft.Entry)
	appliedNow := make(map[raft.ID][]raft.Entry) // in the node's current lifetime
	s, err := New(Config{Seed: seed, Profile: p,
		OnSend: func(_ int64, m raft.Message) {
			if down[m.From] {
				t.Errorf("seed %d: crashed node %d sent %v", seed, m.From, m.Type)
			}
			if m.Type == raft.MsgAppResp && m.Success {
				if acked[m.From] == nil {
					acked[m.From] = make(map[uint64]uint64)
				}
				acked[m.From][m.Term] = max(acked[m.From][m.Term], m.MatchIndex)
			}
		},
		OnApply: func(_ int64, id raft.ID, ents []raft.Entry) {
			for _, e := range ents {
				if prev, ok := everApplied[e.Index]; ok && (prev.Term != e.Term || string(prev.Data) != string(e.Data)) {
					t.Errorf("seed %d: node %d applied (%d, t%d) where (%d, t%d) was applied", seed, id, e.Index, e.Term, prev.Index, prev.Term)
				}
				everApplied[e.Index] = e
			}
			appliedNow[id] = append(appliedNow[id], ents...)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	repro := fmt.Sprintf("%s mode=%s", s.ReproArgs(), mode)

	for k := range 600 {
		s.Schedule(500_000+int64(k)*10_000, "propose", func() {
			if lead, ok := s.Leader(); ok {
				_, _, _ = s.Propose(lead, []byte(fmt.Sprintf("cmd-%d", k)))
			}
		})
	}

	// Every 200 ms pick a victim (alternately the leader and a follower)
	// and crash it at the first moment it has a sync in progress.
	var tryCrash func(i int, until int64)
	tryCrash = func(i int, until int64) {
		nd := s.nodes[i]
		if !nd.alive || s.Now() > until {
			return
		}
		if !nd.st.HasPending() {
			s.Schedule(s.Now()+500, "poll", func() { tryCrash(i, until) })
			return
		}
		rep := crashNode(s, i, mode)
		crashes++
		if rep.Pending > 0 {
			inWindow++
		}
		down[nd.id] = true
		nDown++
		rs, err := nd.st.Load()
		if err != nil {
			t.Fatal(err)
		}
		if want := acked[nd.id][rs.HardState.Term]; uint64(len(rs.Entries)) < want {
			t.Errorf("%s: node %d acknowledged index %d in term %d, but only %d entries survived the crash (%+v)",
				repro, nd.id, want, rs.HardState.Term, len(rs.Entries), rep)
		}
		s.Schedule(s.Now()+uniform(s.rng, 50_000, 200_000), "restart", func() {
			if restartNode(t, s, i) {
				down[nd.id] = false
				nDown--
				appliedNow[nd.id] = nil
			}
		})
	}
	for k := range 30 {
		s.Schedule(1_000_000+int64(k)*200_000, "pick-victim", func() {
			if nDown > 0 {
				return // one crash at a time keeps a majority up
			}
			var i int
			if lead, ok := s.Leader(); ok && k%2 == 0 {
				i = s.pos(lead)
			} else {
				i = s.rng.IntN(len(s.nodes))
			}
			tryCrash(i, s.Now()+100_000)
		})
	}
	if err := s.RunUntil(8 * second); err != nil {
		t.Fatalf("%s: %v", repro, err)
	}
	for i, id := range s.IDs() {
		if restartNode(t, s, i) {
			down[id] = false
			appliedNow[id] = nil
		}
	}
	ok, err := s.RunUntilCond(s.Now()+20*second, func() bool {
		lead, ok := s.Leader()
		if !ok {
			return false
		}
		want := s.Status(lead).Commit
		for _, id := range s.IDs() {
			if uint64(len(appliedNow[id])) != want || s.Status(id).LastIndex != want {
				return false
			}
		}
		return true
	})
	if err != nil || !ok {
		t.Fatalf("%s: cluster did not converge after restarting every node (err %v)", repro, err)
	}
	for _, id := range s.IDs() {
		for idx, e := range everApplied {
			got := appliedNow[id][idx-1]
			if got.Term != e.Term || string(got.Data) != string(e.Data) {
				t.Fatalf("%s: node %d has (%d, t%d) at index %d, but (%d, t%d) was applied before", repro, id, got.Index, got.Term, idx, e.Index, e.Term)
			}
		}
	}
	return inWindow, crashes
}
