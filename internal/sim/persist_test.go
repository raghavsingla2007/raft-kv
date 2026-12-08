package sim

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// countBasedCheck is the PersistenceOrdering content check as it was
// before it compared (index, term): it looked only at the durable term,
// the durable vote and the durable log length. Kept to show what the
// (index, term) check catches that it does not.
func countBasedCheck(st *storage.MemStorage, m raft.Message) error {
	hs := st.DurableHardState()
	switch {
	case hs.Term < m.Term:
		return errors.New("term not durable")
	case hs.Term > m.Term:
		return nil
	case m.Type == raft.MsgVote && hs.Vote != m.From:
		return errors.New("self-vote not durable")
	case m.Type == raft.MsgVoteResp && m.VoteGranted && hs.Vote != m.To:
		return errors.New("grant not durable")
	case m.Type == raft.MsgApp && st.DurableLastIndex() < m.PrevLogIndex+uint64(len(m.Entries)):
		return errors.New("sent entries not durable")
	case m.Type == raft.MsgAppResp && m.Success && st.DurableLastIndex() < m.MatchIndex:
		return errors.New("acknowledged entries not durable")
	}
	return nil
}

func TestPersist_CheckDurableBeforeSend(t *testing.T) {
	// durable: term 3, vote 2, entries (1,t1) (2,t1) (3,t2) (4,t2); node 2
	// asked for votes in term 3 announcing (4, t2); pending: nothing unless
	// the case says so.
	durable := func(t *testing.T) *storage.MemStorage {
		st := storage.NewMemStorage()
		ents := []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}, {Index: 4, Term: 2}}
		if err := st.Save(&raft.HardState{Term: 3, Vote: 2}, 0, ents, nil); err != nil {
			t.Fatal(err)
		}
		if err := st.CompleteSync(); err != nil {
			t.Fatal(err)
		}
		return st
	}
	app := func(prev uint64, terms ...uint64) []raft.Entry {
		var out []raft.Entry
		for i, tm := range terms {
			out = append(out, raft.Entry{Index: prev + 1 + uint64(i), Term: tm})
		}
		return out
	}
	tests := []struct {
		name      string
		pending   bool
		m         raft.Message
		matchTerm uint64
		wantErr   bool
	}{
		{"heartbeat in the durable term", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 4, PrevLogTerm: 2}, 0, false},
		{"any message while a sync is pending", true, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 4, PrevLogTerm: 2}, 0, true},
		{"term above the durable term (P2)", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 4}, 0, true},
		{"older term is covered", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 5, Term: 2, VoteGranted: true}, 0, false},
		{"vote request without a durable self-vote (P1)", false, raft.Message{Type: raft.MsgVote, From: 1, To: 3, Term: 3, LastLogIndex: 4, LastLogTerm: 2}, 0, true},
		{"vote request with a durable self-vote", false, raft.Message{Type: raft.MsgVote, From: 2, To: 3, Term: 3, LastLogIndex: 4, LastLogTerm: 2}, 0, false},
		{"vote request announcing a log position that is not durable", false, raft.Message{Type: raft.MsgVote, From: 2, To: 3, Term: 3, LastLogIndex: 4, LastLogTerm: 1}, 0, true},
		{"vote request announcing an index beyond the durable log", false, raft.Message{Type: raft.MsgVote, From: 2, To: 3, Term: 3, LastLogIndex: 5, LastLogTerm: 2}, 0, true},
		{"grant matching the durable vote", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 2, Term: 3, VoteGranted: true}, 0, false},
		{"grant not matching the durable vote (P1)", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 3, Term: 3, VoteGranted: true}, 0, true},
		{"rejection needs no durable vote", false, raft.Message{Type: raft.MsgVoteResp, From: 1, To: 3, Term: 3}, 0, false},
		{"append of durable entries", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: app(2, 2, 2)}, 0, false},
		{"append of entries not yet durable", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, Entries: app(3, 2, 3)}, 0, true},
		{"append whose entries differ from the durable ones", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: app(2, 2, 3)}, 0, true},
		{"append whose prevLog differs from the durable one", false, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 3, PrevLogTerm: 1}, 0, true},
		{"ack of durable entries", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, Success: true, MatchIndex: 4}, 2, false},
		{"ack of entries not yet durable", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, Success: true, MatchIndex: 5}, 2, true},
		{"ack of an entry whose durable term differs (replaced, same length)", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, Success: true, MatchIndex: 2}, 3, true},
		{"reject needs no durable entries", false, raft.Message{Type: raft.MsgAppResp, From: 1, To: 2, Term: 3, ConflictIndex: 9}, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := durable(t)
			if tt.pending {
				if err := st.Save(nil, 0, app(4, 2), nil); err != nil {
					t.Fatal(err)
				}
			}
			// Durability only; the up-to-date rule of a grant is
			// VoteUpToDate's (TestPersist_GrantChecksCandidateAgainstVoterLogAtGrant).
			err := newPersistChecker().checkDurable(st, outMsg{m: tt.m, matchTerm: tt.matchTerm})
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

// TestPersist_GrantChecksCandidateAgainstVoterLogAtGrant: a grant needs
// the candidate's announced last position to be at least as up-to-date as
// the voter's log when it granted (§5.4.1). The voter's durable log when the
// reply leaves may be longer: the leader of the vote's term may have
// appended entries of any term in between, in the same Ready (regression
// seed vote-grant-vs-later-appends).
func TestPersist_GrantChecksCandidateAgainstVoterLogAtGrant(t *testing.T) {
	tests := []struct {
		name     string
		durable  []uint64 // terms of the voter's durable entries when the reply leaves
		grant    logPos   // the voter's last log position when it granted
		hasGrant bool
		cand     logPos // candidate's announced last log
		known    bool   // the candidate's MsgVote was seen
		wantErr  bool
	}{
		{"candidate as up-to-date", []uint64{1, 2}, logPos{2, 2}, true, logPos{2, 2}, true, false},
		{"candidate with a later last term", []uint64{1, 1, 1}, logPos{3, 1}, true, logPos{2, 2}, true, false},
		{"candidate with a shorter log of the same last term", []uint64{1, 2, 2}, logPos{3, 2}, true, logPos{2, 2}, true, true},
		{"candidate with an earlier last term", []uint64{1, 2}, logPos{2, 2}, true, logPos{5, 1}, true, true},
		{"entries appended after the grant are left out", []uint64{1, 1, 1, 1, 1}, logPos{1, 1}, true, logPos{3, 1}, true, false},
		{"grant without a vote request", []uint64{1}, logPos{1, 1}, true, logPos{}, false, true},
		{"grant the driver never saw", []uint64{1}, logPos{}, false, logPos{2, 2}, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := storage.NewMemStorage()
			var ents []raft.Entry
			for i, tm := range tt.durable {
				ents = append(ents, raft.Entry{Index: uint64(i + 1), Term: tm})
			}
			if err := st.Save(&raft.HardState{Term: 3, Vote: 2}, 0, ents, nil); err != nil {
				t.Fatal(err)
			}
			if err := st.CompleteSync(); err != nil {
				t.Fatal(err)
			}
			c := newPersistChecker()
			if tt.known {
				c.cands[voteKey{2, 3}] = tt.cand
			}
			m := raft.Message{Type: raft.MsgVoteResp, From: 1, To: 2, Term: 3, VoteGranted: true}
			o := outMsg{m: m, grant: tt.grant, hasGrant: tt.hasGrant}
			// The grant's durability is PersistenceOrdering's business and
			// holds in every case; the up-to-date rule is VoteUpToDate's.
			if err := c.checkDurable(st, o); err != nil {
				t.Fatalf("checkDurable = %v, want nil", err)
			}
			err := c.check(st, o)
			if (err != nil) != tt.wantErr {
				t.Fatalf("check = %v, want error %v", err, tt.wantErr)
			}
			var v *invariants.Violation
			if err != nil && (!errors.As(err, &v) || v.Property != invariants.VoteUpToDate) {
				t.Fatalf("err = %v, want a VoteUpToDate violation", err)
			}
		})
	}
}

// TestPersist_VoteRequestIsRecordedForVoteUpToDate: VoteUpToDate learns
// each candidate's announced position from its MsgVote as it leaves, and
// a grant is checked against that position.
func TestPersist_VoteRequestIsRecordedForVoteUpToDate(t *testing.T) {
	c := newPersistChecker()
	req := raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 3, LastLogIndex: 2, LastLogTerm: 2}
	if err := c.checkVoteUpToDate(outMsg{m: req}); err != nil {
		t.Fatal(err)
	}
	grant := raft.Message{Type: raft.MsgVoteResp, From: 1, To: 2, Term: 3, VoteGranted: true}
	if err := c.checkVoteUpToDate(outMsg{m: grant, grant: logPos{2, 2}, hasGrant: true}); err != nil {
		t.Fatalf("grant to an up-to-date candidate: %v", err)
	}
	err := c.checkVoteUpToDate(outMsg{m: grant, grant: logPos{3, 2}, hasGrant: true})
	var v *invariants.Violation
	if !errors.As(err, &v) || v.Property != invariants.VoteUpToDate {
		t.Fatalf("grant to a candidate behind the voter: err = %v, want a VoteUpToDate violation", err)
	}
}

// TestPersist_VoteRequestAfterCandidacyEnded: a candidate that adopted a
// leader of its own term before its Ready was taken may have replaced the
// entry its queued MsgVotes announce. The request can win nothing (the
// term has a leader), so a durable log holding entries of the request's
// term covers it.
func TestPersist_VoteRequestAfterCandidacyEnded(t *testing.T) {
	st := storage.NewMemStorage()
	ents := []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 3}}
	if err := st.Save(&raft.HardState{Term: 3, Vote: 1}, 0, ents, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteSync(); err != nil {
		t.Fatal(err)
	}
	m := raft.Message{Type: raft.MsgVote, From: 1, To: 2, Term: 3, LastLogIndex: 2, LastLogTerm: 1}
	if err := newPersistChecker().check(st, outMsg{m: m}); err != nil {
		t.Fatalf("check = %v, want nil", err)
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

// TestSim_EndToEndOnlyTurnsOffTheDriverChecks: with EndToEndOnly the
// driver-level checks are off, so the release-at-Save driver that
// TestSim_UnsafeReleaseAtSaveIsCaught stops on is no longer reported as a
// PersistenceOrdering violation (without crashes it breaks nothing the
// invariants see); and a run that passes is the same run with and without
// the checks, because they only read state.
func TestSim_EndToEndOnlyTurnsOffTheDriverChecks(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		s, err := New(Config{Seed: seed, Profile: mustProfile(t, "calm"), EndToEndOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		s.unsafeReleaseAtSave = true
		if err := s.RunUntil(5 * second); err != nil {
			t.Fatalf("seed %d: %v, want no violation without the driver-level checks", seed, err)
		}
	}
	p := mustChaosProfile(t, "smoke")
	for seed := uint64(1); seed <= 3; seed++ {
		all := runChaos(t, RunOptions{Seed: seed, Profile: p})
		e2e := runChaos(t, RunOptions{Seed: seed, Profile: p, EndToEndOnly: true})
		if !all.Pass() || !e2e.Pass() {
			t.Fatalf("seed %d: %s / %s, want both PASS", seed, all.Summary(), e2e.Summary())
		}
		if all.TraceHash != e2e.TraceHash || !e2e.EndToEndOnly {
			t.Fatalf("seed %d: trace hash %s with the checks, %s without; want the same run", seed, all.TraceHash, e2e.TraceHash)
		}
	}
}

// TestSim_AckOfReplacedEntryBeforeSyncIsCaught: a follower truncates at i
// and writes a new entry at i, so its log length does not change, and a
// driver sends the success reply before the sync (knob
// unsafeReleaseAckOnReplace). The durable log then still holds the old
// entry at i. The (index, term) check catches it; the old count-based
// check would have let it through.
//
// Scenario: the leader A of term t loses its outbound links, and a command
// is proposed on it, so only A holds entry k (term t). The others elect a
// new leader B in a later term u (t+1, or more after a split vote) whose
// log ends at k-1. B's vote request reaches A first: A adopts term u
// (durably) and refuses the vote. Then B's no-op (k, u) replaces A's entry
// k: same length, new term.
func TestSim_AckOfReplacedEntryBeforeSyncIsCaught(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		// Control: the correct driver runs the scenario cleanly.
		if r := runAckOnReplace(t, seed, false); r.err != nil {
			t.Fatalf("seed %d without the knob: %v", seed, r.err)
		}
		r := runAckOnReplace(t, seed, true)
		var v *invariants.Violation
		if !errors.As(r.err, &v) || v.Property != invariants.PersistenceOrdering {
			t.Fatalf("seed %d: err = %v, want a PersistenceOrdering violation", seed, r.err)
		}
		if b := r.bad; b == nil || b.From != r.oldLeader || b.Type != raft.MsgAppResp || !b.Success || b.MatchIndex != r.index || b.Term <= r.term {
			t.Fatalf("seed %d: violating message %+v, want node %d's ack of index %d in a term after %d (%v)", seed, r.bad, r.oldLeader, r.index, r.term, r.err)
		}
		if r.oldErr != nil {
			t.Fatalf("seed %d: the count-based check also caught it (%v); the scenario does not isolate the (index, term) rule", seed, r.oldErr)
		}
		if want := fmt.Sprintf("durable entry at %d has term %d", r.index, r.term); !strings.Contains(v.Detail, want) {
			t.Fatalf("seed %d: violation %q, want it to say %q", seed, v.Detail, want)
		}
	}
}

type ackOnReplaceResult struct {
	err         error
	oldLeader   raft.ID
	index, term uint64        // the entry proposed on the old leader
	bad         *raft.Message // the first message sent after the run failed
	oldErr      error         // countBasedCheck on bad, at that moment
}

func runAckOnReplace(t *testing.T, seed uint64, knob bool) ackOnReplaceResult {
	t.Helper()
	var r ackOnReplaceResult
	var s *Sim
	s, err := New(Config{Seed: seed, Profile: mustProfile(t, "calm"), OnSend: func(_ int64, m raft.Message) {
		if r.bad == nil && s.Err() != nil {
			r.bad = &m
			r.oldErr = countBasedCheck(s.Storage(m.From), m)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	s.unsafeReleaseAckOnReplace = knob
	a := waitLeader(t, s, 5*second, nil)
	synced, err := s.RunUntilCond(s.Now()+2*second, func() bool {
		ls := s.Status(a)
		for _, id := range s.IDs() {
			if st := s.Status(id); st.Commit != ls.LastIndex || st.LastIndex != ls.LastIndex {
				return false
			}
		}
		return true
	})
	if err != nil || !synced {
		t.Fatalf("seed %d: cluster did not catch up (err %v)", seed, err)
	}
	for _, id := range s.IDs() {
		if id != a {
			s.SetLink(a, id, false)
		}
	}
	r.oldLeader = a
	if r.index, r.term, err = s.Propose(a, []byte("only-on-the-old-leader")); err != nil {
		t.Fatal(err)
	}
	r.err = s.RunUntil(s.Now() + 3*second)
	if r.err == nil {
		// The scenario happened: the old leader's entry was replaced.
		ents, err := s.nodes[s.pos(a)].rn.Entries(r.index, r.index+1)
		if err != nil || ents[0].Term <= r.term {
			t.Fatalf("seed %d: entry %d on the old leader is %+v (err %v), want it replaced by a later term than %d", seed, r.index, ents, err, r.term)
		}
	}
	return r
}

// restartNode restarts node id if it is down and reports whether it was.
func restartNode(t *testing.T, s *Sim, id raft.ID) bool {
	t.Helper()
	if s.Alive(id) {
		return false
	}
	if err := s.Restart(id); err != nil {
		t.Fatalf("%s: restart %d: %v", s.ReproArgs(), id, err)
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
		rep, err := s.Crash(nd.id, mode)
		if err != nil {
			t.Fatal(err)
		}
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
			if restartNode(t, s, nd.id) {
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
	for _, id := range s.IDs() {
		if restartNode(t, s, id) {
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
