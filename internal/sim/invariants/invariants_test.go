package invariants

import (
	"errors"
	"fmt"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

var ids = []raft.ID{1, 2, 3}

func wantViolation(t *testing.T, err error, property string) {
	t.Helper()
	var v *Violation
	if !errors.As(err, &v) || v.Property != property {
		t.Fatalf("err = %v, want a %s violation", err, property)
	}
}

func wantOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected violation: %v", err)
	}
}

// fakeNode is a hand-built NodeView: a status plus a log. LastIndex and
// LastTerm are derived from the log; fetched counts the entries read.
type fakeNode struct {
	st      raft.Status
	log     []raft.Entry
	fetched int
}

func (f *fakeNode) Status() raft.Status {
	st := f.st
	st.LastIndex, st.LastTerm = uint64(len(f.log)), 0
	if len(f.log) > 0 {
		st.LastTerm = f.log[len(f.log)-1].Term
	}
	return st
}

func (f *fakeNode) Entries(lo, hi uint64) ([]raft.Entry, error) {
	if lo < 1 || hi > uint64(len(f.log))+1 || lo > hi {
		return nil, fmt.Errorf("entries [%d,%d) outside log of %d", lo, hi, len(f.log))
	}
	f.fetched += int(hi - lo)
	return append([]raft.Entry(nil), f.log[lo-1:hi-1]...), nil
}

// ent builds entry (index, term) with data naming it, or with data d.
func ent(index, term uint64, d ...string) raft.Entry {
	data := fmt.Sprintf("%d@%d", index, term)
	if len(d) > 0 {
		data = d[0]
	}
	return raft.Entry{Index: index, Term: term, Data: []byte(data)}
}

// logOf builds a log with the given terms at indices 1..n.
func logOf(terms ...uint64) []raft.Entry {
	out := make([]raft.Entry, len(terms))
	for i, t := range terms {
		out[i] = ent(uint64(i+1), t)
	}
	return out
}

func node(id raft.ID, role raft.Role, term, commit uint64, log []raft.Entry) *fakeNode {
	lead := raft.None
	if role == raft.RoleLeader {
		lead = id
	}
	return &fakeNode{st: raft.Status{ID: id, Role: role, Term: term, Lead: lead, Commit: commit}, log: log}
}

func leader(id raft.ID, term uint64) *fakeNode { return node(id, raft.RoleLeader, term, 0, nil) }

func follower(id raft.ID, term uint64) *fakeNode { return node(id, raft.RoleFollower, term, 0, nil) }

func TestElectionSafety_TwoLeadersInOneTerm(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, leader(1, 3)))
	wantOK(t, c.AfterStep(2, leader(1, 3))) // the same leader again is fine
	wantOK(t, c.AfterStep(3, leader(2, 4))) // a different leader of another term is fine
	// Node 1 may be long deposed: the check spans the whole run, not one instant.
	wantViolation(t, c.AfterStep(4, leader(3, 3)), ElectionSafety)
}

func TestElectionSafety_LeaderOf(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, leader(2, 5)))
	if id, ok := c.LeaderOf(5); !ok || id != 2 {
		t.Fatalf("LeaderOf(5) = %d, %v; want 2, true", id, ok)
	}
	if _, ok := c.LeaderOf(4); ok {
		t.Fatal("LeaderOf(4) reported a leader")
	}
}

func grant(from, to raft.ID, term uint64) raft.Message {
	return raft.Message{Type: raft.MsgVoteResp, From: from, To: to, Term: term, VoteGranted: true}
}

func TestVoteUniqueness_TwoGrantsInOneTerm(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnSend(1, grant(1, 2, 4)))
	wantOK(t, c.OnSend(2, grant(1, 2, 4))) // a repeated grant to the same candidate
	wantOK(t, c.OnSend(3, grant(1, 3, 5))) // another term
	rejected := raft.Message{Type: raft.MsgVoteResp, From: 1, To: 3, Term: 4}
	wantOK(t, c.OnSend(4, rejected)) // rejections never count
	wantViolation(t, c.OnSend(5, grant(1, 3, 4)), VoteUniqueness)
}

func TestVoteUniqueness_AcrossRestart(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnSend(1, grant(1, 2, 4)))
	// Node 1 crashes, restarts (durable vote lost by a bug), votes again.
	wantOK(t, c.OnRestart(2, 1, raft.RestoredState{HardState: raft.HardState{Term: 4}}))
	wantViolation(t, c.OnSend(3, grant(1, 3, 4)), VoteUniqueness)
}

func TestTermMonotonicity_WithinLifetime(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, follower(1, 3)))
	wantOK(t, c.AfterStep(2, follower(1, 3)))
	wantViolation(t, c.AfterStep(3, follower(1, 2)), TermMonotonicity)
}

func TestTermMonotonicity_AcrossRestartUsesSentTerms(t *testing.T) {
	tests := []struct {
		name        string
		sentTerm    uint64 // highest term in a sent message
		memoryTerm  uint64 // term reached in memory before the crash
		durableTerm uint64
		wantErr     bool
	}{
		{"durable term covers sent term", 5, 5, 5, false},
		{"in-memory-only term lost in crash is legal", 5, 6, 5, false},
		{"sent term lost in crash", 5, 5, 4, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New(ids)
			wantOK(t, c.OnSend(1, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: tt.sentTerm}))
			wantOK(t, c.AfterStep(2, follower(1, tt.memoryTerm)))
			err := c.OnRestart(3, 1, raft.RestoredState{HardState: raft.HardState{Term: tt.durableTerm}})
			if tt.wantErr {
				wantViolation(t, err, TermMonotonicity)
				return
			}
			wantOK(t, err)
			// The new lifetime starts from the durable term.
			wantOK(t, c.AfterStep(4, follower(1, tt.durableTerm)))
		})
	}
}

func TestCommitMonotonicity_DecreaseWithinLifetime(t *testing.T) {
	c := New(ids)
	f := node(1, raft.RoleFollower, 2, 3, logOf(1, 1, 2))
	wantOK(t, c.AfterStep(1, f))
	f.st.Commit = 2
	wantViolation(t, c.AfterStep(2, f), CommitMonotonicity)
}

func TestCommitMonotonicity_RestartStartsOver(t *testing.T) {
	c := New(ids)
	log := logOf(1, 1, 2)
	wantOK(t, c.AfterStep(1, node(1, raft.RoleFollower, 2, 3, log)))
	wantOK(t, c.OnRestart(2, 1, raft.RestoredState{HardState: raft.HardState{Term: 2}, Entries: log}))
	// commitIndex is volatile (Fig. 2): it restarts at 0 and climbs again.
	wantOK(t, c.AfterStep(3, node(1, raft.RoleFollower, 2, 0, log)))
	wantOK(t, c.AfterStep(4, node(1, raft.RoleFollower, 2, 2, log)))
}

func TestLogMatching_SameIndexAndTermWithDifferentData(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnPersist(1, 1, 0, logOf(1, 2)))
	wantOK(t, c.OnPersist(2, 2, 0, logOf(1)))
	wantViolation(t, c.OnPersist(3, 2, 0, []raft.Entry{ent(2, 2, "other")}), LogMatching)
}

func TestLogMatching_SameIndexAndTermAfterDifferentPrefix(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnPersist(1, 1, 0, logOf(1, 1, 3)))
	// Node 2 holds the same (3, t3) after a term-2 entry: the logs disagree
	// on the prefix, which Log Matching forbids.
	wantViolation(t, c.OnPersist(2, 2, 0, logOf(1, 2, 3)), LogMatching)
}

func TestLogMatching_TruncationAndRestartAreTracked(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnPersist(1, 1, 0, logOf(1, 1, 2)))
	wantOK(t, c.OnPersist(2, 2, 0, logOf(1, 1, 3)))
	// Node 1 replaces its (3, t2) with the term-3 leader's entry.
	wantOK(t, c.OnPersist(3, 1, 3, []raft.Entry{ent(3, 3)}))
	// A truncation beyond the log is a driver bug.
	wantViolation(t, c.OnPersist(4, 1, 9, nil), LogMatching)

	// A restart re-reads the durable log, which must still match.
	c = New(ids)
	wantOK(t, c.OnPersist(1, 1, 0, logOf(1, 1, 2)))
	wantOK(t, c.OnRestart(2, 2, raft.RestoredState{HardState: raft.HardState{Term: 2}, Entries: logOf(1, 1)}))
	wantOK(t, c.OnPersist(3, 2, 0, []raft.Entry{ent(3, 2)}))
	wantViolation(t, c.OnRestart(4, 3, raft.RestoredState{HardState: raft.HardState{Term: 2}, Entries: []raft.Entry{ent(1, 1, "forged")}}), LogMatching)
}

func TestLogMatching_IndexGap(t *testing.T) {
	c := New(ids)
	wantViolation(t, c.OnPersist(1, 1, 0, []raft.Entry{ent(2, 1)}), LogMatching)
}

func TestLeaderAppendOnly_LastIndexDecreases(t *testing.T) {
	c := New(ids)
	l := node(1, raft.RoleLeader, 2, 0, logOf(1, 2, 2))
	wantOK(t, c.AfterStep(1, l))
	l.log = l.log[:2]
	wantViolation(t, c.AfterStep(2, l), LeaderAppendOnly)
}

func TestLeaderAppendOnly_EntryRewritten(t *testing.T) {
	c := New(ids)
	l := node(1, raft.RoleLeader, 2, 0, logOf(1, 2, 2))
	wantOK(t, c.AfterStep(1, l))
	l.log = append(l.log, ent(4, 2)) // appending is fine
	wantOK(t, c.AfterStep(2, l))
	l.log[3] = ent(4, 2, "rewritten")
	wantViolation(t, c.AfterStep(3, l), LeaderAppendOnly)
}

func TestLeaderAppendOnly_NewTermMayStartFromAShorterLog(t *testing.T) {
	c := New(ids)
	l := node(1, raft.RoleLeader, 2, 0, logOf(1, 2, 2))
	wantOK(t, c.AfterStep(1, l))
	// Deposed, its uncommitted entries replaced, then elected again.
	wantOK(t, c.AfterStep(2, node(1, raft.RoleFollower, 3, 0, logOf(1, 3))))
	wantOK(t, c.AfterStep(3, node(1, raft.RoleLeader, 4, 0, logOf(1, 3, 4))))
}

// commit makes node id report commitIndex k over log, registering the
// entries up to k as committed in the node's term.
func commit(t *testing.T, c *Checker, id raft.ID, term, k uint64, log []raft.Entry) {
	t.Helper()
	wantOK(t, c.AfterStep(1, node(id, raft.RoleFollower, term, k, log)))
}

func TestLeaderCompleteness_NewLeaderLacksCommittedEntry(t *testing.T) {
	c := New(ids)
	commit(t, c, 2, 2, 3, logOf(1, 2, 2))
	// Node 1 wins term 3 with a log that ends before committed index 3.
	wantViolation(t, c.AfterStep(2, node(1, raft.RoleLeader, 3, 0, logOf(1, 2))), LeaderCompleteness)
}

func TestLeaderCompleteness_NewLeaderHasADifferentEntry(t *testing.T) {
	c := New(ids)
	commit(t, c, 2, 2, 2, logOf(1, 2))
	wantViolation(t, c.AfterStep(2, node(1, raft.RoleLeader, 3, 0, logOf(1, 1, 3))), LeaderCompleteness)
}

func TestLeaderCompleteness_EntryCommittedAfterTheElection(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, node(1, raft.RoleLeader, 3, 0, logOf(1, 3))))
	// The leader of term 2 commits (2, t2) in term 2, after node 1 was
	// elected in term 3 without it: a Leader Completeness violation that
	// appears only later.
	commit(t, c, 2, 2, 2, logOf(1, 2))
	wantViolation(t, c.AfterStep(3, node(1, raft.RoleLeader, 3, 0, logOf(1, 3))), LeaderCompleteness)
}

func TestLeaderCompleteness_EntryCommittedInALaterTermIsNotRequired(t *testing.T) {
	c := New(ids)
	// Node 1 leads term 3 without (2, t2). Later a leader of term 4 that has
	// it commits it in term 4; the stale leader of term 3 need not hold it.
	wantOK(t, c.AfterStep(1, node(1, raft.RoleLeader, 3, 0, logOf(1, 3))))
	commit(t, c, 2, 4, 3, logOf(1, 2, 4))
	wantOK(t, c.AfterStep(2, node(1, raft.RoleLeader, 3, 0, logOf(1, 3))))
}

func TestStateMachineSafety_DifferentEntriesCommittedAtOneIndex(t *testing.T) {
	c := New(ids)
	commit(t, c, 1, 2, 2, logOf(1, 2))
	wantViolation(t, c.AfterStep(2, node(2, raft.RoleFollower, 3, 2, logOf(1, 3))), StateMachineSafety)
}

func TestStateMachineSafety_CommitBeyondTheLog(t *testing.T) {
	c := New(ids)
	wantViolation(t, c.AfterStep(1, node(1, raft.RoleFollower, 2, 5, logOf(1, 2))), StateMachineSafety)
}

func TestStateMachineSafety_DifferentEntriesAppliedAtOneIndex(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnApply(1, 1, logOf(1, 2)))
	wantOK(t, c.OnApply(2, 2, logOf(1)))
	wantViolation(t, c.OnApply(3, 2, []raft.Entry{ent(2, 3)}), StateMachineSafety)
}

func TestApplyOrder_GapsRepeatsAndRestarts(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnApply(1, 1, logOf(1, 1)))
	wantViolation(t, c.OnApply(2, 1, []raft.Entry{ent(4, 1)}), ApplyOrder)

	c = New(ids)
	wantOK(t, c.OnApply(1, 1, logOf(1, 1)))
	wantViolation(t, c.OnApply(2, 1, []raft.Entry{ent(2, 1)}), ApplyOrder)

	// After a restart the state machine is rebuilt: applying starts at 1.
	c = New(ids)
	wantOK(t, c.OnApply(1, 1, logOf(1, 1)))
	wantOK(t, c.OnRestart(2, 1, raft.RestoredState{HardState: raft.HardState{Term: 1}, Entries: logOf(1, 1)}))
	wantOK(t, c.OnApply(3, 1, logOf(1, 1)))
}

func TestReplicaConvergence(t *testing.T) {
	c := New(ids)
	same := []Replica{{1, 10, 0xabc}, {2, 10, 0xabc}, {3, 10, 0xabc}}
	wantOK(t, c.CheckConvergence(1, same))
	wantOK(t, c.CheckConvergence(1, nil))
	wantViolation(t, c.CheckConvergence(2, []Replica{{1, 10, 0xabc}, {2, 10, 0xabd}}), ReplicaConvergence)
	wantViolation(t, c.CheckConvergence(3, []Replica{{1, 10, 0xabc}, {3, 9, 0xabc}}), ReplicaConvergence)
}

// TestChecker_IsIncremental: a leader whose log and commitIndex grow by one
// entry per step costs a bounded number of entry reads per step, however
// long the log gets (docs/PLAN.md §7.5).
func TestChecker_IsIncremental(t *testing.T) {
	c := New(ids)
	l := node(1, raft.RoleLeader, 1, 0, nil)
	const steps = 2000
	for i := uint64(1); i <= steps; i++ {
		e := ent(i, 1)
		l.log = append(l.log, e)
		wantOK(t, c.OnPersist(int64(i), 1, 0, []raft.Entry{e}))
		if i > 1 {
			l.st.Commit = i - 1
		}
		wantOK(t, c.AfterStep(int64(i), l))
	}
	if per := float64(l.fetched) / steps; per > 4 {
		t.Fatalf("read %d entries in %d steps (%.1f per step), want a small constant", l.fetched, steps, per)
	}
	if c.Committed() != steps-1 {
		t.Fatalf("Committed() = %d, want %d", c.Committed(), steps-1)
	}
}

func TestViolation_ErrorNamesTheProperty(t *testing.T) {
	v := &Violation{Property: ElectionSafety, Time: 12, Detail: "x"}
	if got, want := v.Error(), "SAFETY_VIOLATION(ElectionSafety) at t=12us: x"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
