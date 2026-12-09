package invariants

import (
	"fmt"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// snapNode is a NodeView whose log starts after a snapshot (index, term):
// log holds the entries after it.
type snapNode struct {
	st        raft.Status
	snapIndex uint64
	snapTerm  uint64
	log       []raft.Entry
}

func (f *snapNode) Status() raft.Status {
	st := f.st
	st.SnapIndex, st.SnapTerm = f.snapIndex, f.snapTerm
	st.LastIndex, st.LastTerm = f.snapIndex+uint64(len(f.log)), f.snapTerm
	if len(f.log) > 0 {
		st.LastTerm = f.log[len(f.log)-1].Term
	}
	return st
}

func (f *snapNode) Entries(lo, hi uint64) ([]raft.Entry, error) {
	first, last := f.snapIndex+1, f.snapIndex+uint64(len(f.log))
	if lo < first || hi > last+1 || lo > hi {
		return nil, fmt.Errorf("entries [%d,%d) outside log [%d,%d]", lo, hi, first, last)
	}
	return append([]raft.Entry(nil), f.log[lo-first:hi-first]...), nil
}

func snapped(id raft.ID, role raft.Role, term, commit, si, st uint64, log []raft.Entry) *snapNode {
	lead := raft.None
	if role == raft.RoleLeader {
		lead = id
	}
	return &snapNode{st: raft.Status{ID: id, Role: role, Term: term, Lead: lead, Commit: commit}, snapIndex: si, snapTerm: st, log: log}
}

// committedLog registers entries 1..n of terms (1, 1, 2, 2, 2, ...) as
// committed by node 1 and returns the checker.
func committedLog(t *testing.T, terms ...uint64) *Checker {
	t.Helper()
	c := New(ids)
	wantOK(t, c.AfterStep(1, node(1, raft.RoleFollower, terms[len(terms)-1], uint64(len(terms)), logOf(terms...))))
	return c
}

// TestSnapshots_CompactedPrefixMustBeCommitted: a node whose commit index
// is covered by its snapshot passes if the snapshot's (index, term) is the
// committed entry there, and violates State Machine Safety otherwise.
func TestSnapshots_CompactedPrefixMustBeCommitted(t *testing.T) {
	c := committedLog(t, 1, 1, 2, 2, 2)
	ok := snapped(2, raft.RoleFollower, 2, 5, 4, 2, []raft.Entry{ent(5, 2)})
	wantOK(t, c.AfterStep(2, ok))
	bad := snapped(3, raft.RoleFollower, 2, 5, 4, 1, []raft.Entry{ent(5, 2)})
	wantViolation(t, c.AfterStep(3, bad), StateMachineSafety)
	beyond := snapped(3, raft.RoleFollower, 2, 9, 9, 2, nil)
	wantViolation(t, New(ids).AfterStep(1, beyond), StateMachineSafety)
}

// TestSnapshots_LeaderCompletenessAcceptsACoveringSnapshot: a leader of a
// later term whose snapshot holds the committed entry at its index has
// the committed prefix; one whose snapshot holds another term there lacks
// it.
func TestSnapshots_LeaderCompletenessAcceptsACoveringSnapshot(t *testing.T) {
	c := committedLog(t, 1, 1, 2, 2, 2)
	wantOK(t, c.AfterStep(2, snapped(2, raft.RoleLeader, 3, 0, 4, 2, []raft.Entry{ent(5, 2), ent(6, 3)})))
	c = committedLog(t, 1, 1, 2, 2, 2)
	wantViolation(t, c.AfterStep(2, snapped(2, raft.RoleLeader, 3, 0, 4, 1, []raft.Entry{ent(5, 2), ent(6, 3)})), LeaderCompleteness)
}

// TestSnapshots_LeaderAppendOnlyAcrossItsOwnCompaction: a leader that
// compacts its whole log keeps its last index and term (only the content
// hash of the compacted entry is gone), and may append after it; a leader
// whose snapshot claims another term at its previous last index rewrote
// it.
func TestSnapshots_LeaderAppendOnlyAcrossItsOwnCompaction(t *testing.T) {
	c := committedLog(t, 1, 2)
	l := snapped(1, raft.RoleLeader, 2, 2, 0, 0, logOf(1, 2))
	wantOK(t, c.AfterStep(2, l))
	l.snapIndex, l.snapTerm, l.log = 2, 2, nil
	wantOK(t, c.AfterStep(3, l))
	l.log = []raft.Entry{ent(3, 2)}
	wantOK(t, c.AfterStep(4, l))
	l.snapIndex, l.snapTerm, l.log = 3, 1, nil // term 2 at 3 became term 1
	wantViolation(t, c.AfterStep(5, l), LeaderAppendOnly)
}

// TestSnapshots_LogMatchingContinuesAfterASnapshot: the log mirror moves
// onto an installed snapshot (keeping the matching suffix, or nothing);
// entries after it must follow its index, with its term as their previous
// term.
func TestSnapshots_LogMatchingContinuesAfterASnapshot(t *testing.T) {
	c := committedLog(t, 1, 1, 2, 2, 2)
	wantOK(t, c.OnPersist(1, 2, 0, logOf(1, 1, 3)))
	// (3, t2) conflicts with node 2's (3, t3): the log is discarded.
	wantOK(t, c.OnPersistSnapshot(2, 2, raft.Snapshot{Index: 3, Term: 2, Data: []byte("s3")}))
	wantViolation(t, c.OnPersist(3, 2, 0, []raft.Entry{ent(5, 2)}), LogMatching) // must follow 3
	c = committedLog(t, 1, 1, 2, 2, 2)
	wantOK(t, c.OnPersist(1, 2, 0, logOf(1, 1, 2, 2)))
	wantOK(t, c.OnPersistSnapshot(2, 2, raft.Snapshot{Index: 3, Term: 2, Data: []byte("s3")})) // suffix (4) kept
	wantOK(t, c.OnPersist(3, 2, 0, []raft.Entry{ent(5, 2)}))
	wantViolation(t, c.OnPersist(4, 2, 3, nil), LogMatching) // a truncation inside the snapshot
	wantOK(t, c.OnPersist(5, 2, 5, []raft.Entry{ent(5, 2)})) // after it: fine
}

// TestSnapshots_RestoreKeepsTheApplyOrder: a restored snapshot must be
// above everything the node applied (an older one rolls the state machine
// back, P18) and match what other nodes applied at its index; applying
// continues right after it, also after a restart from a snapshot.
func TestSnapshots_RestoreKeepsTheApplyOrder(t *testing.T) {
	c := committedLog(t, 1, 1, 2, 2, 2)
	wantOK(t, c.OnApply(1, 1, logOf(1, 1, 2, 2, 2)))
	wantOK(t, c.OnApply(2, 2, logOf(1, 1)))
	wantViolation(t, c.OnRestore(3, 2, raft.Snapshot{Index: 2, Term: 1}), ApplyOrder) // at its applied index
	wantViolation(t, c.OnRestore(3, 2, raft.Snapshot{Index: 4, Term: 1}), StateMachineSafety)
	wantOK(t, c.OnRestore(4, 2, raft.Snapshot{Index: 4, Term: 2}))
	wantViolation(t, c.OnApply(5, 2, []raft.Entry{ent(3, 2)}), ApplyOrder)
	wantOK(t, c.OnApply(5, 2, []raft.Entry{ent(5, 2)}))
	// After a restart from a snapshot, applying goes on after it.
	wantOK(t, c.OnRestart(6, 3, raft.RestoredState{HardState: raft.HardState{Term: 2}, Snapshot: &raft.Snapshot{Index: 4, Term: 2}}))
	wantViolation(t, c.OnApply(7, 3, []raft.Entry{ent(4, 2)}), ApplyOrder)
	wantOK(t, c.OnApply(7, 3, []raft.Entry{ent(5, 2)}))
}

// TestSnapshots_SameIndexSameBytes: snapshots taken at the same index on
// different nodes must be byte-identical (the state machine and its codec
// are deterministic); a snapshot of entries not yet applied is a bug.
func TestSnapshots_SameIndexSameBytes(t *testing.T) {
	c := committedLog(t, 1, 1, 2)
	wantOK(t, c.OnApply(1, 1, logOf(1, 1, 2)))
	wantOK(t, c.OnApply(1, 2, logOf(1, 1, 2)))
	wantOK(t, c.OnCompact(2, 1, raft.Snapshot{Index: 3, Term: 2, Data: []byte("state")}))
	wantOK(t, c.OnCompact(3, 2, raft.Snapshot{Index: 3, Term: 2, Data: []byte("state")}))
	wantViolation(t, c.OnPersistSnapshot(4, 3, raft.Snapshot{Index: 3, Term: 2, Data: []byte("other")}), StateMachineSafety)
	wantViolation(t, c.OnCompact(5, 3, raft.Snapshot{Index: 3, Term: 2, Data: []byte("state")}), ApplyOrder) // node 3 applied nothing
}
