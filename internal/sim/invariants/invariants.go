// Package invariants checks Raft safety properties after every simulator
// step (docs/PLAN.md §7.5). Checks are incremental: each call looks only at
// what the step changed (new log entries, a commit or apply advance, the
// last entry of a leader), so the cost of a step does not grow with the
// length of the log.
//
// Properties (Fig. 3 of the paper, plus driver-level ones):
//   - Election Safety (§5.2): at most one leader per term, over the whole run.
//   - Leader Append-Only (§5.3): while a node leads a term, its last index
//     never decreases and the entry at its previous last index is unchanged.
//   - Log Matching (§5.3): any two entries with the same (index, term), on
//     any node, carry the same data and follow the same previous term.
//   - Leader Completeness (§5.4): a leader of term T holds every entry known
//     to be committed in a term below T.
//   - State Machine Safety (§5.4.3): no two nodes commit or apply different
//     entries at the same index.
//   - Apply order: each node applies gap-free, strictly increasing indices
//     (pitfall P10).
//   - Commit monotonicity: commitIndex never decreases within a lifetime.
//   - Term monotonicity: within a node's lifetime currentTerm never
//     decreases; after a restart the durable term is at least the highest
//     term the node ever put in a sent message (P2).
//   - Vote uniqueness: per (voter, term), every MsgVoteResp{granted} that was
//     actually sent names the same candidate, across restarts too (P1).
//   - Replica convergence: replicas that applied the same entries have the
//     same state-machine hash (checked by the caller at the end of a run).
//
// Snapshots (§7, docs/PLAN.md §7.5): a node's log may start after a
// snapshot. Every check compares only the entries a node still holds; the
// compacted prefix counts as present when the snapshot's (index, term) is
// the committed entry at that index (Leader Completeness, Log Matching,
// State Machine Safety). Snapshots at the same index must be byte-identical
// on every node (the codec is deterministic), and a state machine restored
// from a snapshot continues the apply order from the snapshot's index,
// which must be above everything it applied before (P18).
package invariants

import (
	"fmt"
	"hash/fnv"
	"slices"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// Property names, as reported in violations and repro lines.
const (
	ElectionSafety     = "ElectionSafety"
	LeaderAppendOnly   = "LeaderAppendOnly"
	LogMatching        = "LogMatching"
	LeaderCompleteness = "LeaderCompleteness"
	StateMachineSafety = "StateMachineSafety"
	ApplyOrder         = "ApplyOrder"
	CommitMonotonicity = "CommitMonotonicity"
	VoteUniqueness     = "VoteUniqueness"
	TermMonotonicity   = "TermMonotonicity"
	ReplicaConvergence = "ReplicaConvergence"
	// PersistenceOrdering is reported by the simulator's driver when a
	// message leaves before the state it depends on is durable (P20).
	PersistenceOrdering = "PersistenceOrdering"
	// VoteUpToDate is reported by the simulator's driver when a granted
	// vote leaves for a candidate whose announced last log position is
	// behind the voter's log at the moment it granted (§5.4.1, P4).
	VoteUpToDate = "VoteUpToDate"
)

// Violation is a broken safety property.
type Violation struct {
	Property string
	Time     int64 // virtual microseconds
	Detail   string
}

// Error implements error.
func (v *Violation) Error() string {
	return fmt.Sprintf("SAFETY_VIOLATION(%s) at t=%dus: %s", v.Property, v.Time, v.Detail)
}

func violation(property string, now int64, format string, args ...any) *Violation {
	return &Violation{Property: property, Time: now, Detail: fmt.Sprintf(format, args...)}
}

// NodeView is what the checker reads from a node after a step.
// *raft.Node implements it.
type NodeView interface {
	Status() raft.Status
	// Entries returns the entries with indices in [lo, hi).
	Entries(lo, hi uint64) ([]raft.Entry, error)
}

// Replica is one node's state-machine summary for the convergence check.
type Replica struct {
	ID      raft.ID
	Applied uint64 // last applied index
	Hash    uint64 // state-machine hash after applying it
}

// EntryHash is the digest of an entry's content used by the checks.
func EntryHash(e raft.Entry) uint64 {
	h := fnv.New64a()
	h.Write([]byte{byte(e.Type)})
	h.Write(e.Data)
	return h.Sum64()
}

type voteKey struct {
	voter raft.ID
	term  uint64
}

type logKey struct {
	index, term uint64
}

// logInfo is what Log Matching remembers about an (index, term) pair.
type logInfo struct {
	hash     uint64
	prevTerm uint64
	node     raft.ID // first node seen holding it
}

// fact is a committed or applied entry at a known index.
type fact struct {
	term uint64
	hash uint64
	// atTerm is the lowest term of a node seen committing the entry: an
	// upper bound on the term in which it became committed.
	atTerm uint64
	node   raft.ID
}

// nodeState is the per-node history, reset in part by a restart.
type nodeState struct {
	sentTerm uint64 // highest term the node put in a sent message (all lifetimes)

	// Current lifetime.
	lifeTerm uint64
	commit   uint64
	applied  uint64
	// The log the node handed to storage: a snapshot (base, baseTerm) and
	// the terms of the entries after it; terms[k] is index base+1+k.
	base     uint64
	baseTerm uint64
	terms    []uint64

	// While the node leads leadTerm (0 when it does not lead).
	leadTerm     uint64
	leadLast     uint64 // last index at the previous step
	leadLastTerm uint64
	leadLastHash uint64
	// leadLastHashed is false when the last entry was the snapshot's
	// (its content is compacted).
	leadLastHashed bool
	lcChecked      uint64 // committed indices already checked for Leader Completeness
}

// Checker accumulates the global history the properties need. Lookups use
// maps, but nothing ranges over them, so results are deterministic.
type Checker struct {
	ids       []raft.ID // sorted
	nodes     []nodeState
	leaderOf  map[uint64]raft.ID  // term -> the node that led it
	grantTo   map[voteKey]raft.ID // (voter, term) -> candidate granted
	logs      map[logKey]logInfo  // Log Matching registry
	committed []fact              // committed[i-1] is index i; a prefix of the log
	applied   []fact              // applied[i-1] is index i
	snapHash  map[uint64]snapFact // snapshot index -> its data's hash
}

// snapFact is the first snapshot seen at an index.
type snapFact struct {
	term, hash uint64
	node       raft.ID
}

// New returns a checker for a cluster with the given node IDs.
func New(ids []raft.ID) *Checker {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	return &Checker{
		ids:      sorted,
		nodes:    make([]nodeState, len(sorted)),
		leaderOf: make(map[uint64]raft.ID),
		grantTo:  make(map[voteKey]raft.ID),
		logs:     make(map[logKey]logInfo),
		snapHash: make(map[uint64]snapFact),
	}
}

func (c *Checker) node(id raft.ID) *nodeState {
	i, ok := slices.BinarySearch(c.ids, id)
	if !ok {
		panic(fmt.Sprintf("invariants: unknown node %d", id))
	}
	return &c.nodes[i]
}

// OnSend observes a message at the moment it leaves its sender, i.e. after
// the Ready that produced it was durable.
func (c *Checker) OnSend(now int64, m raft.Message) error {
	ns := c.node(m.From)
	ns.sentTerm = max(ns.sentTerm, m.Term)
	if m.Type == raft.MsgVoteResp && m.VoteGranted {
		k := voteKey{voter: m.From, term: m.Term}
		if prev, ok := c.grantTo[k]; ok && prev != m.To {
			return violation(VoteUniqueness, now, "node %d granted its term-%d vote to both %d and %d", m.From, m.Term, prev, m.To)
		}
		c.grantTo[k] = m.To
	}
	return nil
}

// AfterStep observes a node after a step (Tick, Step, Propose or Advance)
// that may have changed it.
func (c *Checker) AfterStep(now int64, n NodeView) error {
	st := n.Status()
	ns := c.node(st.ID)
	if st.Term < ns.lifeTerm {
		return violation(TermMonotonicity, now, "node %d's term went from %d to %d", st.ID, ns.lifeTerm, st.Term)
	}
	ns.lifeTerm = st.Term
	if st.Commit < ns.commit {
		return violation(CommitMonotonicity, now, "node %d's commitIndex went from %d to %d", st.ID, ns.commit, st.Commit)
	}
	if st.Commit > ns.commit {
		if err := c.registerCommitted(now, n, st, ns); err != nil {
			return err
		}
	}
	if st.Role != raft.RoleLeader {
		ns.leadTerm = 0
		return nil
	}
	if prev, ok := c.leaderOf[st.Term]; ok && prev != st.ID {
		return violation(ElectionSafety, now, "nodes %d and %d both led term %d", prev, st.ID, st.Term)
	}
	c.leaderOf[st.Term] = st.ID
	if err := c.checkLeaderAppendOnly(now, n, st, ns); err != nil {
		return err
	}
	return c.checkLeaderCompleteness(now, n, st, ns)
}

// registerCommitted records the entries the node newly committed, checking
// them against what other nodes committed at the same indices.
func (c *Checker) registerCommitted(now int64, n NodeView, st raft.Status, ns *nodeState) error {
	lo := ns.commit + 1
	if st.SnapIndex >= lo {
		// The node's snapshot covers these: it must hold the committed
		// entry at its index (and so, by Log Matching, the prefix).
		if err := c.checkCommittedAt(now, StateMachineSafety, st.ID, st.SnapIndex, st.SnapTerm, "snapshot"); err != nil {
			return err
		}
		lo = st.SnapIndex + 1
	}
	if lo > st.Commit {
		ns.commit = st.Commit
		return nil
	}
	ents, err := n.Entries(lo, st.Commit+1)
	if err != nil {
		return violation(StateMachineSafety, now, "node %d committed index %d beyond its log: %v", st.ID, st.Commit, err)
	}
	for _, e := range ents {
		h := EntryHash(e)
		if e.Index <= uint64(len(c.committed)) {
			f := &c.committed[e.Index-1]
			if f.term != e.Term || f.hash != h {
				return violation(StateMachineSafety, now, "node %d committed (%d, t%d) but node %d committed (%d, t%d)", st.ID, e.Index, e.Term, f.node, e.Index, f.term)
			}
			f.atTerm = min(f.atTerm, st.Term)
			continue
		}
		if e.Index != uint64(len(c.committed))+1 {
			return violation(StateMachineSafety, now, "node %d committed index %d beyond the known committed prefix %d", st.ID, e.Index, len(c.committed))
		}
		c.committed = append(c.committed, fact{term: e.Term, hash: h, atTerm: st.Term, node: st.ID})
	}
	ns.commit = st.Commit
	return nil
}

// checkCommittedAt checks that (index, term), which node id holds in a
// snapshot, is the committed entry at index. A snapshot is taken only of
// applied, so committed, entries, which every node registered as it
// committed them.
func (c *Checker) checkCommittedAt(now int64, property string, id raft.ID, index, term uint64, what string) error {
	if index == 0 {
		return nil
	}
	if index > uint64(len(c.committed)) {
		return violation(property, now, "node %d holds a %s at (%d, t%d) beyond the known committed prefix %d", id, what, index, term, len(c.committed))
	}
	if f := c.committed[index-1]; f.term != term {
		return violation(property, now, "node %d holds a %s at (%d, t%d) but (%d, t%d) is committed", id, what, index, term, index, f.term)
	}
	return nil
}

// entryAt reads the entry at index i of a node's log: its term and its
// content hash. At the snapshot's index only the term is known (hasHash
// false); below it, nothing (covered false means outside the log).
func entryAt(n NodeView, st raft.Status, i uint64) (term, hash uint64, hasHash, ok bool) {
	switch {
	case i == st.SnapIndex:
		return st.SnapTerm, 0, false, true
	case i < st.SnapIndex:
		return 0, 0, false, false
	}
	ents, err := n.Entries(i, i+1)
	if err != nil || len(ents) != 1 {
		return 0, 0, false, false
	}
	return ents[0].Term, EntryHash(ents[0]), true, true
}

// checkLeaderAppendOnly checks that a leader never shortens or rewrites its
// log while it leads the same term (§5.3).
func (c *Checker) checkLeaderAppendOnly(now int64, n NodeView, st raft.Status, ns *nodeState) error {
	if ns.leadTerm == st.Term && ns.leadLast > 0 {
		if st.LastIndex < ns.leadLast {
			return violation(LeaderAppendOnly, now, "leader %d of term %d: last index went from %d to %d", st.ID, st.Term, ns.leadLast, st.LastIndex)
		}
		// An entry the leader has since compacted is covered by its
		// snapshot (checked against the committed entries); at the
		// snapshot's index only the term is left to compare.
		if ns.leadLast >= st.SnapIndex {
			term, hash, hasHash, ok := entryAt(n, st, ns.leadLast)
			if !ok || term != ns.leadLastTerm || (hasHash && ns.leadLastHashed && hash != ns.leadLastHash) {
				return violation(LeaderAppendOnly, now, "leader %d of term %d rewrote entry %d (was term %d)", st.ID, st.Term, ns.leadLast, ns.leadLastTerm)
			}
		}
	}
	if ns.leadTerm != st.Term {
		ns.leadTerm = st.Term
		ns.lcChecked = 0 // a new leadership: check every committed entry
	}
	ns.leadLast, ns.leadLastTerm, ns.leadLastHash, ns.leadLastHashed = st.LastIndex, st.LastTerm, 0, false
	if st.LastIndex > 0 {
		_, hash, hasHash, ok := entryAt(n, st, st.LastIndex)
		if !ok {
			return violation(LeaderAppendOnly, now, "leader %d: cannot read its last entry %d", st.ID, st.LastIndex)
		}
		ns.leadLastHash, ns.leadLastHashed = hash, hasHash
	}
	return nil
}

// checkLeaderCompleteness checks that a leader of term T holds every entry
// committed in a term below T (§5.4). An entry's commit term is bounded by
// the lowest term of a node seen committing it; entries that may have been
// committed only in T or later are not required. Each committed index is
// checked once per leadership, as it appears.
func (c *Checker) checkLeaderCompleteness(now int64, n NodeView, st raft.Status, ns *nodeState) error {
	total := uint64(len(c.committed))
	if ns.lcChecked >= total {
		return nil
	}
	// The compacted prefix is present if the snapshot holds the committed
	// entry at its index (then, by Log Matching, every one before it).
	from := ns.lcChecked + 1
	if st.SnapIndex >= from {
		if err := c.checkCommittedAt(now, LeaderCompleteness, st.ID, st.SnapIndex, st.SnapTerm, "snapshot"); err != nil {
			return err
		}
		from = min(st.SnapIndex, total) + 1
	}
	var ents []raft.Entry
	if hi := min(total, st.LastIndex); hi >= from {
		var err error
		if ents, err = n.Entries(from, hi+1); err != nil {
			return violation(LeaderCompleteness, now, "leader %d: cannot read entries %d..%d: %v", st.ID, from, hi, err)
		}
	}
	for i := from; i <= total; i++ {
		f := c.committed[i-1]
		if f.atTerm >= st.Term {
			continue
		}
		if i > st.LastIndex {
			return violation(LeaderCompleteness, now, "leader %d of term %d lacks committed entry (%d, t%d): its log ends at %d", st.ID, st.Term, i, f.term, st.LastIndex)
		}
		e := ents[i-from]
		if e.Term != f.term || EntryHash(e) != f.hash {
			return violation(LeaderCompleteness, now, "leader %d of term %d has (%d, t%d) where (%d, t%d) is committed", st.ID, st.Term, i, e.Term, i, f.term)
		}
	}
	ns.lcChecked = total
	return nil
}

// OnPersist observes the log changes a node hands to storage (a Ready's
// TruncateFrom and Entries) and checks them for Log Matching (§5.3).
func (c *Checker) OnPersist(now int64, id raft.ID, truncateFrom uint64, ents []raft.Entry) error {
	ns := c.node(id)
	if truncateFrom != 0 {
		last := ns.base + uint64(len(ns.terms))
		if truncateFrom <= ns.base || truncateFrom > last+1 {
			return violation(LogMatching, now, "node %d truncates from %d outside its log (%d, %d]", id, truncateFrom, ns.base, last)
		}
		ns.terms = ns.terms[:truncateFrom-1-ns.base]
	}
	for _, e := range ents {
		if err := c.registerLog(now, id, ns, e); err != nil {
			return err
		}
	}
	return nil
}

// registerLog appends e to the node's log mirror, checking it against every
// entry seen with the same (index, term).
func (c *Checker) registerLog(now int64, id raft.ID, ns *nodeState, e raft.Entry) error {
	if want := ns.base + uint64(len(ns.terms)) + 1; e.Index != want {
		return violation(LogMatching, now, "node %d appends index %d after index %d", id, e.Index, want-1)
	}
	prevTerm := ns.baseTerm
	if k := len(ns.terms); k > 0 {
		prevTerm = ns.terms[k-1]
	}
	info := logInfo{hash: EntryHash(e), prevTerm: prevTerm, node: id}
	key := logKey{e.Index, e.Term}
	if seen, ok := c.logs[key]; ok {
		if seen.hash != info.hash || seen.prevTerm != info.prevTerm {
			return violation(LogMatching, now, "node %d holds (%d, t%d) after term %d, node %d holds it with different content or after term %d",
				id, e.Index, e.Term, prevTerm, seen.node, seen.prevTerm)
		}
	} else {
		c.logs[key] = info
	}
	ns.terms = append(ns.terms, e.Term)
	return nil
}

// OnApply observes a batch of entries a node applied, in order. It checks
// apply order (P10) and State Machine Safety (§5.4.3).
func (c *Checker) OnApply(now int64, id raft.ID, ents []raft.Entry) error {
	ns := c.node(id)
	for _, e := range ents {
		if e.Index != ns.applied+1 {
			return violation(ApplyOrder, now, "node %d applied index %d after index %d", id, e.Index, ns.applied)
		}
		h := EntryHash(e)
		if e.Index <= uint64(len(c.applied)) {
			if f := c.applied[e.Index-1]; f.term != e.Term || f.hash != h {
				return violation(StateMachineSafety, now, "node %d applied (%d, t%d) but node %d applied (%d, t%d)", id, e.Index, e.Term, f.node, e.Index, f.term)
			}
		} else if e.Index == uint64(len(c.applied))+1 {
			c.applied = append(c.applied, fact{term: e.Term, hash: h, node: id})
		} else {
			return violation(StateMachineSafety, now, "node %d applied index %d beyond the known applied prefix %d", id, e.Index, len(c.applied))
		}
		ns.applied = e.Index
	}
	return nil
}

// OnRestart observes a node restarting from durable state rs. A term that
// only existed in memory and was never sent may be lost in a crash; a term
// that was sent may not. The durable log must still satisfy Log Matching.
// The new lifetime starts with commitIndex and lastApplied at zero (they are
// volatile, Fig. 2).
func (c *Checker) OnRestart(now int64, id raft.ID, rs raft.RestoredState) error {
	ns := c.node(id)
	if rs.HardState.Term < ns.sentTerm {
		return violation(TermMonotonicity, now, "node %d restarted with term %d after sending messages in term %d", id, rs.HardState.Term, ns.sentTerm)
	}
	ns.lifeTerm = rs.HardState.Term
	ns.commit, ns.applied = 0, 0
	ns.leadTerm, ns.lcChecked = 0, 0
	ns.base, ns.baseTerm = 0, 0
	ns.terms = ns.terms[:0]
	if s := rs.Snapshot; s != nil {
		// The state machine starts from the snapshot: applying goes on
		// after its index.
		if err := c.checkSnapshot(now, id, *s); err != nil {
			return err
		}
		ns.base, ns.baseTerm, ns.applied = s.Index, s.Term, s.Index
	}
	for _, e := range rs.Entries {
		if err := c.registerLog(now, id, ns, e); err != nil {
			return err
		}
	}
	return nil
}

// checkSnapshot checks a snapshot node id holds: its (index, term) is the
// committed entry there, and its bytes equal every other snapshot seen at
// that index (State Machine Safety: the codec is deterministic, so equal
// states give equal bytes).
func (c *Checker) checkSnapshot(now int64, id raft.ID, s raft.Snapshot) error {
	if err := c.checkCommittedAt(now, StateMachineSafety, id, s.Index, s.Term, "snapshot"); err != nil {
		return err
	}
	h := fnv.New64a()
	h.Write(s.Data)
	f := snapFact{term: s.Term, hash: h.Sum64(), node: id}
	if seen, ok := c.snapHash[s.Index]; ok {
		if seen.term != f.term || seen.hash != f.hash {
			return violation(StateMachineSafety, now, "node %d's snapshot at index %d differs from node %d's (term %d vs %d, data hash %016x vs %016x)",
				id, s.Index, seen.node, s.Term, seen.term, f.hash, seen.hash)
		}
		return nil
	}
	c.snapHash[s.Index] = f
	return nil
}

// rebase moves a node's log mirror onto snapshot s (Fig. 13): the entries
// after its index stay if the entry there has its term, otherwise none.
func (ns *nodeState) rebase(s raft.Snapshot) {
	last := ns.base + uint64(len(ns.terms))
	t, ok := ns.baseTerm, s.Index == ns.base
	if s.Index > ns.base && s.Index <= last {
		t, ok = ns.terms[s.Index-ns.base-1], true
	}
	if ok && t == s.Term && s.Index >= ns.base {
		ns.terms = append([]uint64(nil), ns.terms[s.Index-ns.base:]...)
	} else {
		ns.terms = ns.terms[:0]
	}
	ns.base, ns.baseTerm = s.Index, s.Term
}

// OnPersistSnapshot observes a snapshot installed from the leader that a
// node hands to storage (a Ready's Snapshot), before the Ready's
// TruncateFrom and Entries (OnPersist).
func (c *Checker) OnPersistSnapshot(now int64, id raft.ID, s raft.Snapshot) error {
	if err := c.checkSnapshot(now, id, s); err != nil {
		return err
	}
	c.node(id).rebase(s)
	return nil
}

// OnCompact observes a snapshot a node took of its own state machine
// (raft.Node.Compact): the log entries it covers are dropped.
func (c *Checker) OnCompact(now int64, id raft.ID, s raft.Snapshot) error {
	ns := c.node(id)
	if s.Index > ns.applied {
		return violation(ApplyOrder, now, "node %d took a snapshot at %d but applied only %d", id, s.Index, ns.applied)
	}
	if err := c.checkSnapshot(now, id, s); err != nil {
		return err
	}
	ns.rebase(s)
	return nil
}

// OnRestore observes a node's state machine restored from snapshot s
// during its lifetime (InstallSnapshot): the apply order continues after
// s.Index, which must be above everything the node applied before;
// restoring an older snapshot rolls the state machine back (P18). The
// snapshot's index must also match what other nodes applied there.
func (c *Checker) OnRestore(now int64, id raft.ID, s raft.Snapshot) error {
	ns := c.node(id)
	if s.Index <= ns.applied {
		return violation(ApplyOrder, now, "node %d restored a snapshot at %d after applying %d (an older snapshot, P18)", id, s.Index, ns.applied)
	}
	if s.Index <= uint64(len(c.applied)) {
		if f := c.applied[s.Index-1]; f.term != s.Term {
			return violation(StateMachineSafety, now, "node %d restored a snapshot at (%d, t%d) but node %d applied (%d, t%d)", id, s.Index, s.Term, f.node, s.Index, f.term)
		}
	}
	ns.applied = s.Index
	return nil
}

// CheckConvergence checks that the given replicas, typically every live
// node at the end of a run, applied the same entries and reached the same
// state-machine hash.
func (c *Checker) CheckConvergence(now int64, replicas []Replica) error {
	for _, r := range replicas[min(1, len(replicas)):] {
		if r0 := replicas[0]; r.Applied != r0.Applied || r.Hash != r0.Hash {
			return violation(ReplicaConvergence, now, "node %d applied %d entries (hash %016x), node %d applied %d (hash %016x)",
				r.ID, r.Applied, r.Hash, r0.ID, r0.Applied, r0.Hash)
		}
	}
	return nil
}

// LeaderOf returns the node that led term, if any was observed.
func (c *Checker) LeaderOf(term uint64) (raft.ID, bool) {
	id, ok := c.leaderOf[term]
	return id, ok
}

// Committed returns the highest index known to be committed.
func (c *Checker) Committed() uint64 { return uint64(len(c.committed)) }
