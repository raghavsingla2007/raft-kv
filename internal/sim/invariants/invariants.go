// Package invariants checks Raft safety properties after every simulator
// step (docs/PLAN.md §7.5). Checks are incremental: each call looks only at
// what the step changed.
//
// Implemented so far:
//   - Election Safety (§5.2): at most one leader per term, over the whole run.
//   - Vote uniqueness: per (voter, term), every MsgVoteResp{granted} that was
//     actually sent names the same candidate, across restarts too.
//   - Term monotonicity: within a node's lifetime currentTerm never
//     decreases; after a restart the durable term is at least the highest
//     term the node ever put in a sent message.
//
// The log-based properties (Log Matching, Leader Append-Only, Leader
// Completeness, State Machine Safety) arrive with replication in chunk 2.
package invariants

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// Property names, as reported in violations and repro lines.
const (
	ElectionSafety   = "ElectionSafety"
	VoteUniqueness   = "VoteUniqueness"
	TermMonotonicity = "TermMonotonicity"
	// PersistenceOrdering is reported by the simulator's driver when a
	// message leaves before the state it depends on is durable (P20).
	PersistenceOrdering = "PersistenceOrdering"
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

type voteKey struct {
	voter raft.ID
	term  uint64
}

// Checker accumulates the global history the properties need. Lookups use
// maps, but nothing ranges over them, so results are deterministic.
type Checker struct {
	leaderOf map[uint64]raft.ID   // term -> the node that led it
	grantTo  map[voteKey]raft.ID  // (voter, term) -> candidate granted
	sentTerm map[raft.ID]uint64   // highest term the node put in a sent message
	lifeTerm map[raft.ID]uint64   // highest term seen in the node's current lifetime
	known    map[raft.ID]struct{} // valid node IDs
}

// New returns a checker for a cluster with the given node IDs.
func New(ids []raft.ID) *Checker {
	c := &Checker{
		leaderOf: make(map[uint64]raft.ID),
		grantTo:  make(map[voteKey]raft.ID),
		sentTerm: make(map[raft.ID]uint64),
		lifeTerm: make(map[raft.ID]uint64),
		known:    make(map[raft.ID]struct{}),
	}
	for _, id := range ids {
		c.known[id] = struct{}{}
	}
	return c
}

func (c *Checker) checkKnown(id raft.ID) {
	if _, ok := c.known[id]; !ok {
		panic(fmt.Sprintf("invariants: unknown node %d", id))
	}
}

// OnSend observes a message at the moment it leaves its sender, i.e. after
// the Ready that produced it was durable.
func (c *Checker) OnSend(now int64, m raft.Message) error {
	c.checkKnown(m.From)
	c.sentTerm[m.From] = max(c.sentTerm[m.From], m.Term)
	if m.Type == raft.MsgVoteResp && m.VoteGranted {
		k := voteKey{voter: m.From, term: m.Term}
		if prev, ok := c.grantTo[k]; ok && prev != m.To {
			return &Violation{Property: VoteUniqueness, Time: now,
				Detail: fmt.Sprintf("node %d granted its term-%d vote to both %d and %d", m.From, m.Term, prev, m.To)}
		}
		c.grantTo[k] = m.To
	}
	return nil
}

// AfterStep observes node st.ID after a step that may have changed it.
func (c *Checker) AfterStep(now int64, st raft.Status) error {
	c.checkKnown(st.ID)
	if st.Term < c.lifeTerm[st.ID] {
		return &Violation{Property: TermMonotonicity, Time: now,
			Detail: fmt.Sprintf("node %d's term went from %d to %d", st.ID, c.lifeTerm[st.ID], st.Term)}
	}
	c.lifeTerm[st.ID] = st.Term
	if st.Role == raft.RoleLeader {
		if prev, ok := c.leaderOf[st.Term]; ok && prev != st.ID {
			return &Violation{Property: ElectionSafety, Time: now,
				Detail: fmt.Sprintf("nodes %d and %d both led term %d", prev, st.ID, st.Term)}
		}
		c.leaderOf[st.Term] = st.ID
	}
	return nil
}

// OnRestart observes a node restarting from durable state. A term that only
// existed in memory and was never sent may be lost in a crash; a term that
// was sent may not.
func (c *Checker) OnRestart(now int64, id raft.ID, durable raft.HardState) error {
	c.checkKnown(id)
	if durable.Term < c.sentTerm[id] {
		return &Violation{Property: TermMonotonicity, Time: now,
			Detail: fmt.Sprintf("node %d restarted with term %d after sending messages in term %d", id, durable.Term, c.sentTerm[id])}
	}
	c.lifeTerm[id] = durable.Term
	return nil
}

// LeaderOf returns the node that led term, if any was observed.
func (c *Checker) LeaderOf(term uint64) (raft.ID, bool) {
	id, ok := c.leaderOf[term]
	return id, ok
}
