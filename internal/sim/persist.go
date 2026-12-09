package sim

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// outMsg is a message of a Ready together with what the driver recorded
// about the log state it depends on when it took the Ready.
type outMsg struct {
	m raft.Message
	// matchTerm, for a successful MsgAppResp or a MsgSnapResp, is the term
	// of the sender's entry at m.MatchIndex when the Ready was taken (0 if
	// it is inside the compacted prefix). In the message's own
	// term that entry cannot change any more: a follower only truncates at
	// a conflict with its leader, and the entries it acknowledged in a term
	// match that term's leader.
	matchTerm uint64
	// grant, for a granted MsgVoteResp, is the voter's last log position
	// when it granted the vote (hasGrant false if the driver never saw the
	// grant).
	grant    logPos
	hasGrant bool
}

// outMessages pairs rd's messages with the log state they depend on, read
// from rn right after rn.Ready() returned rd.
func outMessages(rn *raft.Node, rd raft.Ready) []outMsg {
	out := make([]outMsg, len(rd.Messages))
	for i, m := range rd.Messages {
		out[i].m = m
		if (m.Type == raft.MsgAppResp && m.Success || m.Type == raft.MsgSnapResp) && m.MatchIndex > 0 {
			// If the entry is gone, the node has moved to a higher term,
			// which this Ready persists, or compacted it; the check then
			// needs no term.
			if t, ok := rn.LogTerm(m.MatchIndex); ok {
				out[i].matchTerm = t
			}
		}
	}
	return out
}

// logPos is a position in a log.
type logPos struct{ index, term uint64 }

// voteKey identifies one candidacy.
type voteKey struct {
	cand raft.ID
	term uint64
}

// grantKey identifies one node's vote in a term, within one lifetime.
type grantKey struct {
	voter       raft.ID
	incarnation uint64
	term        uint64
}

// persistChecker holds the two driver-level checks the simulator runs at
// the moment a message leaves its sender. Both are separate from the Fig. 3
// invariants (internal/sim/invariants), and the harness self-test reports
// what is caught with and without them (docs/PLAN.md §7.6).
//
//   - PersistenceOrdering (durability before send, docs/PLAN.md §4.5,
//     pitfall P20): the sender has no sync in progress, and everything the
//     message announces or acknowledges is already durable, compared by
//     (index, term) and not just by log length. A follower that truncates
//     at i and writes a new entry at i keeps its length, so a count alone
//     would accept an acknowledgment of the new entry while the durable log
//     still holds the old one.
//   - VoteUpToDate (§5.4.1, pitfall P4): a granted vote goes only to a
//     candidate whose announced last log position is at least as
//     up-to-date as the voter's log when it granted.
type persistChecker struct {
	// cands records the last log position each candidate announced in its
	// MsgVotes, to check the grants it receives. Only looked up by key.
	cands map[voteKey]logPos
	// grants records each voter's last log position at the moment it
	// granted its vote in a term (the first grant of a lifetime). Only
	// looked up by key.
	grants map[grantKey]logPos
}

func newPersistChecker() *persistChecker {
	return &persistChecker{cands: make(map[voteKey]logPos), grants: make(map[grantKey]logPos)}
}

// recordGrant records the voter's last log position when it granted its
// vote of k.term; a later grant to the same candidate in the same lifetime
// keeps the first position.
func (c *persistChecker) recordGrant(k grantKey, pos logPos) {
	if _, ok := c.grants[k]; !ok {
		c.grants[k] = pos
	}
}

// check runs both driver-level checks on m, sent from a node with storage
// st: PersistenceOrdering first, then VoteUpToDate.
func (c *persistChecker) check(st *storage.MemStorage, o outMsg) error {
	if err := c.checkDurable(st, o); err != nil {
		return err
	}
	return c.checkVoteUpToDate(o)
}

// checkDurable reports a PersistenceOrdering violation if m depends on
// state that is not durable. o.matchTerm is the outMsg's matchTerm.
//
//   - Every message: the durable currentTerm is at least m.Term (P2).
//   - A durable term above m.Term covers everything below: the node can
//     never vote, acknowledge or lead in m.Term again, and only a newer
//     leader's entries can have replaced what m refers to.
//   - MsgVote: the self-vote is durable (P1), and the durable entry at
//     LastLogIndex has term LastLogTerm, unless the durable log already
//     holds entries of m.Term (a leader of that term exists and the
//     candidacy is over, so the request can win nothing).
//   - Granted MsgVoteResp: the vote is durable (P1).
//   - MsgApp: the durable entries at PrevLogIndex and at every carried
//     index have the carried terms.
//   - Successful MsgAppResp and MsgSnapResp: the durable entry at
//     MatchIndex has matchTerm.
//   - MsgSnap: the snapshot it carries is durable.
//
// An index inside the durable snapshot's compacted prefix is covered: the
// snapshot holds only applied, so committed and durable, entries.
//
// Content is checked first, so a violation names what was not durable;
// then no sync may be pending at all.
func (c *persistChecker) checkDurable(st *storage.MemStorage, o outMsg) error {
	if err := c.content(st, o); err != nil {
		return err
	}
	if st.HasPending() {
		return persistViolation(o.m, "its Ready's sync has not completed")
	}
	return nil
}

// checkVoteUpToDate records the last position each MsgVote announces and
// reports a VoteUpToDate violation for a granted MsgVoteResp whose
// candidate's announced last position is not at least as up-to-date
// (§5.4.1) as the voter's log when it granted the vote. Not its durable
// log when the reply leaves: in between, the leader of the vote's term may
// have appended entries of any term to the voter, in the same Ready
// (regression seed vote-grant-vs-later-appends).
func (c *persistChecker) checkVoteUpToDate(o outMsg) error {
	m := o.m
	switch {
	case m.Type == raft.MsgVote:
		c.cands[voteKey{m.From, m.Term}] = logPos{m.LastLogIndex, m.LastLogTerm}
		return nil
	case m.Type != raft.MsgVoteResp || !m.VoteGranted:
		return nil
	}
	cand, ok := c.cands[voteKey{m.To, m.Term}]
	if !ok {
		return voteViolation(m, "granted a vote that node %d never requested", m.To)
	}
	if !o.hasGrant {
		return voteViolation(m, "granted a vote the driver never saw it grant")
	}
	if own := o.grant; !upToDate(cand, own) {
		return voteViolation(m, "candidate's last log (%d, t%d) is behind the voter's log (%d, t%d) when it granted", cand.index, cand.term, own.index, own.term)
	}
	return nil
}

func voteViolation(m raft.Message, format string, args ...any) error {
	return &invariants.Violation{Property: invariants.VoteUpToDate,
		Detail: fmt.Sprintf("node %d sent %v to %d in term %d: ", m.From, m.Type, m.To, m.Term) + fmt.Sprintf(format, args...)}
}

func persistViolation(m raft.Message, format string, args ...any) error {
	return &invariants.Violation{Property: invariants.PersistenceOrdering,
		Detail: fmt.Sprintf("node %d sent %v to %d in term %d: ", m.From, m.Type, m.To, m.Term) + fmt.Sprintf(format, args...)}
}

func (c *persistChecker) content(st *storage.MemStorage, o outMsg) error {
	m := o.m
	hs := st.DurableHardState()
	if hs.Term < m.Term {
		return persistViolation(m, "durable term is only %d (P2)", hs.Term)
	}
	if hs.Term > m.Term {
		return nil
	}
	switch m.Type {
	case raft.MsgVote:
		if hs.Vote != m.From {
			return persistViolation(m, "durable vote is %d, not itself (P1)", hs.Vote)
		}
		if last, _ := st.DurableTerm(st.DurableLastIndex()); last == m.Term {
			return nil // a leader of m.Term replaced our log: the candidacy is over
		}
		if err := durableAt(st, m, "announced last log", m.LastLogIndex, m.LastLogTerm); err != nil {
			return err
		}
	case raft.MsgVoteResp:
		if !m.VoteGranted {
			return nil
		}
		if hs.Vote != m.To {
			return persistViolation(m, "granted a vote but the durable vote is %d (P1)", hs.Vote)
		}
	case raft.MsgApp:
		if err := durableAt(st, m, "prevLog", m.PrevLogIndex, m.PrevLogTerm); err != nil {
			return err
		}
		for _, e := range m.Entries {
			if err := durableAt(st, m, "entry", e.Index, e.Term); err != nil {
				return err
			}
		}
	case raft.MsgAppResp, raft.MsgSnapResp:
		if m.Success || m.Type == raft.MsgSnapResp && m.MatchIndex > 0 {
			if err := durableAt(st, m, "acknowledged", m.MatchIndex, o.matchTerm); err != nil {
				return err
			}
		}
	case raft.MsgSnap:
		if err := durableAt(st, m, "snapshot", m.Snapshot.Index, m.Snapshot.Term); err != nil {
			return err
		}
	}
	return nil
}

// durableAt checks that the durable log holds (index, term); an index
// inside the durable snapshot's compacted prefix is covered by it.
func durableAt(st *storage.MemStorage, m raft.Message, what string, index, term uint64) error {
	if si, _ := st.DurableSnapshot(); index < si {
		return nil
	}
	got, ok := st.DurableTerm(index)
	if !ok {
		return persistViolation(m, "%s (%d, t%d) but only %d entries are durable", what, index, term, st.DurableLastIndex())
	}
	if got != term {
		return persistViolation(m, "%s (%d, t%d) but the durable entry at %d has term %d", what, index, term, index, got)
	}
	return nil
}

// upToDate reports whether a log ending at a is at least as up-to-date as
// one ending at b (§5.4.1).
func upToDate(a, b logPos) bool {
	if a.term != b.term {
		return a.term > b.term
	}
	return a.index >= b.index
}
