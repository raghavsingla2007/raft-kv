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
	// matchTerm, for a successful MsgAppResp, is the term of the sender's
	// entry at m.MatchIndex when the Ready was taken. In the message's own
	// term that entry cannot change any more: a follower only truncates at
	// a conflict with its leader, and the entries it acknowledged in a term
	// match that term's leader.
	matchTerm uint64
}

// outMessages pairs rd's messages with the log state they depend on, read
// from rn right after rn.Ready() returned rd.
func outMessages(rn *raft.Node, rd raft.Ready) []outMsg {
	out := make([]outMsg, len(rd.Messages))
	for i, m := range rd.Messages {
		out[i].m = m
		if m.Type == raft.MsgAppResp && m.Success && m.MatchIndex > 0 {
			// If the entry is gone, the node has moved to a higher term,
			// which this Ready persists; the check then needs no term.
			if ents, err := rn.Entries(m.MatchIndex, m.MatchIndex+1); err == nil {
				out[i].matchTerm = ents[0].Term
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

// persistChecker checks the driver contract at the moment a message leaves
// its sender (docs/PLAN.md §4.5 persistence ordering, pitfall P20): the
// sender has no sync in progress, and everything the message announces or
// acknowledges is already durable, compared by (index, term) and not just
// by log length. A follower that truncates at i and writes a new entry at i
// keeps its length, so a count alone would accept an acknowledgment of the
// new entry while the durable log still holds the old one.
type persistChecker struct {
	// cands records the last log position each candidate announced in its
	// MsgVotes, to check the grants it receives. Only looked up by key.
	cands map[voteKey]logPos
}

func newPersistChecker() *persistChecker {
	return &persistChecker{cands: make(map[voteKey]logPos)}
}

// check reports a PersistenceOrdering violation if m, sent from a node with
// storage st, depends on state that is not durable. matchTerm is the
// outMsg's matchTerm.
//
//   - Every message: the durable currentTerm is at least m.Term (P2).
//   - A durable term above m.Term covers everything below: the node can
//     never vote, acknowledge or lead in m.Term again, and only a newer
//     leader's entries can have replaced what m refers to.
//   - MsgVote: the self-vote is durable (P1), and the durable entry at
//     LastLogIndex has term LastLogTerm, unless the durable log already
//     holds entries of m.Term (a leader of that term exists and the
//     candidacy is over, so the request can win nothing).
//   - Granted MsgVoteResp: the vote is durable (P1), and the candidate's
//     announced last position is at least as up-to-date (§5.4.1) as the
//     voter's durable log without the entries of m.Term (those can only
//     have arrived from that term's leader after the grant).
//   - MsgApp: the durable entries at PrevLogIndex and at every carried
//     index have the carried terms.
//   - Successful MsgAppResp: the durable entry at MatchIndex has matchTerm.
//
// Content is checked first, so a violation names what was not durable;
// then no sync may be pending at all.
func (c *persistChecker) check(st *storage.MemStorage, m raft.Message, matchTerm uint64) error {
	if m.Type == raft.MsgVote {
		c.cands[voteKey{m.From, m.Term}] = logPos{m.LastLogIndex, m.LastLogTerm}
	}
	if err := c.content(st, m, matchTerm); err != nil {
		return err
	}
	if st.HasPending() {
		return persistViolation(m, "its Ready's sync has not completed")
	}
	return nil
}

func persistViolation(m raft.Message, format string, args ...any) error {
	return &invariants.Violation{Property: invariants.PersistenceOrdering,
		Detail: fmt.Sprintf("node %d sent %v to %d in term %d: ", m.From, m.Type, m.To, m.Term) + fmt.Sprintf(format, args...)}
}

func (c *persistChecker) content(st *storage.MemStorage, m raft.Message, matchTerm uint64) error {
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
		cand, ok := c.cands[voteKey{m.To, m.Term}]
		if !ok {
			return persistViolation(m, "granted a vote that node %d never requested", m.To)
		}
		if own := lastTermBefore(st, m.Term); !upToDate(cand, own) {
			return persistViolation(m, "candidate's last log (%d, t%d) is behind the durable log's (%d, t%d)", cand.index, cand.term, own.index, own.term)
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
	case raft.MsgAppResp:
		if m.Success {
			if err := durableAt(st, m, "acknowledged", m.MatchIndex, matchTerm); err != nil {
				return err
			}
		}
	}
	return nil
}

// durableAt checks that the durable log holds (index, term).
func durableAt(st *storage.MemStorage, m raft.Message, what string, index, term uint64) error {
	got, ok := st.DurableTerm(index)
	if !ok {
		return persistViolation(m, "%s (%d, t%d) but only %d entries are durable", what, index, term, st.DurableLastIndex())
	}
	if got != term {
		return persistViolation(m, "%s (%d, t%d) but the durable entry at %d has term %d", what, index, term, index, got)
	}
	return nil
}

// lastTermBefore returns the last durable position whose term is below
// term (index 0 if there is none).
func lastTermBefore(st *storage.MemStorage, term uint64) logPos {
	for i := st.DurableLastIndex(); i > 0; i-- {
		if t, _ := st.DurableTerm(i); t < term {
			return logPos{i, t}
		}
	}
	return logPos{}
}

// upToDate reports whether a log ending at a is at least as up-to-date as
// one ending at b (§5.4.1).
func upToDate(a, b logPos) bool {
	if a.term != b.term {
		return a.term > b.term
	}
	return a.index >= b.index
}
