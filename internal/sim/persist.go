package sim

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// checkDurableBeforeSend checks the driver contract at the moment m leaves
// its sender (docs/PLAN.md §4.5 persistence ordering, pitfall P20): the
// sender has no sync in progress, and everything m depends on is already
// durable in st.
//
//   - Every message: the durable currentTerm is at least m.Term (P2).
//   - MsgVote and a granted MsgVoteResp: the vote is durable (P1). A durable
//     term above m.Term also suffices, since the node can never vote in
//     m.Term again.
//   - MsgApp and a successful MsgAppResp: the entries up to
//     PrevLogIndex+len(Entries), resp. MatchIndex, are durable. Again a
//     higher durable term suffices: only a newer leader's entries can have
//     replaced them.
func checkDurableBeforeSend(st *storage.MemStorage, m raft.Message) error {
	fail := func(format string, args ...any) error {
		return &invariants.Violation{Property: invariants.PersistenceOrdering,
			Detail: fmt.Sprintf("node %d sent %v to %d in term %d: ", m.From, m.Type, m.To, m.Term) + fmt.Sprintf(format, args...)}
	}
	if st.HasPending() {
		return fail("its Ready's sync has not completed")
	}
	hs := st.DurableHardState()
	if hs.Term < m.Term {
		return fail("durable term is only %d (P2)", hs.Term)
	}
	if hs.Term > m.Term {
		return nil
	}
	switch m.Type {
	case raft.MsgVote:
		if hs.Vote != m.From {
			return fail("durable vote is %d, not itself (P1)", hs.Vote)
		}
	case raft.MsgVoteResp:
		if m.VoteGranted && hs.Vote != m.To {
			return fail("granted a vote but the durable vote is %d (P1)", hs.Vote)
		}
	case raft.MsgApp:
		if last := m.PrevLogIndex + uint64(len(m.Entries)); st.DurableLastIndex() < last {
			return fail("entries up to %d but only %d are durable", last, st.DurableLastIndex())
		}
	case raft.MsgAppResp:
		if m.Success && st.DurableLastIndex() < m.MatchIndex {
			return fail("acknowledged index %d but only %d entries are durable", m.MatchIndex, st.DurableLastIndex())
		}
	}
	return nil
}
