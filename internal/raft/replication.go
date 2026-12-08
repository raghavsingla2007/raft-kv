package raft

import (
	"fmt"
	"slices"
)

// progress is the leader's view of one peer: Fig. 2 nextIndex[] and
// matchIndex[], plus the flow-control state of the single batch in flight
// (§4.5 of the plan: no pipelining in the core path).
type progress struct {
	// match is the highest index known to be replicated on the peer. It
	// only grows within a term and comes from the index echoed by a
	// success reply, never from the leader's log length (pitfall P7).
	match uint64
	// next is the index of the next entry to send. It never drops below
	// match+1.
	next uint64
	// inflight is true while an append carrying entries is unanswered.
	// Only one such batch is sent at a time; a lost batch is resent by the
	// next heartbeat.
	inflight bool
}

// resetProgress reinitializes the leader state after an election (Fig. 2,
// "Volatile state on leaders"): nextIndex = lastIndex+1, matchIndex = 0.
func (n *Node) resetProgress() {
	n.prs = make([]progress, len(n.peers))
	for i := range n.prs {
		n.prs[i] = progress{next: n.log.lastIndex() + 1}
	}
}

// bcastAppend sends an append to every peer (§5.3). It is also the
// heartbeat: heartbeats are ordinary MsgApps that carry whatever entries the
// peer still lacks, so they double as retransmission (pitfall P12).
func (n *Node) bcastAppend() {
	for i, p := range n.peers {
		if p != n.id {
			n.sendAppend(i)
		}
	}
}

// sendAppend sends peer i the entries [next, next+MaxEntriesPerMsg) after
// the consistency-check point (next-1, term). An append that carries
// entries marks the batch in flight.
func (n *Node) sendAppend(i int) {
	pr := &n.prs[i]
	prev := pr.next - 1
	prevTerm, ok := n.log.term(prev)
	if !ok {
		panic(fmt.Sprintf("raft: invariant violated: no term for prevLogIndex %d (log [%d,%d])", prev, n.log.firstIndex(), n.log.lastIndex()))
	}
	var ents []Entry
	if hi := min(n.log.lastIndex(), prev+uint64(n.cfg.MaxEntriesPerMsg)); hi >= pr.next {
		// A copy: the message may outlive a later truncation of our log
		// (after stepping down), and must not alias its backing array.
		ents = slices.Clone(n.log.slice(pr.next, hi+1))
		pr.inflight = true
	}
	n.send(Message{
		Type:         MsgApp,
		To:           n.peers[i],
		PrevLogIndex: prev,
		PrevLogTerm:  prevTerm,
		Entries:      ents,
		LeaderCommit: n.commit,
	})
}

// sendToIdle sends new entries to every peer that has no batch in flight.
// Peers with a batch in flight get the rest when it is acknowledged or on
// the next heartbeat.
func (n *Node) sendToIdle() {
	for i, p := range n.peers {
		if p != n.id && !n.prs[i].inflight && n.prs[i].next <= n.log.lastIndex() {
			n.sendAppend(i)
		}
	}
}

// validateApp checks that a MsgApp is well formed: its entries directly
// follow PrevLogIndex, and their terms never decrease, start at or above
// PrevLogTerm and do not exceed the message's term.
func validateApp(m Message) error {
	prevTerm := m.PrevLogTerm
	for j, e := range m.Entries {
		if want := m.PrevLogIndex + 1 + uint64(j); e.Index != want {
			return fmt.Errorf("raft: MsgApp entry %d has index %d, want %d", j, e.Index, want)
		}
		if e.Term < prevTerm || e.Term > m.Term {
			return fmt.Errorf("raft: MsgApp entry %d has term %d outside [%d,%d]", e.Index, e.Term, prevTerm, m.Term)
		}
		prevTerm = e.Term
	}
	return nil
}

// handleApp processes a MsgApp from the leader of the current term (Fig. 2
// AppendEntries receiver implementation, §5.3).
func (n *Node) handleApp(m Message) {
	switch n.role {
	case RoleLeader:
		panic(fmt.Sprintf("raft: invariant violated: node %d is leader of term %d and got MsgApp from leader %d", n.id, n.term, m.From))
	case RoleCandidate:
		// §5.2: a candidate that hears from a leader of its own term
		// returns to follower.
		n.becomeFollower(m.Term, m.From)
	}
	n.lead = m.From
	// Fig. 2, Followers rule 2: a valid MsgApp from the current leader
	// resets the election timer.
	n.resetElectionTimer()

	// Fig. 2 AppendEntries rule 2: reject if the log has no entry at
	// prevLogIndex whose term matches prevLogTerm. Heartbeats take the same
	// check (pitfall P12).
	if t, ok := n.log.term(m.PrevLogIndex); !ok || t != m.PrevLogTerm {
		n.send(Message{Type: MsgAppResp, To: m.From, Success: false})
		return
	}

	// Fig. 2 AppendEntries rules 3 and 4: truncate only from the first
	// entry that conflicts (same index, different term), then append what
	// is new. Entries that already match are kept as they are, so a stale
	// or reordered MsgApp can never shorten the log (pitfall P8).
	for j, e := range m.Entries {
		if e.Index > n.log.lastIndex() {
			n.log.append(m.Entries[j:]...)
			break
		}
		if t, _ := n.log.term(e.Index); t != e.Term {
			if e.Index <= n.commit {
				panic(fmt.Sprintf("raft: invariant violated: node %d would truncate committed entry %d (commit %d)", n.id, e.Index, n.commit))
			}
			n.log.truncateFrom(e.Index)
			n.log.append(m.Entries[j:]...)
			break
		}
	}

	// MatchIndex echoes the request, never our log length: entries past it
	// may not match the leader's (pitfall P7).
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, MatchIndex: m.PrevLogIndex + uint64(len(m.Entries))})
}

// handleAppResp processes a MsgAppResp of the current term. Replies from
// earlier terms never get here (stepTerm drops them, pitfall P7).
func (n *Node) handleAppResp(m Message) error {
	if n.role != RoleLeader {
		return nil
	}
	i, _ := n.peerIndex(m.From)
	pr := &n.prs[i]
	if m.Success {
		if m.MatchIndex > n.log.lastIndex() {
			return fmt.Errorf("raft: MsgAppResp from %d acknowledges index %d beyond last index %d", m.From, m.MatchIndex, n.log.lastIndex())
		}
		if m.MatchIndex <= pr.match {
			return nil // duplicate or reordered reply: nothing new (P7)
		}
		pr.match = m.MatchIndex
		pr.next = max(pr.next, pr.match+1)
		// One batch at a time: the next one leaves as soon as the previous
		// one is acknowledged.
		if pr.next <= n.log.lastIndex() {
			n.sendAppend(i)
		} else {
			pr.inflight = false
		}
		return nil
	}
	// Rejected: back up one entry (§5.3) and try again, but never below
	// match+1, which a stale reply must not undo (P7).
	pr.next = max(pr.match+1, pr.next-1)
	n.sendAppend(i)
	return nil
}
