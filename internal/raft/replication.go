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
	// Only one such batch is sent at a time. Heartbeats sent meanwhile carry
	// no entries; the batch is resent after ResendTicks without its reply,
	// or at once after a reject.
	inflight bool
	// inflightEnd is the last index of the batch in flight: a success reply
	// with matchIndex >= inflightEnd acknowledges it.
	inflightEnd uint64
	// inflightTicks counts the ticks since the batch in flight was sent.
	inflightTicks int
	// rejectResent is set once a reject of the probe at prevLogIndex
	// rejectResentAt has triggered a resend. Later rejects of that probe
	// (duplicated copies, or rejects of heartbeats at the same point)
	// trigger none, so one probe causes at most one resend; the resend
	// timer retries after that. Without the cap, a reject that cannot move
	// nextIndex back (the follower lacks an entry it acknowledged, which
	// only a disk that loses fsynced data produces) answered every copy
	// with a new append, and duplication made the messages in flight grow
	// exponentially (a message storm).
	rejectResent   bool
	rejectResentAt uint64
}

// resetProgress reinitializes the leader state after an election (Fig. 2,
// "Volatile state on leaders"): nextIndex = lastIndex+1, matchIndex = 0.
// The leader's own slot tracks what it has durably persisted (§4.5 of the
// plan): it counts toward a majority only for those entries.
func (n *Node) resetProgress() {
	n.prs = make([]progress, len(n.peers))
	for i := range n.prs {
		n.prs[i] = progress{next: n.log.lastIndex() + 1}
	}
	n.prs[n.selfIndex()].match = n.log.stableTo
}

// selfIndex is this node's position in the sorted peer list.
func (n *Node) selfIndex() int {
	i, _ := n.peerIndex(n.id)
	return i
}

// maybeCommit advances commitIndex on the leader (Fig. 2, Leaders rule 4,
// §5.4.2): to the largest N such that a majority has matchIndex >= N and
// log[N].term == currentTerm. Entries of earlier terms are never committed
// by counting replicas; they commit only indirectly, when an entry of the
// current term after them commits (Fig. 8, pitfall P3).
func (n *Node) maybeCommit() {
	matches := make([]uint64, len(n.prs))
	for i, pr := range n.prs {
		matches[i] = pr.match
	}
	slices.Sort(matches)
	// At least quorum() nodes have match >= this value.
	N := matches[len(matches)-n.quorum()]
	if N <= n.commit {
		return
	}
	// §5.4.2: only commit entries from the current term by counting
	// replicas.
	if t, _ := n.log.term(N); t == n.term || n.cfg.Bugs.commitOldTerm() {
		n.commit = N
	}
}

// selfPersisted records, on the leader, that its log is durable up to
// stableTo, which may complete a majority.
func (n *Node) selfPersisted() {
	if n.role != RoleLeader {
		return
	}
	self := &n.prs[n.selfIndex()]
	if n.log.stableTo > self.match {
		self.match = n.log.stableTo
		n.maybeCommit()
	}
}

// bcastHeartbeat sends the heartbeat to every peer (§5.2). Heartbeats are
// ordinary MsgApps (pitfall P12): a peer with no batch in flight gets the
// entries it still lacks, so the heartbeat starts replication after a
// reply was lost; a peer with a batch in flight gets an empty MsgApp, and
// the batch itself is resent only after ResendTicks (tickHeartbeat), so a
// large batch is not sent again on every heartbeat.
func (n *Node) bcastHeartbeat() {
	for i, p := range n.peers {
		if p == n.id {
			continue
		}
		if n.prs[i].inflight {
			n.sendEmptyAppend(i)
		} else {
			n.sendAppend(i)
		}
	}
}

// sendAppend sends peer i the entries [next, next+MaxEntriesPerMsg) after
// the consistency-check point (next-1, term). An append that carries
// entries marks the batch in flight and restarts its resend timer.
func (n *Node) sendAppend(i int) {
	pr := &n.prs[i]
	if pr.next <= n.log.snapIndex {
		// The entries the peer needs next are compacted: send the
		// snapshot instead (§7).
		n.sendSnapshot(i)
		return
	}
	var ents []Entry
	if hi := min(n.log.lastIndex(), pr.next-1+uint64(n.cfg.MaxEntriesPerMsg)); hi >= pr.next {
		// A copy: the message may outlive a later truncation of our log
		// (after stepping down), and must not alias its backing array.
		ents = slices.Clone(n.log.slice(pr.next, hi+1))
		pr.inflight = true
		pr.inflightEnd = hi
		pr.inflightTicks = 0
	}
	n.sendAppendWith(i, ents)
}

// sendEmptyAppend sends peer i a MsgApp without entries at (next-1, term).
func (n *Node) sendEmptyAppend(i int) { n.sendAppendWith(i, nil) }

func (n *Node) sendAppendWith(i int, ents []Entry) {
	prev := n.prs[i].next - 1
	if prev < n.log.snapIndex {
		// Only a heartbeat to a peer waiting for a snapshot gets here
		// (sendAppend sends the snapshot itself): it probes at the
		// snapshot's index, the oldest position the leader still knows
		// the term of. A reject of it does not answer the current probe
		// and is ignored; a success means the peer has caught up.
		prev = n.log.snapIndex
	}
	prevTerm, ok := n.log.term(prev)
	if !ok {
		panic(fmt.Sprintf("raft: invariant violated: no term for prevLogIndex %d (log [%d,%d])", prev, n.log.firstIndex(), n.log.lastIndex()))
	}
	n.send(Message{
		Type:         MsgApp,
		To:           n.peers[i],
		PrevLogIndex: prev,
		PrevLogTerm:  prevTerm,
		Entries:      ents,
		LeaderCommit: n.commit,
		Context:      n.newestReadCtx(),
	})
}

// sendSnapshot sends peer i the leader's newest snapshot (InstallSnapshot,
// Fig. 13, in one message) and marks it in flight like a batch: until it
// is acknowledged, heartbeats carry no entries, and it is sent again after
// ResendTicks without a reply.
func (n *Node) sendSnapshot(i int) {
	pr := &n.prs[i]
	s := *n.log.snapshot
	pr.inflight, pr.inflightEnd, pr.inflightTicks = true, s.Index, 0
	n.send(Message{Type: MsgSnap, To: n.peers[i], Snapshot: &s, Context: n.newestReadCtx()})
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

	prev, prevTerm, ents := m.PrevLogIndex, m.PrevLogTerm, m.Entries
	if prev < n.log.snapIndex {
		// The consistency point is inside our snapshot: the entries up to
		// its index are committed, so they match the leader's (§5.4,
		// Leader Completeness). Skip the part of the message the snapshot
		// covers and check the rest from the snapshot's index on.
		skip := n.log.snapIndex - prev
		if uint64(len(ents)) >= skip {
			if e := ents[skip-1]; e.Term != n.log.snapTerm {
				panic(fmt.Sprintf("raft: invariant violated: node %d's snapshot covers (%d, t%d) but leader %d sent (%d, t%d)",
					n.id, n.log.snapIndex, n.log.snapTerm, m.From, e.Index, e.Term))
			}
			ents = ents[skip:]
		} else {
			ents = nil
		}
		prev, prevTerm = n.log.snapIndex, n.log.snapTerm
	}

	// Fig. 2 AppendEntries rule 2: reject if the log has no entry at
	// prevLogIndex whose term matches prevLogTerm. Heartbeats take the same
	// check (pitfall P12).
	//
	// Fast backup (end of §5.3): the reject says where the leader should
	// look next, so repairing a log takes one round trip per conflicting
	// term instead of one per entry.
	if prev > n.log.lastIndex() {
		// Our log is too short: resume right after our last entry.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: false, RejectIndex: m.PrevLogIndex,
			ConflictIndex: n.log.lastIndex() + 1, Context: m.Context})
		return
	}
	if t, _ := n.log.term(prev); t != prevTerm {
		// Report the conflicting term and the first index we hold of it.
		n.send(Message{Type: MsgAppResp, To: m.From, Success: false, RejectIndex: m.PrevLogIndex,
			ConflictTerm: t, ConflictIndex: n.log.firstIndexOfTerm(t, prev), Context: m.Context})
		return
	}

	// Fig. 2 AppendEntries rules 3 and 4: truncate only from the first
	// entry that conflicts (same index, different term), then append what
	// is new. Entries that already match are kept as they are, so a stale
	// or reordered MsgApp can never shorten the log (pitfall P8).
	if n.cfg.Bugs.alwaysTruncate() && len(ents) > 0 && prev < n.log.lastIndex() {
		// raftbugs only: drop everything after PrevLogIndex (P8).
		n.truncateAndAppend(ents)
		ents = nil
	}
	for j, e := range ents {
		if e.Index > n.log.lastIndex() {
			n.log.append(ents[j:]...)
			break
		}
		if t, _ := n.log.term(e.Index); t != e.Term {
			n.truncateAndAppend(ents[j:])
			break
		}
	}

	// Fig. 2 AppendEntries rule 5: commitIndex = min(leaderCommit, index of
	// last new entry). Entries past the last new one may still conflict
	// with the leader's log, so leaderCommit alone is not safe (pitfall P9).
	// commitIndex never decreases.
	lastNew := m.PrevLogIndex + uint64(len(m.Entries))
	n.commit = max(n.commit, min(m.LeaderCommit, lastNew))

	// MatchIndex echoes the request, never our log length: entries past it
	// may not match the leader's (pitfall P7).
	// Context echoes the request's ReadIndex context (§6.4 of the thesis).
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, MatchIndex: lastNew, Context: m.Context})
}

// handleSnap processes a MsgSnap from the leader of the current term
// (InstallSnapshot, Fig. 13, docs/PLAN.md §6). A snapshot at or below the
// commit index is old (delayed, duplicated or resent after the follower
// caught up): installing it would roll the state machine back, so it is
// ignored and answered with the commit index (P18). Otherwise the
// follower keeps the log after the snapshot's index if it holds that
// entry with the snapshot's term (rule 6), else discards its log (rule
// 7), and hands the snapshot to the driver in its next Ready, which
// persists it and restores the state machine from it; the reply leaves
// in that Ready, after the snapshot is durable.
func (n *Node) handleSnap(m Message) {
	switch n.role {
	case RoleLeader:
		panic(fmt.Sprintf("raft: invariant violated: node %d is leader of term %d and got MsgSnap from leader %d", n.id, n.term, m.From))
	case RoleCandidate:
		n.becomeFollower(m.Term, m.From)
	}
	n.lead = m.From
	// Fig. 2, Followers rule 2 (and §7): the current leader resets the
	// election timer.
	n.resetElectionTimer()
	s := *m.Snapshot
	if s.Index <= n.commit {
		if !n.cfg.Bugs.installOlderSnapshot() {
			// P18: everything the snapshot holds is already committed
			// here, and committed entries match the leader's.
			n.send(Message{Type: MsgSnapResp, To: m.From, MatchIndex: n.commit, Context: m.Context})
			return
		}
		// raftbugs only: install it anyway; commitIndex and the state
		// machine go back to the snapshot (P18).
		n.commit = s.Index
	}
	n.log.restore(s)
	n.commit = max(n.commit, s.Index)
	n.pendingSnap = &s
	n.send(Message{Type: MsgSnapResp, To: m.From, MatchIndex: s.Index, Context: m.Context})
}

// handleSnapResp processes a MsgSnapResp of the current term: the
// follower holds everything up to MatchIndex (its snapshot, or its commit
// index if it ignored an old snapshot). Replies from earlier terms never
// get here (stepTerm drops them, pitfall P7).
func (n *Node) handleSnapResp(m Message) error {
	if n.role != RoleLeader {
		return nil
	}
	if m.Context != 0 {
		n.readAck(m.From, m.Context)
	}
	if m.MatchIndex > n.log.lastIndex() {
		return fmt.Errorf("raft: MsgSnapResp from %d acknowledges index %d beyond last index %d", m.From, m.MatchIndex, n.log.lastIndex())
	}
	i, _ := n.peerIndex(m.From)
	pr := &n.prs[i]
	if m.MatchIndex > pr.match {
		pr.match = m.MatchIndex
		pr.next = max(pr.next, pr.match+1)
		pr.rejectResent = false
		n.maybeCommit()
	}
	if !pr.inflight || pr.match < pr.inflightEnd {
		return nil
	}
	pr.inflight = false
	if pr.next <= n.log.lastIndex() {
		n.sendAppend(i)
	}
	return nil
}

// truncateAndAppend replaces the log from ents[0].Index on with ents. A
// committed entry is never truncated.
func (n *Node) truncateAndAppend(ents []Entry) {
	if i := ents[0].Index; i <= n.commit {
		panic(fmt.Sprintf("raft: invariant violated: node %d would truncate committed entry %d (commit %d)", n.id, i, n.commit))
	}
	n.log.truncateFrom(ents[0].Index)
	n.log.append(ents...)
}

// handleAppResp processes a MsgAppResp of the current term. Replies from
// earlier terms never get here (stepTerm drops them, pitfall P7).
func (n *Node) handleAppResp(m Message) error {
	if n.role != RoleLeader {
		return nil
	}
	// Any reply of the current term, success or reject, shows that the
	// follower still accepts this leader: it confirms the pending reads up
	// to its context (ReadIndex, [Thesis] §6.4).
	if m.Context != 0 {
		n.readAck(m.From, m.Context)
	}
	i, _ := n.peerIndex(m.From)
	pr := &n.prs[i]
	if m.Success {
		if m.MatchIndex > n.log.lastIndex() {
			return fmt.Errorf("raft: MsgAppResp from %d acknowledges index %d beyond last index %d", m.From, m.MatchIndex, n.log.lastIndex())
		}
		if m.MatchIndex <= pr.match && !n.cfg.Bugs.acceptStaleReplies() {
			return nil // duplicate or reordered reply: nothing new (P7)
		}
		pr.match = m.MatchIndex
		pr.next = max(pr.next, pr.match+1)
		pr.rejectResent = false
		n.maybeCommit()
		if pr.inflight && pr.match < pr.inflightEnd {
			// A heartbeat's reply (or an older batch's): the batch in
			// flight is still unanswered, and resending it now would undo
			// the point of waiting for its reply.
			return nil
		}
		// One batch at a time: the next one leaves as soon as the previous
		// one is acknowledged.
		pr.inflight = false
		if pr.next <= n.log.lastIndex() {
			n.sendAppend(i)
		}
		return nil
	}
	// A reject counts only if it answers the current probe: it rejects the
	// append at nextIndex-1 and carries a conflict position. A reordered or
	// duplicated reject of an earlier probe, or the reply to an append we
	// sent in an earlier term (it carries no conflict position, only the
	// sender's term), is stale: acting on it would move nextIndex back for
	// nothing, down to matchIndex+1, which is 1 for a new leader (P7).
	if (m.ConflictIndex == 0 || m.RejectIndex != pr.next-1) && !n.cfg.Bugs.acceptStaleReplies() {
		return nil
	}
	// At most one resend per probe: a reject that moves nextIndex back
	// makes its duplicates stale (the check above), but one that cannot
	// (nextIndex is already matchIndex+1) leaves them current, and each
	// copy would send another append.
	if pr.rejectResent && pr.rejectResentAt == m.RejectIndex && !n.cfg.Bugs.acceptStaleReplies() {
		return nil
	}
	// Rejected: move nextIndex back with fast backup (end of §5.3) and try
	// again at once.
	pr.next = n.backupNext(pr, m)
	pr.rejectResent, pr.rejectResentAt = true, m.RejectIndex
	n.sendAppend(i)
	return nil
}

// backupNext computes nextIndex after a reject (end of §5.3). If the leader
// has entries of the follower's conflicting term, it resumes after the last
// of them; otherwise it resumes at the follower's conflictIndex (for a log
// that is too short, conflictTerm is 0 and conflictIndex is its end).
//
// The result is below the current nextIndex, so a reject makes progress,
// unless nextIndex is already match+1: it never goes below match+1, which a
// stale or duplicated reject must not undo (P7). A follower that rejects
// the probe at matchIndex has lost an entry it acknowledged; the leader
// cannot repair that (handleAppResp then resends once per probe).
func (n *Node) backupNext(pr *progress, m Message) uint64 {
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		if last, ok := n.log.lastIndexOfTerm(m.ConflictTerm); ok {
			next = last + 1
		}
	}
	return max(pr.match+1, min(next, pr.next-1))
}
