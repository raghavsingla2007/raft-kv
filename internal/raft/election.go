package raft

// voteState is a candidate's record of one peer's answer in this election.
type voteState int8

const (
	voteUnknown voteState = iota
	voteGranted
	voteRejected
)

// quorum is the number of nodes that form a majority.
func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

// send queues a message stamped with this node's ID and current term. It
// leaves in the next Ready, only after that Ready's state is durable.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

// becomeFollower moves to the follower role in term. A higher term clears the
// vote (§5.1). The election timer is deliberately not reset here: it is reset
// only on a granted vote, on a valid MsgApp/MsgSnap from the current leader,
// or when starting an election (Fig. 2; pitfall P5).
func (n *Node) becomeFollower(term uint64, lead ID) {
	if term > n.term {
		n.term = term
		n.vote = None
	}
	n.role = RoleFollower
	n.lead = lead
	n.votes = nil
	n.prs = nil
	n.dropReads()
}

// campaign starts an election (§5.2): increment the term, vote for self,
// reset the election timer and ask every peer for its vote. The MsgVotes
// leave only after the new term and vote are durable (they share a Ready).
func (n *Node) campaign() {
	n.term++
	n.vote = n.id
	n.role = RoleCandidate
	n.lead = None
	n.prs = nil
	n.resetElectionTimer()
	n.votes = make([]voteState, len(n.peers))
	self, _ := n.peerIndex(n.id)
	n.votes[self] = voteGranted
	if n.grantedVotes() >= n.quorum() {
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{
			Type:         MsgVote,
			To:           p,
			LastLogIndex: n.log.lastIndex(),
			LastLogTerm:  n.log.lastTerm(),
		})
	}
}

func (n *Node) grantedVotes() int {
	k := 0
	for _, v := range n.votes {
		if v == voteGranted {
			k++
		}
	}
	return k
}

// becomeLeader takes over leadership of the current term: it reinitializes
// nextIndex and matchIndex (Fig. 2), appends a no-op entry in its term (§8)
// and asserts leadership right away by sending it to every peer (§5.2).
// The no-op lets the leader commit entries of earlier terms promptly, which
// the §5.4.2 rule otherwise delays until the next client command.
func (n *Node) becomeLeader() {
	n.role = RoleLeader
	n.lead = n.id
	n.votes = nil
	n.dropReads()
	n.heartbeatElapsed = 0
	n.electionElapsed = 0
	n.resetProgress()
	n.log.append(Entry{Index: n.log.lastIndex() + 1, Term: n.term, Type: EntryNoop})
	n.sendToIdle()
	// A single-node cluster commits as soon as the no-op is durable.
	n.maybeCommit()
}

// tickElection advances the election timer of a follower or candidate and
// starts an election when it expires (Fig. 2, Followers rule 2; Candidates).
func (n *Node) tickElection() {
	n.electionElapsed++
	if n.electionElapsed >= n.randomizedElectionTimeout {
		n.campaign()
	}
}

// tickHeartbeat advances the leader's heartbeat timer and the resend timer
// of every batch in flight. A batch unanswered for ResendTicks is sent
// again (§4.5 of the plan); otherwise heartbeats carry no entries.
func (n *Node) tickHeartbeat() {
	for i := range n.prs {
		if pr := &n.prs[i]; pr.inflight {
			pr.inflightTicks++
			if pr.inflightTicks >= n.cfg.ResendTicks {
				n.sendAppend(i)
			}
		}
	}
	n.heartbeatElapsed++
	if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
		n.heartbeatElapsed = 0
		n.bcastHeartbeat()
	}
}

// stepTerm applies the term rules shared by every message (§5.1). It
// reports whether the message should be processed further.
func (n *Node) stepTerm(m Message) bool {
	if m.Term > n.term {
		// §5.1: a higher term makes us a follower in that term before the
		// message is processed. Only MsgApp/MsgSnap come from a leader.
		lead := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
		return true
	}
	if m.Term < n.term {
		if n.cfg.Bugs.acceptStaleReplies() && (m.Type == MsgVoteResp || m.Type == MsgAppResp) {
			return true // raftbugs only: a stale reply counts as current (P7)
		}
		// Stale request: reject it with our term so the sender steps down.
		// Stale response: drop it (pitfall P7, P11).
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, VoteGranted: false})
		case MsgApp:
			// No conflict position: the reply only carries our term, so
			// that the sender steps down.
			n.send(Message{Type: MsgAppResp, To: m.From, Success: false, RejectIndex: m.PrevLogIndex})
		case MsgSnap:
			n.send(Message{Type: MsgSnapResp, To: m.From})
		}
		return false
	}
	return true
}

// handleVote answers a RequestVote in the current term (Fig. 2, §5.2,
// §5.4.1). The vote is granted iff we have not voted for someone else in
// this term and the candidate's log is at least as up-to-date as ours.
func (n *Node) handleVote(m Message) {
	canVote := n.vote == None || n.vote == m.From
	upToDate := n.log.isUpToDate(m.LastLogIndex, m.LastLogTerm)
	if n.cfg.Bugs.naiveUpToDate() {
		upToDate = m.LastLogIndex >= n.log.lastIndex() // raftbugs only (P4)
	}
	if canVote && upToDate {
		n.vote = m.From
		// Fig. 2, Followers rule 2: granting a vote resets the timer (P6).
		n.resetElectionTimer()
		n.send(Message{Type: MsgVoteResp, To: m.From, VoteGranted: true})
		return
	}
	// A rejected vote does not reset the timer (P5).
	n.send(Message{Type: MsgVoteResp, To: m.From, VoteGranted: false})
}

// handleVoteResp counts a vote in the current term. Responses from earlier
// terms never get here (stepTerm drops them, P11); each voter counts once.
func (n *Node) handleVoteResp(m Message) {
	if n.role != RoleCandidate {
		return
	}
	i, _ := n.peerIndex(m.From)
	if n.votes[i] != voteUnknown {
		return
	}
	if m.VoteGranted {
		n.votes[i] = voteGranted
	} else {
		n.votes[i] = voteRejected
	}
	if n.grantedVotes() >= n.quorum() {
		n.becomeLeader()
	}
}
