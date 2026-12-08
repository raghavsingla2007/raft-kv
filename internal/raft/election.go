package raft

import "fmt"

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
}

// campaign starts an election (§5.2): increment the term, vote for self,
// reset the election timer and ask every peer for its vote. The MsgVotes
// leave only after the new term and vote are durable (they share a Ready).
func (n *Node) campaign() {
	n.term++
	n.vote = n.id
	n.role = RoleCandidate
	n.lead = None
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

// becomeLeader takes over leadership of the current term and asserts it
// right away with heartbeats (§5.2).
func (n *Node) becomeLeader() {
	n.role = RoleLeader
	n.lead = n.id
	n.votes = nil
	n.heartbeatElapsed = 0
	n.electionElapsed = 0
	n.broadcastHeartbeat()
}

// broadcastHeartbeat sends an empty MsgApp to every peer (§5.2). Heartbeats
// are ordinary MsgApps (pitfall P12); replication fills in entries and the
// per-follower prevLogIndex in task 2.1.
func (n *Node) broadcastHeartbeat() {
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{
			Type:         MsgApp,
			To:           p,
			PrevLogIndex: n.log.lastIndex(),
			PrevLogTerm:  n.log.lastTerm(),
			LeaderCommit: n.commit,
		})
	}
}

// tickElection advances the election timer of a follower or candidate and
// starts an election when it expires (Fig. 2, Followers rule 2; Candidates).
func (n *Node) tickElection() {
	n.electionElapsed++
	if n.electionElapsed >= n.randomizedElectionTimeout {
		n.campaign()
	}
}

// tickHeartbeat advances the leader's heartbeat timer.
func (n *Node) tickHeartbeat() {
	n.heartbeatElapsed++
	if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
		n.heartbeatElapsed = 0
		n.broadcastHeartbeat()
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
		// Stale request: reject it with our term so the sender steps down.
		// Stale response: drop it (pitfall P7, P11).
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, VoteGranted: false})
		case MsgApp:
			n.send(Message{Type: MsgAppResp, To: m.From, Success: false})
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
	if canVote && n.log.isUpToDate(m.LastLogIndex, m.LastLogTerm) {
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

// handleApp processes a MsgApp from the leader of the current term.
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
	// The consistency check, append, commit update and reply land with
	// replication in task 2.1.
}
