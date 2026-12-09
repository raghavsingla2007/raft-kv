package raft

import (
	"errors"
	"fmt"
)

// ReadState is a confirmed ReadIndex request ([Thesis] §6.4, docs/PLAN.md
// §5.3): the read with RequestID may be served from the local state
// machine once it has applied Index. It is linearizable because the node
// was still the leader, with Index as its commit index, at a moment after
// the request arrived.
type ReadState struct {
	RequestID uint64
	Index     uint64
}

// ErrNoCommitInTerm is returned by ReadIndex on a leader that has not yet
// committed an entry of its own term (its no-op, §8): until then its
// commit index may be behind entries an earlier leader committed and
// acknowledged, so a read at that index could miss them (pitfall P17).
// The caller retries shortly; the no-op commits within one round trip.
var ErrNoCommitInTerm = errors.New("raft: the leader has not committed an entry of its term yet")

// readRequest is a ReadIndex request waiting for leadership confirmation.
type readRequest struct {
	id    uint64 // the driver's request ID
	ctx   uint64 // the context number its confirmation heartbeats carry
	index uint64 // readIndex: the commit index when it arrived
	acks  []bool // by peer position; the leader's own slot is set
}

// ReadIndex starts a linearizable read without a log write ([Thesis]
// §6.4): the leader (1) must have committed an entry of its current term,
// (2) records readIndex = commitIndex, (3) confirms that it is still the
// leader with a round of heartbeats acknowledged by a majority *for this
// request*, and then emits ReadState{reqID, readIndex} in a Ready. The
// driver serves the read once it has applied readIndex (4, 5).
//
// Each request gets a context number, strictly increasing over the node's
// lifetime. Every MsgApp the leader sends carries the context of its
// newest pending request and followers echo it in their reply, so a reply
// of the current term with context c proves that the follower still
// accepted this leader after every request up to c arrived. Requests that
// arrive between two Readies share one immediate heartbeat round, sent
// when the next Ready is taken; the periodic heartbeats retry it.
//
// A node that is not the leader returns a *NotLeaderError; a leader
// without a commit in its term returns ErrNoCommitInTerm (P17). Pending
// requests are dropped if the node stops being the leader; the driver
// fails them.
func (n *Node) ReadIndex(reqID uint64) error {
	if n.role != RoleLeader {
		return &NotLeaderError{LeaderHint: n.lead}
	}
	if t, _ := n.log.term(n.commit); t != n.term && !n.cfg.Bugs.readIndexBeforeNoop() {
		return ErrNoCommitInTerm
	}
	for _, r := range n.reads {
		if r.id == reqID {
			return fmt.Errorf("raft: ReadIndex request %d is already pending", reqID)
		}
	}
	n.readCtx++
	r := readRequest{id: reqID, ctx: n.readCtx, index: n.commit, acks: make([]bool, len(n.peers))}
	r.acks[n.selfIndex()] = true
	n.reads = append(n.reads, r)
	if n.cfg.Bugs.readIndexSkipQuorum() {
		// raftbugs only: serve without confirming leadership (P16).
		n.confirmReads(len(n.reads) - 1)
		return nil
	}
	n.releaseReads()
	n.readBcast = len(n.reads) > 0
	return nil
}

// newestReadCtx is the context of the newest pending read, 0 if none.
func (n *Node) newestReadCtx() uint64 {
	if len(n.reads) == 0 {
		return 0
	}
	return n.reads[len(n.reads)-1].ctx
}

// readAck records that peer from answered an append carrying context ctx
// in the current term: it confirms every pending read up to ctx.
func (n *Node) readAck(from ID, ctx uint64) {
	i, ok := n.peerIndex(from)
	if !ok {
		return
	}
	for k := range n.reads {
		if n.reads[k].ctx > ctx {
			break
		}
		n.reads[k].acks[i] = true
	}
	n.releaseReads()
}

// releaseReads emits, in order, every pending read confirmed by a quorum.
// Reads are confirmed front to back: an acknowledgment of a context
// covers every earlier read.
func (n *Node) releaseReads() {
	k := 0
	for ; k < len(n.reads); k++ {
		acks := 0
		for _, a := range n.reads[k].acks {
			if a {
				acks++
			}
		}
		if acks < n.quorum() {
			break
		}
	}
	if k > 0 {
		n.confirmReads(k - 1)
	}
}

// confirmReads emits the pending reads up to position k as ReadStates.
func (n *Node) confirmReads(k int) {
	for _, r := range n.reads[:k+1] {
		n.readStates = append(n.readStates, ReadState{RequestID: r.id, Index: r.index})
	}
	n.reads = append(n.reads[:0:0], n.reads[k+1:]...)
}

// dropReads forgets the pending reads (leadership is lost or new); reads
// already confirmed stay in readStates.
func (n *Node) dropReads() {
	n.reads = nil
	n.readBcast = false
}

// flushReadHeartbeats sends the heartbeat round of the reads that arrived
// since the last Ready: an empty MsgApp to every peer, carrying the newest
// read's context.
func (n *Node) flushReadHeartbeats() {
	if !n.readBcast || n.role != RoleLeader {
		n.readBcast = false
		return
	}
	n.readBcast = false
	for i, p := range n.peers {
		if p != n.id {
			n.sendEmptyAppend(i)
		}
	}
}
