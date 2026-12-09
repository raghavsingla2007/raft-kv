package sim

import (
	"errors"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// readWaiter is a Get a leader serves by ReadIndex ([Thesis] §6.4,
// docs/PLAN.md §5.3): it waits for the core to confirm leadership
// (a ReadState) and then for the state machine to apply readIndex.
type readWaiter struct {
	id        uint64 // the ReadIndex request ID
	term      uint64 // the term the node led when the read arrived
	client    int
	attempt   uint64
	key       string
	confirmed bool
	index     uint64 // readIndex, once confirmed
}

// serveReadIndex starts a ReadIndex read at node i. A node that is not
// the leader answers NotLeader with its hint (the client redirects; no
// forwarding); a leader that has not yet committed an entry of its term
// answers Retry (P17).
func (s *Sim) serveReadIndex(i int, r *clientReq) {
	nd := s.nodes[i]
	nd.readSeq++
	id := nd.readSeq
	if err := nd.rn.ReadIndex(id); err != nil {
		resp := clientsm.Response{Status: clientsm.StatusRetry}
		var nl *raft.NotLeaderError
		if errors.As(err, &nl) {
			resp = clientsm.Response{Status: clientsm.StatusNotLeader, LeaderHint: clientsm.ServerID(nl.LeaderHint)}
		}
		s.replyClient(i, r.client, r.attempt, resp)
		return
	}
	nd.reads = append(nd.reads, readWaiter{id: id, term: nd.rn.Status().Term, client: r.client, attempt: r.attempt, key: r.req.Op.Key})
	s.check(i)
	s.pump(i)
}

// serveReads marks the reads that states confirm and answers every
// confirmed read whose readIndex node i has applied, from its state
// machine. A confirmed read is served even if the node has lost
// leadership since: it was the leader, with readIndex committed, at a
// moment after the read arrived, so the answer is linearizable.
func (s *Sim) serveReads(i int, states []raft.ReadState) {
	nd := s.nodes[i]
	for _, rs := range states {
		for k := range nd.reads {
			if nd.reads[k].id == rs.RequestID {
				nd.reads[k].confirmed, nd.reads[k].index = true, rs.Index
			}
		}
	}
	kept := nd.reads[:0]
	for _, w := range nd.reads {
		if w.confirmed && w.index <= nd.applied {
			v, found := nd.sm.Read(w.key)
			s.replyClient(i, w.client, w.attempt, clientsm.Response{Status: clientsm.StatusOK, Value: v, Found: found})
			continue
		}
		kept = append(kept, w)
	}
	nd.reads = kept
}

// failUnconfirmedReads answers Retry to every read node i has not
// confirmed once it is no longer the leader of the read's term: the core
// dropped those requests.
func (s *Sim) failUnconfirmedReads(i int) {
	nd := s.nodes[i]
	st := nd.rn.Status()
	kept := nd.reads[:0]
	for _, w := range nd.reads {
		if !w.confirmed && (st.Role != raft.RoleLeader || st.Term != w.term) {
			s.replyClient(i, w.client, w.attempt, clientsm.Response{Status: clientsm.StatusRetry})
			continue
		}
		kept = append(kept, w)
	}
	nd.reads = kept
}
