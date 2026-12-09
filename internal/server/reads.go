package server

import (
	"context"
	"errors"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// readRequest is a Get to serve by ReadIndex (docs/PLAN.md §5.3).
type readRequest struct {
	key   string
	reply chan Response
}

// readWait is a ReadIndex read the node has started as leader: it waits
// for the core's leadership confirmation (a ReadState) and then for the
// state machine to apply readIndex.
type readWait struct {
	id        uint64
	term      uint64
	key       string
	reply     chan Response
	confirmed bool
	index     uint64
}

// Read serves a Get by ReadIndex ([Thesis] §6.4) instead of through the
// log: no log entry, no fsync. It answers OK with the value once the node,
// as leader, has confirmed with a quorum that it still leads and has
// applied the read index; NotLeader (with the hint) on a follower, which
// does not forward the read; Retry if the leader has not yet committed an
// entry of its term (P17) or loses leadership before confirming; Timeout
// at the server-side deadline. A read has no effect, so a timed-out read
// is simply retried.
func (s *Server) Read(ctx context.Context, key string) (Response, error) {
	if key == "" {
		return Response{}, errors.New("server: empty key")
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	r := readRequest{key: key, reply: make(chan Response, 1)}
	select {
	case s.readc <- r:
	case <-ctx.Done():
		return Response{Status: StatusTimeout}, nil
	case <-s.done:
		return Response{Status: StatusRetry}, nil
	}
	select {
	case resp := <-r.reply:
		return resp, nil
	case <-ctx.Done():
		return Response{Status: StatusTimeout}, nil
	case <-s.done:
		select {
		case resp := <-r.reply:
			return resp, nil
		default:
			return Response{Status: StatusRetry}, nil
		}
	}
}

// startRead asks the core for a ReadIndex read and registers it.
func (s *Server) startRead(r readRequest) {
	s.readSeq++
	id := s.readSeq
	if err := s.rn.ReadIndex(id); err != nil {
		var nl *raft.NotLeaderError
		if errors.As(err, &nl) {
			r.reply <- Response{Status: StatusNotLeader, LeaderHint: uint64(nl.LeaderHint)}
			return
		}
		r.reply <- Response{Status: StatusRetry}
		return
	}
	s.reads = append(s.reads, readWait{id: id, term: s.rn.Status().Term, key: r.key, reply: r.reply})
}

// serveReads marks the reads that states confirm, then answers every
// confirmed read whose index has been applied, from the state machine. A
// confirmed read is served even if leadership was lost since: the node led
// with readIndex committed at a moment after the read arrived.
func (s *Server) serveReads(states []raft.ReadState) {
	for _, rs := range states {
		for k := range s.reads {
			if s.reads[k].id == rs.RequestID {
				s.reads[k].confirmed, s.reads[k].index = true, rs.Index
			}
		}
	}
	kept := s.reads[:0]
	for _, w := range s.reads {
		if w.confirmed && w.index <= s.applied {
			v, found := s.sm.Read(w.key)
			w.reply <- Response{Status: StatusOK, Value: v, Found: found}
			continue
		}
		kept = append(kept, w)
	}
	s.reads = kept
}

// failReads answers Retry to every unconfirmed read once the node is no
// longer the leader of its term (the core dropped it), or to every read if
// all is true (the node is stopping).
func (s *Server) failReads(all bool) {
	st := s.rn.Status()
	kept := s.reads[:0]
	for _, w := range s.reads {
		if all || (!w.confirmed && (st.Role != raft.RoleLeader || st.Term != w.term)) {
			w.reply <- Response{Status: StatusRetry}
			continue
		}
		kept = append(kept, w)
	}
	s.reads = kept
}
