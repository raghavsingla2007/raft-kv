package server

import (
	"errors"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
)

// Status is the outcome of one client request at this server.
type Status uint8

const (
	// StatusOK: applied exactly once; Value and Found hold the result.
	StatusOK Status = iota + 1
	// StatusNotLeader: this node is not the leader; LeaderHint names the
	// leader it knows of, or is 0.
	StatusNotLeader
	// StatusRetry: leadership was lost, or another entry took the
	// proposal's index (P15); the outcome is unknown here.
	StatusRetry
	// StatusTimeout: the server-side deadline expired; the outcome is
	// unknown and the client must retry with the same Seq.
	StatusTimeout
)

// String returns the status name.
func (s Status) String() string {
	switch s {
	case StatusOK:
		return "OK"
	case StatusNotLeader:
		return "NOT_LEADER"
	case StatusRetry:
		return "RETRY"
	case StatusTimeout:
		return "TIMEOUT"
	}
	return "Status(?)"
}

// Response is the answer to one client request.
type Response struct {
	Status     Status
	LeaderHint uint64
	Value      []byte
	Found      bool
}

// waiter is a proposed request waiting for its entry to be applied
// (docs/PLAN.md §5.4). Its reply channel has room for one answer, so the
// driver never blocks on a request whose handler already gave up.
type waiter struct {
	index, term uint64
	reply       chan Response
}

// waiters holds the waiters of one leadership term in proposal order, so
// their indices increase.
type waiters struct {
	term uint64
	ws   []waiter
}

// add registers a waiter. All waiters belong to one term: the driver fails
// the waiters of an older term (failAll) before it proposes in a new one.
func (l *waiters) add(w waiter) {
	if len(l.ws) > 0 && (w.term != l.term || w.index <= l.ws[len(l.ws)-1].index) {
		panic("server: invariant violated: waiter out of proposal order")
	}
	l.term = w.term
	l.ws = append(l.ws, w)
}

func (l *waiters) len() int { return len(l.ws) }

// onApply answers the waiters at or below index once the entry (index,
// term) was applied with result res. The waiter at index gets the result
// only if its term matches (it is keyed by (index, term), pitfall P15);
// otherwise another leader's entry took its index and its command was not
// applied there, so it gets StatusRetry, as do waiters below index (which
// can only have been skipped). A no-op entry passes ok=false: there is no
// result, so a waiter at its index retries.
func (l *waiters) onApply(index, term uint64, res kv.Result, ok bool) {
	k := 0
	for ; k < len(l.ws) && l.ws[k].index <= index; k++ {
		w := l.ws[k]
		if ok && w.index == index && w.term == term {
			w.reply <- resultResponse(res)
		} else {
			w.reply <- Response{Status: StatusRetry}
		}
	}
	l.ws = l.ws[k:]
}

// failAll answers every waiter with StatusRetry: the node lost leadership
// or its term changed, so it cannot tell whether their entries commit.
func (l *waiters) failAll() {
	for _, w := range l.ws {
		w.reply <- Response{Status: StatusRetry}
	}
	l.ws = nil
}

// resultResponse turns a state-machine result into the reply to the
// client whose command produced it. ErrStale cannot reach the client's
// current operation (its Seq is the client's highest), so it and
// ErrBadCommand become a retry.
func resultResponse(res kv.Result) Response {
	if res.Err != nil {
		if !errors.Is(res.Err, kv.ErrStale) && !errors.Is(res.Err, kv.ErrBadCommand) {
			panic("server: invariant violated: unknown state-machine error: " + res.Err.Error())
		}
		return Response{Status: StatusRetry}
	}
	return Response{Status: StatusOK, Value: res.Value, Found: res.Found}
}
