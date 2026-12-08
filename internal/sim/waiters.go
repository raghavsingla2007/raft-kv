package sim

import (
	"errors"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/kv"
)

// waiter is a client request a leader proposed and that waits for its entry
// to be applied (docs/PLAN.md §5.4).
type waiter struct {
	// index and term are what Propose returned: the request is answered
	// only by the entry applied at index if it has this term.
	index, term uint64
	client      int // client position
	attempt     uint64
}

// answer is a reply owed to a waiter.
type answer struct {
	w    waiter
	resp clientsm.Response
}

// waiters holds one node's waiters in proposal order. All of them were
// proposed in one term while the node led it, so their indices increase.
type waiters struct {
	term uint64
	ws   []waiter
}

// add registers a waiter. A waiter of a new term must not join waiters of
// an older one: the driver fails those first (failAll).
func (l *waiters) add(w waiter) {
	if len(l.ws) > 0 && (w.term != l.term || w.index < l.ws[len(l.ws)-1].index) {
		panic("sim: invariant violated: waiter out of proposal order")
	}
	l.term = w.term
	l.ws = append(l.ws, w)
}

// len returns the number of waiters.
func (l *waiters) len() int { return len(l.ws) }

// onApply resolves the waiters at or below index after the entry (index,
// term) was applied with result res. A waiter at index whose term matches
// gets the result; one whose term differs gets StatusRetry, because a
// different entry (a new leader's) took its index and its own command was
// never applied there (pitfall P15). Waiters below index, which can only
// have been skipped, get StatusRetry too.
func (l *waiters) onApply(index, term uint64, res kv.Result) []answer {
	var out []answer
	k := 0
	for ; k < len(l.ws) && l.ws[k].index <= index; k++ {
		w := l.ws[k]
		if w.index == index && w.term == term {
			out = append(out, answer{w, resultResponse(res)})
		} else {
			out = append(out, answer{w, clientsm.Response{Status: clientsm.StatusRetry}})
		}
	}
	l.ws = l.ws[k:]
	return out
}

// failAll answers every waiter with StatusRetry: the node lost leadership
// or changed term, so it cannot tell whether their entries will commit.
// The clients retry with the same Seq, and the session table keeps the
// command from running twice.
func (l *waiters) failAll() []answer {
	out := make([]answer, len(l.ws))
	for i, w := range l.ws {
		out[i] = answer{w, clientsm.Response{Status: clientsm.StatusRetry}}
	}
	l.ws = nil
	return out
}

// resultResponse turns a state-machine result into the reply to the client
// whose command produced it. ErrStale cannot reach the client's current
// operation (its Seq is the client's highest), so it and ErrBadCommand
// become a retry.
func resultResponse(res kv.Result) clientsm.Response {
	if res.Err != nil {
		if !errors.Is(res.Err, kv.ErrStale) && !errors.Is(res.Err, kv.ErrBadCommand) {
			panic("sim: invariant violated: unknown state-machine error: " + res.Err.Error())
		}
		return clientsm.Response{Status: clientsm.StatusRetry}
	}
	return clientsm.Response{Status: clientsm.StatusOK, Value: res.Value, Found: res.Found}
}
