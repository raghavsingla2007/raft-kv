package sim

import (
	"fmt"
	"slices"
	"strings"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// second is one second of virtual time, in microseconds.
const second = int64(1_000_000)

type eventKind uint8

const (
	evTick eventKind = iota + 1
	evDeliver
	evSyncComplete
	evFunc
	evClientStart // a client starts its next operation
	evClientReq   // a client request reaches a server
	evClientResp  // a server's reply reaches a client
	evClientTimer // a client's timer fires
)

// String returns the event kind's trace name.
func (k eventKind) String() string {
	switch k {
	case evTick:
		return "tick"
	case evDeliver:
		return "deliver"
	case evSyncComplete:
		return "sync"
	case evFunc:
		return "func"
	case evClientStart:
		return "cstart"
	case evClientReq:
		return "creq"
	case evClientResp:
		return "cresp"
	case evClientTimer:
		return "ctimer"
	default:
		return "?"
	}
}

// event is one scheduled occurrence. Events are ordered by (at, seq); seq is
// an insertion counter, so ties break deterministically (docs/PLAN.md §7.2).
type event struct {
	at          int64
	seq         uint64
	kind        eventKind
	node        int    // target node position (tick, deliver, sync, creq)
	incarnation uint64 // the target's incarnation when scheduled
	msg         raft.Message
	fn          func()
	label       string // for evFunc traces
	client      int    // client position (cstart, cresp, ctimer)
	timer       uint64 // ctimer
	creq        *clientReq
	cresp       *clientResp
}

func (e *event) less(o *event) bool {
	if e.at != o.at {
		return e.at < o.at
	}
	return e.seq < o.seq
}

// eventQueue is a binary min-heap of events.
type eventQueue struct{ h []*event }

func (q *eventQueue) len() int { return len(q.h) }

func (q *eventQueue) peek() *event { return q.h[0] }

func (q *eventQueue) push(e *event) {
	q.h = append(q.h, e)
	i := len(q.h) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !q.h[i].less(q.h[p]) {
			break
		}
		q.h[i], q.h[p] = q.h[p], q.h[i]
		i = p
	}
}

func (q *eventQueue) pop() *event {
	top := q.h[0]
	last := len(q.h) - 1
	q.h[0] = q.h[last]
	q.h[last] = nil
	q.h = q.h[:last]
	i := 0
	for {
		l, r, m := 2*i+1, 2*i+2, i
		if l < len(q.h) && q.h[l].less(q.h[m]) {
			m = l
		}
		if r < len(q.h) && q.h[r].less(q.h[m]) {
			m = r
		}
		if m == i {
			break
		}
		q.h[i], q.h[m] = q.h[m], q.h[i]
		i = m
	}
	return top
}

// kinds summarizes the pending events by kind (a delivery by its message
// type), the three most frequent first, in a deterministic order.
func (q *eventQueue) kinds() string {
	type kc struct {
		k string
		n int
	}
	var counts []kc
	for _, e := range q.h {
		k := e.kind.String()
		if e.kind == evDeliver {
			k += " " + e.msg.Type.String()
		}
		i := slices.IndexFunc(counts, func(c kc) bool { return c.k == k })
		if i < 0 {
			counts = append(counts, kc{k, 0})
			i = len(counts) - 1
		}
		counts[i].n++
	}
	slices.SortStableFunc(counts, func(a, b kc) int {
		if a.n != b.n {
			return b.n - a.n
		}
		return strings.Compare(a.k, b.k)
	})
	var parts []string
	for _, c := range counts[:min(3, len(counts))] {
		parts = append(parts, fmt.Sprintf("%d %s", c.n, c.k))
	}
	return strings.Join(parts, ", ")
}
