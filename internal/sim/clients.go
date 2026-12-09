package sim

import (
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// Infinity is the return time recorded for a write whose outcome is
// unknown (docs/PLAN.md §7.4): it may take effect at any point after its
// call, or never.
const Infinity = int64(math.MaxInt64)

// HistoryOp is one client operation as the linearizability checker sees it
// (docs/PLAN.md §7.4). Times are virtual microseconds.
type HistoryOp struct {
	Client   int // client position, 0..Clients-1
	ClientID uint64
	Seq      uint64
	Kind     clientsm.Kind
	Key      string
	// Value is a Put's value.
	Value []byte
	// Call is when the client started the operation; Return is when it
	// completed, or Infinity if Unknown.
	Call, Return int64
	// Unknown marks a write whose outcome the client never learned. (An
	// unknown Get is dropped from the history: a read with no result has
	// no effect on state, so removing it cannot hide a violation.)
	Unknown bool
	// Out is a Get's value; Found reports whether a Get found the key, or
	// whether a Delete's key existed.
	Out   []byte
	Found bool
}

// Workload configures the simulated clients (docs/PLAN.md §7.2). Times are
// virtual microseconds.
type Workload struct {
	// Clients is the number of clients; each has one operation
	// outstanding at a time.
	Clients int
	// Keys is the keyspace size: keys are "k0" .. "k<Keys-1>".
	Keys int
	// Clients start operations only in [Start, Stop); an operation started
	// before Stop runs to completion (or to its deadline) after it.
	Start, Stop int64
	// ThinkMin..ThinkMax is the pause between a completion and the next
	// operation.
	ThinkMin, ThinkMax int64
	// GetPercent and DeletePercent choose the operation; the rest are Puts.
	GetPercent, DeletePercent int
	// ReadOnlyClients of the clients (the first ones) issue only Gets. A
	// reader keeps reading from whichever server answers it, so a deposed
	// leader serving reads locally is exposed (pitfall P16).
	ReadOnlyClients int
	// AttemptTimeout and OpTimeout configure clientsm (0 = its defaults).
	AttemptTimeout, OpTimeout int64
	// BackoffMin and BackoffMax bound clientsm's backoff (0 = its
	// defaults).
	BackoffMin, BackoffMax int64
}

func (w Workload) validate() error {
	switch {
	case w.Clients < 1:
		return fmt.Errorf("sim: workload needs at least one client")
	case w.Keys < 1:
		return fmt.Errorf("sim: workload needs at least one key")
	case w.Start < 0 || w.Stop < w.Start:
		return fmt.Errorf("sim: workload needs 0 <= Start <= Stop")
	case w.ThinkMin < 0 || w.ThinkMax < w.ThinkMin:
		return fmt.Errorf("sim: workload needs 0 <= ThinkMin <= ThinkMax")
	case w.GetPercent < 0 || w.DeletePercent < 0 || w.GetPercent+w.DeletePercent > 100:
		return fmt.Errorf("sim: workload percentages must be in [0,100] and sum to at most 100")
	case w.ReadOnlyClients < 0 || w.ReadOnlyClients > w.Clients:
		return fmt.Errorf("sim: workload needs 0 <= ReadOnlyClients <= Clients")
	}
	return nil
}

// simClient is one simulated client: the pure client state machine driven
// from the event loop (docs/PLAN.md §5.5, §7.2).
type simClient struct {
	pos int
	sm  *clientsm.Client
	// cur is the history entry of the outstanding operation.
	cur *HistoryOp
	// finalKeys are the keys this client still has to read in the final
	// reads of the settle phase (StartFinalReads), in order.
	finalKeys []string
	// inFinal is true while the outstanding operation is a final read.
	inFinal bool
}

// clientReq is a client request on its way to a server.
type clientReq struct {
	client  int
	attempt uint64
	req     clientsm.Request
}

// clientResp is a server's reply on its way to a client.
type clientResp struct {
	attempt uint64
	resp    clientsm.Response
	// from is the position of the node that sent the reply. It is not
	// part of the trace hash; the failover measurement uses it to ignore
	// an acknowledgment the killed leader sent before it died.
	from int
}

// AddClients adds w.Clients simulated clients. Each gets a random 64-bit
// client ID (decision D8) and its own jitter source, both drawn from the
// master RNG, and starts its first operation at w.Start plus a think time.
// Client requests and replies travel through SimNet, so delay, loss,
// duplication and reordering apply to them; partitions (the link matrix)
// apply only between servers.
func (s *Sim) AddClients(w Workload) error {
	if err := w.validate(); err != nil {
		return err
	}
	if len(s.clients) > 0 {
		return fmt.Errorf("sim: clients were already added")
	}
	s.work = w
	servers := make([]clientsm.ServerID, len(s.ids))
	for i, id := range s.ids {
		servers[i] = clientsm.ServerID(id)
	}
	for i := range w.Clients {
		id := s.rng.Uint64()
		for id == 0 {
			id = s.rng.Uint64()
		}
		sm, err := clientsm.New(clientsm.Config{
			ClientID:       id,
			Servers:        servers,
			AttemptTimeout: w.AttemptTimeout,
			OpTimeout:      w.OpTimeout,
			BackoffMin:     w.BackoffMin,
			BackoffMax:     w.BackoffMax,
			Rand:           rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		})
		if err != nil {
			return err
		}
		s.clients = append(s.clients, &simClient{pos: i, sm: sm})
		s.schedule(&event{at: max(s.now, w.Start) + uniform(s.rng, w.ThinkMin, w.ThinkMax), kind: evClientStart, client: i})
	}
	return nil
}

// ClientsIdle reports whether no client has an operation outstanding and
// no client will start one (the workload's Stop time has passed and no
// final read is queued).
func (s *Sim) ClientsIdle() bool {
	if s.now < s.work.Stop {
		return len(s.clients) == 0
	}
	for _, c := range s.clients {
		if c.sm.Busy() || len(c.finalKeys) > 0 {
			return false
		}
	}
	return true
}

// StartFinalReads queues a Get of every key of the workload's keyspace,
// spread over the clients in key order, and starts them on idle clients
// (docs/PLAN.md §7.3, settle phase). Each client reads its keys one at a
// time through the normal client path, so the reads go into the history
// and Porcupine checks them. It must be called after the workload's Stop
// time; FinalReads reports the outcome.
func (s *Sim) StartFinalReads() error {
	if s.now < s.work.Stop || len(s.clients) == 0 {
		return fmt.Errorf("sim: final reads before the workload stopped")
	}
	for k := range s.work.Keys {
		c := s.clients[k%len(s.clients)]
		c.finalKeys = append(c.finalKeys, fmt.Sprintf("k%d", k))
		s.finalReads.Queued++
	}
	for _, c := range s.clients {
		if len(c.finalKeys) > 0 && !c.sm.Busy() {
			s.schedule(&event{at: s.now, kind: evClientStart, client: c.pos})
		}
	}
	return nil
}

// FinalReadStats counts the final reads of the settle phase.
type FinalReadStats struct {
	// Queued final reads; OK completed with a result; Unknown completed
	// without one (unknown Gets are dropped from the history).
	Queued, OK, Unknown int
}

// FinalReads returns the final-read counts.
func (s *Sim) FinalReads() FinalReadStats { return s.finalReads }

// History returns the recorded client history (docs/PLAN.md §7.4) in
// completion order, followed by the operations still outstanding, which
// count as unknown: writes are kept with Return = Infinity, Gets dropped.
func (s *Sim) History() []HistoryOp {
	out := append([]HistoryOp(nil), s.history...)
	for _, c := range s.clients {
		if c.cur != nil && c.cur.Kind != clientsm.Get {
			op := *c.cur
			op.Unknown, op.Return = true, Infinity
			out = append(out, op)
		}
	}
	return out
}

// clientStart starts client c's next operation: its next final read if
// one is queued, otherwise a random operation unless the workload is over.
func (s *Sim) clientStart(c *simClient) {
	if c.sm.Busy() {
		return // a start event that raced with StartFinalReads
	}
	if len(c.finalKeys) > 0 {
		o := clientsm.Op{Kind: clientsm.Get, Key: c.finalKeys[0]}
		c.finalKeys = c.finalKeys[1:]
		c.inFinal = true
		s.startOp(c, o)
		return
	}
	if s.now >= s.work.Stop {
		return
	}
	w := s.work
	var o clientsm.Op
	o.Key = fmt.Sprintf("k%d", s.rng.IntN(w.Keys))
	switch r := s.rng.IntN(100); {
	case c.pos < w.ReadOnlyClients || r < w.GetPercent:
		o.Kind = clientsm.Get
	case r < w.GetPercent+w.DeletePercent:
		o.Kind = clientsm.Delete
	default:
		o.Kind = clientsm.Put
	}
	if o.Kind == clientsm.Put {
		// Unique values make a misplaced write visible in the history.
		o.Value = []byte(fmt.Sprintf("c%d.%d", c.pos, s.rng.Uint32()))
	}
	s.startOp(c, o)
}

// startOp starts operation o on client c and records it in the history.
func (s *Sim) startOp(c *simClient, o clientsm.Op) {
	acts, err := c.sm.Start(s.now, o)
	if err != nil {
		s.fail(fmt.Errorf("client %d: %w", c.pos, err))
		return
	}
	c.cur = &HistoryOp{Client: c.pos, ClientID: c.sm.ClientID(), Kind: o.Kind, Key: o.Key, Value: o.Value, Call: s.now}
	s.clientActions(c, acts)
}

// clientActions carries out the client state machine's actions: sends go
// through SimNet, timers become events, completions go into the history.
func (s *Sim) clientActions(c *simClient, acts []clientsm.Action) {
	for _, a := range acts {
		switch a := a.(type) {
		case *clientsm.Send:
			if c.cur != nil {
				c.cur.Seq = a.Req.Seq
			}
			to := s.pos(raft.ID(a.Server))
			for _, d := range s.planClientMsg() {
				s.schedule(&event{at: s.now + d, kind: evClientReq, node: to,
					creq: &clientReq{client: c.pos, attempt: a.Attempt, req: a.Req}})
			}
		case *clientsm.SetTimer:
			s.schedule(&event{at: max(a.At, s.now), kind: evClientTimer, client: c.pos, timer: a.Timer})
		case *clientsm.Complete:
			s.clientComplete(c, a)
		}
	}
}

func (s *Sim) clientComplete(c *simClient, a *clientsm.Complete) {
	op := c.cur
	c.cur = nil
	if c.inFinal {
		c.inFinal = false
		if a.Outcome == clientsm.OutcomeOK {
			s.finalReads.OK++
		} else {
			s.finalReads.Unknown++
		}
	}
	if op == nil || op.Seq != a.Seq {
		s.fail(fmt.Errorf("client %d: completion of seq %d does not match the outstanding op %+v", c.pos, a.Seq, op))
		return
	}
	switch a.Outcome {
	case clientsm.OutcomeOK:
		op.Return = s.now
		op.Out, op.Found = a.Value, a.Found
		s.history = append(s.history, *op)
	case clientsm.OutcomeUnknown:
		s.unknownOps++
		if op.Kind != clientsm.Get {
			op.Unknown, op.Return = true, Infinity
			s.history = append(s.history, *op)
		}
	}
	s.schedule(&event{at: s.now + uniform(s.rng, s.work.ThinkMin, s.work.ThinkMax), kind: evClientStart, client: c.pos})
}

// UnknownOps returns how many operations completed as unknown so far.
func (s *Sim) UnknownOps() int { return s.unknownOps }

// serveClient handles a client request arriving at node i, as a server
// does (docs/PLAN.md §5.4): a node that is not the leader answers
// NotLeader with its hint; the leader proposes the command and keeps a
// waiter keyed by the (index, term) Propose returned.
func (s *Sim) serveClient(i int, r *clientReq) {
	nd := s.nodes[i]
	if s.knobs.serveLocalGets() && r.req.Op.Kind == clientsm.Get && nd.rn.Status().Role == raft.RoleLeader {
		v, found := nd.sm.Read(r.req.Op.Key)
		s.replyClient(i, r.client, r.attempt, clientsm.Response{Status: clientsm.StatusOK, Value: v, Found: found})
		return
	}
	if r.req.Op.Kind == clientsm.Get && s.prof.ReadMode == ReadIndex {
		s.serveReadIndex(i, r)
		return
	}
	cmd := kv.Command{ClientID: r.req.ClientID, Seq: r.req.Seq, Op: kvOp(r.req.Op.Kind), Key: r.req.Op.Key, Value: r.req.Op.Value}
	idx, term, err := nd.rn.Propose(cmd.Encode())
	if err != nil {
		resp := clientsm.Response{Status: clientsm.StatusRetry}
		if nl, ok := err.(*raft.NotLeaderError); ok {
			resp = clientsm.Response{Status: clientsm.StatusNotLeader, LeaderHint: clientsm.ServerID(nl.LeaderHint)}
		}
		s.replyClient(i, r.client, r.attempt, resp)
		return
	}
	nd.waiters.add(waiter{index: idx, term: term, client: r.client, attempt: r.attempt})
	s.check(i)
	s.pump(i)
}

// replyClient sends node i's reply to a client through SimNet.
func (s *Sim) replyClient(i, client int, attempt uint64, resp clientsm.Response) {
	for _, d := range s.planClientMsg() {
		s.schedule(&event{at: s.now + d, kind: evClientResp, client: client,
			cresp: &clientResp{attempt: attempt, resp: resp, from: i}})
	}
}

// clientNetStats counts client requests and replies by fate in SimNet.
type clientNetStats struct {
	sent, dropped, duplicated int
	// toDownNode counts requests that reached a crashed node (lost).
	toDownNode int
}

// planClientMsg plans one client message through SimNet and counts it.
func (s *Sim) planClientMsg() []int64 {
	ds := s.net.planClient(s.rng)
	s.clientNet.sent++
	switch len(ds) {
	case 0:
		s.clientNet.dropped++
	case 2:
		s.clientNet.duplicated++
	}
	return ds
}

// answerAll sends the answers node i owes to its waiters.
func (s *Sim) answerAll(i int, as []answer) {
	for _, a := range as {
		s.replyClient(i, a.w.client, a.w.attempt, a.resp)
	}
}

func kvOp(k clientsm.Kind) kv.Op {
	switch k {
	case clientsm.Get:
		return kv.OpGet
	case clientsm.Put:
		return kv.OpPut
	case clientsm.Delete:
		return kv.OpDelete
	default:
		panic(fmt.Sprintf("sim: invariant violated: client op kind %v", k))
	}
}
