// Package clientsm is the pure client state machine (docs/PLAN.md §5.5):
// sessions, retries, leader redirects, backoff and deadlines, with no I/O,
// goroutines, clocks or global randomness, so the real client and the
// simulated clients share exactly the same logic.
//
// A Client is driven by three inputs, each given the current time by the
// caller as an integer count of microseconds:
//
//   - Start(now, op) begins an operation (one at a time);
//   - OnResponse(now, attempt, resp) delivers a server's reply to an attempt;
//   - OnTimer(now, timer) fires a timer the Client asked for.
//
// Each returns Actions for the driver to carry out: Send a request to a
// server, SetTimer to call OnTimer later, and Complete to report the
// operation's outcome. Timers are never cancelled; the Client ignores timers
// and responses that no longer matter.
package clientsm

import (
	"errors"
	"fmt"
)

// ServerID identifies a server (a Raft node ID in practice). 0 means none.
type ServerID uint64

// Rand is the injected source of backoff jitter. *math/rand/v2.Rand
// satisfies it.
type Rand interface {
	// IntN returns a uniformly distributed value in [0, n). It panics if
	// n <= 0.
	IntN(n int) int
}

// Kind is the kind of an operation.
type Kind uint8

const (
	// Get reads a key.
	Get Kind = iota + 1
	// Put sets a key.
	Put
	// Delete removes a key.
	Delete
)

// String returns the kind's name.
func (k Kind) String() string {
	switch k {
	case Get:
		return "Get"
	case Put:
		return "Put"
	case Delete:
		return "Delete"
	default:
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}
}

// Op is one client operation.
type Op struct {
	Kind  Kind
	Key   string
	Value []byte // Put only
}

// Request is what an attempt sends: the operation tagged with the client's
// session (docs/PLAN.md §5.2). Every attempt of one operation carries the
// same Seq, so the state machine executes it at most once.
type Request struct {
	ClientID uint64
	Seq      uint64
	Op       Op
}

// Status is a server's answer to an attempt.
type Status uint8

const (
	// StatusOK: the operation was applied; Value and Found hold its result.
	StatusOK Status = iota + 1
	// StatusNotLeader: the server is not the leader; LeaderHint names the
	// leader it knows of, or is 0.
	StatusNotLeader
	// StatusRetry: the outcome is unknown at this server (leadership lost,
	// a different entry was committed at the proposal's index, a server
	// deadline expired); try again.
	StatusRetry
)

// Response is a server's reply to one attempt.
type Response struct {
	Status     Status
	LeaderHint ServerID
	Value      []byte
	Found      bool
}

// Outcome is how an operation ended.
type Outcome uint8

const (
	// OutcomeOK: the operation took effect exactly once; Value and Found
	// are its result.
	OutcomeOK Outcome = iota + 1
	// OutcomeUnknown: the overall deadline expired. The operation may or
	// may not have taken effect, and may still take effect later
	// (docs/PLAN.md §7.4).
	OutcomeUnknown
)

// String returns the outcome's name.
func (o Outcome) String() string {
	switch o {
	case OutcomeOK:
		return "OK"
	case OutcomeUnknown:
		return "Unknown"
	default:
		return fmt.Sprintf("Outcome(%d)", uint8(o))
	}
}

// Action is an instruction from the Client to its driver: *Send, *SetTimer
// or *Complete.
type Action interface{ isAction() }

// Send asks the driver to send Req to Server as attempt Attempt, and to
// deliver the reply with OnResponse(now, Attempt, resp). The driver may
// lose the request or the reply.
type Send struct {
	Attempt uint64
	Server  ServerID
	Req     Request
}

// SetTimer asks the driver to call OnTimer(now, Timer) once the time is At.
type SetTimer struct {
	Timer uint64
	At    int64
}

// Complete reports the end of the operation started with sequence number
// Seq.
type Complete struct {
	Seq     uint64
	Op      Op
	Outcome Outcome
	Value   []byte
	Found   bool
}

func (*Send) isAction()     {}
func (*SetTimer) isAction() {}
func (*Complete) isAction() {}

// Defaults for Config fields left at zero (docs/PLAN.md §5.5).
const (
	DefaultAttemptTimeout = 500_000    // 500 ms
	DefaultBackoffMin     = 10_000     // 10 ms
	DefaultBackoffMax     = 320_000    // 320 ms
	DefaultOpTimeout      = 10_000_000 // 10 s
)

// Config configures a Client. Times are in microseconds.
type Config struct {
	// ClientID identifies the session; it must not be 0 (decision D8: a
	// random 64-bit value).
	ClientID uint64
	// Servers lists every server, in the order the client tries them.
	Servers []ServerID
	// AttemptTimeout is how long one attempt waits for its reply.
	AttemptTimeout int64
	// BackoffMin and BackoffMax bound the exponential backoff between
	// failed attempts: the n-th consecutive failure waits a jittered delay
	// in [d/2, d] with d = min(BackoffMax, BackoffMin * 2^(n-1)).
	BackoffMin, BackoffMax int64
	// OpTimeout is the overall deadline of one operation; when it expires
	// the operation completes as OutcomeUnknown.
	OpTimeout int64
	// Rand supplies backoff jitter. It must not be nil.
	Rand Rand
}

// ErrBusy is returned by Start while an operation is outstanding.
var ErrBusy = errors.New("clientsm: an operation is already outstanding")

// op is the outstanding operation.
type op struct {
	op  Op
	seq uint64
	// attempts lists every attempt of this operation, in order.
	attempts []sentAttempt
	// attempt is the attempt awaiting a reply, or 0 while backing off.
	attempt uint64
	// Timers that matter for this operation; other IDs are stale.
	attemptTimer, backoffTimer, deadlineTimer uint64
	// failures counts failed attempts, for the backoff exponent.
	failures int
	// redirects counts immediate redirects since the last backoff; it
	// bounds redirect loops between servers with stale hints.
	redirects int
}

// sentAttempt records which server an attempt went to.
type sentAttempt struct {
	id     uint64
	server int // position in Config.Servers
}

// Client is the client state machine. It is not safe for concurrent use.
type Client struct {
	cfg    Config
	seq    uint64
	cur    *op
	leader int // position in cfg.Servers of the server to try first
	ids    uint64
}

// New returns a Client for cfg, filling in defaults for zero durations.
func New(cfg Config) (*Client, error) {
	if cfg.ClientID == 0 {
		return nil, errors.New("clientsm: ClientID must not be 0")
	}
	if len(cfg.Servers) == 0 {
		return nil, errors.New("clientsm: Servers must not be empty")
	}
	for i, s := range cfg.Servers {
		if s == 0 {
			return nil, errors.New("clientsm: Servers must not contain 0")
		}
		for _, o := range cfg.Servers[:i] {
			if o == s {
				return nil, fmt.Errorf("clientsm: duplicate server %d", s)
			}
		}
	}
	if cfg.Rand == nil {
		return nil, errors.New("clientsm: Rand must not be nil")
	}
	defaults := []struct {
		v   *int64
		def int64
	}{
		{&cfg.AttemptTimeout, DefaultAttemptTimeout},
		{&cfg.BackoffMin, DefaultBackoffMin},
		{&cfg.BackoffMax, DefaultBackoffMax},
		{&cfg.OpTimeout, DefaultOpTimeout},
	}
	for _, d := range defaults {
		if *d.v == 0 {
			*d.v = d.def
		}
		if *d.v < 0 {
			return nil, errors.New("clientsm: durations must not be negative")
		}
	}
	if cfg.BackoffMax < cfg.BackoffMin {
		return nil, errors.New("clientsm: BackoffMax must be >= BackoffMin")
	}
	cfg.Servers = append([]ServerID(nil), cfg.Servers...)
	return &Client{cfg: cfg}, nil
}

// ClientID returns the session's client ID.
func (c *Client) ClientID() uint64 { return c.cfg.ClientID }

// Busy reports whether an operation is outstanding.
func (c *Client) Busy() bool { return c.cur != nil }

// Leader returns the server the next attempt will go to first.
func (c *Client) Leader() ServerID { return c.cfg.Servers[c.leader] }

// Start begins op with the next sequence number. It returns ErrBusy while
// another operation is outstanding (one at a time, docs/PLAN.md §5.2).
func (c *Client) Start(now int64, o Op) ([]Action, error) {
	if c.cur != nil {
		return nil, ErrBusy
	}
	switch {
	case o.Kind != Get && o.Kind != Put && o.Kind != Delete:
		return nil, fmt.Errorf("clientsm: unknown op kind %d", uint8(o.Kind))
	case o.Key == "":
		return nil, errors.New("clientsm: empty key")
	case o.Kind != Put && len(o.Value) > 0:
		return nil, fmt.Errorf("clientsm: %v with a value", o.Kind)
	}
	c.seq++
	o.Value = append([]byte(nil), o.Value...)
	c.cur = &op{op: o, seq: c.seq, deadlineTimer: c.newID()}
	acts := []Action{&SetTimer{Timer: c.cur.deadlineTimer, At: now + c.cfg.OpTimeout}}
	return c.send(now, acts), nil
}

// OnResponse delivers the reply to attempt. A successful reply to any
// attempt of the current operation completes it: all its attempts carry the
// same Seq, so they share one result. Other replies count only for the
// attempt the Client is waiting on; replies to older attempts or earlier
// operations are ignored.
func (c *Client) OnResponse(now int64, attempt uint64, resp Response) []Action {
	cur := c.cur
	if cur == nil {
		return nil
	}
	server, ok := cur.serverOf(attempt)
	if !ok {
		return nil // an attempt of an earlier operation, or bogus
	}
	if resp.Status == StatusOK {
		c.leader = server
		return c.complete(OutcomeOK, resp.Value, resp.Found)
	}
	if attempt != cur.attempt {
		return nil
	}
	if resp.Status == StatusNotLeader && resp.LeaderHint != 0 && cur.redirects < len(c.cfg.Servers) {
		if i, ok := c.position(resp.LeaderHint); ok && i != c.leader {
			// Redirect to the hinted leader at once.
			c.leader = i
			cur.redirects++
			return c.send(now, nil)
		}
	}
	// No usable hint, a retry, or too many redirects in a row: back off,
	// then try the next server.
	return c.backoff(now)
}

// OnTimer fires timer. Timers that no longer matter are ignored.
func (c *Client) OnTimer(now int64, timer uint64) []Action {
	cur := c.cur
	switch {
	case cur == nil:
		return nil
	case timer == cur.deadlineTimer:
		return c.complete(OutcomeUnknown, nil, false)
	case timer == cur.attemptTimer && cur.attempt != 0:
		return c.backoff(now) // the attempt timed out
	case timer == cur.backoffTimer && cur.attempt == 0:
		return c.send(now, nil)
	}
	return nil
}

// send starts a new attempt at the current leader guess.
func (c *Client) send(now int64, acts []Action) []Action {
	cur := c.cur
	cur.attempt = c.newID()
	cur.attempts = append(cur.attempts, sentAttempt{id: cur.attempt, server: c.leader})
	cur.attemptTimer = c.newID()
	return append(acts,
		&Send{Attempt: cur.attempt, Server: c.cfg.Servers[c.leader],
			Req: Request{ClientID: c.cfg.ClientID, Seq: cur.seq, Op: cur.op}},
		&SetTimer{Timer: cur.attemptTimer, At: now + c.cfg.AttemptTimeout})
}

// backoff gives up on the current attempt: it moves to the next server and
// waits a jittered, exponentially growing delay before the next attempt.
func (c *Client) backoff(now int64) []Action {
	cur := c.cur
	cur.attempt = 0
	cur.redirects = 0
	c.leader = (c.leader + 1) % len(c.cfg.Servers)
	// d = min(BackoffMax, BackoffMin * 2^failures), without overflow: the
	// shift happens only while its result stays at or below BackoffMax.
	// (Shifting first overflowed int64 after about 50 failures in a row,
	// which a small backoff reaches within one election, and made the
	// delay negative.)
	d := c.cfg.BackoffMax
	if cur.failures < 63 && c.cfg.BackoffMin <= c.cfg.BackoffMax>>cur.failures {
		d = c.cfg.BackoffMin << cur.failures
	}
	cur.failures++
	delay := d/2 + int64(c.cfg.Rand.IntN(int(d-d/2)+1))
	cur.backoffTimer = c.newID()
	return []Action{&SetTimer{Timer: cur.backoffTimer, At: now + delay}}
}

func (c *Client) complete(o Outcome, value []byte, found bool) []Action {
	cur := c.cur
	c.cur = nil
	return []Action{&Complete{Seq: cur.seq, Op: cur.op, Outcome: o, Value: append([]byte(nil), value...), Found: found}}
}

// serverOf returns the server position attempt id of this operation went
// to; ok is false if id is not one of its attempts.
func (o *op) serverOf(id uint64) (server int, ok bool) {
	for _, a := range o.attempts {
		if a.id == id {
			return a.server, true
		}
	}
	return 0, false
}

// position returns the position of server s in the server list.
func (c *Client) position(s ServerID) (int, bool) {
	for i, o := range c.cfg.Servers {
		if o == s {
			return i, true
		}
	}
	return 0, false
}

// newID returns a fresh attempt or timer ID. Attempts and timers share one
// counter, so IDs are unique and increasing.
func (c *Client) newID() uint64 {
	c.ids++
	return c.ids
}
