package clientsm

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
)

// maxRand always draws the top of the range, so a backoff waits exactly d.
type maxRand struct{}

func (maxRand) IntN(n int) int { return n - 1 }

// minRand always draws 0, so a backoff waits exactly d/2.
type minRand struct{}

func (minRand) IntN(int) int { return 0 }

const (
	clientID  = 7
	attemptTO = 500_000
	opTO      = 3_000_000
)

func newTestClient(t *testing.T, r Rand) *Client {
	t.Helper()
	c, err := New(Config{ClientID: clientID, Servers: []ServerID{1, 2, 3}, AttemptTimeout: attemptTO, OpTimeout: opTO, Rand: r})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var putKV = Op{Kind: Put, Key: "k", Value: []byte("v")}

func req(seq uint64) Request { return Request{ClientID: clientID, Seq: seq, Op: putKV} }

// in is one scripted input; exactly one of start, resp or timer is set.
type in struct {
	now     int64
	start   *Op
	attempt uint64
	resp    *Response
	timer   uint64
	want    []Action
}

func start(now int64, o Op, want ...Action) in { return in{now: now, start: &o, want: want} }
func reply(now int64, attempt uint64, r Response, want ...Action) in {
	return in{now: now, attempt: attempt, resp: &r, want: want}
}
func fire(now int64, timer uint64, want ...Action) in { return in{now: now, timer: timer, want: want} }

func (x in) run(c *Client) ([]Action, error) {
	switch {
	case x.start != nil:
		return c.Start(x.now, *x.start)
	case x.resp != nil:
		return c.OnResponse(x.now, x.attempt, *x.resp), nil
	default:
		return c.OnTimer(x.now, x.timer), nil
	}
}

func ok() Response                  { return Response{Status: StatusOK} }
func notLeader(h ServerID) Response { return Response{Status: StatusNotLeader, LeaderHint: h} }
func retry() Response               { return Response{Status: StatusRetry} }

func send(attempt uint64, server ServerID, seq uint64) *Send {
	return &Send{Attempt: attempt, Server: server, Req: req(seq)}
}
func timer(id uint64, at int64) *SetTimer { return &SetTimer{Timer: id, At: at} }
func done(seq uint64, o Outcome) *Complete {
	return &Complete{Seq: seq, Op: putKV, Outcome: o}
}

func describe(acts []Action) string {
	s := "["
	for _, a := range acts {
		s += fmt.Sprintf(" %T%+v", a, a)
	}
	return s + " ]"
}

// IDs are handed out from one counter: Start takes the deadline timer (1),
// then each attempt takes its ID and its timeout timer's ID; each backoff
// takes a timer ID.
func TestClient_Scripted(t *testing.T) {
	tests := []struct {
		name   string
		rand   Rand
		script []in
	}{
		{"ok on the first attempt", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, ok(), done(1, OutcomeOK)),
		}},
		{"redirect to the leader hint at once, same seq", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, notLeader(3), send(4, 3, 1), timer(5, 100+attemptTO)),
			reply(200, 4, ok(), done(1, OutcomeOK)),
		}},
		{"not leader without a hint backs off, then tries the next server", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, notLeader(0), timer(4, 100+10_000)),
			fire(10_100, 4, send(5, 2, 1), timer(6, 10_100+attemptTO)),
			reply(10_200, 5, ok(), done(1, OutcomeOK)),
		}},
		{"a hint naming the server just asked backs off", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, notLeader(1), timer(4, 100+10_000)),
		}},
		{"a hint naming an unknown server backs off", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, notLeader(9), timer(4, 100+10_000)),
		}},
		{"retries back off exponentially up to the maximum, rotating servers", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(0, 2, retry(), timer(4, 10_000)),
			fire(10_000, 4, send(5, 2, 1), timer(6, 10_000+attemptTO)),
			reply(10_000, 5, retry(), timer(7, 10_000+20_000)),
			fire(30_000, 7, send(8, 3, 1), timer(9, 30_000+attemptTO)),
			reply(30_000, 8, retry(), timer(10, 30_000+40_000)),
			fire(70_000, 10, send(11, 1, 1), timer(12, 70_000+attemptTO)),
			reply(70_000, 11, retry(), timer(13, 70_000+80_000)),
			fire(150_000, 13, send(14, 2, 1), timer(15, 150_000+attemptTO)),
			reply(150_000, 14, retry(), timer(16, 150_000+160_000)),
			fire(310_000, 16, send(17, 3, 1), timer(18, 310_000+attemptTO)),
			reply(310_000, 17, retry(), timer(19, 310_000+320_000)),
			fire(630_000, 19, send(20, 1, 1), timer(21, 630_000+attemptTO)),
			reply(630_000, 20, retry(), timer(22, 630_000+320_000)), // capped
		}},
		{"jitter draws the backoff from [d/2, d]", minRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(0, 2, retry(), timer(4, 5_000)),
			fire(5_000, 4, send(5, 2, 1), timer(6, 5_000+attemptTO)),
			reply(5_000, 5, retry(), timer(7, 5_000+10_000)),
		}},
		{"an attempt timeout backs off and retries the next server with the same seq", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			fire(attemptTO, 3, timer(4, attemptTO+10_000)),
			fire(attemptTO+10_000, 4, send(5, 2, 1), timer(6, attemptTO+10_000+attemptTO)),
			reply(attemptTO+10_100, 5, ok(), done(1, OutcomeOK)),
		}},
		{"the deadline completes the op as unknown; later replies and timers are ignored", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			fire(attemptTO, 3, timer(4, attemptTO+10_000)),
			fire(attemptTO+10_000, 4, send(5, 2, 1), timer(6, attemptTO+10_000+attemptTO)),
			fire(opTO, 1, done(1, OutcomeUnknown)),
			reply(opTO+1, 5, ok()),
			reply(opTO+1, 2, ok()),
			fire(opTO+1, 6),
		}},
		{"a success reply to an earlier attempt of the op completes it", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			fire(attemptTO, 3, timer(4, attemptTO+10_000)),
			fire(attemptTO+10_000, 4, send(5, 2, 1), timer(6, attemptTO+10_000+attemptTO)),
			reply(attemptTO+10_001, 2, ok(), done(1, OutcomeOK)),
			// The next op goes to the server that answered.
			start(attemptTO+20_000, putKV, timer(7, attemptTO+20_000+opTO), send(8, 1, 2), timer(9, attemptTO+20_000+attemptTO)),
		}},
		{"an error reply to an earlier attempt is ignored", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, notLeader(2), send(4, 2, 1), timer(5, 100+attemptTO)),
			reply(150, 2, retry()),      // duplicate of the first reply
			reply(150, 2, notLeader(3)), // stale hint
			fire(attemptTO, 3),          // the first attempt's timeout
			reply(200, 4, ok(), done(1, OutcomeOK)),
		}},
		{"a reply to the previous op's attempt is ignored", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(100, 2, ok(), done(1, OutcomeOK)),
			start(200, putKV, timer(4, 200+opTO), send(5, 1, 2), timer(6, 200+attemptTO)),
			reply(300, 2, ok()), // duplicate reply to seq 1's attempt
			fire(300, 3),        // seq 1's attempt timer
			reply(400, 5, ok(), done(2, OutcomeOK)),
		}},
		{"redirect loops are bounded by the number of servers", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(1, 2, notLeader(2), send(4, 2, 1), timer(5, 1+attemptTO)),
			reply(2, 4, notLeader(1), send(6, 1, 1), timer(7, 2+attemptTO)),
			reply(3, 6, notLeader(2), send(8, 2, 1), timer(9, 3+attemptTO)),
			reply(4, 8, notLeader(1), timer(10, 4+10_000)), // third redirect in a row: back off
			fire(4+10_000, 10, send(11, 3, 1), timer(12, 4+10_000+attemptTO)),
			reply(4+10_001, 11, notLeader(1), send(13, 1, 1), timer(14, 4+10_001+attemptTO)), // count restarted
		}},
		{"a backoff timer firing after a new attempt started is ignored", maxRand{}, []in{
			start(0, putKV, timer(1, opTO), send(2, 1, 1), timer(3, attemptTO)),
			reply(1, 2, retry(), timer(4, 1+10_000)),
			fire(1+10_000, 4, send(5, 2, 1), timer(6, 1+10_000+attemptTO)),
			fire(1+10_000, 4),
			fire(1+10_000, 3),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestClient(t, tt.rand)
			for i, x := range tt.script {
				got, err := x.run(c)
				if err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
				if !reflect.DeepEqual(got, x.want) && (len(got) != 0 || len(x.want) != 0) {
					t.Fatalf("step %d: actions %s, want %s", i, describe(got), describe(x.want))
				}
			}
		})
	}
}

func TestClient_OneOutstandingOp(t *testing.T) {
	c := newTestClient(t, maxRand{})
	if _, err := c.Start(0, putKV); err != nil {
		t.Fatal(err)
	}
	if !c.Busy() {
		t.Fatal("not busy with an op outstanding")
	}
	if _, err := c.Start(1, putKV); !errors.Is(err, ErrBusy) {
		t.Fatalf("second Start = %v, want ErrBusy", err)
	}
	c.OnTimer(opTO, 1) // deadline
	if c.Busy() {
		t.Fatal("still busy after the deadline")
	}
	acts, err := c.Start(opTO+1, putKV)
	if err != nil {
		t.Fatal(err)
	}
	if s := acts[1].(*Send); s.Req.Seq != 2 {
		t.Fatalf("next op has seq %d, want 2: an unknown op's seq is never reused", s.Req.Seq)
	}
}

// TestClient_RetryReusesSeq: every attempt of one op carries the same Seq,
// whatever made it retry, and the next op gets the next Seq.
func TestClient_RetryReusesSeq(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	c := newTestClient(t, r)
	var now int64
	pending := map[uint64]bool{} // timers not yet fired
	for seq := uint64(1); seq <= 20; seq++ {
		acts, err := c.Start(now, putKV)
		if err != nil {
			t.Fatal(err)
		}
		for c.Busy() {
			var sends []*Send
			var next *SetTimer
			for _, a := range acts {
				switch a := a.(type) {
				case *Send:
					sends = append(sends, a)
				case *SetTimer:
					pending[a.Timer] = true
					if next == nil || a.At < next.At {
						next = a
					}
				}
			}
			for _, s := range sends {
				if s.Req.Seq != seq || s.Req.ClientID != clientID {
					t.Fatalf("op %d sent %+v", seq, s.Req)
				}
			}
			now += 1_000
			switch {
			case len(sends) > 0 && r.IntN(4) == 0:
				acts = c.OnResponse(now, sends[0].Attempt, ok())
			case len(sends) > 0 && r.IntN(2) == 0:
				acts = c.OnResponse(now, sends[0].Attempt, notLeader(ServerID(1+r.IntN(3))))
			case len(sends) > 0:
				acts = c.OnResponse(now, sends[0].Attempt, retry())
			default:
				now = max(now, next.At)
				acts = c.OnTimer(now, next.Timer)
			}
		}
	}
}

// TestClient_BackoffStaysInRange: with random jitter, the n-th consecutive
// failure waits within [d/2, d], d = min(max, min*2^(n-1)).
func TestClient_BackoffStaysInRange(t *testing.T) {
	c := newTestClient(t, rand.New(rand.NewPCG(3, 4)))
	acts, _ := c.Start(0, putKV)
	var now int64
	for n := range 12 {
		s := acts[len(acts)-2].(*Send)
		acts = c.OnResponse(now, s.Attempt, retry())
		bt := acts[0].(*SetTimer)
		d := min(int64(DefaultBackoffMax), int64(DefaultBackoffMin)<<n)
		if delay := bt.At - now; delay < d/2 || delay > d {
			t.Fatalf("failure %d: backoff %d outside [%d, %d]", n+1, delay, d/2, d)
		}
		now = bt.At
		acts = c.OnTimer(now, bt.Timer)
	}
}

func TestNew_ValidatesConfig(t *testing.T) {
	valid := Config{ClientID: 1, Servers: []ServerID{1, 2}, Rand: maxRand{}}
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"client 0", func(c *Config) { c.ClientID = 0 }},
		{"no servers", func(c *Config) { c.Servers = nil }},
		{"server 0", func(c *Config) { c.Servers = []ServerID{0, 1} }},
		{"duplicate server", func(c *Config) { c.Servers = []ServerID{1, 1} }},
		{"nil rand", func(c *Config) { c.Rand = nil }},
		{"negative timeout", func(c *Config) { c.AttemptTimeout = -1 }},
		{"backoff max below min", func(c *Config) { c.BackoffMin, c.BackoffMax = 100, 10 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.mutate(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatal("New accepted an invalid config")
			}
		})
	}
	c, err := New(valid)
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.AttemptTimeout != DefaultAttemptTimeout || c.cfg.BackoffMin != DefaultBackoffMin ||
		c.cfg.BackoffMax != DefaultBackoffMax || c.cfg.OpTimeout != DefaultOpTimeout {
		t.Fatalf("defaults not applied: %+v", c.cfg)
	}
}

func TestStart_RejectsInvalidOps(t *testing.T) {
	for _, o := range []Op{{Kind: 0, Key: "k"}, {Kind: Get}, {Kind: Get, Key: "k", Value: []byte("v")}, {Kind: Delete, Key: "k", Value: []byte("v")}} {
		c := newTestClient(t, maxRand{})
		if _, err := c.Start(0, o); err == nil || c.Busy() {
			t.Fatalf("Start(%+v) = %v, busy %v; want an error and no op", o, err, c.Busy())
		}
	}
}

func TestStart_CopiesTheValue(t *testing.T) {
	c := newTestClient(t, maxRand{})
	v := []byte("abc")
	acts, err := c.Start(0, Op{Kind: Put, Key: "k", Value: v})
	if err != nil {
		t.Fatal(err)
	}
	v[0] = 'X'
	if got := acts[1].(*Send).Req.Op.Value; string(got) != "abc" {
		t.Fatalf("request value %q changed with the caller's slice", got)
	}
}

// TestRegression_BackoffShiftOverflow: BackoffMin << failures overflowed
// int64 after about 50 failures in a row, which made the delay negative
// and Rand.IntN panic. A client with a 5 ms backoff (the failover
// writer of docs/PLAN.md §8) reaches that within one election, answered
// NotLeader without a hint every few milliseconds (found by the
// real-cluster failover test, task 6.3). The delay must stay within
// [d/2, d] for any number of failures, with small and default bounds.
func TestRegression_BackoffShiftOverflow(t *testing.T) {
	for _, tt := range []struct{ min, max int64 }{{5_000, 5_000}, {1, 3}, {DefaultBackoffMin, DefaultBackoffMax}} {
		c, err := New(Config{ClientID: clientID, Servers: []ServerID{1, 2, 3}, AttemptTimeout: attemptTO, OpTimeout: 1 << 50,
			BackoffMin: tt.min, BackoffMax: tt.max, Rand: rand.New(rand.NewPCG(5, 6))})
		if err != nil {
			t.Fatal(err)
		}
		acts, _ := c.Start(0, putKV)
		var now int64
		for n := range 200 {
			s := acts[len(acts)-2].(*Send)
			acts = c.OnResponse(now, s.Attempt, notLeader(0))
			bt := acts[0].(*SetTimer)
			d := tt.max
			if n < 62 && tt.min<<n < tt.max && tt.min<<n > 0 {
				d = tt.min << n
			}
			if delay := bt.At - now; delay < d/2 || delay > d {
				t.Fatalf("backoff [%d, %d], failure %d: delay %d outside [%d, %d]", tt.min, tt.max, n+1, delay, d/2, d)
			}
			now = bt.At
			acts = c.OnTimer(now, bt.Timer)
		}
	}
}
