// Package client is the real client library (docs/PLAN.md §5.5): it drives
// the pure client state machine internal/client/clientsm with goroutines,
// timers and gRPC calls. All retry, redirect, backoff and deadline logic
// lives in clientsm and is shared with the simulator's clients; this
// package only carries out its actions.
package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

// Config configures a Client. Zero durations take the clientsm defaults
// (attempt 500 ms, backoff 10-320 ms, operation 10 s).
type Config struct {
	// Servers maps every server's ID to its gRPC address.
	Servers map[clientsm.ServerID]string
	// ClientID is the session ID; 0 means a random one from crypto/rand
	// (decision D8).
	ClientID uint64
	// AttemptTimeout bounds one attempt; OpTimeout one operation, after
	// which its outcome is unknown.
	AttemptTimeout, OpTimeout time.Duration
	// BackoffMin and BackoffMax bound the backoff between attempts.
	BackoffMin, BackoffMax time.Duration
	// ReadIndex asks the servers to serve Gets by ReadIndex instead of
	// through the log (docs/PLAN.md §5.3). A follower answers NotLeader,
	// and the client follows the hint as for any request.
	ReadIndex bool
}

// Result is a completed operation's result.
type Result struct {
	// Value is a Get's value.
	Value []byte
	// Found: Get - the key holds a value; Delete - the key existed.
	Found bool
	// Attempts counts the attempts the operation took (1 without a retry
	// or redirect); benchmarks report Attempts-1 as retries.
	Attempts int
	// Server is the server whose answer completed the operation.
	Server clientsm.ServerID
}

// UnknownError reports an operation whose deadline expired before any
// attempt succeeded. A write may or may not have taken effect, and may
// still take effect later (docs/PLAN.md §7.4).
type UnknownError struct {
	Op clientsm.Op
	// Attempts counts the attempts made; Unreachable those that failed at
	// the transport (no connection, RPC error or attempt timeout), and
	// NotLeader those answered NOT_LEADER.
	Attempts, Unreachable, NotLeader int
	// LastErr is the last transport error, if any.
	LastErr error
	// Cause is the context error if ctx ended the operation early.
	Cause error
}

// Error implements error.
func (e *UnknownError) Error() string {
	msg := fmt.Sprintf("client: %v %q: outcome unknown: no leader answered within the deadline (%d attempts: %d unreachable, %d not leader)",
		e.Op.Kind, e.Op.Key, e.Attempts, e.Unreachable, e.NotLeader)
	if e.LastErr != nil {
		msg += "; last error: " + e.LastErr.Error()
	}
	if e.Cause != nil {
		msg += "; " + e.Cause.Error()
	}
	return msg
}

// Unwrap returns the context error that ended the operation, if any.
func (e *UnknownError) Unwrap() error { return e.Cause }

// event is a reply or a timer for the state machine.
type event struct {
	attempt uint64
	resp    clientsm.Response
	err     error // transport error of the attempt
	timer   uint64
	isTimer bool
}

// Client is a KV client with one session. It runs one operation at a
// time; concurrent calls wait for each other. It is safe for concurrent
// use.
type Client struct {
	cfg   Config
	sm    *clientsm.Client
	kvs   map[clientsm.ServerID]pb.KVClient
	conns []*grpc.ClientConn
	base  time.Time // clientsm time is microseconds since base (monotonic)

	ctx    context.Context // cancelled by Close
	cancel context.CancelFunc
	events chan event
	wg     sync.WaitGroup

	mu     sync.Mutex // one operation at a time
	timers []*time.Timer
}

// New creates a client for the given servers. Connections are made
// lazily.
func New(cfg Config) (*Client, error) {
	if len(cfg.Servers) == 0 {
		return nil, errors.New("client: no servers")
	}
	ids := make([]clientsm.ServerID, 0, len(cfg.Servers))
	for id := range cfg.Servers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var seed [24]byte
	if _, err := crand.Read(seed[:]); err != nil {
		return nil, err
	}
	if cfg.ClientID == 0 {
		cfg.ClientID = binary.LittleEndian.Uint64(seed[16:]) | 1<<63 // never 0
	}
	micros := func(d time.Duration) int64 { return d.Microseconds() }
	sm, err := clientsm.New(clientsm.Config{
		ClientID: cfg.ClientID, Servers: ids,
		AttemptTimeout: micros(cfg.AttemptTimeout), OpTimeout: micros(cfg.OpTimeout),
		BackoffMin: micros(cfg.BackoffMin), BackoffMax: micros(cfg.BackoffMax),
		Rand: rand.New(rand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:16]))),
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{cfg: cfg, sm: sm, kvs: map[clientsm.ServerID]pb.KVClient{}, base: time.Now(),
		ctx: ctx, cancel: cancel, events: make(chan event, 64)}
	for _, id := range ids {
		conn, err := grpc.NewClient(cfg.Servers[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("client: server %d at %q: %w", id, cfg.Servers[id], err)
		}
		c.conns = append(c.conns, conn)
		c.kvs[id] = pb.NewKVClient(conn)
	}
	return c, nil
}

// ClientID returns the session's client ID.
func (c *Client) ClientID() uint64 { return c.sm.ClientID() }

// Close stops the client's timers and goroutines and closes its
// connections.
func (c *Client) Close() {
	c.cancel()
	c.mu.Lock()
	for _, t := range c.timers {
		t.Stop()
	}
	c.timers = nil
	c.mu.Unlock()
	c.wg.Wait()
	for _, conn := range c.conns {
		conn.Close()
	}
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.Do(ctx, clientsm.Op{Kind: clientsm.Put, Key: key, Value: value})
	return err
}

// Get reads key; found is false if it holds no value.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	r, err := c.Do(ctx, clientsm.Op{Kind: clientsm.Get, Key: key})
	return r.Value, r.Found, err
}

// Delete removes key; existed reports whether it held a value.
func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	r, err := c.Do(ctx, clientsm.Op{Kind: clientsm.Delete, Key: key})
	return r.Found, err
}

// Do runs one operation to completion: retries, redirects and backoff
// come from clientsm. It returns an *UnknownError when the operation's
// deadline (OpTimeout) expires, or ctx ends, before an attempt succeeds.
func (c *Client) Do(ctx context.Context, op clientsm.Op) (Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return Result{}, errors.New("client: closed")
	}
	acts, err := c.sm.Start(c.now(), op)
	if err != nil {
		return Result{}, err
	}
	// clientsm's first action for a new operation is its deadline timer.
	dt, isTimer := acts[0].(*clientsm.SetTimer)
	if !isTimer {
		panic("client: invariant violated: clientsm.Start did not set the deadline timer first")
	}
	deadline := dt.Timer
	st := &UnknownError{Op: op}
	// mine maps the attempts of this operation to their servers, for the
	// counts and Result.Server.
	mine := map[uint64]clientsm.ServerID{}
	var answered clientsm.ServerID // the server of the last reply handled
	for {
		if done, res, ok := c.carryOut(acts, st, mine); done {
			if ok {
				res.Attempts, res.Server = st.Attempts, answered
				return res, nil
			}
			return Result{}, st
		}
		select {
		case ev := <-c.events:
			if ev.isTimer {
				acts = c.sm.OnTimer(c.now(), ev.timer)
				continue
			}
			answered = 0
			if srv, ok := mine[ev.attempt]; ok {
				answered = srv
				if ev.err != nil {
					st.Unreachable++
					st.LastErr = ev.err
				} else if ev.resp.Status == clientsm.StatusNotLeader {
					st.NotLeader++
				}
			}
			acts = c.sm.OnResponse(c.now(), ev.attempt, ev.resp)
		case <-ctx.Done():
			// The caller gave up: end the operation as its deadline would.
			st.Cause = ctx.Err()
			acts = c.sm.OnTimer(c.now(), deadline)
		case <-c.ctx.Done():
			st.Cause = errors.New("client: closed")
			acts = c.sm.OnTimer(c.now(), deadline)
		}
	}
}

// carryOut performs the state machine's actions. done reports a Complete
// action, with its result and whether it succeeded.
func (c *Client) carryOut(acts []clientsm.Action, st *UnknownError, mine map[uint64]clientsm.ServerID) (done bool, res Result, ok bool) {
	for _, a := range acts {
		switch a := a.(type) {
		case *clientsm.Send:
			st.Attempts++
			mine[a.Attempt] = a.Server
			c.send(a)
		case *clientsm.SetTimer:
			id := a.Timer
			d := time.Duration(a.At-c.now()) * time.Microsecond
			c.timers = append(c.timers, time.AfterFunc(max(d, 0), func() {
				c.deliver(event{timer: id, isTimer: true})
			}))
		case *clientsm.Complete:
			// The operation's timers no longer matter.
			for _, t := range c.timers {
				t.Stop()
			}
			c.timers = c.timers[:0]
			return true, Result{Value: a.Value, Found: a.Found}, a.Outcome == clientsm.OutcomeOK
		}
	}
	return false, Result{}, false
}

// send starts one attempt in its own goroutine.
func (c *Client) send(s *clientsm.Send) {
	kvc, ok := c.kvs[s.Server]
	if !ok {
		go c.deliver(event{attempt: s.Attempt, err: fmt.Errorf("unknown server %d", s.Server)})
		return
	}
	req := &pb.KVRequest{ClientId: s.Req.ClientID, Seq: s.Req.Seq, Key: s.Req.Op.Key, Value: s.Req.Op.Value}
	switch s.Req.Op.Kind {
	case clientsm.Get:
		req.Op = pb.Op_OP_GET
		req.ReadIndex = c.cfg.ReadIndex
	case clientsm.Put:
		req.Op = pb.Op_OP_PUT
	case clientsm.Delete:
		req.Op = pb.Op_OP_DELETE
	}
	timeout := c.cfg.AttemptTimeout
	if timeout <= 0 {
		timeout = clientsm.DefaultAttemptTimeout * time.Microsecond
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ctx, cancel := context.WithTimeout(c.ctx, timeout)
		defer cancel()
		r, err := kvc.Do(ctx, req)
		ev := event{attempt: s.Attempt}
		switch {
		case err != nil:
			ev.err = err
			ev.resp = clientsm.Response{Status: clientsm.StatusRetry}
		case r.GetStatus() == pb.KVStatus_KV_STATUS_OK:
			ev.resp = clientsm.Response{Status: clientsm.StatusOK, Value: r.GetValue(), Found: r.GetFound()}
		case r.GetStatus() == pb.KVStatus_KV_STATUS_NOT_LEADER:
			ev.resp = clientsm.Response{Status: clientsm.StatusNotLeader, LeaderHint: clientsm.ServerID(r.GetLeaderHint())}
		default: // RETRY, TIMEOUT: the outcome is unknown at that server
			ev.resp = clientsm.Response{Status: clientsm.StatusRetry}
		}
		c.deliver(ev)
	}()
}

// deliver hands an event to the operation loop; it gives up when the
// client closes. Events of earlier operations are ignored by clientsm.
func (c *Client) deliver(ev event) {
	select {
	case c.events <- ev:
	case <-c.ctx.Done():
	}
}

// now is the state machine's clock: microseconds since the client was
// created, from Go's monotonic clock.
func (c *Client) now() int64 { return time.Since(c.base).Microseconds() }

// Status asks one server for its Raft state.
func (c *Client) Status(ctx context.Context, server clientsm.ServerID) (*pb.StatusResponse, error) {
	kvc, ok := c.kvs[server]
	if !ok {
		return nil, fmt.Errorf("client: unknown server %d", server)
	}
	return kvc.Status(ctx, &pb.StatusRequest{})
}

// StatusAndReset is Status, and asks the server to start a new metrics
// window after answering (benchmarks reset at their window's start).
func (c *Client) StatusAndReset(ctx context.Context, server clientsm.ServerID) (*pb.StatusResponse, error) {
	kvc, ok := c.kvs[server]
	if !ok {
		return nil, fmt.Errorf("client: unknown server %d", server)
	}
	return kvc.Status(ctx, &pb.StatusRequest{ResetMetrics: true})
}
