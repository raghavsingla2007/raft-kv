// Package server is the real-time driver of a Raft node (docs/PLAN.md
// §4.2, §5.4): one goroutine owns the raft.Node, its storage and its KV
// state machine; a time.Ticker drives Tick; peer messages and client
// proposals arrive over channels; and every Ready is carried out in the
// order persist (blocking fsync, skipped when there is nothing to persist)
// → send → apply → Advance.
package server

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
	"github.com/raghavsingla2007/raft-kv/internal/transport"
)

// Defaults for Config fields left at zero (docs/PLAN.md §4.5, §5.4, D9).
const (
	DefaultTickInterval   = 10 * time.Millisecond
	DefaultElectionTicks  = 15
	DefaultHeartbeatTicks = 1
	DefaultRequestTimeout = 2 * time.Second
	// inboxSize bounds the queue of received peer messages; a full inbox
	// makes the transport's receiving goroutine wait.
	inboxSize = 4096
	// maxBatch bounds how many queued messages and proposals the loop
	// takes before it handles the Ready, so one Ready (one fsync) covers
	// many of them (group commit).
	maxBatch = 256
)

// Config configures a Server.
type Config struct {
	ID    raft.ID
	Peers []raft.ID
	// TickInterval is the wall time of one Raft tick.
	TickInterval time.Duration
	// ElectionTicks and HeartbeatTicks are the Raft timeouts in ticks.
	ElectionTicks, HeartbeatTicks int
	// MaxEntriesPerMsg bounds entries per append (0: the raft default).
	MaxEntriesPerMsg int
	// Storage is the node's durable storage; its Save must return only
	// once the data is durable (the WAL with fsync on).
	Storage storage.Storage
	// Send hands a Ready's messages to the transport. It must not block.
	Send func([]raft.Message)
	// RequestTimeout is the server-side deadline of a client request.
	RequestTimeout time.Duration
	// ReadIndex makes the KV service serve every Get by ReadIndex instead
	// of through the log (docs/PLAN.md §5.3); a request can also ask for
	// it (KVRequest.read_index).
	ReadIndex bool
	// SnapshotThreshold is how many entries the node applies after its
	// last snapshot before it takes a new one and compacts its log
	// (docs/PLAN.md §6); 0 means never.
	SnapshotThreshold int
	// PeerStats, if non-nil, returns the transport's per-peer counters,
	// for the dropped-message metrics.
	PeerStats func() map[raft.ID]transport.PeerStats
	// Logf, if non-nil, receives diagnostics.
	Logf func(format string, args ...any)
}

// NodeStatus is a node's state for the Status RPC.
type NodeStatus struct {
	raft.Status
	// AppliedIndex is the last index applied to the KV state machine.
	AppliedIndex uint64
	// Metrics cover the window since the node started or since the last
	// StatusAndReset.
	Metrics Metrics
}

// ErrStopped is returned for requests made after the node stopped.
var ErrStopped = errors.New("server: node stopped")

type proposal struct {
	cmd   []byte
	reply chan Response
}

// inbound is a message from a peer with its arrival time at the
// transport.
type inbound struct {
	m  raft.Message
	at time.Time
}

// statusRequest asks the driver for its status; reset starts a new
// metrics window after the answer.
type statusRequest struct {
	reset bool
	reply chan NodeStatus
}

// Server drives one Raft node. Create it with New, run it with Run, and
// talk to it from any goroutine with Step, Do and Status.
type Server struct {
	cfg     Config
	rn      *raft.Node
	sm      *kv.StateMachine
	applied uint64
	waiters waiters
	// reads are the ReadIndex reads in progress; readSeq numbers them.
	reads   []readWait
	readSeq uint64

	met *metrics

	recvc   chan inbound
	propc   chan proposal
	readc   chan readRequest
	statusc chan statusRequest
	done    chan struct{}
	err     error // why Run returned; read after done is closed
}

// New loads the node's durable state from cfg.Storage and creates the
// Raft node. Nothing runs until Run.
func New(cfg Config) (*Server, error) {
	if cfg.Storage == nil || cfg.Send == nil {
		return nil, errors.New("server: Storage and Send are required")
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = DefaultTickInterval
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = DefaultElectionTicks
	}
	if cfg.HeartbeatTicks == 0 {
		cfg.HeartbeatTicks = DefaultHeartbeatTicks
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	rs, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("server: load: %w", err)
	}
	var seed [16]byte
	if _, err := crand.Read(seed[:]); err != nil {
		return nil, err
	}
	if cfg.SnapshotThreshold < 0 {
		return nil, errors.New("server: SnapshotThreshold must be >= 0")
	}
	sm := kv.New()
	var applied uint64
	if rs.Snapshot != nil {
		// The state machine starts from the snapshot; the entries after it
		// are applied again as they commit.
		if err := sm.Restore(rs.Snapshot.Data); err != nil {
			return nil, fmt.Errorf("server: restore from the snapshot at %d: %w", rs.Snapshot.Index, err)
		}
		applied = rs.Snapshot.Index
	}
	rn, err := raft.NewNode(raft.Config{
		ID: cfg.ID, Peers: cfg.Peers,
		ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		MaxEntriesPerMsg: cfg.MaxEntriesPerMsg,
		Rand:             rand.New(rand.NewPCG(binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:]))),
	}, rs)
	if err != nil {
		return nil, err
	}
	return &Server{
		cfg: cfg, rn: rn, sm: sm, applied: applied,
		met:     newMetrics(time.Duration(cfg.ElectionTicks)*cfg.TickInterval, cfg.PeerStats),
		recvc:   make(chan inbound, inboxSize),
		propc:   make(chan proposal, maxBatch),
		readc:   make(chan readRequest, maxBatch),
		statusc: make(chan statusRequest),
		done:    make(chan struct{}),
	}, nil
}

// Done is closed when Run has returned.
func (s *Server) Done() <-chan struct{} { return s.done }

// Err returns why Run returned (nil if ctx ended it), once Done is closed.
func (s *Server) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

// Run drives the node until ctx is done or the storage fails. A storage
// error is fatal (the WAL never retries a failed write or fsync): Run
// returns it, every waiting request gets StatusRetry, and the process
// must stop and recover from disk. Run must be called once.
func (s *Server) Run(ctx context.Context) error {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.stop(nil)
			return nil
		case <-ticker.C:
			s.rn.Tick()
		case m := <-s.recvc:
			s.step(m)
		case p := <-s.propc:
			s.propose(p)
		case r := <-s.readc:
			s.startRead(r)
		case req := <-s.statusc:
			now := time.Now()
			req.reply <- NodeStatus{Status: s.rn.Status(), AppliedIndex: s.applied, Metrics: s.met.snapshot(now)}
			if req.reset {
				s.met.reset(now)
			}
			continue
		}
		s.drain()
		s.met.observe(s.rn.Status())
		if err := s.handleReady(); err != nil {
			s.stop(err)
			return err
		}
		s.checkLeadership()
	}
}

// drain takes up to maxBatch more queued messages and proposals without
// waiting, so that one Ready covers them.
func (s *Server) drain() {
	for range maxBatch {
		select {
		case m := <-s.recvc:
			s.step(m)
		case p := <-s.propc:
			s.propose(p)
		case r := <-s.readc:
			s.startRead(r)
		default:
			return
		}
	}
}

func (s *Server) step(in inbound) {
	s.met.arrived(in.m, in.at)
	if err := s.rn.Step(in.m); err != nil {
		s.logf("server: node %d: dropping message: %v", s.cfg.ID, err)
	}
}

// propose proposes a client command and registers its waiter, keyed by
// the (index, term) Propose returned (P15).
func (s *Server) propose(p proposal) {
	s.checkLeadership() // waiters of an earlier term never mix with new ones
	idx, term, err := s.rn.Propose(p.cmd)
	if err != nil {
		var nl *raft.NotLeaderError
		if errors.As(err, &nl) {
			p.reply <- Response{Status: StatusNotLeader, LeaderHint: uint64(nl.LeaderHint)}
			return
		}
		p.reply <- Response{Status: StatusRetry}
		return
	}
	s.waiters.add(waiter{index: idx, term: term, reply: p.reply})
}

// handleReady carries out every pending Ready in the driver-contract order
// (docs/PLAN.md §4.2): persist durably (only if there is something to
// persist), then send, then apply, then Advance.
func (s *Server) handleReady() error {
	for s.rn.HasReady() {
		rd := s.rn.Ready()
		begin := time.Now()
		if rd.MustPersist() {
			if err := s.cfg.Storage.Save(rd.HardState, rd.TruncateFrom, rd.Entries, rd.Snapshot); err != nil {
				return fmt.Errorf("server: node %d: storage failed, stopping: %w", s.cfg.ID, err)
			}
			s.met.save(time.Since(begin))
		}
		if len(rd.Messages) > 0 {
			s.cfg.Send(rd.Messages)
		}
		if snap := rd.Snapshot; snap != nil {
			// InstallSnapshot (§7): the state machine becomes the
			// snapshot's; applying goes on after its index.
			if err := s.sm.Restore(snap.Data); err != nil {
				return fmt.Errorf("server: node %d: restore from the snapshot at %d, stopping: %w", s.cfg.ID, snap.Index, err)
			}
			if s.waiters.len() > 0 {
				// Waiters at or below it never see their entry applied
				// here (only a follower installs, and it has none).
				s.waiters.onApply(snap.Index, 0, kv.Result{}, false)
			}
			s.applied = snap.Index
			s.met.snapshotsInstalled++
		}
		for _, e := range rd.CommittedEntries {
			var res kv.Result
			normal := e.Type == raft.EntryNormal
			if normal {
				res = s.sm.Apply(e.Data)
			}
			if s.waiters.len() > 0 {
				s.waiters.onApply(e.Index, e.Term, res, normal)
			}
			s.applied = e.Index
		}
		if len(rd.ReadStates) > 0 || len(s.reads) > 0 {
			s.serveReads(rd.ReadStates)
		}
		s.rn.Advance(rd)
		s.met.ready(time.Since(begin))
		if err := s.maybeCompact(); err != nil {
			return err
		}
	}
	return nil
}

// maybeCompact takes a snapshot of the state machine at the applied index
// once SnapshotThreshold entries were applied since the last one, persists
// it (Storage.Compact: snapshot file, then the log rewritten without the
// covered entries) and lets the node drop the covered log (docs/PLAN.md
// §6). It runs between two Readies, so the snapshot is durable before any
// message that refers to it. A storage error is fatal.
func (s *Server) maybeCompact() error {
	if s.cfg.SnapshotThreshold == 0 {
		return nil
	}
	st := s.rn.Status()
	if s.applied < st.SnapIndex+uint64(s.cfg.SnapshotThreshold) || st.Applied != s.applied {
		return nil
	}
	if err := s.rn.Compact(s.applied, s.sm.Snapshot()); err != nil {
		return fmt.Errorf("server: node %d: %w", s.cfg.ID, err)
	}
	if err := s.cfg.Storage.Compact(*s.rn.Snapshot()); err != nil {
		return fmt.Errorf("server: node %d: storage failed while compacting, stopping: %w", s.cfg.ID, err)
	}
	s.met.snapshotsTaken++
	return nil
}

// checkLeadership fails every waiter once the node is no longer the
// leader of the term they were proposed in (docs/PLAN.md §5.4).
func (s *Server) checkLeadership() {
	if len(s.reads) > 0 {
		s.failReads(false)
	}
	if s.waiters.len() == 0 {
		return
	}
	if st := s.rn.Status(); st.Role != raft.RoleLeader || st.Term != s.waiters.term {
		s.waiters.failAll()
	}
}

// stop ends the loop: every waiter and queued proposal gets StatusRetry.
func (s *Server) stop(err error) {
	s.err = err
	if err != nil {
		s.logf("%v", err)
	}
	s.waiters.failAll()
	s.failReads(true)
	for {
		select {
		case p := <-s.propc:
			p.reply <- Response{Status: StatusRetry}
		case r := <-s.readc:
			r.reply <- Response{Status: StatusRetry}
		default:
			return
		}
	}
}

// Step queues a message received from a peer. It waits while the inbox is
// full, until ctx is done or the node stops.
func (s *Server) Step(ctx context.Context, m raft.Message) error {
	select {
	case s.recvc <- inbound{m: m, at: time.Now()}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrStopped
	}
}

// Do proposes one client command and waits until it is applied, the node
// learns that it will not be (StatusRetry), it is not the leader
// (StatusNotLeader), or the server-side deadline or ctx expires
// (StatusTimeout: the outcome is unknown). Gets go through the log like
// writes (docs/PLAN.md §5.3). An invalid command is an error.
func (s *Server) Do(ctx context.Context, c kv.Command) (Response, error) {
	if err := c.Validate(); err != nil {
		return Response{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	p := proposal{cmd: c.Encode(), reply: make(chan Response, 1)}
	select {
	case s.propc <- p:
	case <-ctx.Done():
		return Response{Status: StatusTimeout}, nil
	case <-s.done:
		return Response{Status: StatusRetry}, nil
	}
	select {
	case r := <-p.reply:
		return r, nil
	case <-ctx.Done():
		return Response{Status: StatusTimeout}, nil
	case <-s.done:
		// stop answers every waiter; take that answer if it is there.
		select {
		case r := <-p.reply:
			return r, nil
		default:
			return Response{Status: StatusRetry}, nil
		}
	}
}

// Status returns the node's state and the metrics of the current window.
func (s *Server) Status(ctx context.Context) (NodeStatus, error) { return s.status(ctx, false) }

// StatusAndReset is Status, and then starts a new metrics window.
func (s *Server) StatusAndReset(ctx context.Context) (NodeStatus, error) { return s.status(ctx, true) }

func (s *Server) status(ctx context.Context, reset bool) (NodeStatus, error) {
	reply := make(chan NodeStatus, 1)
	select {
	case s.statusc <- statusRequest{reset: reset, reply: reply}:
	case <-ctx.Done():
		return NodeStatus{}, ctx.Err()
	case <-s.done:
		return NodeStatus{}, ErrStopped
	}
	select {
	case st := <-reply:
		return st, nil
	case <-ctx.Done():
		return NodeStatus{}, ctx.Err()
	}
}

func (s *Server) logf(format string, args ...any) {
	if s.cfg.Logf != nil {
		s.cfg.Logf(format, args...)
	}
}
