// Package sim is the deterministic simulator (docs/PLAN.md §7.2): one
// goroutine, a virtual clock, an event queue ordered by (time, seq), SimNet,
// simulated disk latency and a single seeded PCG random source. A run is a
// pure function of (profile, seed) for a given commit and Go version.
package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/rand/v2"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// Config configures a simulation run.
type Config struct {
	Seed    uint64
	Profile Profile
	// Trace, if non-nil, receives one text line per processed event.
	Trace io.Writer
	// OnSend, if non-nil, is called for every message at the moment it
	// leaves its sender (tests use it to check the driver contract).
	OnSend func(now int64, m raft.Message)
	// OnApply, if non-nil, is called with every batch of committed entries
	// a node applies, in order.
	OnApply func(now int64, id raft.ID, ents []raft.Entry)
	// Knob names one injected bug of the raftbugs build (KnobNames);
	// empty for none. Other builds reject a non-empty knob.
	Knob string
	// EndToEndOnly turns off the two driver-level checks made when a
	// message leaves its sender (PersistenceOrdering and VoteUpToDate,
	// persist.go). The invariant checker and Porcupine still run. The
	// harness self-test uses it to report what end-to-end checking alone
	// catches (docs/PLAN.md §7.6). The checks only read state, so a run
	// that passes is identical with and without them.
	EndToEndOnly bool
}

// simNode is the simulator's driver state for one Raft node.
type simNode struct {
	id          raft.ID
	rn          *raft.Node
	st          *storage.MemStorage
	rand        *rand.Rand
	alive       bool
	incarnation uint64
	// pending is the outstanding Ready, waiting for its sync-complete event.
	pending *raft.Ready
	// out holds pending's messages still to be sent, with the log state
	// they depend on.
	out []outMsg
	// tickMicros is this node's tick interval, including clock skew.
	tickMicros int64
	// sm is the KV state machine and applied the last index applied to it;
	// both are volatile and rebuilt after a restart by re-applying.
	sm      *kv.StateMachine
	applied uint64
	// waiters are the client requests this node proposed as leader, waiting
	// for their entries to be applied (volatile).
	waiters waiters
	// reads are the Gets this node serves by ReadIndex (volatile), and
	// readSeq numbers their requests.
	reads   []readWaiter
	readSeq uint64
	// paused is true while the node's process is paused (like SIGSTOP):
	// its events (ticks, deliveries, sync completions, client requests)
	// wait in deferred, in order, until Resume.
	paused   bool
	deferred []*event
}

// Sim is one simulated cluster. It is single-threaded and not safe for
// concurrent use.
type Sim struct {
	seed  uint64
	prof  Profile
	rng   *rand.Rand
	now   int64
	seq   uint64
	q     eventQueue
	ids   []raft.ID
	nodes []*simNode
	net   *Net
	// disk is the current sync latency: the profile's, unless a disk
	// weather fault replaced it (docs/PLAN.md §7.3).
	disk Latency
	// maxEntries is the run's MaxEntriesPerMsg (0: the raft default).
	maxEntries int
	// snapThreshold is the run's snapshot threshold (0: no snapshots):
	// a node compacts once it has applied that many entries since its
	// last snapshot.
	snapThreshold int
	// snapStats counts the run's snapshots: taken by a node of its own
	// state (compactions) and installed from a leader (InstallSnapshot).
	snapStats SnapshotStats

	inv     *invariants.Checker
	persist *persistChecker
	// driverChecks enables the persist checks (false with EndToEndOnly).
	driverChecks bool
	onSend       func(now int64, m raft.Message)
	// onDeliver, if set (tests only), sees every message delivered to a
	// running node, with the recipient's status just before it steps it.
	onDeliver func(now int64, m raft.Message, to raft.Status)
	onApply   func(now int64, id raft.ID, ents []raft.Entry)
	// onClientOK, if set, sees every client operation that completes
	// successfully, with the node whose reply completed it.
	onClientOK func(now int64, client int, from raft.ID)

	clients    []*simClient
	work       Workload
	history    []HistoryOp
	unknownOps int
	finalReads FinalReadStats
	clientNet  clientNetStats
	// staleApplies counts commands applied with an ErrStale result: delayed
	// duplicates or stale retries that committed after their client moved
	// on (P21). They are legal and change nothing.
	staleApplies int

	hash  hash.Hash
	trace io.Writer
	steps uint64
	// maxQueue is the peak number of pending events.
	maxQueue int
	err      error
	tbuf     []byte
	seedLn   string

	// unsafeReleaseAtSave sends a Ready's messages at Save instead of at
	// its sync completion, breaking the driver contract on purpose. Only
	// tests set it, to show that the contract check catches the bug (P20).
	unsafeReleaseAtSave bool
	// unsafeReleaseAckOnReplace sends, at Save instead of at its sync
	// completion, the successful MsgAppResps of a Ready that truncates and
	// appends whose MatchIndex reaches into the replaced range, and keeps
	// every other message waiting. The acknowledged index may already be in
	// the durable log (holding the replaced entry's term), so only a check
	// by (index, term) catches it. Only tests set it.
	unsafeReleaseAckOnReplace bool
	// knobs are the injected bugs of the raftbugs build (none otherwise).
	knobs knobs
}

// New builds a cluster of prof.Nodes nodes with IDs 1..n and schedules their
// first ticks. Every random choice derives from cfg.Seed.
func New(cfg Config) (*Sim, error) {
	p := cfg.Profile
	if err := p.Validate(); err != nil {
		return nil, err
	}
	k, err := parseKnob(cfg.Knob)
	if err != nil {
		return nil, err
	}
	k = k.forReadMode(p.ReadMode)
	s := &Sim{
		knobs:   k,
		seed:    cfg.Seed,
		prof:    p,
		rng:     rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		net:     newNet(p.Nodes, p.Net),
		disk:    p.Disk,
		hash:    sha256.New(),
		trace:   cfg.Trace,
		onSend:  cfg.OnSend,
		onApply: cfg.OnApply,
		persist: newPersistChecker(),

		driverChecks: !cfg.EndToEndOnly,
	}
	s.seedLn = fmt.Sprintf("seed=%d profile=%s/v%d", cfg.Seed, p.Name, p.Version)
	if len(p.BatchSizes) > 0 {
		s.maxEntries = p.BatchSizes[s.rng.IntN(len(p.BatchSizes))]
	}
	if p.SnapshotMax > 0 {
		s.snapThreshold = int(uniform(s.rng, int64(p.SnapshotMin), int64(p.SnapshotMax)))
	}
	for i := range p.Nodes {
		s.ids = append(s.ids, raft.ID(i+1))
	}
	s.inv = invariants.New(s.ids)
	// Per-node randomness and clock skew come from the master RNG, in node
	// order, at construction (docs/PLAN.md §7.2).
	for i, id := range s.ids {
		nd := &simNode{
			id:   id,
			st:   storage.NewMemStorage(),
			rand: rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		}
		skew := int64(0)
		if p.ClockSkewPercent > 0 {
			skew = uniform(s.rng, -int64(p.ClockSkewPercent)*10, int64(p.ClockSkewPercent)*10)
		}
		nd.tickMicros = max(1, p.TickMicros*(1000+skew)/1000)
		s.nodes = append(s.nodes, nd)
		if err := s.start(i); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// start creates node i's raft.Node from its durable state and schedules its
// first tick at a random offset within one tick interval.
func (s *Sim) start(i int) error {
	nd := s.nodes[i]
	rs, err := nd.st.Load()
	if err != nil {
		return err
	}
	rn, err := raft.NewNode(raft.Config{
		ID:             nd.id,
		Peers:          s.ids,
		ElectionTicks:  s.prof.ElectionTicks,
		HeartbeatTicks: s.prof.HeartbeatTicks,
		// 0 is the raft default.
		MaxEntriesPerMsg: s.maxEntries,
		Rand:             nd.rand,
		Bugs:             s.knobs.raftBugs(),
	}, rs)
	if err != nil {
		return err
	}
	nd.rn = rn
	nd.alive = true
	nd.incarnation++
	nd.pending = nil
	nd.out = nil
	nd.sm = s.knobs.newKV()
	nd.applied = 0
	if rs.Snapshot != nil {
		// The state machine starts from the durable snapshot; entries
		// after it are applied again as they commit.
		if err := nd.sm.Restore(rs.Snapshot.Data); err != nil {
			return fmt.Errorf("node %d: restore from its snapshot at %d: %w", nd.id, rs.Snapshot.Index, err)
		}
		nd.applied = rs.Snapshot.Index
	}
	nd.waiters = waiters{}
	nd.reads = nil
	s.schedule(&event{at: s.now + uniform(s.rng, 0, nd.tickMicros-1), kind: evTick, node: i, incarnation: nd.incarnation})
	return nil
}

// MaxPendingEvents bounds the event queue. A correct run stays orders of
// magnitude below it (the chaos reports record the peak per run); only a
// broken system can exceed it, for example a message storm in which
// duplicated replies each trigger another send and the number of messages
// in flight grows exponentially while virtual time barely moves. The run
// then stops with an *EventBudgetError (a LIVENESS_FAILURE) instead of
// exhausting memory.
const MaxPendingEvents = 100_000

// EventBudgetError stops a run whose event queue reached MaxPendingEvents.
type EventBudgetError struct {
	Pending int
	// Kinds counts the pending events by kind, e.g. "deliver MsgAppResp".
	Kinds string
}

// Error implements error.
func (e *EventBudgetError) Error() string {
	return fmt.Sprintf("event budget exceeded: %d pending events (%s); a message storm", e.Pending, e.Kinds)
}

func (s *Sim) schedule(e *event) {
	if s.q.len() >= MaxPendingEvents {
		if s.err == nil {
			s.fail(&EventBudgetError{Pending: s.q.len(), Kinds: s.q.kinds()})
		}
		return
	}
	s.seq++
	e.seq = s.seq
	s.q.push(e)
	s.maxQueue = max(s.maxQueue, s.q.len())
}

// MaxQueue returns the largest number of pending events so far.
func (s *Sim) MaxQueue() int { return s.maxQueue }

// Schedule runs fn at virtual time at (or now, if at is in the past). label
// appears in the trace. Scenarios use it for partitions and other actions.
func (s *Sim) Schedule(at int64, label string, fn func()) {
	s.schedule(&event{at: max(at, s.now), kind: evFunc, fn: fn, label: label})
}

// Now returns the current virtual time in microseconds.
func (s *Sim) Now() int64 { return s.now }

// IDs returns the node IDs in order.
func (s *Sim) IDs() []raft.ID { return append([]raft.ID(nil), s.ids...) }

// Steps returns the number of events processed so far.
func (s *Sim) Steps() uint64 { return s.steps }

// Net returns the simulated network, for partitions and weather.
func (s *Sim) Net() *Net { return s.net }

// Profile returns the run's profile.
func (s *Sim) Profile() Profile { return s.prof }

// MaxEntriesPerMsg returns the run's batch size (0: the raft default).
func (s *Sim) MaxEntriesPerMsg() int { return s.maxEntries }

// ReproArgs describes the run's seed and profile.
func (s *Sim) ReproArgs() string { return s.seedLn }

func (s *Sim) pos(id raft.ID) int {
	i := int(id) - 1
	if i < 0 || i >= len(s.nodes) {
		panic(fmt.Sprintf("sim: unknown node %d", id))
	}
	return i
}

// Status returns node id's Raft status.
func (s *Sim) Status(id raft.ID) raft.Status { return s.nodes[s.pos(id)].rn.Status() }

// Alive reports whether node id is running.
func (s *Sim) Alive(id raft.ID) bool { return s.nodes[s.pos(id)].alive }

// Storage returns node id's storage (read-only use by checks and tests).
func (s *Sim) Storage(id raft.ID) *storage.MemStorage { return s.nodes[s.pos(id)].st }

// Leader returns the leader acknowledged by a quorum: a live node in the
// leader role such that a majority of the cluster (itself included) is alive
// and reports it as the leader of its term. ok is false if there is none.
func (s *Sim) Leader() (id raft.ID, ok bool) {
	for _, nd := range s.nodes {
		if !nd.alive {
			continue
		}
		st := nd.rn.Status()
		if st.Role != raft.RoleLeader {
			continue
		}
		acks := 0
		for _, o := range s.nodes {
			if !o.alive {
				continue
			}
			if os := o.rn.Status(); os.Term == st.Term && os.Lead == st.ID {
				acks++
			}
		}
		if acks >= len(s.nodes)/2+1 {
			return st.ID, true
		}
	}
	return raft.None, false
}

// Crash simulates a power loss at node id (docs/PLAN.md §7.3): its volatile
// state, its outstanding Ready (whose messages were never sent) and its
// state machine are gone, and MemStorage resolves the writes whose sync had
// not completed according to mode. Events already scheduled for the node
// are ignored; messages in flight to it are dropped while it is down.
func (s *Sim) Crash(id raft.ID, mode storage.CrashMode) (storage.CrashReport, error) {
	nd := s.nodes[s.pos(id)]
	if !nd.alive {
		return storage.CrashReport{}, ErrNodeDown
	}
	rep := nd.st.Crash(mode, s.rng)
	nd.alive = false
	nd.paused, nd.deferred = false, nil // a killed process loses its input
	nd.pending = nil
	nd.out = nil
	nd.waiters = waiters{} // lost with the node: their clients time out
	nd.reads = nil
	nd.incarnation++
	return rep, nil
}

// Restart starts a crashed node again from its durable state with a fresh
// raft.Node and an empty KV state machine that re-applies entries as they
// are committed again. The checker verifies the durable state first: its term
// covers every term the node sent, and its log satisfies Log Matching.
func (s *Sim) Restart(id raft.ID) error {
	i := s.pos(id)
	nd := s.nodes[i]
	if nd.alive {
		return fmt.Errorf("sim: restart of node %d, which is running", id)
	}
	rs, err := nd.st.Load()
	if err != nil {
		s.fail(fmt.Errorf("restart of node %d: %w", id, err))
		return s.err
	}
	if err := s.inv.OnRestart(s.now, id, rs); err != nil {
		s.fail(err)
		return s.err
	}
	if err := s.start(i); err != nil {
		s.fail(fmt.Errorf("restart of node %d: %w", id, err))
		return s.err
	}
	return nil
}

// Applied returns node id's last applied index and the StateHash of its KV
// state machine.
func (s *Sim) Applied(id raft.ID) (index, hash uint64) {
	nd := s.nodes[s.pos(id)]
	return nd.applied, nd.sm.StateHash()
}

// KV returns node id's state machine, for read-only use by tests.
func (s *Sim) KV(id raft.ID) *kv.StateMachine { return s.nodes[s.pos(id)].sm }

// CheckConvergence checks that every live node applied the same entries and
// reached the same KV state hash (docs/PLAN.md §7.5). A violation also stops
// the run.
func (s *Sim) CheckConvergence() error {
	var reps []invariants.Replica
	for _, nd := range s.nodes {
		if nd.alive {
			reps = append(reps, invariants.Replica{ID: nd.id, Applied: nd.applied, Hash: nd.sm.StateHash()})
		}
	}
	if err := s.inv.CheckConvergence(s.now, reps); err != nil {
		s.fail(err)
		return err
	}
	return nil
}

// ErrNodeDown is returned by Propose on a node that is not running.
var ErrNodeDown = errors.New("sim: node is down")

// Propose hands data to node id as a client command, as a request reaching
// that node would. It returns what raft.Node.Propose returned (for example
// a *raft.NotLeaderError), or ErrNodeDown.
func (s *Sim) Propose(id raft.ID, data []byte) (index, term uint64, err error) {
	i := s.pos(id)
	nd := s.nodes[i]
	if !nd.alive {
		return 0, 0, ErrNodeDown
	}
	index, term, err = nd.rn.Propose(data)
	if err != nil {
		return 0, 0, err
	}
	s.check(i)
	s.pump(i)
	return index, term, nil
}

// Isolate cuts every link to and from node id.
func (s *Sim) Isolate(id raft.ID) { s.net.Isolate(s.pos(id)) }

// SetLink sets the directed link from -> to.
func (s *Sim) SetLink(from, to raft.ID, up bool) { s.net.SetLink(s.pos(from), s.pos(to), up) }

// Heal restores every link.
func (s *Sim) Heal() { s.net.Heal() }

// Pause pauses node id's process (like SIGSTOP): until Resume it does not
// tick, and the messages, sync completions and client requests that reach
// it wait, in order. Its clock stops, so on resume it handles the backlog
// late: replies it sends then may be stale, and a paused leader may
// still believe it leads. It returns ErrNodeDown for a crashed node.
func (s *Sim) Pause(id raft.ID) error {
	nd := s.nodes[s.pos(id)]
	if !nd.alive {
		return ErrNodeDown
	}
	nd.paused = true
	return nil
}

// Resume resumes a paused node: the events that waited are scheduled now,
// in their original order. Resuming a node that is not paused does
// nothing.
func (s *Sim) Resume(id raft.ID) {
	nd := s.nodes[s.pos(id)]
	if !nd.paused {
		return
	}
	nd.paused = false
	for _, e := range nd.deferred {
		e.at = s.now
		s.schedule(e)
	}
	nd.deferred = nil
}

// Paused reports whether node id is paused.
func (s *Sim) Paused(id raft.ID) bool { return s.nodes[s.pos(id)].paused }

// deferIfPaused keeps an event for node i until it resumes, if it is
// paused, and reports whether it did.
func (s *Sim) deferIfPaused(i int, e *event) bool {
	nd := s.nodes[i]
	if !nd.paused {
		return false
	}
	nd.deferred = append(nd.deferred, e)
	return true
}

// SetDisk replaces the sync latency distribution (disk weather).
func (s *Sim) SetDisk(l Latency) { s.disk = l }

// TraceHash returns the hex SHA-256 of the trace so far. Two runs with the
// same seed, profile, commit and Go version produce the same hash.
func (s *Sim) TraceHash() string { return hex.EncodeToString(s.hash.Sum(nil)) }

// Err returns the first error the run hit, if any.
func (s *Sim) Err() error { return s.err }

func (s *Sim) fail(err error) {
	if s.err == nil {
		s.err = fmt.Errorf("t=%dus: %w", s.now, err)
	}
}

// Step processes the next event. It returns false if the queue is empty.
func (s *Sim) Step() (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	if s.q.len() == 0 {
		return false, nil
	}
	e := s.q.pop()
	s.now = e.at
	s.steps++
	s.process(e)
	return true, s.err
}

// RunUntil processes every event with time <= t, then sets the clock to t.
func (s *Sim) RunUntil(t int64) error {
	for s.err == nil && s.q.len() > 0 && s.q.peek().at <= t {
		if _, err := s.Step(); err != nil {
			return err
		}
	}
	if s.err != nil {
		return s.err
	}
	s.now = max(s.now, t)
	return nil
}

// RunFor runs for d microseconds of virtual time.
func (s *Sim) RunFor(d int64) error { return s.RunUntil(s.now + d) }

// RunUntilCond processes events until cond holds (checked after every event)
// or the virtual time would pass deadline. It reports whether cond held.
func (s *Sim) RunUntilCond(deadline int64, cond func() bool) (bool, error) {
	if cond() {
		return true, nil
	}
	for s.err == nil && s.q.len() > 0 && s.q.peek().at <= deadline {
		if _, err := s.Step(); err != nil {
			return false, err
		}
		if cond() {
			return true, nil
		}
	}
	if s.err != nil {
		return false, s.err
	}
	s.now = max(s.now, deadline)
	return false, nil
}

func (s *Sim) process(e *event) {
	switch e.kind {
	case evFunc:
		s.record(e, -1, nil)
		e.fn()
		return
	case evTick:
		nd := s.nodes[e.node]
		if !nd.alive || e.incarnation != nd.incarnation || s.deferIfPaused(e.node, e) {
			return
		}
		nd.rn.Tick()
		s.record(e, e.node, nil)
		s.check(e.node)
		s.pump(e.node)
		s.schedule(&event{at: s.now + nd.tickMicros, kind: evTick, node: e.node, incarnation: nd.incarnation})
	case evDeliver:
		nd := s.nodes[e.node]
		from := int(e.msg.From) - 1
		if nd.alive && s.deferIfPaused(e.node, e) {
			return // the link is checked when it is delivered
		}
		if !nd.alive || !s.net.Up(from, e.node) {
			s.record(e, e.node, &e.msg) // dropped at delivery
			return
		}
		if s.onDeliver != nil {
			s.onDeliver(s.now, e.msg, nd.rn.Status())
		}
		if err := nd.rn.Step(e.msg); err != nil {
			s.fail(err)
			return
		}
		if e.msg.Type == raft.MsgVote {
			// Record the voter's log at the moment it grants, for the
			// check of its reply (persist.go).
			if st := nd.rn.Status(); st.Term == e.msg.Term && st.Vote == e.msg.From {
				s.persist.recordGrant(grantKey{nd.id, nd.incarnation, st.Term}, logPos{st.LastIndex, st.LastTerm})
			}
		}
		s.record(e, e.node, &e.msg)
		s.check(e.node)
		s.pump(e.node)
	case evSyncComplete:
		if nd := s.nodes[e.node]; nd.alive && e.incarnation == nd.incarnation && s.deferIfPaused(e.node, e) {
			return
		}
		s.syncComplete(e)
	case evClientStart:
		s.record(e, -1, nil)
		s.clientStart(s.clients[e.client])
	case evClientTimer:
		s.record(e, -1, nil)
		c := s.clients[e.client]
		s.clientActions(c, c.sm.OnTimer(s.now, e.timer))
	case evClientResp:
		s.record(e, -1, nil)
		c := s.clients[e.client]
		acts := c.sm.OnResponse(s.now, e.cresp.attempt, e.cresp.resp)
		if s.onClientOK != nil {
			for _, a := range acts {
				if cp, ok := a.(*clientsm.Complete); ok && cp.Outcome == clientsm.OutcomeOK {
					s.onClientOK(s.now, e.client, raft.ID(e.cresp.from+1))
				}
			}
		}
		s.clientActions(c, acts)
	case evClientReq:
		nd := s.nodes[e.node]
		if nd.alive && s.deferIfPaused(e.node, e) {
			return
		}
		s.record(e, e.node, nil)
		if !nd.alive {
			s.clientNet.toDownNode++
			return // lost: the client times out
		}
		s.serveClient(e.node, e.creq)
	}
}

// pump takes the node's next Ready, if any and if none is outstanding. Its
// persistence goes to MemStorage as pending, and a sync-complete event is
// scheduled after a disk latency drawn from the profile; a Ready with
// nothing to persist completes after zero latency (docs/PLAN.md §4.2).
func (s *Sim) pump(i int) {
	nd := s.nodes[i]
	if !nd.alive || nd.pending != nil || !nd.rn.HasReady() {
		return
	}
	rd := nd.rn.Ready()
	nd.pending = &rd
	nd.out = outMessages(nd.rn, rd)
	for k := range nd.out {
		if m := nd.out[k].m; m.Type == raft.MsgVoteResp && m.VoteGranted {
			nd.out[k].grant, nd.out[k].hasGrant = s.persist.grants[grantKey{nd.id, nd.incarnation, m.Term}]
		}
	}
	var lat int64
	if rd.MustPersist() {
		if err := nd.st.Save(rd.HardState, rd.TruncateFrom, rd.Entries, rd.Snapshot); err != nil {
			s.fail(fmt.Errorf("node %d: save: %w", nd.id, err))
			return
		}
		if rd.Snapshot != nil {
			if err := s.inv.OnPersistSnapshot(s.now, nd.id, *rd.Snapshot); err != nil {
				s.fail(err)
				return
			}
		}
		if err := s.inv.OnPersist(s.now, nd.id, rd.TruncateFrom, rd.Entries); err != nil {
			s.fail(err)
			return
		}
		lat = s.disk.draw(s.rng)
		replace := rd.TruncateFrom != 0 && len(rd.Entries) > 0
		var keep []outMsg
		for _, o := range nd.out {
			early := s.unsafeReleaseAtSave || s.knobs.releaseAtSave() ||
				(s.unsafeReleaseAckOnReplace && replace && o.m.Type == raft.MsgAppResp && o.m.Success && o.m.MatchIndex >= rd.TruncateFrom)
			if early {
				s.send(o)
			} else {
				keep = append(keep, o)
			}
		}
		nd.out = keep
	}
	s.schedule(&event{at: s.now + lat, kind: evSyncComplete, node: i, incarnation: nd.incarnation})
}

// syncComplete finishes node i's outstanding Ready: the saved state becomes
// durable, and only now are its messages released, its committed entries
// applied and Advance called (docs/PLAN.md §4.2).
func (s *Sim) syncComplete(e *event) {
	i := e.node
	nd := s.nodes[i]
	if !nd.alive || e.incarnation != nd.incarnation || nd.pending == nil {
		return // the node crashed after Save: the Ready never completes
	}
	rd := *nd.pending
	out := nd.out
	nd.pending, nd.out = nil, nil
	if rd.MustPersist() {
		if err := nd.st.CompleteSync(); err != nil {
			s.fail(fmt.Errorf("node %d: %w", nd.id, err))
			return
		}
	}
	s.record(e, e.node, nil)
	for _, o := range out {
		s.send(o)
	}
	if snap := rd.Snapshot; snap != nil {
		// InstallSnapshot: the state machine is replaced by the
		// snapshot's, and applying continues after its index (§7).
		if err := s.inv.OnRestore(s.now, nd.id, *snap); err != nil {
			s.fail(err)
			return
		}
		if err := nd.sm.Restore(snap.Data); err != nil {
			s.fail(fmt.Errorf("node %d: restore from the snapshot at %d: %w", nd.id, snap.Index, err))
			return
		}
		nd.applied = snap.Index
		s.snapStats.Installed++
		// Waiters at or below the snapshot can never see their entries
		// applied here (only a follower installs a snapshot, and a
		// follower has none, but the rule is the same).
		s.answerAll(i, nd.waiters.onApply(snap.Index, 0, kv.Result{}))
	}
	if len(rd.CommittedEntries) > 0 {
		if err := s.inv.OnApply(s.now, nd.id, rd.CommittedEntries); err != nil {
			s.fail(err)
			return
		}
		for _, e := range rd.CommittedEntries {
			var res kv.Result
			if e.Type == raft.EntryNormal {
				res = nd.sm.Apply(e.Data)
				if errors.Is(res.Err, kv.ErrStale) {
					s.staleApplies++
				}
			}
			nd.applied = e.Index
			s.answerAll(i, nd.waiters.onApply(e.Index, e.Term, res))
		}
		if s.onApply != nil {
			s.onApply(s.now, nd.id, rd.CommittedEntries)
		}
	}
	if len(rd.ReadStates) > 0 || len(nd.reads) > 0 {
		s.serveReads(i, rd.ReadStates)
	}
	nd.rn.Advance(rd)
	s.maybeCompact(i)
	s.check(e.node)
	s.pump(e.node)
}

// SnapshotStats counts a run's snapshots.
type SnapshotStats struct {
	// Taken counts snapshots nodes took of their own state machines
	// (compactions); Installed counts snapshots installed from a leader
	// (InstallSnapshot).
	Taken     int `json:"taken"`
	Installed int `json:"installed"`
}

// Snapshots returns the run's snapshot counts.
func (s *Sim) Snapshots() SnapshotStats { return s.snapStats }

// SnapshotThreshold returns the run's snapshot threshold (0: none).
func (s *Sim) SnapshotThreshold() int { return s.snapThreshold }

// maybeCompact takes a snapshot of node i's state machine at its applied
// index once it has applied snapThreshold entries since its last snapshot
// (docs/PLAN.md §6), as the real server does between two Readies: the
// snapshot is durable at once (MemStorage.Compact, which models the
// server's snapshot file, written and fsynced before its next Ready) and
// the node drops the log it covers.
func (s *Sim) maybeCompact(i int) {
	nd := s.nodes[i]
	if s.snapThreshold == 0 || !nd.alive || nd.pending != nil || nd.st.HasPending() {
		return
	}
	st := nd.rn.Status()
	if nd.applied < st.SnapIndex+uint64(s.snapThreshold) || st.Applied != nd.applied {
		return
	}
	if err := nd.rn.Compact(nd.applied, nd.sm.Snapshot()); err != nil {
		s.fail(fmt.Errorf("node %d: %w", nd.id, err))
		return
	}
	snap := nd.rn.Snapshot()
	if err := nd.st.Compact(*snap); err != nil {
		s.fail(fmt.Errorf("node %d: %w", nd.id, err))
		return
	}
	if err := s.inv.OnCompact(s.now, nd.id, *snap); err != nil {
		s.fail(err)
		return
	}
	s.snapStats.Taken++
}

// check runs the invariant checks on node i after a step (docs/PLAN.md
// §7.5); a violation stops the run. It also fails the node's waiters once
// it is no longer the leader of the term they were proposed in.
func (s *Sim) check(i int) {
	nd := s.nodes[i]
	if err := s.inv.AfterStep(s.now, nd.rn); err != nil {
		s.fail(err)
	}
	if nd.waiters.len() > 0 {
		if st := nd.rn.Status(); st.Role != raft.RoleLeader || st.Term != nd.waiters.term {
			s.answerAll(i, nd.waiters.failAll())
		}
	}
	if len(nd.reads) > 0 {
		s.failUnconfirmedReads(i)
	}
}

// send hands a released message to SimNet.
func (s *Sim) send(o outMsg) {
	m := o.m
	from, to := int(m.From)-1, int(m.To)-1
	if from < 0 || from >= len(s.nodes) || to < 0 || to >= len(s.nodes) {
		s.fail(fmt.Errorf("message %v from %d to unknown node %d", m.Type, m.From, m.To))
		return
	}
	// The driver contract (docs/PLAN.md §4.2, P20): nothing leaves before
	// the persistence it depends on has completed; and a granted vote
	// respects §5.4.1 (VoteUpToDate).
	if s.driverChecks {
		if err := s.persist.check(s.nodes[from].st, o); err != nil {
			var v *invariants.Violation
			if errors.As(err, &v) {
				v.Time = s.now
			}
			s.fail(err)
		}
	}
	if err := s.inv.OnSend(s.now, m); err != nil {
		s.fail(err)
	}
	if s.onSend != nil {
		s.onSend(s.now, m)
	}
	for _, d := range s.net.plan(s.rng, from, to) {
		s.schedule(&event{at: s.now + d, kind: evDeliver, node: to, msg: m})
	}
}

// record appends one event to the trace hash (and the text trace): time,
// kind, node, message fields and the node's resulting state. It contains
// only integers and IDs, never pointers (docs/PLAN.md §7.2).
func (s *Sim) record(e *event, node int, m *raft.Message) {
	b := s.tbuf[:0]
	b = binary.LittleEndian.AppendUint64(b, uint64(s.now))
	b = append(b, byte(e.kind))
	b = binary.LittleEndian.AppendUint64(b, uint64(int64(node)))
	if m != nil {
		b = append(b, byte(m.Type))
		for _, v := range []uint64{
			uint64(m.From), uint64(m.To), m.Term, m.LastLogIndex, m.LastLogTerm,
			m.PrevLogIndex, m.PrevLogTerm, uint64(len(m.Entries)), m.LeaderCommit,
			m.MatchIndex, m.ConflictIndex, m.ConflictTerm, m.RejectIndex,
		} {
			b = binary.LittleEndian.AppendUint64(b, v)
		}
		b = append(b, boolByte(m.VoteGranted), boolByte(m.Success))
		// Only snapshot runs send MsgSnap; leaving it out otherwise keeps
		// the traces of the other runs as they were.
		if m.Snapshot != nil {
			b = binary.LittleEndian.AppendUint64(b, m.Snapshot.Index)
			b = binary.LittleEndian.AppendUint64(b, m.Snapshot.Term)
		}
		// Only ReadIndex runs set Context; leaving a zero out keeps the
		// trace of a log-read run as it was before ReadIndex existed.
		if m.Context != 0 {
			b = binary.LittleEndian.AppendUint64(b, m.Context)
		}
	}
	if e.creq != nil {
		for _, v := range []uint64{uint64(e.creq.client), e.creq.attempt, e.creq.req.Seq} {
			b = binary.LittleEndian.AppendUint64(b, v)
		}
	}
	if e.kind == evClientStart || e.kind == evClientTimer || e.kind == evClientResp {
		b = binary.LittleEndian.AppendUint64(b, uint64(e.client))
		b = binary.LittleEndian.AppendUint64(b, e.timer)
		if e.cresp != nil {
			b = binary.LittleEndian.AppendUint64(b, e.cresp.attempt)
			b = append(b, byte(e.cresp.resp.Status))
		}
	}
	var st raft.Status
	if node >= 0 && s.nodes[node].alive {
		st = s.nodes[node].rn.Status()
		b = append(b, byte(st.Role))
		nd := s.nodes[node]
		for _, v := range []uint64{st.Term, uint64(st.Vote), uint64(st.Lead), st.Commit, st.LastIndex, nd.applied, nd.sm.StateHash()} {
			b = binary.LittleEndian.AppendUint64(b, v)
		}
	}
	if e.kind == evFunc {
		b = append(b, e.label...)
	}
	s.hash.Write(b)
	s.tbuf = b
	if s.trace != nil {
		s.writeTrace(e, node, m, st)
	}
}

func (s *Sim) writeTrace(e *event, node int, m *raft.Message, st raft.Status) {
	line := fmt.Sprintf("%12.3fms %-7s", float64(s.now)/1000, e.kind)
	switch {
	case e.kind == evFunc:
		line += " " + e.label
	case node >= 0:
		line += fmt.Sprintf(" n%d", node+1)
	default:
		line += fmt.Sprintf(" c%d", e.client)
	}
	if e.creq != nil {
		line += fmt.Sprintf(" c%d attempt %d seq %d %v %q", e.creq.client, e.creq.attempt, e.creq.req.Seq, e.creq.req.Op.Kind, e.creq.req.Op.Key)
	}
	if e.cresp != nil {
		line += fmt.Sprintf(" attempt %d status %d", e.cresp.attempt, e.cresp.resp.Status)
	}
	if m != nil {
		line += fmt.Sprintf(" %s %d->%d t%d", m.Type, m.From, m.To, m.Term)
	}
	if node >= 0 && s.nodes[node].alive {
		line += fmt.Sprintf(" | %s t%d lead=%d commit=%d last=%d applied=%d", st.Role, st.Term, st.Lead, st.Commit, st.LastIndex, s.nodes[node].applied)
	}
	fmt.Fprintln(s.trace, line)
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}
