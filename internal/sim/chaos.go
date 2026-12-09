package sim

import (
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/lincheck"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
)

// ChaosProfile is a named, versioned chaos-run configuration
// (docs/PLAN.md §7.3): the cluster, the client workload, the phases and the
// nemesis. A seed plus a profile name fully determine a run for a given
// commit and Go version. Times are virtual microseconds.
type ChaosProfile struct {
	Name    string
	Version int
	// Cluster is the simulator profile: nodes, timing, clock skew, and the
	// base network and disk weather the nemesis returns to.
	Cluster Profile
	// Work is the client workload. Its Stop must be ChaosEnd: clients
	// start operations until the chaos phase ends.
	Work Workload
	// The nemesis acts in [ChaosStart, ChaosEnd). At ChaosEnd it heals
	// everything, and the run then has Settle to settle.
	ChaosStart, ChaosEnd int64
	Settle               int64
	Nemesis              NemesisConfig
	// LinTimeout is the Porcupine budget of one run (docs/PLAN.md §7.4).
	LinTimeout time.Duration
}

// Validate checks the profile for consistency.
func (p ChaosProfile) Validate() error {
	if p.Name == "" || p.Cluster.Name != p.Name || p.Cluster.Version != p.Version {
		return fmt.Errorf("sim: chaos profile %q: Cluster must carry the same name and version", p.Name)
	}
	if err := p.Cluster.Validate(); err != nil {
		return err
	}
	if err := p.Work.validate(); err != nil {
		return fmt.Errorf("chaos profile %s: %w", p.Name, err)
	}
	if p.Work.Stop != p.ChaosEnd {
		return fmt.Errorf("sim: chaos profile %s: Work.Stop must be ChaosEnd", p.Name)
	}
	if p.ChaosStart < 0 || p.ChaosEnd <= p.ChaosStart || p.Settle <= 0 {
		return fmt.Errorf("sim: chaos profile %s: need 0 <= ChaosStart < ChaosEnd and Settle > 0", p.Name)
	}
	if p.LinTimeout <= 0 {
		return fmt.Errorf("sim: chaos profile %s: LinTimeout must be positive", p.Name)
	}
	if err := p.Nemesis.validate(p.Cluster.Nodes); err != nil {
		return fmt.Errorf("chaos profile %s: %w", p.Name, err)
	}
	return nil
}

// chaosNemesis is the generic nemesis of the chaos profiles: every 0.2-1 s
// one action among crashes (the leader half the time, half of them timed
// to land between a Save and its sync), process pauses (the leader half
// the time), the five partition kinds (or the heal of the current one),
// network weather and disk weather. At most 2 nodes are crashed or paused
// at once.
var chaosNemesis = NemesisConfig{
	IntervalMin: 200_000, IntervalMax: 1_000_000,
	CrashWeight: 3, PauseWeight: 2, PartitionWeight: 3, WeatherWeight: 2, DiskWeight: 1,
	MaxDown: 2, DownMin: 50_000, DownMax: 2_000_000, PauseMin: 100_000, PauseMax: 2_000_000,
	LeaderPercent: 50, InWindowPercent: 50,
	PartitionMin: 500_000, PartitionMax: 3_000_000,
	WeatherMin: 1_000_000, WeatherMax: 5_000_000,
	DelayMaxMicros: 50_000, SpikeMaxMicros: 500_000, SpikeMaxPercent: 5,
	LossMaxPercent: 20, DupMaxPercent: 10,
	SlowDisk: Latency{MinMicros: 1_000, MaxMicros: 20_000, SpikePercent: 5, SpikeMinMicros: 50_000, SpikeMaxMicros: 200_000},
	DiskMin:  1_000_000, DiskMax: 5_000_000,
}

// chaosCluster returns the 5-node cluster of the chaos profiles with the
// given name, version and base network weather.
func chaosCluster(name string, version int, net NetWeather) Profile {
	return Profile{
		Name: name, Version: version,
		Nodes: 5, TickMicros: 10_000, ElectionTicks: 10, HeartbeatTicks: 1, ClockSkewPercent: 5,
		Net:  net,
		Disk: defaultDisk,
		// Small batches exercise multi-batch catch-up and batch
		// boundaries; 256 is the production default.
		BatchSizes: []int{4, 16, 256},
	}
}

// calmNet is the base network weather of the chaos profiles: 1-10 ms, no
// loss, no duplication. The nemesis adds the rest.
var calmNet = NetWeather{Delay: Latency{MinMicros: 1_000, MaxMicros: 10_000}}

var chaosProfiles = append(baseChaosProfiles,
	// The generic profiles with Gets answered by ReadIndex instead of the
	// log (task 6.5): everything else is the same.
	withReadIndex(baseChaosProfiles[1]), withReadIndex(baseChaosProfiles[2]),
	// The generic chaos profile with snapshots (task 7.3): every node
	// takes a snapshot and compacts its log every 20-50 applied entries
	// (drawn per run), so every follower the nemesis crashes, pauses or
	// partitions for more than a few hundred milliseconds falls behind the
	// leader's snapshot and must catch up by InstallSnapshot; in either
	// read mode.
	snapshotProfile, withReadIndex(snapshotProfile))

// snapshotProfile is the chaos profile as "snapshot", with snapshot
// thresholds of 20-50 entries.
var snapshotProfile = func() ChaosProfile {
	p := baseChaosProfiles[1]
	p.Name, p.Cluster.Name = "snapshot", "snapshot"
	p.Cluster.SnapshotMin, p.Cluster.SnapshotMax = 20, 50
	return p
}()

// withReadIndex returns p as profile "<name>-readindex": the same run with
// servers answering Gets by ReadIndex.
func withReadIndex(p ChaosProfile) ChaosProfile {
	p.Name += "-readindex"
	p.Cluster.Name = p.Name
	p.Cluster.ReadMode = ReadIndex
	return p
}

var baseChaosProfiles = []ChaosProfile{
	{
		// smoke: the chaos profile shortened to 10 s of chaos, with the
		// keyspace scaled down with it and the CI Porcupine budget; it
		// runs in make check.
		Name: "smoke", Version: 1,
		Cluster: chaosCluster("smoke", 1, calmNet),
		Work: Workload{
			Clients: 5, Keys: 6, ReadOnlyClients: 1,
			Start: second / 2, Stop: 11 * second, ThinkMin: 0, ThinkMax: 10_000,
			GetPercent: 40, DeletePercent: 10,
			OpTimeout: 5 * second,
		},
		ChaosStart: 1 * second, ChaosEnd: 11 * second, Settle: 10 * second,
		Nemesis:    chaosNemesis,
		LinTimeout: 5 * time.Second,
	},
	{
		// chaos: the generic profile (docs/PLAN.md §7.3): 30 s of chaos
		// with every fault kind, 5 clients (one read-only), and 12 keys,
		// so that the busiest keys see about 150 operations in a run
		// (§7.4) and keys are contended.
		Name: "chaos", Version: 1,
		Cluster: chaosCluster("chaos", 1, calmNet),
		Work: Workload{
			Clients: 5, Keys: 12, ReadOnlyClients: 1,
			Start: second / 2, Stop: 31 * second, ThinkMin: 0, ThinkMax: 10_000,
			GetPercent: 40, DeletePercent: 10,
			OpTimeout: 5 * second,
		},
		ChaosStart: 1 * second, ChaosEnd: 31 * second, Settle: 10 * second,
		Nemesis:    chaosNemesis,
		LinTimeout: 30 * time.Second,
	},
	{
		// dup-heavy: the chaos profile on a network that duplicates 30% of
		// messages with long, uneven delays (1-30 ms, 10% spikes of
		// 100-400 ms), and clients that give up on an attempt after
		// 100 ms, so retries and late duplicates of client requests are
		// common (stale sessions, pitfall P21). Generic: every fault kind
		// of the chaos profile stays on.
		Name: "dup-heavy", Version: 1,
		Cluster: chaosCluster("dup-heavy", 1, NetWeather{
			Delay:      Latency{MinMicros: 1_000, MaxMicros: 30_000, SpikePercent: 10, SpikeMinMicros: 100_000, SpikeMaxMicros: 400_000},
			DupPercent: 30,
		}),
		Work: Workload{
			Clients: 5, Keys: 12, ReadOnlyClients: 1,
			Start: second / 2, Stop: 31 * second, ThinkMin: 0, ThinkMax: 10_000,
			GetPercent: 40, DeletePercent: 10,
			AttemptTimeout: 100_000, OpTimeout: 5 * second,
		},
		ChaosStart: 1 * second, ChaosEnd: 31 * second, Settle: 10 * second,
		Nemesis: func() NemesisConfig {
			c := chaosNemesis
			c.DupMaxPercent = 50
			return c
		}(),
		LinTimeout: 30 * time.Second,
	},
}

// ChaosProfileNames lists the built-in chaos profiles in a stable order.
func ChaosProfileNames() []string {
	names := make([]string, len(chaosProfiles))
	for i, p := range chaosProfiles {
		names[i] = p.Name
	}
	slices.Sort(names)
	return names
}

// LookupChaosProfile returns the built-in chaos profile with the given name.
func LookupChaosProfile(name string) (ChaosProfile, error) {
	for _, p := range chaosProfiles {
		if p.Name == name {
			return p, nil
		}
	}
	return ChaosProfile{}, fmt.Errorf("sim: unknown chaos profile %q (have %v)", name, ChaosProfileNames())
}

// Category is the result category of a chaos run (docs/PLAN.md §7.3).
// Only PASS is a pass.
type Category string

// The six result categories, reported separately.
const (
	CategoryPass            Category = "PASS"
	CategorySafety          Category = "SAFETY_VIOLATION"
	CategoryLinearizability Category = "LINEARIZABILITY_VIOLATION"
	CategoryLinUnknown      Category = "LINEARIZABILITY_UNKNOWN"
	CategoryLiveness        Category = "LIVENESS_FAILURE"
	// CategoryPanic covers a panic and any other error the run cannot
	// continue from (for example raft.Node.Step rejecting a message).
	CategoryPanic Category = "PANIC"
)

// Categories lists the result categories in report order.
func Categories() []Category {
	return []Category{CategoryPass, CategorySafety, CategoryLinearizability, CategoryLinUnknown, CategoryLiveness, CategoryPanic}
}

// LowCoverageOps is the completed-operation count below which a run is
// counted as LOW_COVERAGE. That count is reported on its own and never
// fails a run; it keeps weak runs visible.
const LowCoverageOps = 10

// RunOptions configures one chaos run.
type RunOptions struct {
	Seed    uint64
	Profile ChaosProfile
	// Knob names one injected bug of the raftbugs build (KnobNames), for
	// the harness self-test; empty for none.
	Knob string
	// Trace, if non-nil, receives the text trace.
	Trace io.Writer
	// LinTimeout overrides the profile's Porcupine budget if positive.
	LinTimeout time.Duration
	// EndToEndOnly turns off the driver-level checks (Config.EndToEndOnly).
	EndToEndOnly bool

	// Test hooks: setup runs right after the cluster is built, afterHeal
	// right after the heal at ChaosEnd, and beforeLin right before the
	// linearizability check.
	setup     func(*Sim)
	afterHeal func(*Sim)
	beforeLin func(*Sim)
}

// RunResult is the outcome of one chaos run.
type RunResult struct {
	Seed    uint64 `json:"seed"`
	Profile string `json:"profile"`
	Knob    string `json:"knob,omitempty"`
	// EndToEndOnly is set for a run without the driver-level checks.
	EndToEndOnly bool     `json:"end_to_end_only,omitempty"`
	Category     Category `json:"category"`
	// Detail is the violated property (SAFETY_VIOLATION), what did not
	// settle (LIVENESS_FAILURE) or the panic value (PANIC).
	Detail string `json:"detail,omitempty"`
	// Error is the full error or panic report of a failed run.
	Error string `json:"error,omitempty"`
	// At is the virtual time (µs) of the violation, or of the run's end.
	At        int64  `json:"at_us"`
	Steps     uint64 `json:"steps"`
	TraceHash string `json:"trace_hash"`
	// CompletedOps counts the workload operations that completed with a
	// result (final reads excluded); UnknownOps those that did not.
	CompletedOps int `json:"completed_ops"`
	UnknownOps   int `json:"unknown_ops"`
	// FinalReads counts the final reads of the settle phase.
	FinalReads FinalReadStats `json:"final_reads"`
	// OpsPerKey lists the per-key history sizes Porcupine checked, and
	// LinMicros its wall-clock time.
	OpsPerKey []int `json:"ops_per_key,omitempty"`
	// MaxEntriesPerMsg is the run's batch size (0: the raft default).
	MaxEntriesPerMsg int `json:"max_entries_per_msg"`
	// MaxPendingEvents is the run's peak event-queue length (the budget
	// is MaxPendingEvents).
	MaxPendingEvents int `json:"max_pending_events"`
	// SnapshotThreshold is the run's snapshot threshold (0: none), and
	// Snapshots counts the snapshots taken and installed.
	SnapshotThreshold int           `json:"snapshot_threshold,omitempty"`
	Snapshots         SnapshotStats `json:"snapshots"`
	LinMicros         int64         `json:"lin_us"`
	WallMicros        int64         `json:"wall_us"`
	Faults            FaultStats    `json:"faults"`

	lin *lincheck.Result
}

// Pass reports whether the run passed.
func (r RunResult) Pass() bool { return r.Category == CategoryPass }

// StormDetail is the Detail of a LIVENESS_FAILURE whose event queue
// reached the event budget (MaxPendingEvents): a message storm.
const StormDetail = "event budget exceeded (message storm)"

// Storm reports whether the run was stopped by the event budget.
func (r RunResult) Storm() bool { return r.Category == CategoryLiveness && r.Detail == StormDetail }

// LowCoverage reports whether the run completed fewer than LowCoverageOps
// operations.
func (r RunResult) LowCoverage() bool { return r.CompletedOps < LowCoverageOps }

// Lin returns the run's linearizability check, if it ran.
func (r RunResult) Lin() (lincheck.Result, bool) {
	if r.lin == nil {
		return lincheck.Result{}, false
	}
	return *r.lin, true
}

// Summary describes the result in one short phrase, e.g.
// "SAFETY_VIOLATION(LeaderCompleteness) at t=12.345s". A liveness failure
// names only what did not settle; Error has every node's state.
func (r RunResult) Summary() string {
	c := string(r.Category)
	switch r.Category {
	case CategorySafety:
		c += "(" + r.Detail + ")"
	case CategoryLiveness:
		why, _, _ := strings.Cut(r.Detail, ";")
		c += "(" + why + ")"
	}
	return fmt.Sprintf("%s at t=%.3fs", c, float64(r.At)/1e6)
}

// ReproLine is the one-line repro of a run (docs/PLAN.md §7.3): the command
// that replays it, then the commit, the Go version and the result. A run
// with an injected bug replays with the raftbugs build and its -knob, and
// one without the driver-level checks with -end-to-end-only.
func ReproLine(r RunResult, commit, goVersion string) string {
	cmd := fmt.Sprintf("go run ./cmd/raftkv-sim -seed %d -profile %s", r.Seed, r.Profile)
	if r.Knob != "" {
		cmd = fmt.Sprintf("go run -tags raftbugs ./cmd/raftkv-sim -seed %d -profile %s -knob %s", r.Seed, r.Profile, r.Knob)
	}
	if r.EndToEndOnly {
		cmd += " -end-to-end-only"
	}
	return fmt.Sprintf("%s   # commit %s, %s, result=%s", cmd, commit, goVersion, r.Summary())
}

// RunChaos runs one chaos run (docs/PLAN.md §7.3). During the chaos phase
// the clients run and the nemesis injects faults; at ChaosEnd it heals
// everything (links, weather, crashed nodes restart); during settle the
// cluster must reach a leader that committed its whole log, applied on
// every node, with every client done, and then complete a final read of
// every key. Every invariant is checked after every step, replica
// convergence after settling, and the history with Porcupine at the end.
// The error is for an invalid configuration only; everything that happens
// in the run is in the result.
func RunChaos(o RunOptions) (res RunResult, err error) {
	p := o.Profile
	if err := p.Validate(); err != nil {
		return RunResult{}, err
	}
	start := time.Now()
	res = RunResult{Seed: o.Seed, Profile: p.Name, Knob: o.Knob, EndToEndOnly: o.EndToEndOnly}
	var s *Sim
	defer func() {
		if v := recover(); v != nil {
			res.Category = CategoryPanic
			res.Detail = fmt.Sprint(v)
			res.Error = fmt.Sprintf("panic: %v\n%s", v, debug.Stack())
		}
		if s != nil {
			if res.At == 0 {
				res.At = s.now
			}
			res.Steps = s.steps
			res.TraceHash = s.TraceHash()
			res.MaxPendingEvents = s.maxQueue
			res.SnapshotThreshold = s.snapThreshold
			res.Snapshots = s.snapStats
		}
		res.WallMicros = time.Since(start).Microseconds()
	}()

	s, err = New(Config{Seed: o.Seed, Profile: p.Cluster, Trace: o.Trace, Knob: o.Knob, EndToEndOnly: o.EndToEndOnly})
	if err != nil {
		return RunResult{}, err
	}
	res.MaxEntriesPerMsg = s.maxEntries
	if o.setup != nil {
		o.setup(s)
	}
	if err := s.AddClients(p.Work); err != nil {
		return RunResult{}, err
	}
	nem := newNemesis(s, p.Nemesis, p.ChaosEnd)
	s.Schedule(p.ChaosStart, "nemesis", nem.step)
	s.Schedule(p.ChaosEnd, "heal", func() {
		nem.heal()
		if o.afterHeal != nil {
			o.afterHeal(s)
		}
	})
	defer func() { res.Faults = nem.stats }()

	settled, detail := s.runChaosPhases(p)
	res.FinalReads = s.FinalReads()
	res.UnknownOps = s.UnknownOps() - res.FinalReads.Unknown
	for _, op := range s.history {
		if !op.Unknown {
			res.CompletedOps++
		}
	}
	res.CompletedOps -= res.FinalReads.OK
	if s.err != nil {
		res.classifyErr(s.err)
		return res, nil
	}
	if settled {
		if err := s.CheckConvergence(); err != nil {
			res.classifyErr(s.err)
			return res, nil
		}
	}
	res.At = s.now

	if o.beforeLin != nil {
		o.beforeLin(s)
	}
	timeout := p.LinTimeout
	if o.LinTimeout > 0 {
		timeout = o.LinTimeout
	}
	lr, err := s.CheckLinearizability(timeout)
	if err != nil {
		res.Category, res.Detail, res.Error = CategoryPanic, "malformed history", err.Error()
		return res, nil
	}
	res.lin = &lr
	res.OpsPerKey = lr.OpsPerKey
	res.LinMicros = lr.Elapsed.Microseconds()
	switch {
	case lr.Outcome == lincheck.OutcomeViolation:
		res.Category = CategoryLinearizability
		res.Error = fmt.Sprintf("Porcupine: the history of %d operations on %d keys is not linearizable (largest key history %d)", lr.Ops, lr.Keys, lr.MaxOpsPerKey)
	case !settled:
		res.Category, res.Detail = CategoryLiveness, detail
		res.Error = "LIVENESS_FAILURE: " + detail
	case lr.Outcome == lincheck.OutcomeUnknown:
		res.Category = CategoryLinUnknown
		res.Error = fmt.Sprintf("Porcupine timed out after %v on %d operations (largest key history %d); an unknown is never a pass", timeout, lr.Ops, lr.MaxOpsPerKey)
	default:
		res.Category = CategoryPass
	}
	return res, nil
}

// runChaosPhases runs the chaos phase and the settle phase. It reports
// whether the run settled, and if not, what did not settle. A violation
// stops the run early (s.err).
func (s *Sim) runChaosPhases(p ChaosProfile) (settled bool, detail string) {
	if err := s.RunUntil(p.ChaosEnd); err != nil {
		return false, ""
	}
	deadline := p.ChaosEnd + p.Settle
	ok, err := s.RunUntilCond(deadline, func() bool { return s.caughtUp() && s.ClientsIdle() })
	if err != nil {
		return false, ""
	}
	if !ok {
		return false, s.settleState("cluster did not catch up or clients did not finish")
	}
	if err := s.StartFinalReads(); err != nil {
		s.fail(err)
		return false, ""
	}
	ok, err = s.RunUntilCond(deadline, func() bool { return s.ClientsIdle() && s.caughtUp() })
	if err != nil {
		return false, ""
	}
	if !ok {
		return false, s.settleState("final reads did not finish")
	}
	if fr := s.FinalReads(); fr.OK != fr.Queued {
		return false, fmt.Sprintf("%d of %d final reads completed without a result", fr.Unknown, fr.Queued)
	}
	return true, ""
}

// caughtUp reports whether a quorum-acknowledged leader has committed its
// whole log and every node is running, holds that log and applied it.
func (s *Sim) caughtUp() bool {
	lead, ok := s.Leader()
	if !ok {
		return false
	}
	ls := s.Status(lead)
	if ls.Commit != ls.LastIndex {
		return false
	}
	for _, nd := range s.nodes {
		if !nd.alive || nd.applied != ls.Commit || nd.rn.Status().LastIndex != ls.LastIndex {
			return false
		}
	}
	return true
}

// settleState describes why the settle phase failed, with every node's
// state.
func (s *Sim) settleState(why string) string {
	var b strings.Builder
	b.WriteString(why)
	if _, ok := s.Leader(); !ok {
		b.WriteString("; no quorum-acknowledged leader")
	}
	for _, nd := range s.nodes {
		if !nd.alive {
			fmt.Fprintf(&b, "; n%d down", nd.id)
			continue
		}
		st := nd.rn.Status()
		fmt.Fprintf(&b, "; n%d %s t%d commit=%d last=%d applied=%d", nd.id, st.Role, st.Term, st.Commit, st.LastIndex, nd.applied)
	}
	busy := 0
	for _, c := range s.clients {
		if c.sm.Busy() {
			busy++
		}
	}
	fmt.Fprintf(&b, "; %d clients busy", busy)
	return b.String()
}

// classifyErr sets the category of a run stopped by err: a broken
// invariant is a SAFETY_VIOLATION, an exceeded event budget (a message
// storm) a LIVENESS_FAILURE, anything else a PANIC.
func (r *RunResult) classifyErr(err error) {
	r.Error = err.Error()
	var v *invariants.Violation
	if errors.As(err, &v) {
		r.Category, r.Detail, r.At = CategorySafety, v.Property, v.Time
		return
	}
	var eb *EventBudgetError
	if errors.As(err, &eb) {
		r.Category, r.Detail = CategoryLiveness, StormDetail
		return
	}
	r.Category, r.Detail = CategoryPanic, "error"
}
