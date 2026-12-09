package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"
)

// Latency is a delay distribution in virtual microseconds: uniform in
// [MinMicros, MaxMicros], except that with probability SpikePercent the delay
// is uniform in [SpikeMinMicros, SpikeMaxMicros] instead.
type Latency struct {
	MinMicros      int64
	MaxMicros      int64
	SpikePercent   int
	SpikeMinMicros int64
	SpikeMaxMicros int64
}

func (l Latency) validate(name string) error {
	if l.MinMicros < 0 || l.MaxMicros < l.MinMicros {
		return fmt.Errorf("sim: %s: need 0 <= MinMicros <= MaxMicros", name)
	}
	if l.SpikePercent < 0 || l.SpikePercent > 100 {
		return fmt.Errorf("sim: %s: SpikePercent outside [0,100]", name)
	}
	if l.SpikePercent > 0 && (l.SpikeMinMicros < 0 || l.SpikeMaxMicros < l.SpikeMinMicros) {
		return fmt.Errorf("sim: %s: need 0 <= SpikeMinMicros <= SpikeMaxMicros", name)
	}
	return nil
}

// draw returns one delay. It always consumes the same number of random
// values for a given configuration, which keeps runs easy to reason about.
func (l Latency) draw(r *rand.Rand) int64 {
	if l.SpikePercent > 0 && r.IntN(100) < l.SpikePercent {
		return uniform(r, l.SpikeMinMicros, l.SpikeMaxMicros)
	}
	return uniform(r, l.MinMicros, l.MaxMicros)
}

// uniform returns a value uniformly distributed in [lo, hi].
func uniform(r *rand.Rand, lo, hi int64) int64 {
	if hi <= lo {
		return lo
	}
	return lo + r.Int64N(hi-lo+1)
}

// ReadMode is how a simulated server answers Gets (docs/PLAN.md §5.3).
type ReadMode string

const (
	// ReadLog proposes every Get through the log, like a write (the
	// default; the empty ReadMode means it too).
	ReadLog ReadMode = "log"
	// ReadIndex answers Gets with raft.Node.ReadIndex ([Thesis] §6.4)
	// without a log write; followers answer NotLeader with their hint.
	ReadIndex ReadMode = "readindex"
)

// NetWeather is the network's fault and delay configuration.
type NetWeather struct {
	Delay       Latency
	LossPercent int // probability that a message is dropped
	DupPercent  int // probability that a delivered message is delivered twice
}

func (w NetWeather) validate() error {
	if err := w.Delay.validate("net delay"); err != nil {
		return err
	}
	if w.LossPercent < 0 || w.LossPercent > 100 || w.DupPercent < 0 || w.DupPercent > 100 {
		return fmt.Errorf("sim: LossPercent and DupPercent must be in [0,100]")
	}
	return nil
}

// Profile is a named, versioned simulator configuration. A seed plus a
// profile name fully determine a run for a given commit and Go version
// (docs/PLAN.md §7.2, §7.3).
type Profile struct {
	Name    string
	Version int

	Nodes int
	// TickMicros is the virtual time per Raft tick (10 ms).
	TickMicros int64
	// ElectionTicks and HeartbeatTicks configure raft.Config (decision D9:
	// the simulator uses ElectionTicks = 10).
	ElectionTicks  int
	HeartbeatTicks int
	// ClockSkewPercent scales each node's tick interval by a factor drawn
	// from [100-p, 100+p] percent (clock drift between nodes).
	ClockSkewPercent int

	Net NetWeather
	// Disk is the latency of a sync (fsync) from Save to its completion.
	Disk Latency
	// BatchSizes, if not empty, lists the MaxEntriesPerMsg values a run
	// may use: each run draws one for the whole cluster. Empty means the
	// raft default (256) without a draw.
	BatchSizes []int
	// ReadMode is how servers answer Gets ("" is ReadLog).
	ReadMode ReadMode `json:",omitempty"`
	// SnapshotMin..SnapshotMax, if SnapshotMax > 0, is the range each run
	// draws its snapshot threshold from: a node takes a snapshot and
	// compacts its log whenever it has applied that many entries since
	// its last snapshot (docs/PLAN.md §6). 0 means no snapshots, and no
	// draw (the runs of profiles without snapshots are unchanged).
	SnapshotMin int `json:",omitempty"`
	SnapshotMax int `json:",omitempty"`
}

// Validate checks the profile for consistency.
func (p Profile) Validate() error {
	if p.Name == "" {
		return fmt.Errorf("sim: profile has no name")
	}
	if p.Nodes < 1 {
		return fmt.Errorf("sim: profile %s: Nodes must be >= 1", p.Name)
	}
	if p.TickMicros < 1 {
		return fmt.Errorf("sim: profile %s: TickMicros must be >= 1", p.Name)
	}
	if p.HeartbeatTicks < 1 || p.ElectionTicks <= p.HeartbeatTicks {
		return fmt.Errorf("sim: profile %s: need 1 <= HeartbeatTicks < ElectionTicks", p.Name)
	}
	if p.ClockSkewPercent < 0 || p.ClockSkewPercent >= 50 {
		return fmt.Errorf("sim: profile %s: ClockSkewPercent must be in [0,50)", p.Name)
	}
	if err := p.Net.validate(); err != nil {
		return fmt.Errorf("profile %s: %w", p.Name, err)
	}
	if err := p.Disk.validate("disk"); err != nil {
		return fmt.Errorf("profile %s: %w", p.Name, err)
	}
	if p.ReadMode != "" && p.ReadMode != ReadLog && p.ReadMode != ReadIndex {
		return fmt.Errorf("sim: profile %s: unknown ReadMode %q", p.Name, p.ReadMode)
	}
	if p.SnapshotMax < 0 || p.SnapshotMin < 0 || (p.SnapshotMax > 0 && (p.SnapshotMin < 1 || p.SnapshotMax < p.SnapshotMin)) {
		return fmt.Errorf("sim: profile %s: need 1 <= SnapshotMin <= SnapshotMax, or SnapshotMax = 0", p.Name)
	}
	for _, b := range p.BatchSizes {
		if b < 1 {
			return fmt.Errorf("sim: profile %s: BatchSizes must be >= 1", p.Name)
		}
	}
	return nil
}

// defaultDisk models fsync: 0.1-5 ms, with a 1% chance of a 20-50 ms spike
// (docs/PLAN.md §7.2).
var defaultDisk = Latency{MinMicros: 100, MaxMicros: 5_000, SpikePercent: 1, SpikeMinMicros: 20_000, SpikeMaxMicros: 50_000}

var profiles = []Profile{
	{
		Name: "calm", Version: 1,
		Nodes: 5, TickMicros: 10_000, ElectionTicks: 10, HeartbeatTicks: 1, ClockSkewPercent: 5,
		Net:  NetWeather{Delay: Latency{MinMicros: 1_000, MaxMicros: 10_000}},
		Disk: defaultDisk,
	},
	{
		Name: "lossy", Version: 1,
		Nodes: 5, TickMicros: 10_000, ElectionTicks: 10, HeartbeatTicks: 1, ClockSkewPercent: 5,
		Net: NetWeather{
			Delay:       Latency{MinMicros: 1_000, MaxMicros: 50_000, SpikePercent: 2, SpikeMinMicros: 100_000, SpikeMaxMicros: 500_000},
			LossPercent: 10,
			DupPercent:  5,
		},
		Disk: defaultDisk,
	},
}

// ProfileNames lists the built-in profiles in a stable order.
func ProfileNames() []string {
	names := make([]string, len(profiles))
	for i, p := range profiles {
		names[i] = p.Name
	}
	slices.Sort(names)
	return names
}

// LookupProfile returns the built-in profile with the given name.
func LookupProfile(name string) (Profile, error) {
	for _, p := range profiles {
		if p.Name == name {
			return p, nil
		}
	}
	return Profile{}, fmt.Errorf("sim: unknown profile %q (have %v)", name, ProfileNames())
}
