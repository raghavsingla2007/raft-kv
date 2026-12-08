package sim

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// PartitionKind is a shape of network partition the nemesis injects
// (docs/PLAN.md §7.3). Partitions cut links between servers only; clients
// reach every server (§7.2).
type PartitionKind uint8

const (
	// PartitionRandomSplit splits the nodes into two random non-empty
	// groups.
	PartitionRandomSplit PartitionKind = iota
	// PartitionIsolateLeader cuts the leader off from every peer.
	PartitionIsolateLeader
	// PartitionLeaderMinority puts the leader and one other node on the
	// minority side and the rest on the majority side.
	PartitionLeaderMinority
	// PartitionAsymmetric cuts one node's outbound or inbound links only
	// (A->B down while B->A stays up). The node is the leader half the time.
	PartitionAsymmetric
	// PartitionBridge splits the others into two halves that cannot talk
	// to each other, while one bridge node talks to both.
	PartitionBridge

	numPartitionKinds
)

// String returns the partition kind's name.
func (k PartitionKind) String() string {
	switch k {
	case PartitionRandomSplit:
		return "random-split"
	case PartitionIsolateLeader:
		return "isolate-leader"
	case PartitionLeaderMinority:
		return "leader-minority"
	case PartitionAsymmetric:
		return "asymmetric"
	case PartitionBridge:
		return "bridge"
	default:
		return fmt.Sprintf("PartitionKind(%d)", uint8(k))
	}
}

// NemesisConfig configures the fault injector of a chaos run
// (docs/PLAN.md §7.3). Times are virtual microseconds.
type NemesisConfig struct {
	// IntervalMin..IntervalMax is the pause between two nemesis actions.
	IntervalMin, IntervalMax int64
	// The weights choose each action: a crash, a process pause, a
	// partition (or the heal of the current one), network weather, or
	// disk weather.
	CrashWeight, PauseWeight, PartitionWeight, WeatherWeight, DiskWeight int
	// MaxDown bounds the nodes that are crashed or paused at once.
	MaxDown int
	// DownMin..DownMax is how long a crashed node stays down.
	DownMin, DownMax int64
	// PauseMin..PauseMax is how long a paused node stays paused.
	PauseMin, PauseMax int64
	// LeaderPercent is the chance that a crash or a pause targets the
	// leader.
	LeaderPercent int
	// InWindowPercent is the chance that a crash waits for the first
	// moment its node has a sync in progress (at most 100 ms), so that it
	// lands between a Save and its sync completion.
	InWindowPercent int
	// PartitionMin..PartitionMax is how long a partition lasts unless a
	// later partition action heals it first.
	PartitionMin, PartitionMax int64
	// WeatherMin..WeatherMax is how long network weather lasts before the
	// profile's own weather returns. A weather fault draws a delay of
	// 1 ms up to 5..DelayMaxMicros, spikes of 100 ms up to SpikeMaxMicros
	// with probability 0..SpikeMaxPercent, loss 0..LossMaxPercent and
	// duplication 0..DupMaxPercent.
	WeatherMin, WeatherMax int64
	DelayMaxMicros         int64
	SpikeMaxMicros         int64
	SpikeMaxPercent        int
	LossMaxPercent         int
	DupMaxPercent          int
	// SlowDisk is the sync latency during disk weather, which lasts
	// DiskMin..DiskMax. Slower syncs widen the crash-before-sync window.
	SlowDisk         Latency
	DiskMin, DiskMax int64
}

func (c NemesisConfig) validate(nodes int) error {
	switch {
	case c.IntervalMin < 1 || c.IntervalMax < c.IntervalMin:
		return fmt.Errorf("sim: nemesis: need 1 <= IntervalMin <= IntervalMax")
	case c.CrashWeight < 0 || c.PauseWeight < 0 || c.PartitionWeight < 0 || c.WeatherWeight < 0 || c.DiskWeight < 0:
		return fmt.Errorf("sim: nemesis: weights must be >= 0")
	case c.CrashWeight+c.PauseWeight+c.PartitionWeight+c.WeatherWeight+c.DiskWeight == 0:
		return fmt.Errorf("sim: nemesis: all weights are zero")
	case c.MaxDown < 0 || c.MaxDown >= nodes:
		return fmt.Errorf("sim: nemesis: need 0 <= MaxDown < Nodes")
	case c.DownMin < 0 || c.DownMax < c.DownMin:
		return fmt.Errorf("sim: nemesis: need 0 <= DownMin <= DownMax")
	case c.PauseMin < 0 || c.PauseMax < c.PauseMin:
		return fmt.Errorf("sim: nemesis: need 0 <= PauseMin <= PauseMax")
	case c.LeaderPercent < 0 || c.LeaderPercent > 100 || c.InWindowPercent < 0 || c.InWindowPercent > 100:
		return fmt.Errorf("sim: nemesis: percentages must be in [0,100]")
	case c.PartitionMin < 0 || c.PartitionMax < c.PartitionMin:
		return fmt.Errorf("sim: nemesis: need 0 <= PartitionMin <= PartitionMax")
	case c.WeatherMin < 0 || c.WeatherMax < c.WeatherMin:
		return fmt.Errorf("sim: nemesis: need 0 <= WeatherMin <= WeatherMax")
	case c.DelayMaxMicros < 5_000 || c.SpikeMaxMicros < 100_000:
		return fmt.Errorf("sim: nemesis: need DelayMaxMicros >= 5000 and SpikeMaxMicros >= 100000")
	case c.SpikeMaxPercent < 0 || c.SpikeMaxPercent > 100 || c.LossMaxPercent < 0 || c.LossMaxPercent > 100 ||
		c.DupMaxPercent < 0 || c.DupMaxPercent > 100:
		return fmt.Errorf("sim: nemesis: weather percentages must be in [0,100]")
	case c.DiskMin < 0 || c.DiskMax < c.DiskMin:
		return fmt.Errorf("sim: nemesis: need 0 <= DiskMin <= DiskMax")
	}
	return c.SlowDisk.validate("nemesis slow disk")
}

// FaultStats counts the faults a chaos run injected.
type FaultStats struct {
	// Crashes and CrashesInWindow count crashes by storage.CrashMode
	// (LoseUnsynced, KeepPrefix); InWindow ones landed between a Save and
	// its sync completion.
	Crashes         [2]int `json:"crashes"`
	CrashesInWindow [2]int `json:"crashes_between_save_and_sync"`
	LeaderCrashes   int    `json:"leader_crashes"`
	Restarts        int    `json:"restarts"`
	Pauses          int    `json:"pauses"`
	LeaderPauses    int    `json:"leader_pauses"`
	// Partitions counts partitions by PartitionKind.
	Partitions  [numPartitionKinds]int `json:"partitions"`
	Heals       int                    `json:"heals"`
	Weather     int                    `json:"weather"`
	DiskWeather int                    `json:"disk_weather"`
}

// Add adds b's counts to f.
func (f *FaultStats) Add(b FaultStats) {
	for i := range f.Crashes {
		f.Crashes[i] += b.Crashes[i]
		f.CrashesInWindow[i] += b.CrashesInWindow[i]
	}
	f.LeaderCrashes += b.LeaderCrashes
	f.Restarts += b.Restarts
	f.Pauses += b.Pauses
	f.LeaderPauses += b.LeaderPauses
	for i := range f.Partitions {
		f.Partitions[i] += b.Partitions[i]
	}
	f.Heals += b.Heals
	f.Weather += b.Weather
	f.DiskWeather += b.DiskWeather
}

// nemesis injects faults into a running simulation during the chaos phase
// [start, end) and removes them all at end (docs/PLAN.md §7.3). All of its
// random choices come from the simulator's master RNG.
type nemesis struct {
	s        *Sim
	cfg      NemesisConfig
	end      int64
	baseNet  NetWeather
	baseDisk Latency

	// down marks nodes that are crashed, paused, or about to crash (a
	// crash waiting for a sync in progress), by position; nDown counts
	// them.
	down  []bool
	nDown int
	// partitioned is true while a partition is in place. The epochs make
	// the scheduled end of a partition, weather or disk fault a no-op once
	// a later action replaced it.
	partitioned                        bool
	partEpoch, weatherEpoch, diskEpoch uint64
	// healed is set at the end of the chaos phase: no fault after it.
	healed bool

	stats FaultStats
}

func newNemesis(s *Sim, cfg NemesisConfig, end int64) *nemesis {
	return &nemesis{
		s: s, cfg: cfg, end: end,
		baseNet: s.net.Weather(), baseDisk: s.disk,
		down: make([]bool, len(s.nodes)),
	}
}

// active reports whether faults may still be injected.
func (n *nemesis) active() bool { return !n.healed && n.s.now < n.end }

// step injects one fault and schedules the next step.
func (n *nemesis) step() {
	if !n.active() {
		return
	}
	s, c := n.s, n.cfg
	defer s.Schedule(s.now+uniform(s.rng, c.IntervalMin, c.IntervalMax), "nemesis", n.step)
	switch r := s.rng.IntN(c.CrashWeight + c.PauseWeight + c.PartitionWeight + c.WeatherWeight + c.DiskWeight); {
	case r < c.CrashWeight:
		n.crash()
	case r < c.CrashWeight+c.PauseWeight:
		n.pause()
	case r < c.CrashWeight+c.PauseWeight+c.PartitionWeight:
		n.partition()
	case r < c.CrashWeight+c.PauseWeight+c.PartitionWeight+c.WeatherWeight:
		n.weather()
	default:
		n.diskWeather()
	}
}

// pickTarget returns the position of the node a crash or a pause hits: the
// leader LeaderPercent of the time (if there is one that is not already
// down), otherwise a random running node that is not down; -1 if none.
func (n *nemesis) pickTarget() int {
	s := n.s
	if s.rng.IntN(100) < n.cfg.LeaderPercent {
		if l := n.leaderPos(); l >= 0 && !n.down[l] {
			return l
		}
	}
	var live []int
	for i, nd := range s.nodes {
		if nd.alive && !n.down[i] {
			live = append(live, i)
		}
	}
	if len(live) == 0 {
		return -1
	}
	return live[s.rng.IntN(len(live))]
}

// pause pauses a node's process (Sim.Pause) for PauseMin..PauseMax,
// unless MaxDown nodes are already crashed or paused.
func (n *nemesis) pause() {
	s := n.s
	if n.nDown >= n.cfg.MaxDown {
		return
	}
	i := n.pickTarget()
	if i < 0 {
		return
	}
	id := s.ids[i]
	if s.nodes[i].rn.Status().Role == raft.RoleLeader {
		n.stats.LeaderPauses++
	}
	if err := s.Pause(id); err != nil {
		panic(fmt.Sprintf("sim: invariant violated: nemesis paused node %d, which is down", id))
	}
	n.down[i] = true
	n.nDown++
	n.stats.Pauses++
	s.Schedule(s.now+uniform(s.rng, n.cfg.PauseMin, n.cfg.PauseMax), fmt.Sprintf("resume n%d", id), func() {
		if !n.active() {
			return // the heal resumed it
		}
		s.Resume(id)
		n.down[i] = false
		n.nDown--
	})
}

// leaderPos returns the position of the quorum-acknowledged leader, or of
// a node in the leader role with the highest term, or -1.
func (n *nemesis) leaderPos() int {
	if id, ok := n.s.Leader(); ok {
		return n.s.pos(id)
	}
	best, bestTerm := -1, uint64(0)
	for i, nd := range n.s.nodes {
		if !nd.alive {
			continue
		}
		if st := nd.rn.Status(); st.Role == raft.RoleLeader && st.Term > bestTerm {
			best, bestTerm = i, st.Term
		}
	}
	return best
}

// crash crashes the leader (LeaderPercent of the time) or a random
// live node, in a random crash mode, either at once or at the first moment
// it has a sync in progress, unless MaxDown nodes are already down. The
// node restarts after DownMin..DownMax.
func (n *nemesis) crash() {
	s, c := n.s, n.cfg
	if n.nDown >= c.MaxDown {
		return
	}
	target := n.pickTarget()
	if target < 0 {
		return
	}
	mode := storage.CrashMode(s.rng.IntN(2))
	n.down[target] = true
	n.nDown++
	if s.rng.IntN(100) < c.InWindowPercent {
		n.crashInWindow(target, mode, s.now+100_000)
	} else {
		n.doCrash(target, mode)
	}
}

// crashInWindow crashes node i at the first moment it has a sync in
// progress, polling every 0.5 ms, or at the deadline.
func (n *nemesis) crashInWindow(i int, mode storage.CrashMode, deadline int64) {
	if !n.active() {
		return // the heal reset the down marks
	}
	s := n.s
	if s.nodes[i].st.HasPending() || s.now >= deadline {
		n.doCrash(i, mode)
		return
	}
	s.Schedule(s.now+500, "nemesis-poll", func() { n.crashInWindow(i, mode, deadline) })
}

func (n *nemesis) doCrash(i int, mode storage.CrashMode) {
	s := n.s
	id := s.ids[i]
	wasLeader := s.nodes[i].rn.Status().Role == raft.RoleLeader
	rep, err := s.Crash(id, mode)
	if err != nil {
		panic(fmt.Sprintf("sim: invariant violated: nemesis crashed node %d, which is down", id))
	}
	n.stats.Crashes[mode]++
	if rep.Pending > 0 {
		n.stats.CrashesInWindow[mode]++
	}
	if wasLeader {
		n.stats.LeaderCrashes++
	}
	s.Schedule(s.now+uniform(s.rng, n.cfg.DownMin, n.cfg.DownMax), fmt.Sprintf("restart n%d", id), func() {
		if !n.active() || s.nodes[i].alive {
			return // the heal restarted it
		}
		if err := s.Restart(id); err != nil {
			return // the run stops with the violation
		}
		n.down[i] = false
		n.nDown--
		n.stats.Restarts++
	})
}

// partition heals the current partition if there is one; otherwise it
// cuts the network into a random PartitionKind, healed after
// PartitionMin..PartitionMax.
func (n *nemesis) partition() {
	s := n.s
	if n.partitioned {
		s.Heal()
		n.partitioned = false
		n.partEpoch++
		n.stats.Heals++
		return
	}
	kind := PartitionKind(s.rng.IntN(int(numPartitionKinds)))
	n.applyPartition(kind)
	n.partitioned = true
	n.partEpoch++
	n.stats.Partitions[kind]++
	epoch := n.partEpoch
	s.Schedule(s.now+uniform(s.rng, n.cfg.PartitionMin, n.cfg.PartitionMax), "heal-partition", func() {
		if !n.active() || n.partEpoch != epoch {
			return
		}
		s.Heal()
		n.partitioned = false
		n.stats.Heals++
	})
}

// applyPartition edits the link matrix into a partition of the given kind.
func (n *nemesis) applyPartition(kind PartitionKind) {
	s := n.s
	nodes := len(s.nodes)
	// The leader (or a random node if there is none) is the subject of the
	// leader-centred kinds.
	subject := n.leaderPos()
	if subject < 0 || (kind == PartitionAsymmetric && s.rng.IntN(2) == 0) {
		subject = s.rng.IntN(nodes)
	}
	switch kind {
	case PartitionRandomSplit:
		perm := s.rng.Perm(nodes)
		s.net.Split(perm[:1+s.rng.IntN(nodes-1)])
	case PartitionIsolateLeader:
		s.net.Isolate(subject)
	case PartitionLeaderMinority:
		other := s.rng.IntN(nodes - 1)
		if other >= subject {
			other++
		}
		s.net.Split([]int{subject, other})
	case PartitionAsymmetric:
		if s.rng.IntN(2) == 0 {
			s.net.CutOutbound(subject)
		} else {
			s.net.CutInbound(subject)
		}
	case PartitionBridge:
		perm := s.rng.Perm(nodes)
		// perm[0] is the bridge: its links stay up. Cut the halves apart.
		half := perm[1 : 1+(nodes-1)/2]
		rest := perm[1+(nodes-1)/2:]
		for _, a := range half {
			for _, b := range rest {
				s.net.SetLink(a, b, false)
				s.net.SetLink(b, a, false)
			}
		}
	default:
		panic(fmt.Sprintf("sim: invariant violated: partition kind %v", kind))
	}
}

// weather sets random network weather for WeatherMin..WeatherMax, after
// which the profile's own weather returns.
func (n *nemesis) weather() {
	s, c := n.s, n.cfg
	w := NetWeather{
		Delay: Latency{
			MinMicros:      1_000,
			MaxMicros:      uniform(s.rng, 5_000, c.DelayMaxMicros),
			SpikePercent:   s.rng.IntN(c.SpikeMaxPercent + 1),
			SpikeMinMicros: 100_000,
			SpikeMaxMicros: uniform(s.rng, 100_000, c.SpikeMaxMicros),
		},
		LossPercent: s.rng.IntN(c.LossMaxPercent + 1),
		DupPercent:  s.rng.IntN(c.DupMaxPercent + 1),
	}
	s.net.SetWeather(w)
	n.weatherEpoch++
	n.stats.Weather++
	epoch := n.weatherEpoch
	s.Schedule(s.now+uniform(s.rng, c.WeatherMin, c.WeatherMax), "weather-end", func() {
		if n.active() && n.weatherEpoch == epoch {
			s.net.SetWeather(n.baseNet)
		}
	})
}

// diskWeather slows every node's syncs to SlowDisk for DiskMin..DiskMax.
func (n *nemesis) diskWeather() {
	s, c := n.s, n.cfg
	s.SetDisk(c.SlowDisk)
	n.diskEpoch++
	n.stats.DiskWeather++
	epoch := n.diskEpoch
	s.Schedule(s.now+uniform(s.rng, c.DiskMin, c.DiskMax), "disk-end", func() {
		if n.active() && n.diskEpoch == epoch {
			s.SetDisk(n.baseDisk)
		}
	})
}

// heal ends the chaos phase: every link comes back, the profile's network
// and disk weather return, and every crashed node restarts. No fault is
// injected after it.
func (n *nemesis) heal() {
	s := n.s
	n.healed = true
	s.Heal()
	s.net.SetWeather(n.baseNet)
	s.SetDisk(n.baseDisk)
	n.partitioned = false
	for i, nd := range s.nodes {
		n.down[i] = false
		s.Resume(nd.id)
		if nd.alive {
			continue
		}
		if err := s.Restart(nd.id); err != nil {
			return // the run stops with the violation
		}
		n.stats.Restarts++
	}
	n.nDown = 0
}
