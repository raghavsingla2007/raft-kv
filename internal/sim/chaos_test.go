package sim

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/sim/invariants"
)

func mustChaosProfile(t *testing.T, name string) ChaosProfile {
	t.Helper()
	p, err := LookupChaosProfile(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func runChaos(t *testing.T, o RunOptions) RunResult {
	t.Helper()
	r, err := RunChaos(o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// chaosSeeds is the number of seeds per profile in the chaos tests: 50, or
// 10 under -short (the -race pass of make check).
func chaosSeeds() uint64 {
	if testing.Short() {
		return 10
	}
	return 50
}

func TestChaosProfiles_AreValid(t *testing.T) {
	names := ChaosProfileNames()
	if !slices.Equal(names, []string{"chaos", "chaos-readindex", "dup-heavy", "dup-heavy-readindex", "smoke", "snapshot", "snapshot-readindex"}) {
		t.Fatalf("chaos profiles = %v", names)
	}
	for _, name := range names {
		if err := mustChaosProfile(t, name).Validate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, err := LookupChaosProfile("nope"); err == nil {
		t.Fatal("LookupChaosProfile accepted an unknown name")
	}
}

func TestChaosProfile_ValidateRejectsBadValues(t *testing.T) {
	base := mustChaosProfile(t, "smoke")
	tests := []struct {
		name   string
		mutate func(*ChaosProfile)
	}{
		{"cluster name differs", func(p *ChaosProfile) { p.Cluster.Name = "other" }},
		{"cluster version differs", func(p *ChaosProfile) { p.Cluster.Version++ }},
		{"bad cluster", func(p *ChaosProfile) { p.Cluster.Nodes = 0 }},
		{"stop is not chaos end", func(p *ChaosProfile) { p.Work.Stop = p.ChaosEnd - 1 }},
		{"bad workload", func(p *ChaosProfile) { p.Work.Keys = 0 }},
		{"chaos ends before it starts", func(p *ChaosProfile) { p.ChaosEnd = p.ChaosStart; p.Work.Stop = p.ChaosEnd }},
		{"no settle", func(p *ChaosProfile) { p.Settle = 0 }},
		{"no lin timeout", func(p *ChaosProfile) { p.LinTimeout = 0 }},
		{"no nemesis interval", func(p *ChaosProfile) { p.Nemesis.IntervalMin = 0 }},
		{"all weights zero", func(p *ChaosProfile) {
			n := &p.Nemesis
			n.CrashWeight, n.PauseWeight, n.PartitionWeight, n.WeatherWeight, n.DiskWeight = 0, 0, 0, 0, 0
		}},
		{"majority down", func(p *ChaosProfile) { p.Nemesis.MaxDown = p.Cluster.Nodes }},
		{"bad percent", func(p *ChaosProfile) { p.Nemesis.LeaderPercent = 101 }},
		{"bad delay bound", func(p *ChaosProfile) { p.Nemesis.DelayMaxMicros = 1 }},
		{"bad loss bound", func(p *ChaosProfile) { p.Nemesis.LossMaxPercent = -1 }},
		{"bad slow disk", func(p *ChaosProfile) { p.Nemesis.SlowDisk.MaxMicros = -1 }},
		{"bad pause", func(p *ChaosProfile) { p.Nemesis.PauseMax = p.Nemesis.PauseMin - 1 }},
		{"bad batch size", func(p *ChaosProfile) { p.Cluster.BatchSizes = []int{0} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := base
			tt.mutate(&p)
			if err := p.Validate(); err == nil {
				t.Fatal("Validate accepted a bad profile")
			}
			if _, err := RunChaos(RunOptions{Seed: 1, Profile: p}); err == nil {
				t.Fatal("RunChaos accepted a bad profile")
			}
		})
	}
}

// TestChaos_ProfilesPassAndInjectEveryFault runs every chaos profile over
// chaosSeeds() seeds: every run passes, and together they inject every
// fault of docs/PLAN.md §7.3: crashes of the leader and of followers in
// both crash modes, including crashes between Save and sync completion,
// restarts, pauses of the leader and of followers, every partition kind,
// heals, network and disk weather; and every batch size is drawn.
func TestChaos_ProfilesPassAndInjectEveryFault(t *testing.T) {
	for _, name := range ChaosProfileNames() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := mustChaosProfile(t, name)
			var f FaultStats
			batches := map[int]int{}
			for seed := uint64(1); seed <= chaosSeeds(); seed++ {
				r := runChaos(t, RunOptions{Seed: seed, Profile: p})
				batches[r.MaxEntriesPerMsg]++
				if !r.Pass() {
					t.Fatalf("%s\n%s", ReproLine(r, "test", "go"), r.Error)
				}
				if r.FinalReads.OK != p.Work.Keys || r.FinalReads.Queued != p.Work.Keys {
					t.Fatalf("seed %d: final reads %+v, want one per key (%d)", seed, r.FinalReads, p.Work.Keys)
				}
				f.Add(r.Faults)
			}
			t.Logf("%s: %d seeds, faults %+v", name, chaosSeeds(), f)
			for m := range f.Crashes {
				if f.Crashes[m] == 0 || f.CrashesInWindow[m] == 0 {
					t.Fatalf("crash mode %d: %d crashes, %d between Save and sync", m, f.Crashes[m], f.CrashesInWindow[m])
				}
			}
			for k, n := range f.Partitions {
				if n == 0 {
					t.Fatalf("no %v partition", PartitionKind(k))
				}
			}
			if f.LeaderCrashes == 0 || f.Restarts == 0 || f.Pauses == f.LeaderPauses || f.LeaderPauses == 0 ||
				f.Heals == 0 || f.Weather == 0 || f.DiskWeather == 0 {
				t.Fatalf("missing faults: %+v", f)
			}
			for _, b := range p.Cluster.BatchSizes {
				if batches[b] == 0 {
					t.Fatalf("batch size %d never drawn: %v", b, batches)
				}
			}
		})
	}
}

// TestChaos_CoverageFloor: in the chaos profile, the median run completes
// at least 200 operations and the 10th percentile at least 50.
func TestChaos_CoverageFloor(t *testing.T) {
	p := mustChaosProfile(t, "chaos")
	var ops []int
	for seed := uint64(1); seed <= chaosSeeds(); seed++ {
		r := runChaos(t, RunOptions{Seed: seed, Profile: p})
		if !r.Pass() {
			t.Fatalf("%s\n%s", ReproLine(r, "test", "go"), r.Error)
		}
		ops = append(ops, r.CompletedOps)
	}
	slices.Sort(ops)
	p10, median := ops[(len(ops)+9)/10-1], ops[(len(ops)+1)/2-1]
	t.Logf("completed ops per run over %d seeds: min %d, p10 %d, median %d, max %d", len(ops), ops[0], p10, median, ops[len(ops)-1])
	if median < 200 || p10 < 50 {
		t.Fatalf("coverage below the floor: median %d (want >= 200), p10 %d (want >= 50)", median, p10)
	}
}

// TestChaos_ResultCategories drives a run into each of the six result
// categories through the test hooks, and checks the classification.
func TestChaos_ResultCategories(t *testing.T) {
	p := mustChaosProfile(t, "smoke")
	tests := []struct {
		name       string
		o          RunOptions
		want       Category
		wantDetail string
	}{
		{"pass", RunOptions{}, CategoryPass, ""},
		{"safety", RunOptions{setup: func(s *Sim) { s.unsafeReleaseAtSave = true }}, CategorySafety, invariants.PersistenceOrdering},
		{"liveness", RunOptions{afterHeal: func(s *Sim) {
			for _, id := range s.IDs() {
				s.Isolate(id)
			}
		}}, CategoryLiveness, "cluster did not catch up or clients did not finish; no quorum-acknowledged leader"},
		{"final reads", RunOptions{afterHeal: func(s *Sim) {
			// Isolate the cluster once the final reads are queued.
			s.Schedule(s.now, "isolate-at-final-reads", func() {
				var wait func()
				wait = func() {
					if s.finalReads.Queued == 0 {
						s.Schedule(s.now+1_000, "wait", wait)
						return
					}
					for _, id := range s.IDs() {
						s.Isolate(id)
					}
				}
				wait()
			})
		}}, CategoryLiveness, "final reads did not finish"},
		{"panic", RunOptions{afterHeal: func(*Sim) { panic("boom") }}, CategoryPanic, "boom"},
		{"error", RunOptions{setup: func(s *Sim) {
			s.Schedule(2*second, "fail", func() { s.fail(errors.New("driver error")) })
		}}, CategoryPanic, "error"},
		{"linearizability", RunOptions{beforeLin: func(s *Sim) {
			s.history = append(s.history, HistoryOp{Client: 99, Kind: clientsm.Get, Key: "k0",
				Call: s.now, Return: s.now + 1, Out: []byte("never-written"), Found: true})
		}}, CategoryLinearizability, ""},
		{"unknown", RunOptions{LinTimeout: time.Millisecond, beforeLin: func(s *Sim) {
			// Porcupine can only refute this history exhaustively: 24
			// concurrent unknown Puts, then a Get of a value none wrote.
			for i := range 24 {
				s.history = append(s.history, HistoryOp{Client: 100 + i, Kind: clientsm.Put, Key: "hard",
					Value: []byte(fmt.Sprint(i)), Call: 0, Return: Infinity, Unknown: true})
			}
			s.history = append(s.history, HistoryOp{Client: 200, Kind: clientsm.Get, Key: "hard",
				Call: 100, Return: 200, Out: []byte("never-written"), Found: true})
		}}, CategoryLinUnknown, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := tt.o
			o.Seed, o.Profile = 1, p
			r := runChaos(t, o)
			if r.Category != tt.want || !strings.HasPrefix(r.Detail, tt.wantDetail) {
				t.Fatalf("category %s detail %q, want %s %q\nerror: %s", r.Category, r.Detail, tt.want, tt.wantDetail, r.Error)
			}
			if r.Pass() != (tt.want == CategoryPass) {
				t.Fatalf("Pass() = %v for %s", r.Pass(), r.Category)
			}
			if r.TraceHash == "" || r.Steps == 0 || r.At == 0 {
				t.Fatalf("result lacks run facts: %+v", r)
			}
			line := ReproLine(r, "abc1234", "go1.27.4")
			if !strings.HasPrefix(line, "go run ./cmd/raftkv-sim -seed 1 -profile smoke   # commit abc1234, go1.27.4, result="+string(tt.want)) ||
				strings.Contains(line, "\n") || strings.Contains(line, "; n1 ") {
				t.Fatalf("repro line %q", line)
			}
		})
	}
}

// TestReproLine_Modes: a run with a knob replays with the raftbugs build
// and its -knob, and one without the driver-level checks with
// -end-to-end-only.
func TestReproLine_Modes(t *testing.T) {
	r := RunResult{Seed: 7, Profile: "chaos", Knob: "FsyncOff", EndToEndOnly: true, Category: CategoryPass, At: 1}
	want := "go run -tags raftbugs ./cmd/raftkv-sim -seed 7 -profile chaos -knob FsyncOff -end-to-end-only   # commit c, go, result=PASS"
	if line := ReproLine(r, "c", "go"); !strings.HasPrefix(line, want) {
		t.Fatalf("repro line %q, want prefix %q", line, want)
	}
}

// TestNemesis_PartitionShapes applies every partition kind to a fresh
// cluster with a leader and checks the link matrix.
func TestNemesis_PartitionShapes(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		for kind := range numPartitionKinds {
			t.Run(fmt.Sprintf("%v/%d", kind, seed), func(t *testing.T) {
				s := newSim(t, seed, "calm")
				lead := s.pos(waitLeader(t, s, 10*second, nil))
				n := newNemesis(s, chaosNemesis, s.now+second)
				n.applyPartition(kind)
				checkPartitionShape(t, s.net, kind, lead)
			})
		}
	}
}

// checkPartitionShape checks the link matrix after a partition of the given
// kind with the given leader position.
func checkPartitionShape(t *testing.T, net *Net, kind PartitionKind, lead int) {
	t.Helper()
	nodes := len(net.up)
	// reach[i] is the set of j with a link i->j (i != j).
	var cut, oneWay int
	for i := range nodes {
		for j := range nodes {
			if i == j {
				continue
			}
			if !net.Up(i, j) {
				cut++
				if net.Up(j, i) {
					oneWay++
				}
			}
		}
	}
	// groups returns the components of the "both directions up" relation.
	component := func(i int) []int {
		var g []int
		for j := range nodes {
			if j == i || (net.Up(i, j) && net.Up(j, i)) {
				g = append(g, j)
			}
		}
		return g
	}
	switch kind {
	case PartitionRandomSplit:
		// Two groups; links inside each are up, links across are down.
		g := component(0)
		if len(g) == nodes || oneWay != 0 || cut != 2*len(g)*(nodes-len(g)) {
			t.Fatalf("random split: group %v, %d links cut (%d one-way)", g, cut, oneWay)
		}
	case PartitionIsolateLeader:
		if g := component(lead); len(g) != 1 || cut != 2*(nodes-1) {
			t.Fatalf("isolate leader %d: component %v, %d links cut", lead, g, cut)
		}
	case PartitionLeaderMinority:
		if g := component(lead); len(g) != 2 || cut != 2*2*(nodes-2) || oneWay != 0 {
			t.Fatalf("leader minority: leader %d with %v, %d links cut", lead, g, cut)
		}
	case PartitionAsymmetric:
		if cut != nodes-1 || oneWay != nodes-1 {
			t.Fatalf("asymmetric: %d links cut, %d one-way, want %d each", cut, oneWay, nodes-1)
		}
	case PartitionBridge:
		bridges := 0
		for i := range nodes {
			if len(component(i)) == nodes {
				bridges++
			}
		}
		half := (nodes - 1) / 2
		if bridges != 1 || oneWay != 0 || cut != 2*half*(nodes-1-half) {
			t.Fatalf("bridge: %d nodes see everyone, %d links cut", bridges, cut)
		}
	}
}

// TestNemesis_HealRemovesEveryFault: at the end of the chaos phase every
// link is up, the base network and disk weather are back and every node is
// running.
func TestNemesis_HealRemovesEveryFault(t *testing.T) {
	p := mustChaosProfile(t, "smoke")
	checked := 0
	for seed := uint64(1); seed <= 20; seed++ {
		r := runChaos(t, RunOptions{Seed: seed, Profile: p, afterHeal: func(s *Sim) {
			checked++
			for i := range s.nodes {
				if !s.nodes[i].alive {
					t.Fatalf("seed %d: node %d down after heal", seed, i+1)
				}
				for j := range s.nodes {
					if !s.net.Up(i, j) {
						t.Fatalf("seed %d: link %d->%d down after heal", seed, i+1, j+1)
					}
				}
			}
			if s.net.Weather() != p.Cluster.Net || s.disk != p.Cluster.Disk {
				t.Fatalf("seed %d: weather %+v disk %+v after heal", seed, s.net.Weather(), s.disk)
			}
		}})
		if !r.Pass() {
			t.Fatalf("%s\n%s", ReproLine(r, "test", "go"), r.Error)
		}
	}
	if checked != 20 {
		t.Fatalf("heal hook ran %d times", checked)
	}
}

// TestNemesis_CrashesStopAtHeal: a crash waiting for a sync in progress
// when the chaos phase ends is dropped, so no node is down after the heal
// and none crashes later.
func TestNemesis_CrashesStopAtHeal(t *testing.T) {
	s := newSim(t, 4, "calm")
	waitLeader(t, s, 10*second, nil)
	// Wait for a moment when node 1 has no sync in progress, so that the
	// crash below has to wait for one.
	if ok, err := s.RunUntilCond(s.now+second, func() bool { return !s.nodes[0].st.HasPending() }); err != nil || !ok {
		t.Fatalf("node 1 always has a sync in progress (err %v)", err)
	}
	n := newNemesis(s, chaosNemesis, s.now+second)
	n.down[0] = true
	n.nDown++
	n.crashInWindow(0, 0, s.now+10*second)
	n.heal()
	if err := s.RunFor(2 * second); err != nil {
		t.Fatal(err)
	}
	for _, id := range s.IDs() {
		if !s.Alive(id) {
			t.Fatalf("node %d down after the heal", id)
		}
	}
	if n.nDown != 0 || slices.Contains(n.down, true) {
		t.Fatalf("down marks survive the heal: %v", n.down)
	}
	if n.stats.Crashes != [2]int{} {
		t.Fatalf("crashes after the heal: %+v", n.stats)
	}
}

// TestDeterminism_Chaos: a chaos run is a pure function of (seed, profile):
// the same seed run twice gives the same trace hash and result, for
// chaosSeeds() seeds of every chaos profile.
func TestDeterminism_Chaos(t *testing.T) {
	for _, name := range ChaosProfileNames() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := mustChaosProfile(t, name)
			seen := make(map[string]uint64)
			seeds := chaosSeeds() / 2
			for seed := uint64(1); seed <= seeds; seed++ {
				a := runChaos(t, RunOptions{Seed: seed, Profile: p})
				b := runChaos(t, RunOptions{Seed: seed, Profile: p})
				if a.TraceHash != b.TraceHash || a.Category != b.Category || a.CompletedOps != b.CompletedOps || a.Faults != b.Faults {
					t.Fatalf("seed %d: runs differ: %s %s %d vs %s %s %d", seed, a.TraceHash, a.Category, a.CompletedOps, b.TraceHash, b.Category, b.CompletedOps)
				}
				if prev, dup := seen[a.TraceHash]; dup {
					t.Fatalf("seeds %d and %d produced the same trace hash", prev, seed)
				}
				seen[a.TraceHash] = seed
			}
		})
	}
}

// TestSim_PausedNodeHandlesItsBacklogLate: a paused leader sends nothing,
// applies nothing and keeps believing it leads while the others elect a new
// leader; on resume it handles the messages that waited, learns the new
// term and steps down, and catches up.
func TestSim_PausedNodeHandlesItsBacklogLate(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		sentByPaused := 0
		var paused raft.ID // set while the node is paused
		s, err := New(Config{Seed: seed, Profile: mustProfile(t, "calm"), OnSend: func(_ int64, m raft.Message) {
			if paused != raft.None && m.From == paused {
				sentByPaused++
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		old := waitLeader(t, s, 10*second, nil)
		oldTerm := s.Status(old).Term
		if err := s.Pause(old); err != nil {
			t.Fatal(err)
		}
		paused = old
		before := s.Status(old)
		next := waitLeader(t, s, s.now+5*second, func(id raft.ID) bool { return id != old })
		for i := range 20 {
			if _, _, err := s.Propose(next, rawCommand(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.RunFor(second); err != nil {
			t.Fatal(err)
		}
		if st := s.Status(old); st != before || sentByPaused != 0 || !s.Paused(old) {
			t.Fatalf("seed %d: paused node changed: %+v -> %+v, sent %d messages", seed, before, st, sentByPaused)
		}
		s.Resume(old)
		paused = raft.None
		ok, err := s.RunUntilCond(s.now+5*second, func() bool {
			st, ls := s.Status(old), s.Status(next)
			a, _ := s.Applied(old)
			return st.Role == raft.RoleFollower && st.Term > oldTerm && a == ls.Commit && ls.Commit > before.Commit
		})
		if err != nil || !ok {
			t.Fatalf("seed %d: resumed node did not step down and catch up (err %v): %+v", seed, err, s.Status(old))
		}
		if err := s.Pause(old); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Crash(old, 0); err != nil || s.Paused(old) {
			t.Fatalf("seed %d: crash of a paused node: %v, paused %v", seed, err, s.Paused(old))
		}
		if err := s.Pause(old); err != ErrNodeDown {
			t.Fatalf("Pause of a crashed node = %v, want ErrNodeDown", err)
		}
	}
}
