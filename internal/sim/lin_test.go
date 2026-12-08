package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/lincheck"
)

// scenarioSeeds is the number of seeds per profile for the end-to-end
// scenarios: 200, or 20 under -short (the -race pass of make check, which
// runs the full count without -race separately; docs/PLAN.md §7.8).
func scenarioSeeds() uint64 {
	if testing.Short() {
		return 20
	}
	return 200
}

// linStats aggregates linearizability checks over many runs.
type linStats struct {
	runs, ops, unknownWrites int
	keySizes                 []int           // every per-key history size
	times                    []time.Duration // every check's wall-clock time
}

func (l *linStats) add(r lincheck.Result, unknownWrites int) {
	l.runs++
	l.ops += r.Ops
	l.unknownWrites += unknownWrites
	l.keySizes = append(l.keySizes, r.OpsPerKey...)
	l.times = append(l.times, r.Elapsed)
}

// p99 returns the 99th percentile (nearest rank) of xs, which it sorts.
func p99[T int | time.Duration](xs []T) T {
	if len(xs) == 0 {
		return 0
	}
	slices.Sort(xs)
	return xs[(len(xs)*99+99)/100-1]
}

func (l *linStats) String() string {
	return fmt.Sprintf("%d runs, %d ops checked (%d unknown writes), 0 UNKNOWN; per-key history size max %d p99 %d (over %d key histories); Porcupine time max %v p99 %v",
		l.runs, l.ops, l.unknownWrites, slices.Max(append([]int{0}, l.keySizes...)), p99(l.keySizes), len(l.keySizes),
		slices.Max(append([]time.Duration{0}, l.times...)), p99(l.times))
}

// checkLin checks the run's client history with Porcupine. Anything but a
// pass fails the test (a timeout too: decision D5); the HTML visualization
// of a failing or unknown check is saved and its path printed.
func checkLin(t *testing.T, s *Sim, l *linStats) {
	t.Helper()
	r, err := s.CheckLinearizability(LinearizabilityTimeout)
	if err != nil {
		t.Fatalf("%s: %v", s.ReproArgs(), err)
	}
	if !r.Pass() {
		t.Fatalf("%s: %v after %v (%d ops, max %d per key); visualization: %s",
			s.ReproArgs(), r.Outcome, r.Elapsed, r.Ops, r.MaxOpsPerKey, saveVisualization(t, s, r))
	}
	unknown := 0
	for _, op := range s.History() {
		if op.Unknown {
			unknown++
		}
	}
	l.add(r, unknown)
}

func saveVisualization(t *testing.T, s *Sim, r lincheck.Result) string {
	path := filepath.Join(os.TempDir(), fmt.Sprintf("raftkv-lin-%s-%d.html", s.Profile().Name, s.seed))
	f, err := os.Create(path)
	if err != nil {
		return "(not saved: " + err.Error() + ")"
	}
	defer f.Close()
	if err := r.Visualize(f); err != nil {
		return "(not saved: " + err.Error() + ")"
	}
	return path
}

// Phases of the isolate-leader scenario, in virtual time.
const (
	isolateChaosStart = 1 * second
	isolateChaosEnd   = 6 * second
	isolateSettle     = 20 * second
)

// isolateWorkload is the simulated-client workload of the isolate-leader
// scenario.
var isolateWorkload = Workload{
	Clients: 5, Keys: 10, ReadOnlyClients: 1,
	Start: second / 2, Stop: isolateChaosEnd,
	ThinkMin: 0, ThinkMax: 10_000,
	GetPercent: 40, DeletePercent: 10,
	OpTimeout: 5 * second,
}

// runIsolateLeader runs the isolate-leader scenario (docs/PLAN.md §7.3):
// simulated clients run from 0.5 s to 6 s (one of them read-only); from 1 s
// to 6 s a nemesis isolates the current leader from its peers for 0.5-2 s
// (clients still reach it, docs/PLAN.md §7.2), heals, and waits 0.3-0.8 s
// before the next isolation. A deposed leader keeps believing it leads
// until it hears a higher term; writers move to the new leader after their
// attempts time out, while a reader may keep reading at the deposed one. Then the
// partition heals and the run must settle: a leader has committed its
// whole log, every node applied it, and every client finished its last
// operation; replicas converge. Invariants are checked after every step.
// It returns the number of isolations.
func runIsolateLeader(t *testing.T, s *Sim, w Workload) int {
	t.Helper()
	if err := s.AddClients(w); err != nil {
		t.Fatal(err)
	}
	isolations := 0
	partitioned := false
	var nemesis func()
	nemesis = func() {
		if s.Now() >= isolateChaosEnd {
			return
		}
		if partitioned {
			s.Heal()
			partitioned = false
			s.Schedule(s.Now()+uniform(s.rng, 300_000, 800_000), "nemesis", nemesis)
			return
		}
		if lead, ok := s.Leader(); ok {
			s.Isolate(lead)
			partitioned = true
			isolations++
			s.Schedule(s.Now()+uniform(s.rng, 500_000, 2*second), "nemesis", nemesis)
			return
		}
		s.Schedule(s.Now()+100_000, "nemesis", nemesis) // no leader yet
	}
	s.Schedule(isolateChaosStart, "nemesis", nemesis)
	s.Schedule(isolateChaosEnd, "heal", s.Heal)
	if err := s.RunUntil(isolateChaosEnd); err != nil {
		t.Fatalf("%s: chaos phase: %v", s.ReproArgs(), err)
	}
	ok, err := s.RunUntilCond(s.Now()+isolateSettle, func() bool {
		lead, ok := s.Leader()
		if !ok {
			return false
		}
		ls := s.Status(lead)
		if ls.Commit != ls.LastIndex {
			return false
		}
		for _, id := range s.IDs() {
			if a, _ := s.Applied(id); a != ls.Commit || s.Status(id).LastIndex != ls.LastIndex {
				return false
			}
		}
		return s.ClientsIdle()
	})
	if err != nil {
		t.Fatalf("%s: settle phase: %v", s.ReproArgs(), err)
	}
	if !ok {
		t.Fatalf("%s: LIVENESS_FAILURE: no progress within %dus after healing", s.ReproArgs(), isolateSettle)
	}
	if err := s.CheckConvergence(); err != nil {
		t.Fatalf("%s: %v", s.ReproArgs(), err)
	}
	return isolations
}

// TestIsolateLeader_Scenarios runs the isolate-leader scenario with
// simulated clients over 200 seeds per profile (calm, lossy), checking
// every history with Porcupine and every invariant after every step.
func TestIsolateLeader_Scenarios(t *testing.T) {
	for _, profile := range []string{"calm", "lossy"} {
		t.Run(profile, func(t *testing.T) {
			t.Parallel()
			var lin linStats
			isolations := 0
			for seed := uint64(1); seed <= scenarioSeeds(); seed++ {
				s := newSim(t, seed, profile)
				isolations += runIsolateLeader(t, s, isolateWorkload)
				checkLin(t, s, &lin)
			}
			if isolations < 2*int(scenarioSeeds()) {
				t.Fatalf("only %d leader isolations in %d runs", isolations, scenarioSeeds())
			}
			t.Logf("%s: %d leader isolations; linearizability: %v", profile, isolations, &lin)
		})
	}
}
