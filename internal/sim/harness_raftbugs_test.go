//go:build raftbugs

package sim

import (
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/lincheck"
)

// Harness self-test (docs/PLAN.md §7.6): each knob reintroduces a real bug,
// and the end-to-end checks must catch it within maxHarnessSeeds seeds. The
// first catching seed must pass without the knob, so the catch is the
// knob's doing.
// Run with: go test -tags raftbugs -run TestHarnessCatches ./internal/sim

const maxHarnessSeeds = 50

// harnessRun runs one seed with or without the knob and returns the
// linearizability result.
type harnessRun func(t *testing.T, seed uint64, knob bool) lincheck.Result

// catchRate runs seeds 1..maxHarnessSeeds with the knob and counts the
// seeds where Porcupine reports a violation. It fails if none does, if any
// is LINEARIZABILITY_UNKNOWN (never a catch), or if the first catching seed
// also fails without the knob. It returns the first catching seed and the
// number of catching seeds.
func catchRate(t *testing.T, run harnessRun) (first uint64, caught int) {
	t.Helper()
	for seed := uint64(1); seed <= maxHarnessSeeds; seed++ {
		r := run(t, seed, true)
		switch r.Outcome {
		case lincheck.OutcomeOK:
			continue
		case lincheck.OutcomeUnknown:
			t.Fatalf("seed %d: LINEARIZABILITY_UNKNOWN with the knob on; an unknown is not a catch", seed)
		}
		caught++
		if first == 0 {
			first = seed
			if ctl := run(t, seed, false); !ctl.Pass() {
				t.Fatalf("seed %d: %v without the knob too; the catch is not the knob's", seed, ctl.Outcome)
			}
		}
	}
	if caught == 0 {
		t.Fatalf("no violation in %d seeds: the harness does not catch this bug", maxHarnessSeeds)
	}
	return first, caught
}

func linResult(t *testing.T, s *Sim) lincheck.Result {
	t.Helper()
	r, err := s.CheckLinearizability(LinearizabilityTimeout)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// TestHarnessCatches_StaleLocalRead: a leader that answers Gets from its
// local state instead of through the log (pitfall P16) serves stale reads
// once a partition deposes it: clients that still reach it read values
// that newer leaders have overwritten. The isolate-leader scenario plus
// Porcupine must catch it.
func TestHarnessCatches_StaleLocalRead(t *testing.T) {
	first, caught := catchRate(t, func(t *testing.T, seed uint64, knob bool) lincheck.Result {
		s := newSim(t, seed, "calm")
		s.knobs.localGets = knob
		runIsolateLeader(t, s, isolateWorkload)
		return linResult(t, s)
	})
	t.Logf("stale local reads (P16): first caught at seed %d; caught in %d of %d seeds", first, caught, maxHarnessSeeds)
}

// TestHarnessCatches_NoDedup: a state machine without the session table
// executes a duplicated or retried command again, so a stale duplicate Put
// applied after a newer Put brings the old value back (pitfall P21). Heavy
// duplication with long, uneven delays plus Porcupine must catch it.
func TestHarnessCatches_NoDedup(t *testing.T) {
	first, caught := catchRate(t, func(t *testing.T, seed uint64, knob bool) lincheck.Result {
		p := dupHeavy(t)
		s, err := New(Config{Seed: seed, Profile: p})
		if err != nil {
			t.Fatal(err)
		}
		s.knobs.noDedup = knob
		for _, nd := range s.nodes { // built by New before the knob was set
			nd.sm = s.knobs.newKV()
		}
		runWorkload(t, s, testWorkload, nil)
		return linResult(t, s)
	})
	t.Logf("dedup disabled (P21): first caught at seed %d; caught in %d of %d seeds", first, caught, maxHarnessSeeds)
}
