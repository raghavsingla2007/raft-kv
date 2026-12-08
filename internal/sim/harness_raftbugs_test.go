//go:build raftbugs

package sim

import (
	"slices"
	"strings"
	"testing"
)

// Harness self-test, fast subset (docs/PLAN.md §7.6). Each knob
// reintroduces a real bug; the generic chaos profile must catch it within
// fastHarnessSeeds seeds, and the catching seed must pass without the
// knob, so the catch is the knob's doing. make check runs these; the full
// self-test (every knob, chaos and dup-heavy, 50 seeds each, with detection
// rates) is `make harness-selftest`. The two knobs the generic profiles
// catch only rarely are covered by tailored scripted tests in
// internal/raft (TestHarnessCatches_Tailored*).
// Run with: go test -tags raftbugs -run TestHarnessCatches ./internal/sim

const fastHarnessSeeds = 10

// harnessCatches runs seeds 1..fastHarnessSeeds of the generic chaos
// profile with the knob until one does not pass. A
// LINEARIZABILITY_UNKNOWN is never a catch.
func harnessCatches(t *testing.T, knob string) {
	t.Helper()
	t.Parallel()
	p := mustChaosProfile(t, "chaos")
	for seed := uint64(1); seed <= fastHarnessSeeds; seed++ {
		r := runChaos(t, RunOptions{Seed: seed, Profile: p, Knob: knob})
		switch r.Category {
		case CategoryPass:
			continue
		case CategoryLinUnknown:
			t.Fatalf("seed %d: LINEARIZABILITY_UNKNOWN with %s; an unknown is not a catch", seed, knob)
		}
		if ctl := runChaos(t, RunOptions{Seed: seed, Profile: p}); !ctl.Pass() {
			t.Fatalf("seed %d: %s without the knob too; the catch is not the knob's\n%s", seed, ctl.Summary(), ctl.Error)
		}
		t.Logf("%s: caught at seed %d as %s; the seed passes without the knob", knob, seed, r.Summary())
		return
	}
	t.Fatalf("%s: not caught in %d seeds of the chaos profile", knob, fastHarnessSeeds)
}

func TestHarnessCatches_SkipVotePersist(t *testing.T) { harnessCatches(t, "SkipVotePersist") }
func TestHarnessCatches_SkipTermPersist(t *testing.T) { harnessCatches(t, "SkipTermPersist") }
func TestHarnessCatches_NaiveUpToDate(t *testing.T)   { harnessCatches(t, "NaiveUpToDate") }
func TestHarnessCatches_AlwaysTruncate(t *testing.T)  { harnessCatches(t, "AlwaysTruncate") }
func TestHarnessCatches_StaleLocalRead(t *testing.T)  { harnessCatches(t, "StaleLocalRead") }
func TestHarnessCatches_NoDedup(t *testing.T)         { harnessCatches(t, "NoDedup") }
func TestHarnessCatches_FsyncOff(t *testing.T)        { harnessCatches(t, "FsyncOff") }

// TestHarnessKnobs_Names: the raftbugs build has exactly the knobs of
// docs/PLAN.md §7.6, and an unknown knob is rejected.
func TestHarnessKnobs_Names(t *testing.T) {
	want := []string{"SkipVotePersist", "SkipTermPersist", "CommitOldTerm", "NaiveUpToDate", "AcceptStaleReplies",
		"AlwaysTruncate", "StaleLocalRead", "NoDedup", "FsyncOff"}
	if got := KnobNames(); !slices.Equal(got, want) {
		t.Fatalf("KnobNames = %v, want %v", got, want)
	}
	if _, err := New(Config{Seed: 1, Profile: mustProfile(t, "calm"), Knob: "Nope"}); err == nil {
		t.Fatal("New accepted an unknown knob")
	}
	for _, k := range want {
		if _, err := New(Config{Seed: 1, Profile: mustProfile(t, "calm"), Knob: k}); err != nil {
			t.Fatalf("knob %s: %v", k, err)
		}
	}
}

// TestRegression_EndToEndMessageStorm: with the driver-level checks off
// (end-to-end only), FsyncOff lets a follower forget entries it
// acknowledged; the leader keeps resending above them, every reject
// triggers another send at once, and with 30% duplication the messages in
// flight grow exponentially while virtual time stalls. Before the event
// budget this run hung its worker and grew to gigabytes (found by the
// task-5.0a self-test); it must now end quickly as a LIVENESS_FAILURE.
func TestRegression_EndToEndMessageStorm(t *testing.T) {
	r := runChaos(t, RunOptions{Seed: 3, Profile: mustChaosProfile(t, "dup-heavy"), Knob: "FsyncOff", EndToEndOnly: true})
	if r.Category != CategoryLiveness || !strings.Contains(r.Error, "event budget exceeded") {
		t.Fatalf("seed stale: re-pin: %s (%s), want a LIVENESS_FAILURE from the event budget", r.Summary(), r.Error)
	}
	if r.MaxPendingEvents < MaxPendingEvents-1 {
		t.Fatalf("peak pending events %d, want the budget %d", r.MaxPendingEvents, MaxPendingEvents)
	}
}
