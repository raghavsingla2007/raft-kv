//go:build raftbugs

package sim

import (
	"slices"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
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
func harnessCatches(t *testing.T, knob string) { harnessCatchesOn(t, "chaos", knob) }

// harnessCatchesOn is harnessCatches on the named generic profile.
func harnessCatchesOn(t *testing.T, profile, knob string) {
	t.Helper()
	t.Parallel()
	p := mustChaosProfile(t, profile)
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
	t.Fatalf("%s: not caught in %d seeds of the %s profile", knob, fastHarnessSeeds, profile)
}

func TestHarnessCatches_SkipVotePersist(t *testing.T) { harnessCatches(t, "SkipVotePersist") }
func TestHarnessCatches_SkipTermPersist(t *testing.T) { harnessCatches(t, "SkipTermPersist") }
func TestHarnessCatches_NaiveUpToDate(t *testing.T)   { harnessCatches(t, "NaiveUpToDate") }
func TestHarnessCatches_AlwaysTruncate(t *testing.T)  { harnessCatches(t, "AlwaysTruncate") }
func TestHarnessCatches_StaleLocalRead(t *testing.T)  { harnessCatches(t, "StaleLocalRead") }
func TestHarnessCatches_NoDedup(t *testing.T)         { harnessCatches(t, "NoDedup") }
func TestHarnessCatches_FsyncOff(t *testing.T)        { harnessCatches(t, "FsyncOff") }

// TestHarnessCatches_StaleLocalRead_ReadIndex: on the ReadIndex path the
// knob confirms reads without the heartbeat round (P16).
func TestHarnessCatches_StaleLocalRead_ReadIndex(t *testing.T) {
	harnessCatchesOn(t, "chaos-readindex", "StaleLocalRead")
}

// The snapshot knobs (task 7.2) can only be caught with snapshots on: the
// generic chaos profile with snapshots (task 7.3).
func TestHarnessCatches_SnapshotWithoutSessions(t *testing.T) {
	harnessCatchesOn(t, "snapshot", "SnapshotWithoutSessions")
}

func TestHarnessCatches_InstallOlderSnapshot(t *testing.T) {
	harnessCatchesOn(t, "snapshot", "InstallOlderSnapshot")
}

// TestHarnessKnobs_Names: the raftbugs build has exactly the knobs of
// docs/PLAN.md §7.6, and an unknown knob is rejected.
func TestHarnessKnobs_Names(t *testing.T) {
	want := []string{"SkipVotePersist", "SkipTermPersist", "CommitOldTerm", "NaiveUpToDate", "AcceptStaleReplies",
		"AlwaysTruncate", "StaleLocalRead", "NoDedup", "FsyncOff", "ReadIndexBeforeNoop",
		"SnapshotWithoutSessions", "InstallOlderSnapshot"}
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
// acknowledged. The follower then rejects the leader's probe at its
// matchIndex; fast backup cannot move nextIndex below matchIndex+1, so the
// reject stayed current and every duplicated copy of it sent another
// append, whose copies were rejected again: with 30% duplication the
// messages in flight grew exponentially while virtual time stalled (found
// by the task-5.0a self-test; the event budget then stopped the run as a
// LIVENESS_FAILURE). Since task 6.0 one probe causes at most one resend
// (TestLeader_DuplicatedRejectsResendOnce), so the same run must end
// without a storm. The seed must still produce the trigger: a follower
// rejecting a probe at an index it had acknowledged in that term.
func TestRegression_EndToEndMessageStorm(t *testing.T) {
	type link struct {
		from, to raft.ID
		term     uint64
	}
	acked := map[link]uint64{}
	lostAcks := 0
	o := RunOptions{Seed: 3, Profile: mustChaosProfile(t, "dup-heavy"), Knob: "FsyncOff", EndToEndOnly: true}
	o.setup = func(s *Sim) {
		s.onDeliver = func(_ int64, m raft.Message, _ raft.Status) {
			if m.Type != raft.MsgAppResp {
				return
			}
			k := link{m.From, m.To, m.Term}
			if m.Success {
				acked[k] = max(acked[k], m.MatchIndex)
			} else if m.ConflictIndex != 0 && m.RejectIndex <= acked[k] {
				lostAcks++
			}
		}
	}
	r := runChaos(t, o)
	if lostAcks == 0 {
		t.Fatalf("seed stale: re-pin: no follower rejected a probe at an index it had acknowledged (%s)", r.Summary())
	}
	if strings.Contains(r.Error, "event budget exceeded") {
		t.Fatalf("message storm again: %s (%s)", r.Summary(), r.Error)
	}
	// Correct runs peak below 1,000 pending events (bench/results).
	if r.MaxPendingEvents > 5_000 {
		t.Fatalf("peak pending events %d, want a run without a storm (< 5000); %s", r.MaxPendingEvents, r.Summary())
	}
	t.Logf("%d rejects of acknowledged indices, peak pending events %d, %s", lostAcks, r.MaxPendingEvents, r.Summary())
}
