//go:build !raftbugs

package sim

import (
	"strings"
	"testing"
)

// TestKnobs_NeedRaftbugsBuild: without the raftbugs tag there are no knobs,
// and naming one is an error that says how to get them.
func TestKnobs_NeedRaftbugsBuild(t *testing.T) {
	if names := KnobNames(); len(names) != 0 {
		t.Fatalf("KnobNames = %v in the default build", names)
	}
	_, err := New(Config{Seed: 1, Profile: mustProfile(t, "calm"), Knob: "NoDedup"})
	if err == nil || !strings.Contains(err.Error(), "raftbugs") {
		t.Fatalf("New with a knob = %v, want an error naming the raftbugs build", err)
	}
	if _, err := RunChaos(RunOptions{Seed: 1, Profile: mustChaosProfile(t, "smoke"), Knob: "NoDedup"}); err == nil {
		t.Fatal("RunChaos accepted a knob in the default build")
	}
}
