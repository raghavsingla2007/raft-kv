package sim

import (
	"testing"
)

// withSnapshots returns the chaos profile with snapshot thresholds of
// 20-50 entries: nodes compact constantly, and followers that fall behind
// (crashed, paused or partitioned) catch up by InstallSnapshot.
func withSnapshots(t *testing.T, name string) ChaosProfile {
	t.Helper()
	p := mustChaosProfile(t, name)
	p.Cluster.SnapshotMin, p.Cluster.SnapshotMax = 20, 50
	return p
}

// TestSnapshots_ChaosRunsCompactAndInstall: chaos runs with snapshots
// pass every invariant (snapshot-aware, docs/PLAN.md §7.5), Porcupine and
// replica convergence, and actually exercise snapshots: nodes compact in
// every run and lagging followers install snapshots in most.
func TestSnapshots_ChaosRunsCompactAndInstall(t *testing.T) {
	t.Parallel()
	seeds := uint64(20)
	if testing.Short() {
		seeds = 5
	}
	for _, name := range []string{"smoke", "dup-heavy"} {
		p := withSnapshots(t, name)
		installs, withInstall := 0, 0
		for seed := uint64(1); seed <= seeds; seed++ {
			r := runChaos(t, RunOptions{Seed: seed, Profile: p})
			if !r.Pass() {
				t.Fatalf("%s seed %d: %s\n%s", name, seed, r.Summary(), r.Error)
			}
			if r.SnapshotThreshold < 20 || r.SnapshotThreshold > 50 || r.Snapshots.Taken == 0 {
				t.Fatalf("%s seed %d: threshold %d, snapshots %+v; want compactions", name, seed, r.SnapshotThreshold, r.Snapshots)
			}
			installs += r.Snapshots.Installed
			if r.Snapshots.Installed > 0 {
				withInstall++
			}
		}
		t.Logf("%s with snapshots: %d of %d seeds installed a snapshot, %d installs", name, withInstall, seeds, installs)
		if withInstall == 0 {
			t.Fatalf("%s: no InstallSnapshot in %d seeds", name, seeds)
		}
	}
}

// TestSnapshots_ProfilesWithoutSnapshotsAreUnchanged: a profile without
// snapshots draws no threshold and takes none, so its runs (and trace
// hashes) are those of before snapshots existed.
func TestSnapshots_ProfilesWithoutSnapshotsAreUnchanged(t *testing.T) {
	r := runChaos(t, RunOptions{Seed: 1, Profile: mustChaosProfile(t, "smoke")})
	if r.SnapshotThreshold != 0 || r.Snapshots != (SnapshotStats{}) {
		t.Fatalf("smoke took snapshots: threshold %d, %+v", r.SnapshotThreshold, r.Snapshots)
	}
}
