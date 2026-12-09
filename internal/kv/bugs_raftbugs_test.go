//go:build raftbugs

package kv

import "testing"

// TestKnob_SnapshotWithoutSessions: with the knob, a snapshot leaves out
// the session table, so a node restored from it runs a retried command
// again (P14), which correct code answers from the session table.
func TestKnob_SnapshotWithoutSessions(t *testing.T) {
	m := New()
	UnsafeSnapshotWithoutSessions(m)
	runSteps(t, m, []step{{c: put(7, 1, "a", "x")}, {c: put(8, 1, "a", "y")}})
	r := New()
	if err := r.Restore(m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	runSteps(t, r, []step{
		{c: put(7, 1, "a", "x")},                     // the retry runs again
		{c: get(9, 1, "a"), value: "x", found: true}, // and overwrote the later put
	})
}
