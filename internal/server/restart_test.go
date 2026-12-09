package server

import (
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// maxTerm returns the highest term any running node reports.
func (rc *realCluster) maxTerm() uint64 {
	var term uint64
	for _, id := range rc.ids {
		if st, ok := rc.status(id); ok {
			term = max(term, st.Term)
		}
	}
	return term
}

// TestRegression_RestartedFollowerIsReachableAtOnce: a follower is killed,
// stays down for 3 s and restarts on the same address; over the following
// 5 s the cluster's term must not rise at all. Before the fix, the
// leader's gRPC channel to the dead follower backed off exponentially
// (gRPC's default connect backoff: 1 s base, factor 1.6, up to 120 s, and
// the transport's own reconnect backoff up to 1 s), so for 1.4-3 s after
// the restart no heartbeat reached the follower: it timed out, campaigned
// with a higher term and deposed the leader (term inflation; with the
// default 150-300 ms timeout the term rose by 1 in 10 of 10 runs, and by
// up to 5). Both backoffs are now capped at a third of the minimum
// election timeout and at most 50 ms (transport.DefaultBackoffMax,
// reconnectBackoffMax), and the term rises by 0.
//
// The nodes run with a 0.5-1 s election timeout (50 ticks), so that the
// test fails reliably without the fix (the gap was longer than the
// longest timeout) and does not depend on scheduling with it (the
// leader reconnects within about 0.1 s, far below the shortest).
func TestRegression_RestartedFollowerIsReachableAtOnce(t *testing.T) {
	rc := newRealClusterWith(t, NodeConfig{ElectionTicks: 50})
	lead := rc.leader()
	cl := rc.client(5 * time.Second)
	if err := cl.Put(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	var follower raft.ID
	for _, id := range rc.ids {
		if id != lead {
			follower = id
			break
		}
	}
	rc.kill(follower)
	time.Sleep(3 * time.Second)
	before := rc.maxTerm()
	rc.restart(follower)
	deadline := time.Now().Add(5 * time.Second)
	peak := before
	for time.Now().Before(deadline) {
		peak = max(peak, rc.maxTerm())
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("term before the restart %d, highest term in the 5 s after it %d: rise %d", before, peak, peak-before)
	if peak != before {
		t.Fatalf("the term rose by %d within 5 s of restarting follower %d (from %d to %d): the restarted follower was not reachable in time", peak-before, follower, before, peak)
	}
	// The restarted follower catches up.
	st, _ := rc.status(rc.leader())
	eventually(t, 10*time.Second, "the restarted follower applies the leader's commit index", func() bool {
		fs, ok := rc.status(follower)
		return ok && fs.AppliedIndex >= st.Commit
	})
}
