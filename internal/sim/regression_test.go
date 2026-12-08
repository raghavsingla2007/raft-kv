package sim

import (
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// TestRegression_StaleRejectResetsNextIndex replays
// testdata/seeds/stale-reject-resets-next.txt: a reject answering an append
// of an earlier term reaches the leader of the current term, which used to
// reset that follower's nextIndex to matchIndex+1 and leave it unable to
// catch up (LIVENESS_FAILURE). The run must pass, and it must still
// deliver such a reject to a leader of the reject's term, or the seed no
// longer tests the fix.
func TestRegression_StaleRejectResetsNextIndex(t *testing.T) {
	f := loadSeed(t, "stale-reject-resets-next")
	if f.kind != seedKindImpl {
		t.Fatalf("kind = %s, want %s", f.kind, seedKindImpl)
	}
	staleRejects := 0
	r := runChaos(t, RunOptions{Seed: f.seed, Profile: mustChaosProfile(t, f.profile), setup: func(s *Sim) {
		s.onDeliver = func(_ int64, m raft.Message, to raft.Status) {
			// A reject without a conflict position is the reply to an
			// append of an earlier term (raft stepTerm).
			if m.Type == raft.MsgAppResp && !m.Success && m.ConflictIndex == 0 && to.Role == raft.RoleLeader && to.Term == m.Term {
				staleRejects++
			}
		}
	}})
	if staleRejects == 0 {
		t.Fatalf("seed stale: re-pin: seed %d profile %s no longer delivers a stale-term reject to a leader of its term (run: %s)", f.seed, f.profile, r.Summary())
	}
	if !r.Pass() {
		t.Fatalf("%s\n%s", ReproLine(r, "test", "go"), r.Error)
	}
	t.Logf("seed %d profile %s: %d stale-term rejects reached a leader of their term; %s", f.seed, f.profile, staleRejects, r.Summary())
}
