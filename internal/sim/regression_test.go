package sim

import (
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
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

// TestRegression_VoteGrantVersusLaterAppends replays
// testdata/seeds/vote-grant-vs-later-appends.txt: a voter grants a vote,
// and before the reply leaves, the leader of the vote's term appends
// older-term entries to it in the same Ready. The PersistenceOrdering check
// used to compare the candidate with the voter's durable log at send time
// and reported a violation; the run must pass, and it must still contain
// such a grant, or the seed no longer tests the fix.
func TestRegression_VoteGrantVersusLaterAppends(t *testing.T) {
	f := loadSeed(t, "vote-grant-vs-later-appends")
	if f.kind != seedKindOracle {
		t.Fatalf("kind = %s, want %s: the bug was in the check", f.kind, seedKindOracle)
	}
	cases := 0
	r := runChaos(t, RunOptions{Seed: f.seed, Profile: mustChaosProfile(t, f.profile), setup: func(s *Sim) {
		s.onSend = func(_ int64, m raft.Message) {
			if m.Type != raft.MsgVoteResp || !m.VoteGranted {
				return
			}
			cand, ok := s.persist.cands[voteKey{m.To, m.Term}]
			st := s.nodes[s.pos(m.From)].st
			if ok && st.DurableHardState().Term == m.Term && !upToDate(cand, lastDurableBefore(st, m.Term)) {
				cases++ // the old check would have reported this grant
			}
		}
	}})
	if cases == 0 {
		t.Fatalf("seed stale: re-pin: seed %d profile %s no longer sends a grant whose voter's durable log is ahead of the candidate (run: %s)", f.seed, f.profile, r.Summary())
	}
	if !r.Pass() {
		t.Fatalf("%s\n%s", ReproLine(r, "test", "go"), r.Error)
	}
	t.Logf("seed %d profile %s: %d grants the old check would have reported; %s", f.seed, f.profile, cases, r.Summary())
}

// lastDurableBefore returns the last durable position whose term is below
// term (the old grant check's view of the voter's log).
func lastDurableBefore(st *storage.MemStorage, term uint64) logPos {
	for i := st.DurableLastIndex(); i > 0; i-- {
		if t, _ := st.DurableTerm(i); t < term {
			return logPos{i, t}
		}
	}
	return logPos{}
}

// TestRegression_StableIndexAcrossSnapshotInstall replays
// testdata/seeds/stable-index-across-snapshot-install.txt: a follower
// installs a snapshot while a Ready with entries reaching past the
// snapshot's index is still syncing, and keeps the entries after it; those
// entries used to stay unstable forever, so the node stopped applying
// (LIVENESS_FAILURE). The run must pass, and it must still deliver such a
// snapshot, or the seed no longer tests the fix.
func TestRegression_StableIndexAcrossSnapshotInstall(t *testing.T) {
	f := loadSeed(t, "stable-index-across-snapshot-install")
	if f.kind != seedKindImpl {
		t.Fatalf("kind = %s, want %s", f.kind, seedKindImpl)
	}
	cases := 0
	var s *Sim
	r := runChaos(t, RunOptions{Seed: f.seed, Profile: mustChaosProfile(t, f.profile), setup: func(sim *Sim) {
		s = sim
		s.onDeliver = func(_ int64, m raft.Message, to raft.Status) {
			if m.Type != raft.MsgSnap || to.Role != raft.RoleFollower || m.Snapshot.Index <= to.Commit {
				return
			}
			nd := s.nodes[s.pos(m.To)]
			if nd.pending == nil || len(nd.pending.Entries) == 0 {
				return
			}
			ents := nd.pending.Entries
			if ents[0].Index <= m.Snapshot.Index && ents[len(ents)-1].Index > m.Snapshot.Index {
				cases++ // entries both covered and kept are syncing
			}
		}
	}})
	if cases == 0 {
		t.Fatalf("seed stale: re-pin: seed %d profile %s no longer installs a snapshot over a syncing Ready that reaches past it (run: %s)", f.seed, f.profile, r.Summary())
	}
	if !r.Pass() {
		t.Fatalf("%s\n%s", ReproLine(r, "test", "go"), r.Error)
	}
	t.Logf("seed %d profile %s: %d snapshots installed over a syncing Ready; %s", f.seed, f.profile, cases, r.Summary())
}
