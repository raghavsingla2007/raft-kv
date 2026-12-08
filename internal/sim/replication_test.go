package sim

import (
	"fmt"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// proposal is one command accepted by a leader.
type proposal struct {
	index, term uint64
	data        string
}

// TestReplication_ProposalsAppliedInOrderEverywhere: commands proposed at a
// steady rate to the current leader are applied by every node in the same
// gap-free index order. A command is either applied at the (index, term)
// its leader returned, or that index ends up holding a later term's entry
// (its leader was deposed before it committed).
func TestReplication_ProposalsAppliedInOrderEverywhere(t *testing.T) {
	for _, profile := range []string{"calm", "lossy"} {
		t.Run(profile, func(t *testing.T) {
			for seed := uint64(1); seed <= 20; seed++ {
				applied := make(map[raft.ID][]raft.Entry)
				s, err := New(Config{Seed: seed, Profile: mustProfile(t, profile), OnApply: func(_ int64, id raft.ID, ents []raft.Entry) {
					applied[id] = append(applied[id], ents...)
				}})
				if err != nil {
					t.Fatal(err)
				}
				var accepted []proposal
				for k := range 100 {
					s.Schedule(int64(k)*20_000+second, "propose", func() {
						lead, ok := s.Leader()
						if !ok {
							return
						}
						data := fmt.Sprintf("cmd-%d", k)
						if idx, term, err := s.Propose(lead, []byte(data)); err == nil {
							accepted = append(accepted, proposal{idx, term, data})
						}
					})
				}
				if err := s.RunUntil(4 * second); err != nil {
					t.Fatalf("%s: %v", s.ReproArgs(), err)
				}
				// Settle: every node applies everything the leader committed.
				ok, err := s.RunUntilCond(s.Now()+20*second, func() bool {
					lead, ok := s.Leader()
					if !ok {
						return false
					}
					want := s.Status(lead).Commit
					for _, id := range s.IDs() {
						if uint64(len(applied[id])) != want || s.Status(id).LastIndex != want {
							return false
						}
					}
					return true
				})
				if err != nil || !ok {
					t.Fatalf("%s: nodes did not converge (err %v)", s.ReproArgs(), err)
				}
				ref := applied[s.IDs()[0]]
				for _, id := range s.IDs() {
					for i, e := range applied[id] {
						r := ref[i]
						if e.Index != uint64(i+1) || e.Index != r.Index || e.Term != r.Term || string(e.Data) != string(r.Data) {
							t.Fatalf("%s: node %d applied (%d, t%d) at position %d; node 1 applied (%d, t%d)", s.ReproArgs(), id, e.Index, e.Term, i, r.Index, r.Term)
						}
					}
				}
				appliedCmds := 0
				for _, p := range accepted {
					e := ref[p.index-1]
					switch {
					case e.Term == p.term && string(e.Data) == p.data:
						appliedCmds++
					case e.Term == p.term:
						t.Fatalf("%s: (%d, t%d) applied with data %q, proposed %q", s.ReproArgs(), p.index, p.term, e.Data, p.data)
					case e.Term < p.term:
						t.Fatalf("%s: proposal (%d, t%d) replaced by an older term %d", s.ReproArgs(), p.index, p.term, e.Term)
					}
				}
				if appliedCmds == 0 {
					t.Fatalf("%s: none of %d accepted proposals was applied", s.ReproArgs(), len(accepted))
				}
			}
		})
	}
}
