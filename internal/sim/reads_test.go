package sim

import (
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// TestChaos_ReadIndexServesGetsWithoutLogWrites: with the readindex
// profiles, no Get is ever written to the log, yet the clients complete
// Gets (including every final read) and Porcupine accepts the history;
// with the log profiles every Get is a log entry.
func TestChaos_ReadIndexServesGetsWithoutLogWrites(t *testing.T) {
	for _, tt := range []struct {
		profile  string
		wantGets bool
	}{{"chaos-readindex", false}, {"dup-heavy-readindex", false}, {"snapshot-readindex", false}, {"chaos", true}} {
		t.Run(tt.profile, func(t *testing.T) {
			p := mustChaosProfile(t, tt.profile)
			for seed := uint64(1); seed <= 3; seed++ {
				logGets := 0
				var gets int
				o := RunOptions{Seed: seed, Profile: p}
				o.setup = func(s *Sim) {
					s.onApply = func(_ int64, _ raft.ID, ents []raft.Entry) {
						for _, e := range ents {
							if e.Type != raft.EntryNormal {
								continue
							}
							if c, err := kv.DecodeCommand(e.Data); err == nil && c.Op == kv.OpGet {
								logGets++
							}
						}
					}
				}
				o.beforeLin = func(s *Sim) {
					for _, op := range s.History() {
						if op.Kind == clientsm.Get && !op.Unknown {
							gets++
						}
					}
				}
				r := runChaos(t, o)
				if !r.Pass() {
					t.Fatalf("seed %d: %s\n%s", seed, r.Summary(), r.Error)
				}
				if gets < p.Work.Keys || (logGets > 0) != tt.wantGets {
					t.Fatalf("seed %d: %d Gets completed, %d Gets applied from the log; want Gets through the log: %v", seed, gets, logGets, tt.wantGets)
				}
			}
		})
	}
}

// TestReads_ServedOnlyAfterConfirmationAndApply: a ReadIndex read waits
// for its ReadState and then for the state machine to apply readIndex;
// an unconfirmed read fails when the node loses leadership, a confirmed
// one is still served.
func TestReads_ServedOnlyAfterConfirmationAndApply(t *testing.T) {
	s, err := New(Config{Seed: 1, Profile: mustProfile(t, "calm")})
	if err != nil {
		t.Fatal(err)
	}
	s.prof.ReadMode = ReadIndex
	if err := s.AddClients(Workload{Clients: 1, Keys: 1, Start: 0, Stop: 0}); err != nil {
		t.Fatal(err)
	}
	nd := s.nodes[0]
	nd.applied = 5
	nd.reads = []readWaiter{
		{id: 1, term: 1, key: "k0"},
		{id: 2, term: 1, key: "k0"},
		{id: 3, term: 1, key: "k0"},
	}
	s.serveReads(0, []raft.ReadState{{RequestID: 1, Index: 5}, {RequestID: 2, Index: 6}})
	if len(nd.reads) != 2 || nd.reads[0].id != 2 || !nd.reads[0].confirmed || nd.reads[1].confirmed {
		t.Fatalf("after ReadStates: %+v; want read 1 served, 2 confirmed waiting for index 6, 3 unconfirmed", nd.reads)
	}
	// Node 1 is a follower of term 0: the unconfirmed read fails, the
	// confirmed one keeps waiting for its index.
	s.failUnconfirmedReads(0)
	if len(nd.reads) != 1 || nd.reads[0].id != 2 {
		t.Fatalf("after losing leadership: %+v; want only the confirmed read 2", nd.reads)
	}
	nd.applied = 6
	s.serveReads(0, nil)
	if len(nd.reads) != 0 {
		t.Fatalf("after applying index 6: %+v", nd.reads)
	}
}
