package sim

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// FailoverConfig is the simulated failover measurement (docs/PLAN.md §8):
// the real-cluster definition in virtual time, with no other faults.
// Times are virtual microseconds.
type FailoverConfig struct {
	Name    string
	Version int
	// Cluster is the simulated cluster: no loss, no duplication, no
	// partitions, and no disk latency ("no fsync/CPU cost").
	Cluster Profile
	// The writer: one client issuing a Put, then pausing WriteInterval;
	// each attempt times out after AttemptTimeout, and retries back off
	// within [BackoffMin/2, BackoffMax].
	WriteInterval, AttemptTimeout, BackoffMin, BackoffMax int64
	// The leader is killed at a time drawn uniformly from
	// [KillMin, KillMax], once the cluster has settled.
	KillMin, KillMax int64
	// PollInterval is how often every surviving node's status is read to
	// find the new leader, as the real harness polls.
	PollInterval int64
	// Timeout bounds the measurement after the kill.
	Timeout int64
}

// DefaultFailover is the profile of `make sim-failover`: 5 nodes with the
// real server's default election timeout (ElectionTicks 15 at 10 ms per
// tick, decision D9), so the distribution compares with the real
// cluster's; a localhost-like network of 0.1-1 ms; syncs complete at once.
var DefaultFailover = FailoverConfig{
	Name: "failover", Version: 1,
	Cluster: Profile{
		Name: "failover", Version: 1,
		Nodes: 5, TickMicros: 10_000, ElectionTicks: 15, HeartbeatTicks: 1, ClockSkewPercent: 5,
		Net:  NetWeather{Delay: Latency{MinMicros: 100, MaxMicros: 1_000}},
		Disk: Latency{},
	},
	WriteInterval: 5_000, AttemptTimeout: 50_000, BackoffMin: 5_000, BackoffMax: 5_000,
	KillMin: 2 * second, KillMax: 3 * second,
	PollInterval: 5_000,
	Timeout:      10 * second,
}

// FailoverSample is one simulated failover. Times are milliseconds of
// virtual time after the kill (t0); -1 means not observed within the
// timeout.
type FailoverSample struct {
	Seed     uint64  `json:"seed"`
	KillAtMs float64 `json:"kill_at_ms"`
	Killed   raft.ID `json:"killed"`
	// TermBefore is the killed leader's term; TermAfter the term of the
	// first leader observed after it. Elections is their difference: more
	// than one means a split vote.
	TermBefore uint64 `json:"term_before"`
	TermAfter  uint64 `json:"term_after"`
	Elections  int    `json:"elections"`
	// ElectionMs is t1 - t0: the first poll that finds a leader of a
	// higher term. FailoverMs is t2 - t0: the first write acknowledged
	// after the kill by a node other than the killed one (the
	// client-visible unavailability window).
	ElectionMs float64 `json:"election_ms"`
	FailoverMs float64 `json:"failover_ms"`
	// Error is set if the run failed (an invariant, no leader to kill,
	// or no failover within the timeout).
	Error string `json:"error,omitempty"`
}

// OK reports whether both times were observed and the run had no error.
func (f FailoverSample) OK() bool { return f.Error == "" }

// RunFailover runs one simulated failover: the cluster elects a leader and
// the writer runs; at the kill time the quorum-acknowledged leader crashes
// (CrashLoseUnsynced) and stays down; the run continues until a leader of
// a higher term has been observed and a write has been acknowledged by
// another node, or the timeout. Every invariant is checked throughout.
func RunFailover(seed uint64, fc FailoverConfig) (f FailoverSample) {
	f = FailoverSample{Seed: seed, ElectionMs: -1, FailoverMs: -1}
	defer func() {
		if v := recover(); v != nil {
			f.Error = fmt.Sprintf("panic: %v", v)
		}
	}()
	s, err := New(Config{Seed: seed, Profile: fc.Cluster})
	if err != nil {
		f.Error = err.Error()
		return f
	}
	end := fc.KillMax + fc.Timeout
	if err := s.AddClients(Workload{
		Clients: 1, Keys: 1, Start: second / 2, Stop: end,
		ThinkMin: fc.WriteInterval, ThinkMax: fc.WriteInterval,
		AttemptTimeout: fc.AttemptTimeout, OpTimeout: fc.Timeout,
		BackoffMin: fc.BackoffMin, BackoffMax: fc.BackoffMax,
	}); err != nil {
		f.Error = err.Error()
		return f
	}
	killAt := uniform(s.rng, fc.KillMin, fc.KillMax)
	f.KillAtMs = float64(killAt) / 1000
	var t0, t1, t2 int64 = -1, -1, -1
	s.onClientOK = func(now int64, _ int, from raft.ID) {
		if t0 >= 0 && t2 < 0 && from != f.Killed {
			t2 = now
		}
	}
	var poll func()
	poll = func() {
		for _, id := range s.ids {
			if !s.Alive(id) {
				continue
			}
			if st := s.Status(id); st.Role == raft.RoleLeader && st.Term > f.TermBefore {
				t1, f.TermAfter = s.now, st.Term
				return
			}
		}
		s.Schedule(s.now+fc.PollInterval, "failover-poll", poll)
	}
	s.Schedule(killAt, "failover-kill", func() {
		lead, ok := s.Leader()
		if !ok {
			s.fail(fmt.Errorf("failover: no quorum-acknowledged leader to kill at %d us", s.now))
			return
		}
		f.Killed, f.TermBefore = lead, s.Status(lead).Term
		t0 = s.now
		if _, err := s.Crash(lead, storage.CrashLoseUnsynced); err != nil {
			s.fail(err)
			return
		}
		poll()
	})
	done, err := s.RunUntilCond(end, func() bool { return t1 >= 0 && t2 >= 0 })
	switch {
	case err != nil:
		f.Error = err.Error()
	case !done:
		f.Error = fmt.Sprintf("no failover within %d ms of the kill (leader observed: %v, write acknowledged: %v)",
			fc.Timeout/1000, t1 >= 0, t2 >= 0)
	}
	if t1 >= 0 {
		f.ElectionMs = float64(t1-t0) / 1000
		f.Elections = int(f.TermAfter - f.TermBefore)
	}
	if t2 >= 0 {
		f.FailoverMs = float64(t2-t0) / 1000
	}
	return f
}
