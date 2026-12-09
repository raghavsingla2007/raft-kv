package sim

import (
	"testing"
)

// TestFailover_MeasuresElectionAndUnavailability: in every seed the killed
// leader is replaced by a leader of a higher term and a write is
// acknowledged by another node; the window lies within what the election
// timeout allows, and the run is deterministic.
func TestFailover_MeasuresElectionAndUnavailability(t *testing.T) {
	seeds := uint64(100)
	if testing.Short() {
		seeds = 20
	}
	fc := DefaultFailover
	// The election timeout is drawn from [15, 30) ticks of 10 ms; a
	// follower may have just heard from the leader, so the first
	// election starts at most 300 ms after the kill (plus clock skew).
	maxFirst := float64(2*fc.Cluster.ElectionTicks*int(fc.Cluster.TickMicros/1000)) * 1.06
	for seed := uint64(1); seed <= seeds; seed++ {
		f := RunFailover(seed, fc)
		if !f.OK() {
			t.Fatalf("seed %d: %s", seed, f.Error)
		}
		if f.Killed == 0 || f.TermAfter <= f.TermBefore || f.Elections != int(f.TermAfter-f.TermBefore) {
			t.Fatalf("seed %d: %+v", seed, f)
		}
		if f.ElectionMs <= 0 || f.FailoverMs < f.ElectionMs-float64(fc.PollInterval)/1000 {
			t.Fatalf("seed %d: election %v ms, failover %v ms", seed, f.ElectionMs, f.FailoverMs)
		}
		if f.Elections == 1 && f.ElectionMs > maxFirst+float64(fc.PollInterval)/1000+10 {
			t.Fatalf("seed %d: a single election took %v ms, beyond the %v ms timeout bound", seed, f.ElectionMs, maxFirst)
		}
		if f.KillAtMs < 2000 || f.KillAtMs > 3000 {
			t.Fatalf("seed %d: killed at %v ms", seed, f.KillAtMs)
		}
		if again := RunFailover(seed, fc); again != f {
			t.Fatalf("seed %d: not deterministic: %+v then %+v", seed, f, again)
		}
	}
}

// TestFailover_IgnoresAcksOfTheKilledLeader: no write the killed leader
// acknowledged counts as the end of the failover, even if its reply
// arrives after the kill; with the network delayed to 40-50 ms, such
// replies are in flight at the kill in most seeds.
func TestFailover_IgnoresAcksOfTheKilledLeader(t *testing.T) {
	fc := DefaultFailover
	fc.Cluster.Net = NetWeather{Delay: Latency{MinMicros: 40_000, MaxMicros: 50_000}}
	fc.AttemptTimeout = 500_000
	for seed := uint64(1); seed <= 10; seed++ {
		f := RunFailover(seed, fc)
		if !f.OK() {
			t.Fatalf("seed %d: %s", seed, f.Error)
		}
		// A new leader needs at least one election timeout (150 ms)
		// plus a round trip before it can acknowledge anything.
		if f.FailoverMs < 150 {
			t.Fatalf("seed %d: failover %v ms: an acknowledgment from before the kill was counted", seed, f.FailoverMs)
		}
	}
}
