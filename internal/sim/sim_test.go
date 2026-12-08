package sim

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
)

func mustProfile(t *testing.T, name string) Profile {
	t.Helper()
	p, err := LookupProfile(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestQueue_OrdersByTimeThenSeq(t *testing.T) {
	var q eventQueue
	r := rand.New(rand.NewPCG(1, 2))
	var seq uint64
	for range 500 {
		seq++
		q.push(&event{at: r.Int64N(20), seq: seq})
	}
	prev := q.pop()
	for q.len() > 0 {
		e := q.pop()
		if e.at < prev.at || (e.at == prev.at && e.seq < prev.seq) {
			t.Fatalf("popped (%d,%d) after (%d,%d)", e.at, e.seq, prev.at, prev.seq)
		}
		prev = e
	}
}

func TestLatency_DrawStaysInRange(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	tests := []struct {
		name   string
		l      Latency
		lo, hi int64
	}{
		{"uniform", Latency{MinMicros: 100, MaxMicros: 5000}, 100, 5000},
		{"constant", Latency{MinMicros: 7, MaxMicros: 7}, 7, 7},
		{"always spike", Latency{MinMicros: 1, MaxMicros: 2, SpikePercent: 100, SpikeMinMicros: 900, SpikeMaxMicros: 1000}, 900, 1000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for range 1000 {
				if d := tt.l.draw(r); d < tt.lo || d > tt.hi {
					t.Fatalf("draw = %d outside [%d,%d]", d, tt.lo, tt.hi)
				}
			}
		})
	}
}

func TestNet_LinksAreDirected(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	n := newNet(3, NetWeather{Delay: Latency{MinMicros: 1, MaxMicros: 1}})
	n.SetLink(0, 1, false)
	if got := n.plan(r, 0, 1); len(got) != 0 {
		t.Fatalf("0->1 cut but planned %v", got)
	}
	if got := n.plan(r, 1, 0); len(got) != 1 {
		t.Fatalf("1->0 up but planned %v", got)
	}
	n.Isolate(2)
	for i := range 2 {
		if n.Up(i, 2) || n.Up(2, i) {
			t.Fatalf("isolated node 2 still linked with %d", i)
		}
	}
	if !n.Up(1, 0) {
		t.Fatal("Isolate(2) cut an unrelated link")
	}
	n.Heal()
	for i := range 3 {
		for j := range 3 {
			if !n.Up(i, j) {
				t.Fatalf("link %d->%d down after Heal", i, j)
			}
		}
	}
}

func TestNet_LossAndDuplication(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	tests := []struct {
		name       string
		w          NetWeather
		wantCopies int
	}{
		{"no faults", NetWeather{Delay: Latency{MinMicros: 1, MaxMicros: 9}}, 1},
		{"always lost", NetWeather{Delay: Latency{MinMicros: 1, MaxMicros: 9}, LossPercent: 100, DupPercent: 100}, 0},
		{"always duplicated", NetWeather{Delay: Latency{MinMicros: 1, MaxMicros: 9}, DupPercent: 100}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newNet(2, tt.w)
			for range 100 {
				got := n.plan(r, 0, 1)
				if len(got) != tt.wantCopies {
					t.Fatalf("planned %d copies, want %d", len(got), tt.wantCopies)
				}
				for _, d := range got {
					if d < 1 || d > 9 {
						t.Fatalf("delay %d outside [1,9]", d)
					}
				}
			}
		})
	}
}

func TestNet_LossRateIsRoughlyConfigured(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	n := newNet(2, NetWeather{Delay: Latency{MinMicros: 1, MaxMicros: 1}, LossPercent: 20})
	lost := 0
	const trials = 10_000
	for range trials {
		if len(n.plan(r, 0, 1)) == 0 {
			lost++
		}
	}
	// 20% of 10,000 with a wide margin; the seed is fixed, so this is exact
	// and stable, not flaky.
	if lost < 1700 || lost > 2300 {
		t.Fatalf("lost %d of %d, want about 2000", lost, trials)
	}
}

func TestProfiles_AreValid(t *testing.T) {
	for _, name := range ProfileNames() {
		t.Run(name, func(t *testing.T) {
			if err := mustProfile(t, name).Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
	if _, err := LookupProfile("nope"); err == nil {
		t.Fatal("LookupProfile accepted an unknown name")
	}
}

func TestProfile_ValidateRejectsBadValues(t *testing.T) {
	base := mustProfile(t, "calm")
	tests := []struct {
		name   string
		mutate func(*Profile)
	}{
		{"no name", func(p *Profile) { p.Name = "" }},
		{"no nodes", func(p *Profile) { p.Nodes = 0 }},
		{"zero tick", func(p *Profile) { p.TickMicros = 0 }},
		{"election not above heartbeat", func(p *Profile) { p.ElectionTicks = 1 }},
		{"huge skew", func(p *Profile) { p.ClockSkewPercent = 60 }},
		{"bad net delay", func(p *Profile) { p.Net.Delay.MaxMicros = -1 }},
		{"bad loss", func(p *Profile) { p.Net.LossPercent = 101 }},
		{"bad disk spike", func(p *Profile) { p.Disk.SpikePercent = 101 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := base
			tt.mutate(&p)
			if err := p.Validate(); err == nil {
				t.Fatal("Validate accepted a bad profile")
			}
		})
	}
}

func TestSim_AdvancesVirtualTime(t *testing.T) {
	s, err := New(Config{Seed: 1, Profile: mustProfile(t, "calm")})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(1_000_000); err != nil {
		t.Fatal(err)
	}
	if s.Now() != 1_000_000 {
		t.Fatalf("Now = %d, want 1000000", s.Now())
	}
	// 5 nodes tick about every 10 ms (±5% skew) for 1 s.
	if s.Steps() < 450 {
		t.Fatalf("only %d events in 1 s of virtual time", s.Steps())
	}
}

func TestSim_ScheduledFunctionsRunInOrder(t *testing.T) {
	s, err := New(Config{Seed: 1, Profile: mustProfile(t, "calm")})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	s.Schedule(2000, "b", func() { got = append(got, "b") })
	s.Schedule(1000, "a", func() { got = append(got, "a") })
	s.Schedule(2000, "c", func() { got = append(got, "c") }) // same time: insertion order
	if err := s.RunUntil(3000); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "") != "abc" {
		t.Fatalf("ran %v, want [a b c]", got)
	}
}

func TestSim_SameSeedSameTrace(t *testing.T) {
	run := func(seed uint64) string {
		var trace strings.Builder
		s, err := New(Config{Seed: seed, Profile: mustProfile(t, "lossy"), Trace: &trace})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.RunUntil(500_000); err != nil {
			t.Fatal(err)
		}
		if trace.Len() == 0 {
			t.Fatal("empty text trace")
		}
		return s.TraceHash()
	}
	if a, b := run(42), run(42); a != b {
		t.Fatalf("same seed, different trace hashes: %s vs %s", a, b)
	}
	if a, b := run(42), run(43); a == b {
		t.Fatal("different seeds produced the same trace hash")
	}
}

func TestSim_RunUntilCondStopsWhenTrue(t *testing.T) {
	s, err := New(Config{Seed: 9, Profile: mustProfile(t, "calm")})
	if err != nil {
		t.Fatal(err)
	}
	ok, err := s.RunUntilCond(1_000_000, func() bool { return s.Now() >= 50_000 })
	if err != nil || !ok {
		t.Fatalf("RunUntilCond = %v, %v; want true, nil", ok, err)
	}
	if s.Now() >= 70_000 {
		t.Fatalf("ran to %d, should have stopped soon after 50000", s.Now())
	}
	ok, err = s.RunUntilCond(200_000, func() bool { return false })
	if err != nil || ok || s.Now() != 200_000 {
		t.Fatalf("RunUntilCond = %v, %v at %d; want false, nil at 200000", ok, err, s.Now())
	}
}

// TestSim_EventBudgetStopsTheRun: once MaxPendingEvents events are
// pending, scheduling another one stops the run with an
// *EventBudgetError naming what is pending, instead of growing the queue
// without bound; a chaos run classifies it as LIVENESS_FAILURE.
func TestSim_EventBudgetStopsTheRun(t *testing.T) {
	s := newSim(t, 1, "calm")
	for i := 0; s.q.len() < MaxPendingEvents; i++ {
		s.Schedule(int64(i), "filler", func() {})
	}
	s.Schedule(0, "one too many", func() {})
	var eb *EventBudgetError
	if !errors.As(s.Err(), &eb) || eb.Pending != MaxPendingEvents || !strings.Contains(eb.Kinds, "func") {
		t.Fatalf("err = %v, want an EventBudgetError at %d pending events", s.Err(), MaxPendingEvents)
	}
	if s.q.len() != MaxPendingEvents || s.MaxQueue() != MaxPendingEvents {
		t.Fatalf("queue %d, peak %d after the budget; want %d", s.q.len(), s.MaxQueue(), MaxPendingEvents)
	}
	var r RunResult
	r.classifyErr(s.Err())
	if r.Category != CategoryLiveness {
		t.Fatalf("classified as %s, want %s", r.Category, CategoryLiveness)
	}
}
