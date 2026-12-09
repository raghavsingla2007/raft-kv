package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/sim"
)

// TestMain lets the test binary act as a worker process: the pool starts
// os.Executable() with workerEnv set, which here is the test binary.
func TestMain(m *testing.M) {
	if os.Getenv(workerEnv) == "1" {
		os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

func TestParseSeeds(t *testing.T) {
	tests := []struct {
		in     string
		lo, hi uint64
		ok     bool
	}{
		{"1-50", 1, 50, true},
		{"7", 7, 7, true},
		{"3-3", 3, 3, true},
		{"0-5", 0, 0, false},
		{"5-1", 0, 0, false},
		{"a-b", 0, 0, false},
		{"1-", 0, 0, false},
		{"", 0, 0, false},
	}
	for _, tt := range tests {
		lo, hi, err := parseSeeds(tt.in)
		if (err == nil) != tt.ok || lo != tt.lo || hi != tt.hi {
			t.Fatalf("parseSeeds(%q) = %d, %d, %v; want %d, %d, ok=%v", tt.in, lo, hi, err, tt.lo, tt.hi, tt.ok)
		}
	}
}

func TestParseFlags_NeedsExactlyOneSeedMode(t *testing.T) {
	for _, args := range [][]string{{}, {"-seed", "1", "-seeds", "1-2"}, {"-seeds", "1-2", "-j", "0"}, {"-seed", "1", "extra"}} {
		if _, err := parseFlags(args, &bytes.Buffer{}); err == nil {
			t.Fatalf("parseFlags(%v) accepted", args)
		}
	}
	if _, err := parseFlags([]string{"-seed", "1"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	// The self-test runs both modes itself.
	if _, err := parseFlags([]string{"-selftest", "-seeds", "1-2", "-end-to-end-only"}, &bytes.Buffer{}); err == nil {
		t.Fatal("parseFlags accepted -selftest with -end-to-end-only")
	}
	if o, err := parseFlags([]string{"-seed", "1", "-end-to-end-only"}, &bytes.Buffer{}); err != nil || !o.e2eOnly {
		t.Fatalf("-end-to-end-only: %+v, %v", o, err)
	}
}

func TestPercentile_NearestRank(t *testing.T) {
	xs := make([]float64, 100)
	for i := range xs {
		xs[i] = float64(i + 1) // 1..100
	}
	tests := []struct {
		q    float64
		want float64
	}{{10, 10}, {50, 50}, {99, 99}, {100, 100}, {0.5, 1}}
	for _, tt := range tests {
		if got := percentile(xs, tt.q); got != tt.want {
			t.Fatalf("percentile(1..100, %v) = %v, want %v", tt.q, got, tt.want)
		}
	}
	d := newDist([]float64{5, 1, 3})
	if d.Min != 1 || d.Median != 3 || d.Max != 5 || d.N != 3 {
		t.Fatalf("newDist = %+v", d)
	}
	if d := newDist(nil); d != (dist{}) {
		t.Fatalf("newDist(nil) = %+v", d)
	}
}

func TestReport_CountsEveryCategoryAndLowCoverage(t *testing.T) {
	prof, err := sim.LookupChaosProfile("smoke")
	if err != nil {
		t.Fatal(err)
	}
	results := []sim.RunResult{
		{Seed: 3, Profile: "smoke", Category: sim.CategoryPass, CompletedOps: 300, OpsPerKey: []int{40, 50}, LinMicros: 2000},
		{Seed: 1, Profile: "smoke", Category: sim.CategorySafety, Detail: "LeaderCompleteness", CompletedOps: 5},
		{Seed: 2, Profile: "smoke", Category: sim.CategoryLinUnknown, CompletedOps: 200, UnknownOps: 4},
	}
	r := newReport(prof, bench.Source{Commit: "abcdef0123"}, bench.Host{Go: "go1.27.4"}, options{workers: 2}, 1, 3, results, 0)
	if len(r.Counts) != len(sim.Categories()) || r.Counts[sim.CategoryPass] != 1 || r.Counts[sim.CategorySafety] != 1 ||
		r.Counts[sim.CategoryLinUnknown] != 1 || r.Counts[sim.CategoryPanic] != 0 {
		t.Fatalf("counts = %v", r.Counts)
	}
	if r.LowCoverage != 1 || r.SafetyByProperty["LeaderCompleteness"] != 1 {
		t.Fatalf("low coverage %d, safety %v", r.LowCoverage, r.SafetyByProperty)
	}
	if len(r.Failures) != 2 || r.Failures[0].Seed != 1 || !strings.Contains(r.Failures[0].Repro, "-seed 1 -profile smoke") ||
		!strings.Contains(r.Failures[0].Repro, "commit abcdef0, go1.27.4") {
		t.Fatalf("failures = %+v", r.Failures)
	}
	if r.CompletedOpsPerRun.Min != 5 || r.CompletedOpsPerRun.Max != 300 || r.OpsPerKey.Max != 50 || r.PorcupineMs.Max != 2 {
		t.Fatalf("distributions: completed %+v, per key %+v, porcupine %+v", r.CompletedOpsPerRun, r.OpsPerKey, r.PorcupineMs)
	}
}

func TestLineTail_KeepsLastLines(t *testing.T) {
	tl := &lineTail{max: 3}
	for i := range 10 {
		tl.Write([]byte(strings.Repeat("x", i) + "\n"))
	}
	if got := tl.String(); got != "xxxxxxx\nxxxxxxxx\nxxxxxxxxx\n" {
		t.Fatalf("tail = %q", got)
	}
}

// TestRun_SeedsThroughProcessPool runs a few smoke seeds through the worker
// pool end to end and checks the printed repro lines and the results file.
func TestRun_SeedsThroughProcessPool(t *testing.T) {
	out := filepath.Join(t.TempDir(), "results.json")
	var stdout, stderr bytes.Buffer
	code := run([]string{"-seeds", "1-4", "-profile", "smoke", "-j", "2", "-out", out, "-failures", ""}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, &stdout, &stderr)
	}
	for seed := 1; seed <= 4; seed++ {
		want := "go run ./cmd/raftkv-sim -seed " + string(rune('0'+seed)) + " -profile smoke   # commit "
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("no repro line for seed %d in:\n%s", seed, &stdout)
		}
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var rep report
	if err := json.Unmarshal(data, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Runs != 4 || rep.Counts[sim.CategoryPass] != 4 || rep.Seeds != "1-4" || rep.Host.Go == "" || rep.Source.Commit == "" {
		t.Fatalf("report: runs %d counts %v seeds %s host %+v source %+v", rep.Runs, rep.Counts, rep.Seeds, rep.Host, rep.Source)
	}
	if rep.CompletedOpsPerRun.Median < sim.LowCoverageOps {
		t.Fatalf("median completed ops %v", rep.CompletedOpsPerRun.Median)
	}
}

// TestRun_OneSeedInProcess runs one seed with a trace file.
func TestRun_OneSeedInProcess(t *testing.T) {
	trace := filepath.Join(t.TempDir(), "run.trace")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-seed", "2", "-profile", "smoke", "-trace", trace}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, &stdout, &stderr)
	}
	if !strings.Contains(stdout.String(), "result=PASS") {
		t.Fatalf("stdout:\n%s", &stdout)
	}
	if fi, err := os.Stat(trace); err != nil || fi.Size() == 0 {
		t.Fatalf("trace file: %v", err)
	}
}

func TestCategoryLabel(t *testing.T) {
	tests := []struct {
		r    sim.RunResult
		want string
	}{
		{sim.RunResult{Category: sim.CategoryPass}, "PASS"},
		{sim.RunResult{Category: sim.CategorySafety, Detail: "ElectionSafety"}, "SAFETY_VIOLATION(ElectionSafety)"},
		{sim.RunResult{Category: sim.CategoryPanic, Detail: "raft: invariant violated: node 5 would truncate committed entry 66 (commit 70)"},
			"PANIC(raft: invariant violated: node N would truncate committed entry N)"},
		{sim.RunResult{Category: sim.CategoryLiveness, Detail: "event budget exceeded (message storm)"}, "LIVENESS_FAILURE(event budget exceeded (message storm))"},
		{sim.RunResult{Category: sim.CategoryLiveness, Detail: "final reads did not finish; n1 down"}, "LIVENESS_FAILURE(final reads did not finish)"},
		{sim.RunResult{Category: sim.CategoryLinUnknown}, "LINEARIZABILITY_UNKNOWN"},
	}
	for _, tt := range tests {
		if got := categoryLabel(tt.r); got != tt.want {
			t.Fatalf("categoryLabel(%+v) = %q, want %q", tt.r, got, tt.want)
		}
	}
}

// TestEvalKnob_StormIsNotACatch: a run stopped by the event budget (a
// message storm) goes into its own storm column, never into the catches,
// and neither does LINEARIZABILITY_UNKNOWN; real violations are catches.
func TestEvalKnob_StormIsNotACatch(t *testing.T) {
	results := map[runKey]sim.RunResult{}
	cats := []sim.RunResult{
		{Category: sim.CategoryLiveness, Detail: sim.StormDetail},
		{Category: sim.CategorySafety, Detail: "TermMonotonicity"},
		{Category: sim.CategoryLinUnknown},
		{Category: sim.CategoryPass},
		{Category: sim.CategoryLiveness, Detail: "cluster did not catch up or clients did not finish; n1 down"},
	}
	for i, r := range cats {
		seed := uint64(i + 1)
		r.Seed, r.Profile, r.Knob, r.EndToEndOnly = seed, "dup-heavy", "FsyncOff", true
		results[runKey{"FsyncOff", "dup-heavy", seed, true}] = r
		results[runKey{"", "dup-heavy", seed, false}] = sim.RunResult{Seed: seed, Profile: "dup-heavy", Category: sim.CategoryPass}
	}
	pr := evalKnob(results, "abc1234", "FsyncOff", "dup-heavy", 1, uint64(len(cats)), true)
	if pr.Storm != 1 || !slices.Equal(pr.StormSeeds, []uint64{1}) {
		t.Fatalf("storm %d seeds %v, want 1 [1]", pr.Storm, pr.StormSeeds)
	}
	if pr.Caught != 2 || !slices.Equal(pr.CatchingSeeds, []uint64{2, 5}) || pr.Unknown != 1 {
		t.Fatalf("caught %d %v unknown %d, want 2 [2 5] and 1", pr.Caught, pr.CatchingSeeds, pr.Unknown)
	}
	if pr.FirstSeed != 2 || pr.Rate != 0.4 {
		t.Fatalf("first seed %d rate %v, want 2 and 0.4", pr.FirstSeed, pr.Rate)
	}
}

// TestRun_SimFailover: -failover runs the simulated failover over a seed
// range and writes the distributions and every sample.
func TestRun_SimFailover(t *testing.T) {
	out := filepath.Join(t.TempDir(), "f.json")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-failover", "-seeds", "1-20", "-out", out}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, &stdout, &stderr)
	}
	var rep simFailoverReport
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Kind != "sim-failover" || rep.Label != "simulated; no fsync/CPU cost" || rep.Runs != 20 || rep.OK != 20 || len(rep.Samples) != 20 {
		t.Fatalf("report: %+v", rep)
	}
	if rep.ElectionMs.N != 20 || rep.FailoverMs.Median <= 0 || rep.Config.Cluster.ElectionTicks != 15 {
		t.Fatalf("distributions %+v %+v config %+v", rep.ElectionMs, rep.FailoverMs, rep.Config)
	}
	for i, s := range rep.Samples {
		if s.Seed != uint64(i+1) {
			t.Fatalf("sample %d has seed %d", i, s.Seed)
		}
	}
	if code := run([]string{"-failover", "-seed", "3"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("-failover with -seed: exit %d, want 2", code)
	}
}
