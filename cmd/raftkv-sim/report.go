package main

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/sim"
)

// runMany runs seeds lo..hi of one profile on the process pool, prints a
// repro line per run as it finishes and a summary at the end, and writes
// the results JSON if -out is set.
func runMany(o options, prof sim.ChaosProfile, src bench.Source, lo, hi uint64, stdout, stderr io.Writer) int {
	var jobs []job
	for seed := lo; seed <= hi; seed++ {
		jobs = append(jobs, job{Seed: seed, Profile: prof.Name, Knob: o.knob, EndToEndOnly: o.e2eOnly})
	}
	start := time.Now()
	var results []sim.RunResult
	err := runPool(jobs, o.workers, workerArgs(o), func(r sim.RunResult) {
		results = append(results, r)
		fmt.Fprintln(stdout, sim.ReproLine(r, o.source, goVersion()))
	})
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-sim:", err)
		return 2
	}
	rep := newReport(prof, src, bench.HostInfo(), o, lo, hi, results, time.Since(start))
	rep.print(stdout)
	if o.out != "" {
		if err := rep.write(o.out); err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		fmt.Fprintln(stdout, "results:", o.out)
	}
	if n := rep.Counts[sim.CategoryLinUnknown]; n > 0 {
		// Decision D5: a Porcupine timeout fails the run, with its own
		// message so that it is not mistaken for a violation.
		fmt.Fprintf(stdout, "FAIL: %d runs were LINEARIZABILITY_UNKNOWN (Porcupine timed out); an unknown result is never a pass\n", n)
	}
	if rep.Counts[sim.CategoryPass] != len(results) {
		fmt.Fprintf(stdout, "FAIL: %d of %d runs did not pass\n", len(results)-rep.Counts[sim.CategoryPass], len(results))
		return 1
	}
	return 0
}

// workerArgs are the flags a worker process needs from its parent.
func workerArgs(o options) []string {
	return []string{"-failures", o.failures, "-lin-timeout", o.linTimeout.String(), "-source", o.source}
}

// dist summarizes a distribution: nearest-rank percentiles.
type dist struct {
	Min    float64 `json:"min"`
	P10    float64 `json:"p10"`
	Median float64 `json:"median"`
	P99    float64 `json:"p99"`
	Max    float64 `json:"max"`
	N      int     `json:"n"`
}

// percentile returns the q-th percentile (0 < q <= 100) of sorted xs by
// nearest rank: the smallest value with at least q% of xs at or below it.
func percentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	k := int(q/100*float64(len(sorted))+0.999999999) - 1
	return sorted[min(max(k, 0), len(sorted)-1)]
}

func newDist(xs []float64) dist {
	s := slices.Clone(xs)
	slices.Sort(s)
	if len(s) == 0 {
		return dist{}
	}
	return dist{Min: s[0], P10: percentile(s, 10), Median: percentile(s, 50), P99: percentile(s, 99), Max: s[len(s)-1], N: len(s)}
}

// failure is one non-PASS run in the report.
type failure struct {
	Seed     uint64       `json:"seed"`
	Category sim.Category `json:"category"`
	Detail   string       `json:"detail,omitempty"`
	Repro    string       `json:"repro"`
}

// report is the results file of a chaos run over many seeds.
type report struct {
	Schema  int              `json:"schema"`
	Kind    string           `json:"kind"`
	Date    string           `json:"date"`
	Source  bench.Source     `json:"source"`
	Host    bench.Host       `json:"host"`
	Profile sim.ChaosProfile `json:"profile"`
	// EndToEndOnly is set if the driver-level checks were off
	// (-end-to-end-only).
	EndToEndOnly bool `json:"end_to_end_only,omitempty"`
	// LinTimeoutOverride is -lin-timeout, if set.
	LinTimeoutOverride string `json:"lin_timeout_override,omitempty"`
	Seeds              string `json:"seeds"`
	Workers            int    `json:"workers"`
	Runs               int    `json:"runs"`
	// Counts has every category, zero or not.
	Counts map[sim.Category]int `json:"counts"`
	// SafetyByProperty counts SAFETY_VIOLATION runs by property.
	SafetyByProperty map[string]int `json:"safety_by_property"`
	// LowCoverage counts runs with fewer than LowCoverageThreshold
	// completed operations. It never fails a run.
	LowCoverage          int `json:"low_coverage"`
	LowCoverageThreshold int `json:"low_coverage_threshold"`
	// Per-run distributions; OpsPerKey is over every key history of every
	// run, PorcupineMs over every run that was checked.
	CompletedOpsPerRun dist `json:"completed_ops_per_run"`
	UnknownOpsPerRun   dist `json:"unknown_ops_per_run"`
	OpsPerKey          dist `json:"ops_per_key"`
	PorcupineMs        dist `json:"porcupine_ms"`
	RunWallMs          dist `json:"run_wall_ms"`
	// PendingEventsPeak is each run's peak event-queue length; the
	// simulator stops a run at sim.MaxPendingEvents.
	PendingEventsPeak dist `json:"pending_events_peak"`
	// Snapshot coverage (profiles with snapshots, task 7.3): the
	// snapshot threshold drawn per run, the snapshots taken (compactions)
	// and installed from a leader (InstallSnapshot) per run, and how many
	// runs installed at least one. All zero without snapshots.
	SnapshotThresholds      dist           `json:"snapshot_threshold_per_run"`
	SnapshotsTakenPerRun    dist           `json:"snapshots_taken_per_run"`
	InstallSnapshotsPerRun  dist           `json:"install_snapshots_per_run"`
	RunsWithInstallSnapshot int            `json:"runs_with_install_snapshot"`
	PendingEventsMax        int            `json:"pending_events_budget"`
	WallSeconds             float64        `json:"wall_seconds"`
	Faults                  sim.FaultStats `json:"faults_total"`
	Failures                []failure      `json:"failures"`
	Caveats                 []string       `json:"caveats"`
}

func newReport(prof sim.ChaosProfile, src bench.Source, host bench.Host, o options, lo, hi uint64, results []sim.RunResult, wall time.Duration) *report {
	slices.SortFunc(results, func(a, b sim.RunResult) int {
		switch {
		case a.Seed < b.Seed:
			return -1
		case a.Seed > b.Seed:
			return 1
		}
		return 0
	})
	r := &report{
		Schema: 1, Kind: "chaos", Date: time.Now().Format(time.RFC3339),
		Source: src, Host: host, Profile: prof, EndToEndOnly: o.e2eOnly,
		Seeds: fmt.Sprintf("%d-%d", lo, hi), Workers: o.workers, Runs: len(results),
		Counts: map[sim.Category]int{}, SafetyByProperty: map[string]int{},
		LowCoverageThreshold: sim.LowCoverageOps,
		WallSeconds:          wall.Seconds(),
		Failures:             []failure{},
		Caveats: []string{
			"single machine; wall times depend on the host's load",
			"virtual time: a run's outcome depends only on seed, profile, commit and Go version",
		},
	}
	if o.linTimeout > 0 {
		r.LinTimeoutOverride = o.linTimeout.String()
	}
	for _, c := range sim.Categories() {
		r.Counts[c] = 0
	}
	var completed, unknown, perKey, lin, runWall, peak, thresholds, taken, installed []float64
	for _, res := range results {
		r.Counts[res.Category]++
		if res.Category == sim.CategorySafety {
			r.SafetyByProperty[res.Detail]++
		}
		if res.LowCoverage() {
			r.LowCoverage++
		}
		completed = append(completed, float64(res.CompletedOps))
		unknown = append(unknown, float64(res.UnknownOps))
		for _, k := range res.OpsPerKey {
			perKey = append(perKey, float64(k))
		}
		if res.LinMicros > 0 {
			lin = append(lin, float64(res.LinMicros)/1000)
		}
		runWall = append(runWall, float64(res.WallMicros)/1000)
		peak = append(peak, float64(res.MaxPendingEvents))
		thresholds = append(thresholds, float64(res.SnapshotThreshold))
		taken = append(taken, float64(res.Snapshots.Taken))
		installed = append(installed, float64(res.Snapshots.Installed))
		if res.Snapshots.Installed > 0 {
			r.RunsWithInstallSnapshot++
		}
		r.Faults.Add(res.Faults)
		if !res.Pass() {
			r.Failures = append(r.Failures, failure{Seed: res.Seed, Category: res.Category, Detail: res.Detail,
				Repro: sim.ReproLine(res, src.Short(), host.Go)})
		}
	}
	r.CompletedOpsPerRun = newDist(completed)
	r.UnknownOpsPerRun = newDist(unknown)
	r.OpsPerKey = newDist(perKey)
	r.PorcupineMs = newDist(lin)
	r.RunWallMs = newDist(runWall)
	r.PendingEventsPeak = newDist(peak)
	r.PendingEventsMax = sim.MaxPendingEvents
	r.SnapshotThresholds = newDist(thresholds)
	r.SnapshotsTakenPerRun = newDist(taken)
	r.InstallSnapshotsPerRun = newDist(installed)
	return r
}

// print writes the human-readable summary.
func (r *report) print(w io.Writer) {
	fmt.Fprintf(w, "\nprofile %s/v%d, seeds %s, %d runs on %d workers, wall %.1fs (commit %s, %s)\n",
		r.Profile.Name, r.Profile.Version, r.Seeds, r.Runs, r.Workers, r.WallSeconds, r.Source.Short(), r.Host.Go)
	var parts []string
	for _, c := range sim.Categories() {
		parts = append(parts, fmt.Sprintf("%s %d", c, r.Counts[c]))
	}
	fmt.Fprintf(w, "  %s; LOW_COVERAGE (<%d completed ops) %d\n", strings.Join(parts, ", "), r.LowCoverageThreshold, r.LowCoverage)
	if len(r.SafetyByProperty) > 0 {
		keys := make([]string, 0, len(r.SafetyByProperty))
		for k := range r.SafetyByProperty {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(w, "  SAFETY_VIOLATION(%s) %d\n", k, r.SafetyByProperty[k])
		}
	}
	c, u := r.CompletedOpsPerRun, r.UnknownOpsPerRun
	fmt.Fprintf(w, "  completed ops per run: min %.0f, p10 %.0f, median %.0f, max %.0f; unknown ops per run: min %.0f, p10 %.0f, median %.0f, max %.0f\n",
		c.Min, c.P10, c.Median, c.Max, u.Min, u.P10, u.Median, u.Max)
	fmt.Fprintf(w, "  ops per key: max %.0f, p99 %.0f; Porcupine per run: max %.1fms, p99 %.1fms; run wall: median %.0fms, max %.0fms; peak pending events: max %.0f (budget %d)\n",
		r.OpsPerKey.Max, r.OpsPerKey.P99, r.PorcupineMs.Max, r.PorcupineMs.P99, r.RunWallMs.Median, r.RunWallMs.Max, r.PendingEventsPeak.Max, r.PendingEventsMax)
	if r.Profile.Cluster.SnapshotMax > 0 {
		t, i := r.SnapshotsTakenPerRun, r.InstallSnapshotsPerRun
		fmt.Fprintf(w, "  snapshots (threshold %d-%d): taken per run median %.0f, max %.0f; InstallSnapshots per run median %.0f, p10 %.0f, max %.0f; %d of %d runs installed at least one\n",
			r.Profile.Cluster.SnapshotMin, r.Profile.Cluster.SnapshotMax, t.Median, t.Max, i.Median, i.P10, i.Max, r.RunsWithInstallSnapshot, r.Runs)
	}
}

// write writes the report as indented JSON, creating the directory.
func (r *report) write(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// traceTailLines is how many trace lines a failure's repro file keeps.
const traceTailLines = 200

// saveFailure writes the artifacts of a failing run to o.failures: the
// gzipped full text trace (from a replay of the seed, whose trace hash must
// match the original run's), Porcupine's HTML visualization if the history
// was checked, and a text file with the repro line, the error and the last
// trace lines.
func saveFailure(o options, prof sim.ChaosProfile, res sim.RunResult) error {
	if err := os.MkdirAll(o.failures, 0o755); err != nil {
		return err
	}
	name := fmt.Sprintf("%s-seed%d", res.Profile, res.Seed)
	if res.Knob != "" {
		name = fmt.Sprintf("%s-%s-seed%d", res.Profile, res.Knob, res.Seed)
	}
	if res.EndToEndOnly {
		name += "-e2e"
	}
	base := filepath.Join(o.failures, name)
	f, err := os.Create(base + ".trace.gz")
	if err != nil {
		return err
	}
	defer f.Close()
	zw := gzip.NewWriter(f)
	tail := &lineTail{max: traceTailLines}
	bw := bufio.NewWriter(io.MultiWriter(zw, tail))
	replay, err := sim.RunChaos(sim.RunOptions{Seed: res.Seed, Profile: prof, Knob: res.Knob, LinTimeout: o.linTimeout, EndToEndOnly: res.EndToEndOnly, Trace: bw})
	if err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	var b strings.Builder
	fmt.Fprintln(&b, sim.ReproLine(res, o.source, goVersion()))
	if replay.TraceHash != res.TraceHash {
		fmt.Fprintf(&b, "NONDETERMINISTIC: the replay's trace hash %s differs from the run's %s\n", replay.TraceHash, res.TraceHash)
	}
	fmt.Fprintf(&b, "\n%s\n\nlast %d trace lines:\n%s", res.Error, traceTailLines, tail)
	if err := os.WriteFile(base+".txt", []byte(b.String()), 0o644); err != nil {
		return err
	}
	if lr, ok := replay.Lin(); ok {
		h, err := os.Create(base + ".html")
		if err != nil {
			return err
		}
		defer h.Close()
		if err := lr.Visualize(h); err != nil {
			return err
		}
	}
	if replay.TraceHash != res.TraceHash {
		return fmt.Errorf("seed %d replay is nondeterministic (trace hash %s vs %s)", res.Seed, replay.TraceHash, res.TraceHash)
	}
	return nil
}

// lineTail keeps the last max lines written to it.
type lineTail struct {
	max   int
	lines []string
	part  []byte
}

func (t *lineTail) Write(p []byte) (int, error) {
	for _, c := range p {
		if c != '\n' {
			t.part = append(t.part, c)
			continue
		}
		t.lines = append(t.lines, string(t.part))
		t.part = t.part[:0]
		if len(t.lines) > 2*t.max {
			t.lines = append(t.lines[:0], t.lines[len(t.lines)-t.max:]...)
		}
	}
	return len(p), nil
}

func (t *lineTail) String() string {
	ls := t.lines
	if len(ls) > t.max {
		ls = ls[len(ls)-t.max:]
	}
	return strings.Join(ls, "\n") + "\n"
}
