package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/sim"
)

// knobPitfalls maps each knob to the pitfall of docs/PLAN.md §7.7 it
// reintroduces.
var knobPitfalls = map[string]string{
	"SkipVotePersist":         "P1",
	"SkipTermPersist":         "P2",
	"CommitOldTerm":           "P3",
	"NaiveUpToDate":           "P4",
	"AcceptStaleReplies":      "P7",
	"AlwaysTruncate":          "P8",
	"StaleLocalRead":          "P16",
	"NoDedup":                 "P21",
	"FsyncOff":                "P20",
	"ReadIndexBeforeNoop":     "P17",
	"SnapshotWithoutSessions": "P14",
	"InstallOlderSnapshot":    "P18",
}

// chaosFamily are the profiles that count as "the generic chaos profile"
// for the resume metric: chaos with Gets through the log and through
// ReadIndex (task 6.5), without and with snapshots (task 7.3). A ReadIndex
// knob can only be caught with ReadIndex reads, a snapshot knob only with
// snapshots.
var chaosFamily = []string{"chaos", "chaos-readindex", "snapshot", "snapshot-readindex"}

// detectionFloor is the detection rate below which a knob counts as weakly
// detected by a profile (docs/PLAN.md §7.6).
const detectionFloor = 0.20

// belowFloor lists the knobs that every generic profile catches below the
// detection floor (measured in task 4.3, docs/PLAN.md §7.6), with the
// reason and the tailored scripted test that does catch them. The
// self-test reports them but does not require a catch; every other knob
// must reach the floor on some generic profile.
var belowFloor = map[string]struct{ reason, tailored string }{
	"CommitOldTerm": {
		reason:   "the leader's no-op travels in the same batch as the old-term entries it replicates, so they commit with it; the Fig. 8 overwrite needs a batch boundary between them plus a precise crash sequence",
		tailored: "internal/raft TestHarnessCatches_TailoredFigure8_CommitOldTerm",
	},
	"AcceptStaleReplies": {
		reason:   "a stale reply does harm only when it crosses a term change: a vote granted in an earlier term reaching a candidate that campaigns again and a competing election in the same term",
		tailored: "internal/raft TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies",
	},
	"ReadIndexBeforeNoop": {
		reason:   "a read must reach a new leader in the few milliseconds between its election and the commit of its no-op, while that leader's commit index is still behind a write the old leader acknowledged, on the key being read; only ReadIndex profiles can catch it at all",
		tailored: "internal/raft TestHarnessCatches_TailoredNewLeader_ReadIndexBeforeNoop",
	},
}

// knobProfileResult is one knob's self-test result on one profile.
type knobProfileResult struct {
	Runs int `json:"runs"`
	// Caught counts runs with a non-PASS result other than
	// LINEARIZABILITY_UNKNOWN (a timeout is not a catch) and other than a
	// message storm (Storm).
	Caught int     `json:"caught"`
	Rate   float64 `json:"rate"`
	// Unknown counts LINEARIZABILITY_UNKNOWN runs.
	Unknown int `json:"unknown"`
	// Storm counts runs stopped by the event budget (a LIVENESS_FAILURE
	// "event budget exceeded (message storm)"), with their seeds. A storm
	// is reported in its own column and never counts as a catch: the
	// budget stops a run that no longer makes progress, which says
	// nothing about whether a check found the bug.
	Storm      int      `json:"storm"`
	StormSeeds []uint64 `json:"storm_seeds"`
	// Categories counts every run by category, with the safety property
	// or panic detail, e.g. "SAFETY_VIOLATION(ElectionSafety)".
	Categories map[string]int `json:"categories"`
	// FirstSeed is the lowest catching seed (0: none), caught under
	// FirstCategory; FirstRepro replays it.
	FirstSeed     uint64 `json:"first_seed"`
	FirstCategory string `json:"first_category,omitempty"`
	FirstRepro    string `json:"first_repro,omitempty"`
	// CatchingSeeds lists every catching seed; each passed without the
	// knob (ControlsPass).
	CatchingSeeds []uint64 `json:"catching_seeds"`
	ControlsPass  bool     `json:"controls_pass"`
}

// knobResult is one knob's self-test result.
type knobResult struct {
	Knob    string `json:"knob"`
	Pitfall string `json:"pitfall"`
	// Profiles has the results with all checks on: the driver-level checks
	// (PersistenceOrdering, VoteUpToDate), the invariants and Porcupine.
	Profiles map[string]*knobProfileResult `json:"profiles"`
	// EndToEnd has the results of the same seeds with the driver-level
	// checks off: only the invariants and Porcupine can catch the knob.
	EndToEnd map[string]*knobProfileResult `json:"end_to_end"`
	// CaughtByChaos: at least one seed of the generic chaos profile (chaos
	// or chaos-readindex, chaosFamily) caught it, and every catching seed
	// of that profile passed without the knob.
	CaughtByChaos bool `json:"caught_by_chaos"`
	// CaughtByChaosEndToEnd is CaughtByChaos with the driver-level checks
	// off.
	CaughtByChaosEndToEnd bool `json:"caught_by_chaos_end_to_end"`
	// BestRateEndToEnd is the highest end-to-end detection rate over the
	// generic profiles.
	BestRateEndToEnd float64 `json:"best_rate_end_to_end"`
	// CaughtByAny: the same for at least one of the generic profiles.
	CaughtByAny bool `json:"caught_by_any_generic_profile"`
	// BestRate is the highest detection rate over the generic profiles.
	BestRate float64 `json:"best_rate"`
	// BelowFloor marks a knob every generic profile catches below the
	// detection floor; Reason says why and Tailored names the tailored
	// scripted test that catches it.
	BelowFloor bool   `json:"below_floor_on_every_generic_profile"`
	Reason     string `json:"reason,omitempty"`
	Tailored   string `json:"tailored_test,omitempty"`
}

// selfTestReport is the results file of the harness self-test.
type selfTestReport struct {
	Schema   int          `json:"schema"`
	Kind     string       `json:"kind"`
	Date     string       `json:"date"`
	Source   bench.Source `json:"source"`
	Host     bench.Host   `json:"host"`
	Seeds    string       `json:"seeds"`
	Profiles []string     `json:"profiles"`
	// ProfileVersions records each profile's version.
	ProfileVersions map[string]int `json:"profile_versions"`
	// Controls counts, per profile, the runs of the same seeds without a
	// knob, and how many passed.
	Controls map[string]map[sim.Category]int `json:"controls"`
	Knobs    []*knobResult                   `json:"knobs"`
	// Metric is the resume metric: N of M injected bugs caught by the
	// generic chaos profile (all checks on).
	Metric        string `json:"metric"`
	CaughtByChaos int    `json:"caught_by_chaos"`
	// MetricEndToEnd is the same with the driver-level checks off.
	MetricEndToEnd        string `json:"metric_end_to_end"`
	CaughtByChaosEndToEnd int    `json:"caught_by_chaos_end_to_end"`
	// Modes describes the two columns.
	Modes        map[string]string `json:"modes"`
	KnobsTotal   int               `json:"knobs_total"`
	DetectionMin float64           `json:"detection_floor"`
	WallSeconds  float64           `json:"wall_seconds"`
}

// runSelfTest runs every knob of the raftbugs build against each generic
// profile over seeds lo..hi, twice: with all checks on and "end-to-end
// only" (the driver-level PersistenceOrdering and VoteUpToDate checks off,
// so only the invariants and Porcupine can catch it). The same seeds run
// without a knob as the control, all on the process pool. It prints a
// table and writes the results file (-out). The exit status is 1 if a
// control run fails, if a knob outside belowFloor misses the detection
// floor with all checks on for every generic profile, or if a knob in
// belowFloor now reaches it (update the list). The end-to-end column is
// reported as measured and has no floor.
func runSelfTest(o options, src bench.Source, lo, hi uint64, stdout, stderr io.Writer) int {
	knobs := sim.KnobNames()
	if len(knobs) == 0 {
		fmt.Fprintln(stderr, "raftkv-sim: -selftest needs the raftbugs build: go run -tags raftbugs ./cmd/raftkv-sim -selftest ...")
		return 2
	}
	if o.knobs != "" {
		want := strings.Split(o.knobs, ",")
		for _, k := range want {
			if !slices.Contains(knobs, k) {
				fmt.Fprintf(stderr, "raftkv-sim: unknown knob %q (have %v)\n", k, knobs)
				return 2
			}
		}
		knobs = want
	}
	profiles := strings.Split(o.profiles, ",")
	rep := &selfTestReport{
		Schema: 1, Kind: "harness-selftest", Date: time.Now().Format(time.RFC3339),
		Source: src, Host: bench.HostInfo(), Seeds: fmt.Sprintf("%d-%d", lo, hi), Profiles: profiles,
		ProfileVersions: map[string]int{}, Controls: map[string]map[sim.Category]int{},
		KnobsTotal: len(knobs), DetectionMin: detectionFloor,
		Modes: map[string]string{
			"profiles":   "all checks: driver-level PersistenceOrdering and VoteUpToDate, the invariants of docs/PLAN.md §7.5, Porcupine",
			"end_to_end": "end-to-end only: the invariants of docs/PLAN.md §7.5 (Fig. 3 and the others the invariant checker runs) and Porcupine; PersistenceOrdering and VoteUpToDate off",
		},
	}
	var jobs []job
	for _, p := range profiles {
		prof, err := sim.LookupChaosProfile(p)
		if err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		rep.ProfileVersions[p] = prof.Version
		rep.Controls[p] = map[sim.Category]int{}
		for seed := lo; seed <= hi; seed++ {
			jobs = append(jobs, job{Seed: seed, Profile: p})
		}
		for _, k := range knobs {
			for _, e2e := range []bool{false, true} {
				for seed := lo; seed <= hi; seed++ {
					jobs = append(jobs, job{Seed: seed, Profile: p, Knob: k, EndToEndOnly: e2e})
				}
			}
		}
	}
	results := map[runKey]sim.RunResult{}
	start := time.Now()
	o.failures = ""
	done := 0
	err := runPool(jobs, o.workers, workerArgs(o), func(r sim.RunResult) {
		results[runKey{r.Knob, r.Profile, r.Seed, r.EndToEndOnly}] = r
		if done++; done%100 == 0 || done == len(jobs) {
			fmt.Fprintf(stdout, "self-test: %d of %d runs done\n", done, len(jobs))
		}
	})
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-sim:", err)
		return 2
	}
	rep.WallSeconds = time.Since(start).Seconds()

	ok := true
	for _, p := range profiles {
		for seed := lo; seed <= hi; seed++ {
			r := results[runKey{"", p, seed, false}]
			rep.Controls[p][r.Category]++
			if !r.Pass() {
				ok = false
				fmt.Fprintf(stdout, "CONTROL FAILED: %s\n", sim.ReproLine(r, o.source, goVersion()))
			}
		}
	}
	for _, k := range knobs {
		kr := &knobResult{Knob: k, Pitfall: knobPitfalls[k], Profiles: map[string]*knobProfileResult{}, EndToEnd: map[string]*knobProfileResult{}}
		for _, p := range profiles {
			pr := evalKnob(results, o.source, k, p, lo, hi, false)
			kr.Profiles[p] = pr
			caught := pr.Caught > 0 && pr.ControlsPass
			kr.CaughtByAny = kr.CaughtByAny || caught
			if slices.Contains(chaosFamily, p) {
				kr.CaughtByChaos = kr.CaughtByChaos || caught
			}
			kr.BestRate = max(kr.BestRate, pr.Rate)

			pe := evalKnob(results, o.source, k, p, lo, hi, true)
			kr.EndToEnd[p] = pe
			if slices.Contains(chaosFamily, p) {
				kr.CaughtByChaosEndToEnd = kr.CaughtByChaosEndToEnd || (pe.Caught > 0 && pe.ControlsPass)
			}
			kr.BestRateEndToEnd = max(kr.BestRateEndToEnd, pe.Rate)
		}
		if kr.CaughtByChaosEndToEnd {
			rep.CaughtByChaosEndToEnd++
		}
		if kr.CaughtByChaos {
			rep.CaughtByChaos++
		}
		kr.BelowFloor = kr.BestRate < detectionFloor
		bf, listed := belowFloor[k]
		if listed {
			kr.Reason, kr.Tailored = bf.reason, bf.tailored
		}
		if kr.BelowFloor != listed {
			ok = false
			fmt.Fprintf(stdout, "UNEXPECTED: %s best detection rate %.0f%%, listed below the floor: %v\n", k, 100*kr.BestRate, listed)
		}
		rep.Knobs = append(rep.Knobs, kr)
	}
	rep.Metric = fmt.Sprintf("%d of %d injected bugs caught by the generic chaos profile (seeds %s)", rep.CaughtByChaos, rep.KnobsTotal, rep.Seeds)
	rep.MetricEndToEnd = fmt.Sprintf("%d of %d injected bugs caught by the generic chaos profile end-to-end only, without the driver-level checks (seeds %s)", rep.CaughtByChaosEndToEnd, rep.KnobsTotal, rep.Seeds)
	rep.print(stdout)
	if o.out != "" {
		if err := writeJSON(o.out, rep); err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		fmt.Fprintln(stdout, "results:", o.out)
	}
	if !ok {
		return 1
	}
	return 0
}

// runKey identifies one self-test run.
type runKey struct {
	knob, profile string
	seed          uint64
	e2e           bool
}

// evalKnob summarizes knob k on profile p over seeds lo..hi in one mode.
// A catching seed must pass in the control (no knob, all checks on); a
// run that passes with every check passes without the driver-level ones
// too, since the checks only read state.
func evalKnob(results map[runKey]sim.RunResult, source, k, p string, lo, hi uint64, e2e bool) *knobProfileResult {
	pr := &knobProfileResult{Categories: map[string]int{}, CatchingSeeds: []uint64{}, StormSeeds: []uint64{}, ControlsPass: true}
	for seed := lo; seed <= hi; seed++ {
		r := results[runKey{k, p, seed, e2e}]
		pr.Runs++
		pr.Categories[categoryLabel(r)]++
		switch r.Category {
		case sim.CategoryPass:
			continue
		case sim.CategoryLinUnknown:
			pr.Unknown++
			continue
		}
		if r.Storm() {
			pr.Storm++
			pr.StormSeeds = append(pr.StormSeeds, seed)
			continue
		}
		pr.Caught++
		pr.CatchingSeeds = append(pr.CatchingSeeds, seed)
		if !results[runKey{"", p, seed, false}].Pass() {
			pr.ControlsPass = false
		}
		if pr.FirstSeed == 0 {
			pr.FirstSeed, pr.FirstCategory = seed, categoryLabel(r)
			pr.FirstRepro = sim.ReproLine(r, source, goVersion())
		}
	}
	pr.Rate = float64(pr.Caught) / float64(pr.Runs)
	return pr
}

// categoryLabel is a run's category with its safety property, what did
// not settle, or the panic detail; numbers in a panic detail become N, so
// that equal panics group.
func categoryLabel(r sim.RunResult) string {
	switch r.Category {
	case sim.CategorySafety:
		return fmt.Sprintf("%s(%s)", r.Category, r.Detail)
	case sim.CategoryLiveness:
		why, _, _ := strings.Cut(r.Detail, ";")
		return fmt.Sprintf("%s(%s)", r.Category, why)
	case sim.CategoryPanic:
		d := r.Detail
		if i := strings.IndexAny(d, "(\n"); i > 0 {
			d = d[:i]
		}
		return fmt.Sprintf("%s(%s)", r.Category, digitRuns.ReplaceAllString(strings.TrimSpace(d), "N"))
	}
	return string(r.Category)
}

var digitRuns = regexp.MustCompile(`[0-9]+`)

func (r *selfTestReport) print(w io.Writer) {
	fmt.Fprintf(w, "\nharness self-test: seeds %s on %s (commit %s, %s), wall %.1fs\n",
		r.Seeds, strings.Join(r.Profiles, ", "), r.Source.Short(), r.Host.Go, r.WallSeconds)
	for _, p := range r.Profiles {
		fmt.Fprintf(w, "  control (no knob) %s: %d of %d PASS\n", p, r.Controls[p][sim.CategoryPass], r.Controls[p][sim.CategoryPass]+nonPass(r.Controls[p]))
	}
	for _, mode := range []struct {
		name string
		e2e  bool
	}{{"(a) all checks", false}, {"(b) end-to-end only (no PersistenceOrdering, no VoteUpToDate)", true}} {
		fmt.Fprintf(w, "  %s:\n", mode.name)
		for _, k := range r.Knobs {
			fmt.Fprintf(w, "    %-18s %-4s", k.Knob, k.Pitfall)
			prs := k.Profiles
			if mode.e2e {
				prs = k.EndToEnd
			}
			for _, p := range r.Profiles {
				pr := prs[p]
				first := "never"
				if pr.FirstSeed != 0 {
					first = fmt.Sprintf("first seed %d %s", pr.FirstSeed, pr.FirstCategory)
				}
				fmt.Fprintf(w, " | %s %2d/%d (%3.0f%%) storm %d %s", p, pr.Caught, pr.Runs, 100*pr.Rate, pr.Storm, first)
			}
			if k.BelowFloor && !mode.e2e {
				fmt.Fprintf(w, "  [below %.0f%% on every generic profile; tailored: %s]", 100*detectionFloor, k.Tailored)
			}
			fmt.Fprintln(w)
		}
	}
	fmt.Fprintln(w, "  "+r.Metric)
	fmt.Fprintln(w, "  "+r.MetricEndToEnd)
}

func nonPass(m map[sim.Category]int) int {
	n := 0
	for c, k := range m {
		if c != sim.CategoryPass {
			n += k
		}
	}
	return n
}

// writeJSON writes v as indented JSON, creating the directory.
func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
