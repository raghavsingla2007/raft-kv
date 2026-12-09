// Command raftkv-sim runs the deterministic simulator's chaos harness
// (docs/PLAN.md §7.3).
//
//	raftkv-sim -seed 8231 -profile chaos          # one run, in process
//	raftkv-sim -seeds 1-1000 -profile chaos -out results.json
//	raftkv-sim -selftest -seeds 1-50 -out selftest.json   # -tags raftbugs
//	raftkv-sim -failover -seeds 1-10000 -out sim-failover.json
//
// With -seeds, the runs go to a pool of worker processes (one per core by
// default); each run is still single-threaded and deterministic. Every run
// ends in one of six result categories and prints a one-line repro with
// the commit and the Go version. Failing runs save their trace, Porcupine
// visualization and repro under -failures. The exit status is 1 if any run
// did not pass.
//
// Built with -tags raftbugs, -knob NAME injects one bug, and -selftest runs
// the harness self-test (docs/PLAN.md §7.6): every knob against the generic
// profiles, with the same seeds run without a knob as the control.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/sim"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// options are the parsed flags.
type options struct {
	seed       uint64
	seeds      string
	profile    string
	knob       string
	e2eOnly    bool
	selftest   bool
	failover   bool
	profiles   string
	knobs      string
	workers    int
	out        string
	failures   string
	trace      string
	linTimeout time.Duration
	worker     bool
	source     string
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("raftkv-sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Uint64Var(&o.seed, "seed", 0, "run this one seed in process")
	fs.StringVar(&o.seeds, "seeds", "", "run a range of seeds `A-B` (inclusive) in a process pool")
	fs.StringVar(&o.profile, "profile", "chaos", "chaos profile: "+strings.Join(sim.ChaosProfileNames(), ", "))
	fs.StringVar(&o.knob, "knob", "", "inject one bug (raftbugs build): "+strings.Join(sim.KnobNames(), ", "))
	fs.BoolVar(&o.e2eOnly, "end-to-end-only", false, "turn off the driver-level checks (PersistenceOrdering, VoteUpToDate); invariants and Porcupine still run")
	fs.BoolVar(&o.selftest, "selftest", false, "run the harness self-test over -seeds (raftbugs build)")
	fs.BoolVar(&o.failover, "failover", false, "measure simulated failover over -seeds (docs/PLAN.md §8; -profile is ignored)")
	fs.StringVar(&o.profiles, "profiles", "chaos,dup-heavy,chaos-readindex,dup-heavy-readindex,snapshot,snapshot-readindex", "generic profiles of the -selftest")
	fs.StringVar(&o.knobs, "knobs", "", "knobs of the -selftest, comma-separated (empty: all)")
	fs.IntVar(&o.workers, "j", runtime.NumCPU(), "worker processes for -seeds")
	fs.StringVar(&o.out, "out", "", "write the results JSON to this file (-seeds)")
	fs.StringVar(&o.failures, "failures", "chaos-failures", "directory for traces, Porcupine HTML and repros of failing runs (empty: none)")
	fs.StringVar(&o.trace, "trace", "", "write the text trace of the -seed run to this file")
	fs.DurationVar(&o.linTimeout, "lin-timeout", 0, "Porcupine budget per run (0: the profile's)")
	fs.BoolVar(&o.worker, "worker", false, "internal: serve runs to a parent process over stdin/stdout")
	fs.StringVar(&o.source, "source", "", "internal: the parent's commit, for repro lines")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %v", fs.Args())
	}
	if !o.worker && (o.seed == 0) == (o.seeds == "") {
		return o, errors.New("give exactly one of -seed N or -seeds A-B")
	}
	if o.selftest && (o.seeds == "" || o.knob != "" || o.e2eOnly) {
		return o, errors.New("-selftest needs -seeds and no -knob or -end-to-end-only (it runs both modes)")
	}
	if o.failover && (o.seeds == "" || o.selftest || o.knob != "") {
		return o, errors.New("-failover needs -seeds and no -selftest or -knob")
	}
	if o.workers < 1 {
		return o, errors.New("-j must be at least 1")
	}
	return o, nil
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	o, err := parseFlags(args, stderr)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-sim:", err)
		return 2
	}
	if o.worker {
		if err := serveWorker(o, stdin, stdout); err != nil {
			fmt.Fprintln(stderr, "raftkv-sim worker:", err)
			return 2
		}
		return 0
	}
	prof, err := sim.LookupChaosProfile(o.profile)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-sim:", err)
		return 2
	}
	src := bench.SourceInfo()
	o.source = src.Short()
	if o.failover {
		lo, hi, err := parseSeeds(o.seeds)
		if err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		return runSimFailover(o, src, lo, hi, args, stdout, stderr)
	}
	if o.selftest {
		lo, hi, err := parseSeeds(o.seeds)
		if err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		return runSelfTest(o, src, lo, hi, stdout, stderr)
	}
	if o.seed != 0 {
		return runOne(o, prof, stdout, stderr)
	}
	lo, hi, err := parseSeeds(o.seeds)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-sim:", err)
		return 2
	}
	return runMany(o, prof, src, lo, hi, stdout, stderr)
}

// parseSeeds parses "A-B" (inclusive, 1 <= A <= B) or a single seed "N".
func parseSeeds(s string) (lo, hi uint64, err error) {
	a, b, isRange := strings.Cut(s, "-")
	if lo, err = strconv.ParseUint(a, 10, 64); err != nil {
		return 0, 0, fmt.Errorf("bad -seeds %q: %v", s, err)
	}
	hi = lo
	if isRange {
		if hi, err = strconv.ParseUint(b, 10, 64); err != nil {
			return 0, 0, fmt.Errorf("bad -seeds %q: %v", s, err)
		}
	}
	if lo == 0 || hi < lo {
		return 0, 0, fmt.Errorf("bad -seeds %q: need 1 <= A <= B", s)
	}
	return lo, hi, nil
}

// goVersion is the Go version in repro lines.
func goVersion() string { return runtime.Version() }

// runOne runs a single seed in process, with an optional text trace.
func runOne(o options, prof sim.ChaosProfile, stdout, stderr io.Writer) int {
	ro := sim.RunOptions{Seed: o.seed, Profile: prof, Knob: o.knob, LinTimeout: o.linTimeout, EndToEndOnly: o.e2eOnly}
	if o.trace != "" {
		f, err := os.Create(o.trace)
		if err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		defer f.Close()
		w := bufio.NewWriter(f)
		defer w.Flush()
		ro.Trace = w
	}
	res, err := sim.RunChaos(ro)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-sim:", err)
		return 2
	}
	fmt.Fprintln(stdout, sim.ReproLine(res, o.source, goVersion()))
	fmt.Fprintf(stdout, "trace hash %s, %d steps, %d ops completed, %d unknown, batch size %d, wall %v\n",
		res.TraceHash, res.Steps, res.CompletedOps, res.UnknownOps, res.MaxEntriesPerMsg, time.Duration(res.WallMicros)*time.Microsecond)
	if res.Pass() {
		return 0
	}
	fmt.Fprintln(stdout, res.Error)
	if o.failures != "" {
		if err := saveFailure(o, prof, res); err != nil {
			fmt.Fprintln(stderr, "raftkv-sim: saving failure artifacts:", err)
		}
	}
	return 1
}

// job is one run requested from a worker process.
type job struct {
	Seed    uint64 `json:"seed"`
	Profile string `json:"profile"`
	Knob    string `json:"knob,omitempty"`
	// EndToEndOnly turns off the driver-level checks for this run.
	EndToEndOnly bool `json:"end_to_end_only,omitempty"`
}

// serveWorker runs the jobs read from stdin, one JSON line each, and
// writes one JSON RunResult line per job to stdout.
func serveWorker(o options, stdin io.Reader, stdout io.Writer) error {
	sc := bufio.NewScanner(stdin)
	enc := json.NewEncoder(stdout)
	for sc.Scan() {
		var j job
		if err := json.Unmarshal(sc.Bytes(), &j); err != nil {
			return err
		}
		prof, err := sim.LookupChaosProfile(j.Profile)
		if err != nil {
			return err
		}
		res, err := sim.RunChaos(sim.RunOptions{Seed: j.Seed, Profile: prof, Knob: j.Knob, LinTimeout: o.linTimeout, EndToEndOnly: j.EndToEndOnly})
		if err != nil {
			return err
		}
		if !res.Pass() && o.failures != "" {
			if err := saveFailure(o, prof, res); err != nil {
				res.Error += "; saving failure artifacts: " + err.Error()
			}
		}
		if err := enc.Encode(res); err != nil {
			return err
		}
	}
	return sc.Err()
}
