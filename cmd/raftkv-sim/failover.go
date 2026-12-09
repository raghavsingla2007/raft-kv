package main

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/sim"
)

// simFailoverReport is the results file of `make sim-failover`
// (docs/PLAN.md §8, §15).
type simFailoverReport struct {
	Schema  int          `json:"schema"`
	Kind    string       `json:"kind"`
	Label   string       `json:"label"`
	Date    string       `json:"date"`
	Command string       `json:"command"`
	Source  bench.Source `json:"source"`
	Host    bench.Host   `json:"host"`
	Seeds   string       `json:"seeds"`
	// Config is the full simulated configuration (cluster, writer, kill
	// window, polling).
	Config sim.FailoverConfig `json:"config"`
	// Definition restates what election_ms and failover_ms measure.
	Definition map[string]string `json:"definition"`
	// ElectionMs and FailoverMs are the distributions over the runs that
	// observed both times (OK runs); Elections counts runs by the number
	// of elections their failover took.
	ElectionMs bench.Distribution `json:"election_ms"`
	FailoverMs bench.Distribution `json:"failover_ms"`
	Elections  map[int]int        `json:"elections_per_run"`
	Runs       int                `json:"runs"`
	OK         int                `json:"ok"`
	// Failed lists the runs that did not observe a failover or hit an
	// error; Samples has every run, in seed order.
	Failed      []sim.FailoverSample `json:"failed"`
	Samples     []sim.FailoverSample `json:"samples"`
	WallSeconds float64              `json:"wall_seconds"`
}

// runSimFailover runs sim.RunFailover for seeds lo..hi on o.workers
// goroutines (each run is single-threaded and deterministic), prints the
// distributions and writes the results file (-out). The exit status is 1
// if a run did not observe a failover.
func runSimFailover(o options, src bench.Source, lo, hi uint64, args []string, stdout, stderr io.Writer) int {
	fc := sim.DefaultFailover
	n := int(hi - lo + 1)
	samples := make([]sim.FailoverSample, n)
	start := time.Now()
	var wg sync.WaitGroup
	next := make(chan int)
	for range o.workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				samples[i] = sim.RunFailover(lo+uint64(i), fc)
			}
		}()
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
	rep := &simFailoverReport{
		Schema: bench.SchemaVersion, Kind: "sim-failover", Label: "simulated; no fsync/CPU cost",
		Date: time.Now().Format(time.RFC3339), Command: "raftkv-sim " + strings.Join(args, " "),
		Source: src, Host: bench.HostInfo(), Seeds: fmt.Sprintf("%d-%d", lo, hi), Config: fc,
		Definition: map[string]string{
			"t0":          "virtual time at which the quorum-acknowledged leader is crashed (it stays down)",
			"election_ms": "t1 - t0, t1 = first poll (every poll_interval) that finds a node in the leader role with a higher term",
			"failover_ms": "t2 - t0, t2 = completion of the first write acknowledged after t0 by a node other than the killed leader (client-visible unavailability)",
			"elections":   "term of the first new leader minus the killed leader's term; more than 1 means a split vote",
		},
		Elections: map[int]int{}, Runs: n, Samples: samples, Failed: []sim.FailoverSample{},
	}
	var el, fo []float64
	for _, f := range samples {
		if !f.OK() {
			rep.Failed = append(rep.Failed, f)
			continue
		}
		rep.OK++
		el = append(el, f.ElectionMs)
		fo = append(fo, f.FailoverMs)
		rep.Elections[f.Elections]++
	}
	rep.ElectionMs, rep.FailoverMs = bench.Distribute(el), bench.Distribute(fo)
	rep.WallSeconds = time.Since(start).Seconds()
	fmt.Fprintf(stdout, "sim failover (%s), seeds %s: %d of %d runs observed a failover, wall %.1fs\n", rep.Label, rep.Seeds, rep.OK, n, rep.WallSeconds)
	for _, d := range []struct {
		name string
		d    bench.Distribution
	}{{"election_ms", rep.ElectionMs}, {"failover_ms", rep.FailoverMs}} {
		fmt.Fprintf(stdout, "  %s: median %.1f, p90 %.1f, p99 %.1f, max %.1f (min %.1f)\n", d.name, d.d.Median, d.d.P90, d.d.P99, d.d.Max, d.d.Min)
	}
	fmt.Fprintf(stdout, "  runs by elections: %v\n", rep.Elections)
	for _, f := range rep.Failed {
		fmt.Fprintf(stdout, "  FAILED seed %d: %s\n", f.Seed, f.Error)
	}
	if o.out != "" {
		if err := writeJSON(o.out, rep); err != nil {
			fmt.Fprintln(stderr, "raftkv-sim:", err)
			return 2
		}
		fmt.Fprintln(stdout, "results:", o.out)
	}
	if len(rep.Failed) > 0 {
		return 1
	}
	return 0
}
