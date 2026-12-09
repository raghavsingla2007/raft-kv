// Command raftkv-bench measures a raft-kv cluster (docs/PLAN.md §8).
//
//	raftkv-bench run -cluster-bin bin/raftkv-server -workload write -clients 32 -out-dir bench/results
//	raftkv-bench failover -cluster-bin bin/raftkv-server -trials 30 -out-dir bench/results
//
// run drives closed-loop clients (each one session with one request
// outstanding) against the cluster: an optional preload of the keyspace,
// then per repetition a warmup and a measurement window. Every latency
// sample of the window is kept, so the percentiles are exact. It records
// the elections (term changes) seen during each window, the host's noise
// before and after (load average, swap, free memory, Docker or VM
// processes) and the memory of the server processes, and writes the
// results JSON of docs/PLAN.md §8. A host that fails the preflight makes
// the result "noisy": true, with the reasons; a noisy result may not be
// used for headline numbers (CLAUDE.md).
//
// failover starts a localhost cluster and runs N trials of the §8
// definition: a writer issues Puts (5 ms apart, 50 ms per attempt); the
// leader is killed with SIGKILL at t0; survivors are polled every 5 ms
// until one reports itself leader of a higher term (t1); t2 is the first
// write acknowledged after t0 by another node. It reports election_ms =
// t1-t0 and failover_ms = t2-t0 (median, p90, max, every sample) and the
// elections per trial, then restarts the killed node and waits until the
// cluster is healthy before the next trial.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	// SIGINT or SIGTERM cancel the run: it stops measuring, stops the
	// servers it started and removes its temporary data directory (every
	// exit path runs the same deferred cleanup), then exits 1.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := runCtx(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

const usage = `usage: raftkv-bench <command> [flags]

commands:
  run       closed-loop throughput and latency benchmark (docs/PLAN.md §8)
  failover  kill the leader N times and measure election and unavailability (docs/PLAN.md §8)

Run "raftkv-bench <command> -h" for the command's flags.
`

func run(args []string, stdout, stderr io.Writer) int {
	return runCtx(context.Background(), args, stdout, stderr)
}

// runCtx runs one command until it ends or ctx is cancelled.
func runCtx(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "run":
		return cmdRun(ctx, args[1:], stdout, stderr)
	case "failover":
		return cmdFailover(ctx, args[1:], stdout, stderr)
	case "-h", "-help", "--help", "help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "raftkv-bench: unknown command %q\n%s", args[0], usage)
		return 2
	}
}
