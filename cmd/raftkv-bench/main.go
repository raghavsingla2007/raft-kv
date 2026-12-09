// Command raftkv-bench measures a raft-kv cluster (docs/PLAN.md §8).
//
//	raftkv-bench run -servers 1=127.0.0.1:7001,... -workload write -clients 32 -out-dir bench/results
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
package main

import (
	"fmt"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

const usage = `usage: raftkv-bench <command> [flags]

commands:
  run       closed-loop throughput and latency benchmark (docs/PLAN.md §8)

Run "raftkv-bench <command> -h" for the command's flags.
`

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "run":
		return cmdRun(args[1:], stdout, stderr)
	case "-h", "-help", "--help", "help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "raftkv-bench: unknown command %q\n%s", args[0], usage)
		return 2
	}
}
