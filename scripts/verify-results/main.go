// Command verify-results checks that a results file can be traced to a
// commit: it reads the file's source.source_tree (the git tree hash of the
// working tree the result was produced from, with bench/results/ left
// out), prints every commit reachable from a ref or HEAD whose tree, with
// bench/results/ left out the same way, equals it, and fails if there is
// none. Run it as `make verify-results FILE=bench/results/<file>.json`.
// Every number in the README or on the resume must come from a results
// file that passes it (CLAUDE.md).
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
)

func main() {
	os.Exit(run(".", os.Args[1:], os.Stdout, os.Stderr))
}

// run verifies the results file args[0] against the repository in dir.
func run(dir string, args []string, stdout, stderr io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintln(stderr, "usage: verify-results FILE")
		return 2
	}
	tree, err := sourceTree(args[0])
	if err != nil {
		fmt.Fprintln(stderr, "verify-results:", err)
		return 1
	}
	commits, err := bench.MatchingCommits(dir, tree)
	if err != nil {
		fmt.Fprintln(stderr, "verify-results:", err)
		return 1
	}
	if len(commits) == 0 {
		fmt.Fprintf(stdout, "FAIL: %s: no commit has source tree %s (with %s/ left out)\n", args[0], tree, bench.ResultsDir)
		return 1
	}
	fmt.Fprintf(stdout, "OK: %s: source tree %s matches %d commit(s):\n", args[0], tree, len(commits))
	for _, c := range commits {
		fmt.Fprintln(stdout, "  "+c)
	}
	return 0
}

// sourceTree reads source.source_tree from a results file.
func sourceTree(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var f struct {
		Source bench.Source `json:"source"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return "", fmt.Errorf("%s: %v", path, err)
	}
	if f.Source.SourceTree == "" {
		return "", errors.New(path + ": no source.source_tree (results files before chunk 5 do not record it)")
	}
	return f.Source.SourceTree, nil
}
