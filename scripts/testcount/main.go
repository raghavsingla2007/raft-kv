// Command testcount reads `go test -json` output on stdin and prints how many
// top-level tests and subtests ran, passed, failed and were skipped.
//
// Usage: go test -count=1 -json ./... | go run ./scripts/testcount
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

// event is the subset of a test2json event that testcount needs.
type event struct {
	Action  string
	Package string
	Test    string
}

// Counts holds per-kind test outcomes.
type Counts struct {
	Run, Pass, Fail, Skip int
}

// Tally is the result of counting a go test -json stream.
type Tally struct {
	TopLevel, Subtests Counts
}

// Count reads a go test -json stream and tallies test outcomes.
func Count(r io.Reader) (Tally, error) {
	var t Tally
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var e event
		if err := json.Unmarshal(line, &e); err != nil {
			return t, err
		}
		if e.Test == "" {
			continue
		}
		c := &t.TopLevel
		if strings.Contains(e.Test, "/") {
			c = &t.Subtests
		}
		switch e.Action {
		case "run":
			c.Run++
		case "pass":
			c.Pass++
		case "fail":
			c.Fail++
		case "skip":
			c.Skip++
		}
	}
	return t, sc.Err()
}

func main() {
	t, err := Count(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "testcount:", err)
		os.Exit(2)
	}
	fmt.Printf("top-level tests: %d run, %d pass, %d fail, %d skip\n",
		t.TopLevel.Run, t.TopLevel.Pass, t.TopLevel.Fail, t.TopLevel.Skip)
	fmt.Printf("subtests:        %d run, %d pass, %d fail, %d skip\n",
		t.Subtests.Run, t.Subtests.Pass, t.Subtests.Fail, t.Subtests.Skip)
	if t.TopLevel.Fail+t.Subtests.Fail > 0 {
		os.Exit(1)
	}
}
