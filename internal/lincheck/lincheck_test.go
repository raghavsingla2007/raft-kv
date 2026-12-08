package lincheck

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
)

const timeout = 5 * time.Second

func put(c int, key, v string, call, ret int64) Op {
	return Op{Client: c, Kind: Put, Key: key, Value: v, Call: call, Return: ret}
}

func unknownPut(c int, key, v string, call int64) Op {
	return Op{Client: c, Kind: Put, Key: key, Value: v, Call: call, Return: Infinity, Unknown: true}
}

func get(c int, key, out string, found bool, call, ret int64) Op {
	return Op{Client: c, Kind: Get, Key: key, Out: out, Found: found, Call: call, Return: ret}
}

func del(c int, key string, existed bool, call, ret int64) Op {
	return Op{Client: c, Kind: Delete, Key: key, Found: existed, Call: call, Return: ret}
}

func mustCheck(t *testing.T, ops []Op, d time.Duration) Result {
	t.Helper()
	r, err := Check(ops, d)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestCheck_KnownGoodHistoriesAreOK(t *testing.T) {
	tests := []struct {
		name string
		ops  []Op
	}{
		{"empty", nil},
		{"sequential put then get", []Op{put(0, "x", "a", 0, 10), get(1, "x", "a", true, 20, 30)}},
		{"get of a never-written key", []Op{get(0, "x", "", false, 0, 10)}},
		{"concurrent get may see the old or the new value", []Op{
			put(0, "x", "a", 0, 10),
			put(0, "x", "b", 20, 40),
			get(1, "x", "a", true, 25, 30),
			get(2, "x", "b", true, 26, 35),
		}},
		{"intervals are closed: touching ops are concurrent", []Op{
			put(0, "x", "a", 0, 10), get(1, "x", "", false, 10, 20),
		}},
		{"delete reports whether the key existed", []Op{
			put(0, "x", "a", 0, 10), del(1, "x", true, 20, 30), del(1, "x", false, 40, 50), get(2, "x", "", false, 60, 70),
		}},
		{"an unknown write may have taken effect", []Op{
			unknownPut(0, "x", "a", 0), get(1, "x", "a", true, 50, 60),
		}},
		{"an unknown write may never take effect", []Op{
			unknownPut(0, "x", "a", 0), get(1, "x", "", false, 50, 60),
		}},
		{"an unknown write may take effect late", []Op{
			put(1, "x", "b", 0, 10), unknownPut(0, "x", "a", 5),
			get(1, "x", "b", true, 20, 30), get(1, "x", "a", true, 40, 50),
		}},
		{"an unknown delete accepts any output", []Op{
			{Client: 0, Kind: Delete, Key: "x", Found: true, Call: 0, Return: Infinity, Unknown: true},
			get(1, "x", "", false, 10, 20),
		}},
		{"keys are independent", []Op{
			put(0, "x", "a", 0, 10), put(1, "y", "b", 0, 10),
			get(2, "x", "a", true, 20, 30), get(2, "y", "b", true, 40, 50),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if r := mustCheck(t, tt.ops, timeout); r.Outcome != OutcomeOK || !r.Pass() {
				t.Fatalf("outcome %v, want PASS", r.Outcome)
			}
		})
	}
}

func TestCheck_KnownBadHistoriesAreViolations(t *testing.T) {
	tests := []struct {
		name string
		ops  []Op
	}{
		{"stale read after a completed write", []Op{
			put(0, "x", "a", 0, 10), put(0, "x", "b", 20, 30), get(1, "x", "a", true, 40, 50),
		}},
		{"read of a value never written", []Op{put(0, "x", "a", 0, 10), get(1, "x", "z", true, 20, 30)}},
		{"read sees a key that was never written", []Op{get(1, "x", "", true, 0, 10)}},
		{"reads go back in time", []Op{
			put(0, "x", "a", 0, 10), put(0, "x", "b", 20, 100),
			get(1, "x", "b", true, 30, 40), get(2, "x", "a", true, 50, 60),
		}},
		{"read misses a completed write", []Op{put(0, "x", "a", 0, 10), get(1, "x", "", false, 20, 30)}},
		{"delete claims a missing key existed", []Op{del(0, "x", true, 0, 10)}},
		{"delete claims a present key was missing", []Op{put(0, "x", "a", 0, 10), del(0, "x", false, 20, 30)}},
		{"a stale duplicate put applied after a newer put", []Op{
			put(0, "x", "old", 0, 10), put(1, "x", "new", 20, 30), get(2, "x", "old", true, 40, 50),
		}},
		{"an unknown write cannot take effect before its call", []Op{
			get(1, "x", "a", true, 0, 10), unknownPut(0, "x", "a", 20),
		}},
		{"one bad key fails the whole history", []Op{
			put(0, "x", "a", 0, 10), get(1, "x", "a", true, 20, 30),
			put(0, "y", "a", 0, 10), get(1, "y", "", false, 20, 30),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := mustCheck(t, tt.ops, timeout)
			if r.Outcome != OutcomeViolation || r.Pass() {
				t.Fatalf("outcome %v, want LINEARIZABILITY_VIOLATION", r.Outcome)
			}
			var buf bytes.Buffer
			if err := r.Visualize(&buf); err != nil || !strings.Contains(buf.String(), "<html") {
				t.Fatalf("visualization: %v (%d bytes)", err, buf.Len())
			}
		})
	}
}

// hardHistory is a history Porcupine can only refute by exhaustive search:
// n concurrent unknown Puts, then a Get of a value none of them wrote. Every
// subset of the Puts may precede the Get, so the search space is 2^n.
func hardHistory(n int) []Op {
	var ops []Op
	for i := range n {
		ops = append(ops, unknownPut(i, "x", fmt.Sprint(i), 0))
	}
	return append(ops, get(n, "x", "never-written", true, 100, 200))
}

// TestCheck_TimeoutIsUnknownNotPass: a check that runs out of time is
// LINEARIZABILITY_UNKNOWN, which never counts as a pass (decision D5).
func TestCheck_TimeoutIsUnknownNotPass(t *testing.T) {
	r := mustCheck(t, hardHistory(24), time.Millisecond)
	if r.Outcome != OutcomeUnknown {
		t.Fatalf("outcome %v after %v, want LINEARIZABILITY_UNKNOWN", r.Outcome, r.Elapsed)
	}
	if r.Pass() {
		t.Fatal("an unknown result counted as a pass")
	}
	if r.Outcome.String() != "LINEARIZABILITY_UNKNOWN" {
		t.Fatalf("String = %q", r.Outcome)
	}
	// With enough time the same kind of history is refuted, so the
	// unknown came from the timeout, not from the history.
	if r := mustCheck(t, hardHistory(8), timeout); r.Outcome != OutcomeViolation {
		t.Fatalf("small hard history: outcome %v, want a violation", r.Outcome)
	}
}

func TestCheck_ReportsPerKeySizes(t *testing.T) {
	r := mustCheck(t, []Op{
		put(0, "b", "1", 0, 10), put(0, "a", "1", 20, 30), get(1, "b", "1", true, 40, 50), get(1, "b", "1", true, 60, 70),
	}, timeout)
	if r.Ops != 4 || r.Keys != 2 || r.MaxOpsPerKey != 3 || fmt.Sprint(r.OpsPerKey) != "[1 3]" {
		t.Fatalf("result %+v, want 4 ops, 2 keys, sizes [1 3] (key order)", r)
	}
}

func TestCheck_RejectsMalformedInput(t *testing.T) {
	tests := []struct {
		name string
		ops  []Op
		d    time.Duration
	}{
		{"no timeout", nil, 0},
		{"unknown get", []Op{{Kind: Get, Key: "x", Call: 0, Return: Infinity, Unknown: true}}, timeout},
		{"unknown write with a finite return", []Op{{Kind: Put, Key: "x", Call: 0, Return: 10, Unknown: true}}, timeout},
		{"completed op returning at infinity", []Op{put(0, "x", "a", 0, Infinity)}, timeout},
		{"return before call", []Op{put(0, "x", "a", 10, 5)}, timeout},
		{"unknown kind", []Op{{Kind: 9, Key: "x", Call: 0, Return: 1}}, timeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Check(tt.ops, tt.d); err == nil {
				t.Fatal("Check accepted malformed input")
			}
		})
	}
}
