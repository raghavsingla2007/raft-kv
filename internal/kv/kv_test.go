package kv

import (
	"errors"
	"testing"
)

// step is one command applied in a state-machine test, with the expected
// result.
type step struct {
	c     Command
	value string // expected Result.Value
	found bool
	err   error
}

func runSteps(t *testing.T, m *StateMachine, steps []step) {
	t.Helper()
	for i, s := range steps {
		r := m.Apply(s.c.Encode())
		if string(r.Value) != s.value || r.Found != s.found || !errors.Is(r.Err, s.err) {
			t.Fatalf("step %d %v(%q) client %d seq %d: got %+v, want value %q found %v err %v",
				i, s.c.Op, s.c.Key, s.c.ClientID, s.c.Seq, r, s.value, s.found, s.err)
		}
	}
}

func TestApply_GetPutDelete(t *testing.T) {
	m := New()
	runSteps(t, m, []step{
		{c: get(1, 1, "a")},
		{c: put(1, 2, "a", "x")},
		{c: get(1, 3, "a"), value: "x", found: true},
		{c: put(2, 1, "a", "y")},
		{c: get(1, 4, "a"), value: "y", found: true},
		{c: put(2, 2, "b", "")},
		{c: get(2, 3, "b"), found: true}, // present with an empty value
		{c: del(1, 5, "a"), found: true},
		{c: del(1, 6, "a")},
		{c: get(1, 7, "a")},
	})
	if m.Len() != 1 {
		t.Fatalf("Len = %d, want 1 (key b)", m.Len())
	}
}

// TestApply_RetryWithSameSeqReturnsCachedResult: Seq == LastSeq is a retry
// of the latest op: the recorded result comes back and nothing executes
// again ([Thesis] §6.3).
func TestApply_RetryWithSameSeqReturnsCachedResult(t *testing.T) {
	tests := []struct {
		name  string
		steps []step
		key   string
		want  string
	}{
		{"put is not applied twice", []step{
			{c: put(1, 1, "k", "a")},
			{c: put(2, 1, "k", "b")},
			{c: put(1, 1, "k", "a")}, // retry: must not overwrite b
		}, "k", "b"},
		{"get returns the value it read the first time", []step{
			{c: put(2, 1, "k", "old")},
			{c: get(1, 1, "k"), value: "old", found: true},
			{c: put(2, 2, "k", "new")},
			{c: get(1, 1, "k"), value: "old", found: true}, // cached, not "new"
		}, "k", "new"},
		{"delete is not applied twice", []step{
			{c: put(2, 1, "k", "a")},
			{c: del(1, 1, "k"), found: true},
			{c: put(2, 2, "k", "b")},
			{c: del(1, 1, "k"), found: true}, // cached; b survives
		}, "k", "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := New()
			runSteps(t, m, tt.steps)
			if v, ok := m.Read(tt.key); !ok || string(v) != tt.want {
				t.Fatalf("%s = %q (found %v), want %q", tt.key, v, ok, tt.want)
			}
		})
	}
}

// TestApply_StaleSeqIsNotExecuted covers pitfall P21: a command with
// Seq < LastSeq (a delayed duplicate, or a retry of an op the client gave up
// on) can commit after the client moved on. It is neither executed nor
// treated as impossible: the result is ErrStale, and the session keeps its
// latest result.
func TestApply_StaleSeqIsNotExecuted(t *testing.T) {
	m := New()
	runSteps(t, m, []step{
		{c: put(1, 1, "k", "old")},
		{c: put(1, 2, "k", "new")},
		{c: put(1, 1, "k", "old"), err: ErrStale}, // delayed duplicate of seq 1
		{c: del(1, 1, "k"), err: ErrStale},        // a stale seq never executes, whatever its op
		{c: get(1, 2, "k")},                       // retry of seq 2 still gets seq 2's result
	})
	if v, ok := m.Read("k"); !ok || string(v) != "new" {
		t.Fatalf("k = %q (found %v), want \"new\": a stale command was executed", v, ok)
	}
	before := m.StateHash()
	m.Apply(put(1, 1, "k", "old").Encode())
	if m.StateHash() != before {
		t.Fatal("a stale command changed the state hash")
	}
}

// TestApply_SeqGapsAreAllowed: a client's op whose outcome was unknown may
// never commit, so the next op's Seq can skip it.
func TestApply_SeqGapsAreAllowed(t *testing.T) {
	m := New()
	runSteps(t, m, []step{
		{c: put(1, 1, "k", "a")},
		{c: put(1, 5, "k", "b")},
		{c: get(1, 6, "k"), value: "b", found: true},
		{c: put(1, 3, "k", "c"), err: ErrStale},
	})
}

func TestApply_BadCommandChangesNothing(t *testing.T) {
	m := New()
	runSteps(t, m, []step{{c: put(1, 1, "k", "v")}})
	before := m.StateHash()
	for _, b := range [][]byte{nil, []byte("cmd-17"), put(1, 2, "k", "w").Encode()[:20]} {
		if r := m.Apply(b); !errors.Is(r.Err, ErrBadCommand) {
			t.Fatalf("Apply(%q) = %+v, want ErrBadCommand", b, r)
		}
	}
	if m.StateHash() != before {
		t.Fatal("bad commands changed the state")
	}
}

func TestApply_ResultsDoNotAliasState(t *testing.T) {
	m := New()
	m.Apply(put(1, 1, "k", "abc").Encode())
	r := m.Apply(get(1, 2, "k").Encode())
	r.Value[0] = 'X'
	if v, _ := m.Read("k"); string(v) != "abc" {
		t.Fatalf("state changed to %q through a Get result", v)
	}
	cached := m.Apply(get(1, 2, "k").Encode())
	if string(cached.Value) != "abc" {
		t.Fatalf("cached result changed to %q through an earlier result", cached.Value)
	}
	v, _ := m.Read("k")
	v[0] = 'Y'
	if again, _ := m.Read("k"); string(again) != "abc" {
		t.Fatalf("state changed to %q through Read", again)
	}
}

// TestStateHash covers the convergence hash: it depends only on the state
// (sorted keys, sorted sessions), never on the order keys or clients were
// inserted in, and it changes with any key, value or session difference.
func TestStateHash(t *testing.T) {
	build := func(cmds ...Command) *StateMachine {
		m := New()
		for _, c := range cmds {
			m.Apply(c.Encode())
		}
		return m
	}
	base := build(put(1, 1, "a", "1"), put(2, 1, "b", "2"), put(3, 1, "c", "3"))
	tests := []struct {
		name string
		m    *StateMachine
		same bool
	}{
		{"same commands", build(put(1, 1, "a", "1"), put(2, 1, "b", "2"), put(3, 1, "c", "3")), true},
		{"other insertion order", build(put(3, 1, "c", "3"), put(1, 1, "a", "1"), put(2, 1, "b", "2")), true},
		{"different value", build(put(1, 1, "a", "1"), put(2, 1, "b", "X"), put(3, 1, "c", "3")), false},
		{"different key", build(put(1, 1, "a", "1"), put(2, 1, "B", "2"), put(3, 1, "c", "3")), false},
		{"different session seq", build(put(1, 1, "a", "1"), put(2, 1, "b", "2"), put(3, 2, "c", "3")), false},
		{"different session result", build(put(1, 1, "a", "1"), put(2, 1, "b", "2"), put(3, 1, "c", "3"), get(4, 1, "a")), false},
		{"key moved between values", build(put(1, 1, "a", "12"), put(2, 1, "b", ""), put(3, 1, "c", "3")), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.m.StateHash() == base.StateHash(); got != tt.same {
				t.Fatalf("hash equal = %v, want %v", got, tt.same)
			}
		})
	}
	// The cached hash follows every change.
	h := base.StateHash()
	base.Apply(del(1, 2, "a").Encode())
	if base.StateHash() == h {
		t.Fatal("StateHash did not change after a delete")
	}
}
