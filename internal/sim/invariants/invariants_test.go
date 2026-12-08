package invariants

import (
	"errors"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

var ids = []raft.ID{1, 2, 3}

func wantViolation(t *testing.T, err error, property string) {
	t.Helper()
	var v *Violation
	if !errors.As(err, &v) || v.Property != property {
		t.Fatalf("err = %v, want a %s violation", err, property)
	}
}

func wantOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected violation: %v", err)
	}
}

func leader(id raft.ID, term uint64) raft.Status {
	return raft.Status{ID: id, Role: raft.RoleLeader, Term: term, Lead: id}
}

func TestElectionSafety_TwoLeadersInOneTerm(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, leader(1, 3)))
	wantOK(t, c.AfterStep(2, leader(1, 3))) // the same leader again is fine
	wantOK(t, c.AfterStep(3, leader(2, 4))) // a different leader of another term is fine
	// Node 1 may be long deposed: the check spans the whole run, not one instant.
	wantViolation(t, c.AfterStep(4, leader(3, 3)), ElectionSafety)
}

func TestElectionSafety_LeaderOf(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, leader(2, 5)))
	if id, ok := c.LeaderOf(5); !ok || id != 2 {
		t.Fatalf("LeaderOf(5) = %d, %v; want 2, true", id, ok)
	}
	if _, ok := c.LeaderOf(4); ok {
		t.Fatal("LeaderOf(4) reported a leader")
	}
}

func grant(from, to raft.ID, term uint64) raft.Message {
	return raft.Message{Type: raft.MsgVoteResp, From: from, To: to, Term: term, VoteGranted: true}
}

func TestVoteUniqueness_TwoGrantsInOneTerm(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnSend(1, grant(1, 2, 4)))
	wantOK(t, c.OnSend(2, grant(1, 2, 4))) // a repeated grant to the same candidate
	wantOK(t, c.OnSend(3, grant(1, 3, 5))) // another term
	rejected := raft.Message{Type: raft.MsgVoteResp, From: 1, To: 3, Term: 4}
	wantOK(t, c.OnSend(4, rejected)) // rejections never count
	wantViolation(t, c.OnSend(5, grant(1, 3, 4)), VoteUniqueness)
}

func TestVoteUniqueness_AcrossRestart(t *testing.T) {
	c := New(ids)
	wantOK(t, c.OnSend(1, grant(1, 2, 4)))
	// Node 1 crashes, restarts (durable vote lost by a bug), votes again.
	wantOK(t, c.OnRestart(2, 1, raft.HardState{Term: 4}))
	wantViolation(t, c.OnSend(3, grant(1, 3, 4)), VoteUniqueness)
}

func TestTermMonotonicity_WithinLifetime(t *testing.T) {
	c := New(ids)
	wantOK(t, c.AfterStep(1, raft.Status{ID: 1, Term: 3}))
	wantOK(t, c.AfterStep(2, raft.Status{ID: 1, Term: 3}))
	wantViolation(t, c.AfterStep(3, raft.Status{ID: 1, Term: 2}), TermMonotonicity)
}

func TestTermMonotonicity_AcrossRestartUsesSentTerms(t *testing.T) {
	tests := []struct {
		name        string
		sentTerm    uint64 // highest term in a sent message
		memoryTerm  uint64 // term reached in memory before the crash
		durableTerm uint64
		wantErr     bool
	}{
		{"durable term covers sent term", 5, 5, 5, false},
		{"in-memory-only term lost in crash is legal", 5, 6, 5, false},
		{"sent term lost in crash", 5, 5, 4, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := New(ids)
			wantOK(t, c.OnSend(1, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: tt.sentTerm}))
			wantOK(t, c.AfterStep(2, raft.Status{ID: 1, Term: tt.memoryTerm}))
			err := c.OnRestart(3, 1, raft.HardState{Term: tt.durableTerm})
			if tt.wantErr {
				wantViolation(t, err, TermMonotonicity)
				return
			}
			wantOK(t, err)
			// The new lifetime starts from the durable term.
			wantOK(t, c.AfterStep(4, raft.Status{ID: 1, Term: tt.durableTerm}))
		})
	}
}

func TestViolation_ErrorNamesTheProperty(t *testing.T) {
	v := &Violation{Property: ElectionSafety, Time: 12, Detail: "x"}
	if got, want := v.Error(), "SAFETY_VIOLATION(ElectionSafety) at t=12us: x"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
