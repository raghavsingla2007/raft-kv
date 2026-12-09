package raft

import (
	"fmt"
	"slices"
	"testing"
)

// logOf builds a log whose entry i+1 has term terms[i]. Data encodes the
// position and term, so entries of different terms never look alike.
func logOf(terms ...uint64) []Entry {
	ents := make([]Entry, len(terms))
	for i, t := range terms {
		ents[i] = Entry{Index: uint64(i + 1), Term: t, Data: []byte(fmt.Sprintf("%d@%d", i+1, t))}
	}
	return ents
}

// termsOf returns the terms of a node's log, in index order.
func termsOf(n *Node) []uint64 {
	out := make([]uint64, 0, len(n.log.entries))
	for _, e := range n.log.entries {
		out = append(out, e.Term)
	}
	return out
}

// sameLog reports whether two nodes hold identical logs (index, term, data).
func sameLog(a, b *Node) bool {
	return slices.EqualFunc(a.log.entries, b.log.entries, func(x, y Entry) bool {
		return x.Index == y.Index && x.Term == y.Term && x.Type == y.Type && string(x.Data) == string(y.Data)
	})
}

// newFollower returns node 1 of a 3-node cluster restored with the given
// log and term; node 2 plays the leader in these tests.
func newFollower(t *testing.T, term uint64, log []Entry) *Node {
	t.Helper()
	n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: term}, Entries: log})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// appReply delivers m and returns the node's single MsgAppResp.
func appReply(t *testing.T, n *Node, m Message) Message {
	t.Helper()
	m.To = n.id
	if m.Type == 0 {
		m.Type = MsgApp
	}
	mustStep(t, n, m)
	msgs := takeMessages(n)
	if len(msgs) != 1 || msgs[0].Type != MsgAppResp {
		t.Fatalf("replies = %+v, want one MsgAppResp", msgs)
	}
	return msgs[0]
}

// TestAppend_ConsistencyCheck covers Fig. 2 AppendEntries rules 2-4 on the
// receiver, for appends with and without entries (heartbeats take the same
// path, pitfall P12).
func TestAppend_ConsistencyCheck(t *testing.T) {
	// The follower's log: terms 1 1 2 2 (indices 1..4), currentTerm 2.
	base := []uint64{1, 1, 2, 2}
	tests := []struct {
		name        string
		prevIndex   uint64
		prevTerm    uint64
		ents        []Entry
		wantSuccess bool
		wantMatch   uint64
		wantTerms   []uint64
	}{
		{"heartbeat at the last entry", 4, 2, nil, true, 4, base},
		{"heartbeat in the middle keeps the suffix", 2, 1, nil, true, 2, base},
		{"heartbeat from the start of the log", 0, 0, nil, true, 0, base},
		{"heartbeat with prev beyond the log (P12)", 6, 3, nil, false, 0, base},
		{"heartbeat with mismatched prev term (P12)", 4, 3, nil, false, 0, base},
		{"append after the last entry", 4, 2, logOf(1, 1, 2, 2, 3)[4:], true, 5, []uint64{1, 1, 2, 2, 3}},
		{"entries that already match are kept", 1, 1, logOf(1, 1, 2)[1:], true, 3, base},
		{"conflict truncates from the first conflicting entry", 2, 1, logOf(1, 1, 3)[2:], true, 3, []uint64{1, 1, 3}},
		{"mismatched prev term rejects and keeps the log", 3, 1, logOf(1, 1, 1, 3)[3:], false, 0, base},
		{"prev beyond the log rejects", 5, 2, logOf(1, 1, 2, 2, 2, 3)[5:], false, 0, base},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newFollower(t, 2, logOf(base...))
			// Entries in a test row carry term 3 at most.
			resp := appReply(t, n, Message{From: 2, Term: 3, PrevLogIndex: tt.prevIndex, PrevLogTerm: tt.prevTerm, Entries: tt.ents})
			if resp.Success != tt.wantSuccess || resp.MatchIndex != tt.wantMatch {
				t.Fatalf("reply success=%v match=%d, want %v/%d", resp.Success, resp.MatchIndex, tt.wantSuccess, tt.wantMatch)
			}
			if resp.Term != 3 || n.lead != 2 {
				t.Fatalf("reply term %d, lead %d; want term 3 and leader 2", resp.Term, n.lead)
			}
			if got := termsOf(n); !slices.Equal(got, tt.wantTerms) {
				t.Fatalf("log terms = %v, want %v", got, tt.wantTerms)
			}
		})
	}
}

// TestAppend_StaleShorterAppendDoesNotTruncate covers pitfall P8: delivering
// AE(1..5) and then a stale AE(1..3) from the same leader must not truncate
// entries 4..5, and must not ask the driver to truncate anything.
func TestAppend_StaleShorterAppendDoesNotTruncate(t *testing.T) {
	n := newFollower(t, 1, nil)
	all := logOf(1, 1, 1, 1, 1)
	resp := appReply(t, n, Message{From: 2, Term: 1, Entries: all})
	if !resp.Success || resp.MatchIndex != 5 {
		t.Fatalf("AE(1..5) reply = %+v, want success with match 5", resp)
	}
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1, Entries: all[:3]})
	rd := n.Ready()
	if rd.TruncateFrom != 0 || len(rd.Entries) != 0 {
		t.Fatalf("stale AE(1..3) produced TruncateFrom=%d Entries=%v, want neither", rd.TruncateFrom, rd.Entries)
	}
	if len(rd.Messages) != 1 || !rd.Messages[0].Success || rd.Messages[0].MatchIndex != 3 {
		t.Fatalf("stale AE(1..3) reply = %+v, want success with match 3 (echoing the request)", rd.Messages)
	}
	n.Advance(rd)
	if got := termsOf(n); !slices.Equal(got, []uint64{1, 1, 1, 1, 1}) {
		t.Fatalf("log terms = %v, want five entries of term 1", got)
	}
}

func TestAppend_RejectsMalformedMessages(t *testing.T) {
	tests := []struct {
		name string
		m    Message
	}{
		{"index gap", Message{PrevLogIndex: 0, Entries: []Entry{{Index: 2, Term: 1}}}},
		{"index does not follow prev", Message{PrevLogIndex: 3, PrevLogTerm: 1, Entries: []Entry{{Index: 3, Term: 1}}}},
		{"decreasing terms", Message{Entries: []Entry{{Index: 1, Term: 2}, {Index: 2, Term: 1}}}},
		{"term below prev term", Message{PrevLogIndex: 1, PrevLogTerm: 2, Entries: []Entry{{Index: 2, Term: 1}}}},
		{"term above message term", Message{Entries: []Entry{{Index: 1, Term: 4}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newFollower(t, 1, nil)
			m := tt.m
			m.Type, m.From, m.To, m.Term = MsgApp, 2, 1, 3
			if err := n.Step(m); err == nil {
				t.Fatal("Step accepted a malformed MsgApp")
			}
			if n.term != 1 || len(n.log.entries) != 0 {
				t.Fatal("a malformed MsgApp changed the node's state")
			}
		})
	}
}

// appsTo returns the MsgApps in msgs addressed to id.
func appsTo(msgs []Message, id ID) []Message {
	var out []Message
	for _, m := range msgs {
		if m.Type == MsgApp && m.To == id {
			out = append(out, m)
		}
	}
	return out
}

func entryRange(m Message) [2]uint64 {
	if len(m.Entries) == 0 {
		return [2]uint64{}
	}
	return [2]uint64{m.Entries[0].Index, m.Entries[len(m.Entries)-1].Index}
}

// TestLeader_OneBatchInFlight checks the flow control of §4.5 of the plan:
// at most one batch carrying entries is in flight per follower; the next
// batch leaves on a success reply; heartbeats sent while a batch is in
// flight carry no entries.
func TestLeader_OneBatchInFlight(t *testing.T) {
	cfg := testConfig(1, 3)
	cfg.MaxEntriesPerMsg = 2
	n, err := NewNode(cfg, RestoredState{})
	if err != nil {
		t.Fatal(err)
	}
	forceLeader(n, 1)
	start := n.log.lastIndex() // entries the election itself may have added
	for range 5 {
		if _, _, err := n.Propose([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	last := n.log.lastIndex()
	apps := appsTo(takeMessages(n), 2)
	if len(apps) != 1 || entryRange(apps[0]) != [2]uint64{1, min(2, start+1)} {
		t.Fatalf("after 5 proposals sent %d appends to node 2 (first %v), want one batch starting at 1", len(apps), apps)
	}

	// The heartbeat does not resend the batch in flight.
	n.Tick()
	apps = appsTo(takeMessages(n), 2)
	if len(apps) != 1 || len(apps[0].Entries) != 0 || apps[0].PrevLogIndex != 0 {
		t.Fatalf("heartbeat sent %+v, want one empty append at prev 0", apps)
	}

	ack := func(match uint64) []Message {
		mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Success: true, MatchIndex: match})
		return appsTo(takeMessages(n), 2)
	}
	if apps = ack(2); len(apps) != 1 || entryRange(apps[0]) != [2]uint64{3, 4} || apps[0].PrevLogIndex != 2 {
		t.Fatalf("after ack(2) sent %+v, want entries 3..4 after prev 2", apps)
	}
	if apps = ack(2); len(apps) != 0 {
		t.Fatalf("a duplicate ack(2) sent %+v, want nothing (batch 3..4 is in flight)", apps)
	}
	if apps = ack(4); len(apps) != 1 || entryRange(apps[0]) != [2]uint64{5, min(6, last)} {
		t.Fatalf("after ack(4) sent %+v, want the next batch from 5", apps)
	}
	if apps = ack(last); len(apps) != 0 {
		t.Fatalf("after acking everything sent %+v, want nothing", apps)
	}
	if pr := n.prs[1]; pr.match != last || pr.next != last+1 || pr.inflight {
		t.Fatalf("progress = %+v, want match %d, next %d, nothing in flight", pr, last, last+1)
	}
	// A new proposal goes out at once to the idle follower.
	if _, _, err := n.Propose([]byte("y")); err != nil {
		t.Fatal(err)
	}
	if apps = appsTo(takeMessages(n), 2); len(apps) != 1 || entryRange(apps[0]) != [2]uint64{last + 1, last + 1} {
		t.Fatalf("proposal to an idle follower sent %+v, want entry %d", apps, last+1)
	}
}

// inflightLeader returns a leader of term 1 in a 3-node cluster with
// ResendTicks = resend, holding entries 1..3, whose first batch to node 2
// (starting at entry 1) is in flight.
func inflightLeader(t *testing.T, resend int) *Node {
	t.Helper()
	cfg := testConfig(1, 3)
	cfg.ResendTicks = resend
	n, err := NewNode(cfg, RestoredState{})
	if err != nil {
		t.Fatal(err)
	}
	forceLeader(n, 1)
	for n.log.lastIndex() < 3 {
		if _, _, err := n.Propose([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	takeMessages(n)
	pr := n.prs[1]
	if !pr.inflight || pr.next != 1 || pr.inflightEnd < 1 {
		t.Fatalf("progress %+v, want a batch from 1 in flight", pr)
	}
	return n
}

// TestLeader_NoResendWithinResendTicks: while a batch is unanswered, every
// heartbeat to that follower is empty for ResendTicks-1 ticks, even when
// heartbeat replies come back.
func TestLeader_NoResendWithinResendTicks(t *testing.T) {
	for _, resend := range []int{2, DefaultResendTicks, 8} {
		t.Run(fmt.Sprint(resend), func(t *testing.T) {
			n := inflightLeader(t, resend)
			for tick := 1; tick < resend; tick++ {
				n.Tick()
				apps := appsTo(takeMessages(n), 2)
				if len(apps) != 1 || len(apps[0].Entries) != 0 {
					t.Fatalf("tick %d: sent %+v, want one empty heartbeat", tick, apps)
				}
				// The heartbeat's reply acknowledges nothing new.
				mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Success: true, MatchIndex: apps[0].PrevLogIndex})
				if apps := appsTo(takeMessages(n), 2); len(apps) != 0 {
					t.Fatalf("tick %d: a heartbeat reply triggered %+v, want nothing", tick, apps)
				}
			}
		})
	}
}

// TestLeader_ResendAfterResendTicks: a batch unanswered for ResendTicks is
// sent again, once, from nextIndex (so it also carries entries appended
// since), and its timer restarts.
func TestLeader_ResendAfterResendTicks(t *testing.T) {
	for _, resend := range []int{1, DefaultResendTicks} {
		t.Run(fmt.Sprint(resend), func(t *testing.T) {
			n := inflightLeader(t, resend)
			for round := range 3 {
				var sent []Message
				for range resend {
					n.Tick()
					sent = append(sent, appsTo(takeMessages(n), 2)...)
				}
				var batches int
				for _, m := range sent {
					if len(m.Entries) > 0 {
						batches++
						if entryRange(m) != [2]uint64{1, 3} || m.PrevLogIndex != 0 {
							t.Fatalf("round %d: resent %+v, want entries 1..3 after prev 0", round, m)
						}
					}
				}
				if batches != 1 {
					t.Fatalf("round %d: %d batches in %d ticks, want exactly 1 (%+v)", round, batches, resend, sent)
				}
			}
		})
	}
}

// TestLeader_RecoversFromLostBatch: the first batch to a follower is lost;
// the follower still catches up, through the resend, and the entries
// commit everywhere.
func TestLeader_RecoversFromLostBatch(t *testing.T) {
	nw := newNetwork(t, 3)
	tickUntilCampaign(t, nw.nodes[1])
	nw.settle()
	lost := 0
	nw.filter = func(m Message) (Message, bool) {
		if m.Type == MsgApp && m.To == 3 && len(m.Entries) > 0 && lost == 0 {
			lost++
			return m, false
		}
		return m, true
	}
	for i := range 4 {
		if _, _, err := nw.nodes[1].Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	nw.settle()
	if lost != 1 {
		t.Fatalf("dropped %d batches, want 1", lost)
	}
	if sameLog(nw.nodes[1], nw.nodes[3]) {
		t.Fatal("node 3 caught up without a resend")
	}
	for tick := 1; tick <= DefaultResendTicks; tick++ {
		nw.nodes[1].Tick()
		nw.settle()
		if caught := sameLog(nw.nodes[1], nw.nodes[3]); caught != (tick == DefaultResendTicks) {
			t.Fatalf("tick %d: node 3 caught up = %v, want it exactly at the resend (tick %d)", tick, caught, DefaultResendTicks)
		}
	}
	nw.nodes[1].Tick() // the next heartbeat carries the commit index
	nw.settle()
	last := nw.nodes[1].log.lastIndex()
	for _, id := range nw.ids {
		if nw.nodes[id].commit != last {
			t.Fatalf("node %d commit %d, want %d", id, nw.nodes[id].commit, last)
		}
	}
}

// TestAppend_AlreadyHeldEntriesNeedNoWrite: a follower that receives only
// entries it already holds (a resent or duplicated batch) replies, but its
// Ready has nothing to persist, so the driver does no disk write.
func TestAppend_AlreadyHeldEntriesNeedNoWrite(t *testing.T) {
	f := newFollower(t, 2, logOf(1, 1, 2, 2))
	tests := []struct {
		name    string
		prev    uint64
		entries []Entry
	}{
		{"whole log again", 0, logOf(1, 1, 2, 2)},
		{"a prefix", 1, logOf(1, 1, 2)[1:]},
		{"the last entry", 3, logOf(1, 1, 2, 2)[3:]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prevTerm, _ := f.log.term(tt.prev)
			mustStep(t, f, Message{Type: MsgApp, From: 2, To: f.id, Term: 2, PrevLogIndex: tt.prev, PrevLogTerm: prevTerm, Entries: tt.entries})
			rd := f.Ready()
			if rd.MustPersist() {
				t.Fatalf("Ready %+v has something to persist, want only the reply", rd)
			}
			if len(rd.Messages) != 1 || !rd.Messages[0].Success || rd.Messages[0].MatchIndex != tt.prev+uint64(len(tt.entries)) {
				t.Fatalf("replies %+v, want one success", rd.Messages)
			}
			f.Advance(rd)
		})
	}
}

// TestLeader_RejectBacksUpButNotBelowMatch: a reject of the current probe
// moves nextIndex back and resends at once (once per probe), but nextIndex never drops below
// matchIndex+1, even when the conflict position is below it (P7).
func TestLeader_RejectBacksUpButNotBelowMatch(t *testing.T) {
	n := newTestNode(t, 1, 3)
	forceLeader(n, 1)
	for range 4 {
		if _, _, err := n.Propose([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	takeMessages(n)
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Success: true, MatchIndex: 2})
	takeMessages(n)
	pr := &n.prs[1]
	pr.next = 5 // as if optimistic probing had moved it ahead
	// The first reject backs up to the floor match+1 = 3; the reject of the
	// probe at 2 (= match) cannot move it further and resends once; the
	// same reject again (a duplicate, or the reject of a heartbeat at the
	// same point) resends nothing (task 6.0: one resend per probe).
	for i, want := range []int{1, 1, 0, 0} {
		mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Success: false, RejectIndex: pr.next - 1, ConflictIndex: 1})
		apps := appsTo(takeMessages(n), 2)
		if len(apps) != want {
			t.Fatalf("reject %d sent %d appends, want %d", i+1, len(apps), want)
		}
		if pr.next < pr.match+1 || (want == 1 && apps[0].PrevLogIndex != pr.next-1) {
			t.Fatalf("next %d match %d, appends %+v", pr.next, pr.match, apps)
		}
	}
	if pr.next != 3 || pr.match != 2 {
		t.Fatalf("progress = %+v, want next 3 (match+1) and match 2", *pr)
	}
}

// TestReplication_LogsConvergeInNetwork: proposals made on the leader reach
// every follower in a 5-node cluster.
func TestReplication_LogsConvergeInNetwork(t *testing.T) {
	nw := newNetwork(t, 5)
	tickUntilCampaign(t, nw.nodes[1])
	nw.settle()
	for i := range 20 {
		if _, _, err := nw.nodes[1].Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	nw.settle()
	for _, id := range nw.ids[1:] {
		if !sameLog(nw.nodes[1], nw.nodes[id]) {
			t.Fatalf("node %d log %v differs from leader log %v", id, termsOf(nw.nodes[id]), termsOf(nw.nodes[1]))
		}
	}
}

// TestFigure7 builds the follower logs (a)-(f) of the paper's Figure 7 next
// to the leader of term 8 and checks that each converges to the leader's
// log: missing entries are filled in, extra and conflicting ones replaced.
func TestFigure7(t *testing.T) {
	leaderTerms := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	followers := map[ID][]uint64{
		2: {1, 1, 1, 4, 4, 5, 5, 6, 6},          // (a) missing one entry
		3: {1, 1, 1, 4},                         // (b) missing many entries
		4: {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},    // (c) one extra uncommitted entry
		5: {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7}, // (d) two extra entries of term 7
		6: {1, 1, 1, 4, 4, 4, 4},                // (e) missing and extra entries
		7: {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},    // (f) diverging over terms 2 and 3
	}
	nw := newNetworkFrom(t, 7, func(id ID) RestoredState {
		if id == 1 {
			// The leader has seen term 7 (follower (d)'s), so it campaigns in 8.
			return RestoredState{HardState: HardState{Term: 7}, Entries: logOf(leaderTerms...)}
		}
		terms := followers[id]
		return RestoredState{HardState: HardState{Term: terms[len(terms)-1]}, Entries: logOf(terms...)}
	}, nil)
	leader := nw.nodes[1]
	tickUntilCampaign(t, leader)
	nw.settle()
	if leader.role != RoleLeader || leader.term != 8 {
		t.Fatalf("node 1: role %v term %d, want leader of term 8", leader.role, leader.term)
	}
	// The paper's leader then appends in its own term; that new entry is what
	// replaces the extra entries of (c) and (d).
	if _, _, err := leader.Propose([]byte("8")); err != nil {
		t.Fatal(err)
	}
	nw.settle()
	for id := ID(2); id <= 7; id++ {
		name := string(rune('a' + id - 2))
		if !sameLog(leader, nw.nodes[id]) {
			t.Errorf("follower (%s): log terms %v, want the leader's %v", name, termsOf(nw.nodes[id]), termsOf(leader))
		}
	}
}

// TestFastBackup_FollowerReportsConflict: a reject carries conflictIndex and
// conflictTerm (end of §5.3).
func TestFastBackup_FollowerReportsConflict(t *testing.T) {
	// The follower's log: terms 1 2 2 2 3 3 (indices 1..6).
	base := []uint64{1, 2, 2, 2, 3, 3}
	tests := []struct {
		name          string
		prevIndex     uint64
		prevTerm      uint64
		wantConflictI uint64
		wantConflictT uint64
	}{
		{"log too short", 9, 4, 7, 0},
		{"log too short by one", 7, 3, 7, 0},
		{"conflict in the middle of a term", 3, 4, 2, 2},
		{"conflict at the last entry of a term", 4, 4, 2, 2},
		{"conflict at the first entry of a term", 5, 4, 5, 3},
		{"conflict at the last entry", 6, 4, 5, 3},
		{"conflict at index 1", 1, 4, 1, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newFollower(t, 3, logOf(base...))
			resp := appReply(t, n, Message{From: 2, Term: 4, PrevLogIndex: tt.prevIndex, PrevLogTerm: tt.prevTerm})
			if resp.Success {
				t.Fatal("append with a mismatched prev entry succeeded")
			}
			if resp.ConflictIndex != tt.wantConflictI || resp.ConflictTerm != tt.wantConflictT {
				t.Fatalf("conflict = (index %d, term %d), want (%d, %d)", resp.ConflictIndex, resp.ConflictTerm, tt.wantConflictI, tt.wantConflictT)
			}
			if resp.RejectIndex != tt.prevIndex {
				t.Fatalf("RejectIndex = %d, want the rejected PrevLogIndex %d", resp.RejectIndex, tt.prevIndex)
			}
			if got := termsOf(n); !slices.Equal(got, base) {
				t.Fatalf("a rejected append changed the log to %v", got)
			}
		})
	}
}

// TestFastBackup_LeaderMovesNextIndex: on a reject the leader resumes after
// its last entry of the conflicting term if it has one, otherwise at
// conflictIndex; never below match+1 and always below the old nextIndex.
func TestFastBackup_LeaderMovesNextIndex(t *testing.T) {
	// The leader's log: terms 1 1 2 2 4 4 4 (indices 1..7), term 5.
	leaderLog := []uint64{1, 1, 2, 2, 4, 4, 4}
	tests := []struct {
		name      string
		match     uint64
		next      uint64
		conflictI uint64
		conflictT uint64
		wantNext  uint64
	}{
		{"follower log too short", 0, 8, 3, 0, 3},
		{"leader has the conflicting term", 0, 8, 2, 2, 5},
		{"conflicting term absent from the leader", 0, 8, 3, 3, 3},
		{"conflicting term absent, below a later term", 0, 6, 5, 3, 5},
		{"never below match+1", 5, 8, 2, 2, 6},
		{"never below match+1 for a conflict below match", 5, 8, 1, 0, 6},
		{"a conflict index past nextIndex still moves next back", 0, 4, 6, 4, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 5}, Entries: logOf(leaderLog...)})
			if err != nil {
				t.Fatal(err)
			}
			n.vote = 1
			n.becomeLeader()
			takeMessages(n)
			last := n.log.lastIndex()
			pr := &n.prs[1]
			// Indices beyond the original log (an entry the election may
			// have appended) do not change the expectations.
			pr.match, pr.next = tt.match, min(tt.next, last+1)
			mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 5, RejectIndex: pr.next - 1, ConflictIndex: tt.conflictI, ConflictTerm: tt.conflictT})
			if pr.next != tt.wantNext {
				t.Fatalf("nextIndex = %d, want %d", pr.next, tt.wantNext)
			}
			apps := appsTo(takeMessages(n), 2)
			if len(apps) != 1 || apps[0].PrevLogIndex != tt.wantNext-1 {
				t.Fatalf("resent %+v, want one append after prev %d", apps, tt.wantNext-1)
			}
		})
	}
}

// TestFastBackup_RoundTripsScaleWithConflictingTerms repairs follower logs
// that diverge from the leader's over many entries and counts the rejects
// the follower sends: one per conflicting term (plus one if the log is too
// short), not one per entry.
func TestFastBackup_RoundTripsScaleWithConflictingTerms(t *testing.T) {
	repeat := func(term uint64, k int) []uint64 { return slices.Repeat([]uint64{term}, k) }
	cat := func(parts ...[]uint64) []uint64 { return slices.Concat(parts...) }
	tests := []struct {
		name        string
		leader      []uint64
		follower    []uint64
		wantRejects int
	}{
		{"100 entries of one conflicting term", cat(repeat(1, 1), repeat(3, 100)), cat(repeat(1, 1), repeat(2, 100)), 1},
		{"two conflicting terms of 50 entries", cat(repeat(1, 1), repeat(5, 100)), cat(repeat(1, 1), repeat(2, 50), repeat(3, 50)), 2},
		{"follower 90 entries short", repeat(1, 100), repeat(1, 10), 1},
		{"too short, then a term the leader has", cat(repeat(1, 1), repeat(2, 10), repeat(4, 90)), cat(repeat(1, 1), repeat(2, 60)), 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nw := newNetworkFrom(t, 2, func(id ID) RestoredState {
				terms := tt.leader
				if id == 2 {
					terms = tt.follower
				}
				return RestoredState{HardState: HardState{Term: terms[len(terms)-1]}, Entries: logOf(terms...)}
			}, nil)
			rejects := 0
			nw.observe = func(m Message) {
				if m.Type == MsgAppResp && !m.Success {
					rejects++
				}
			}
			tickUntilCampaign(t, nw.nodes[1])
			nw.settle()
			if nw.nodes[1].role != RoleLeader {
				t.Fatal("node 1 did not win the election")
			}
			if !sameLog(nw.nodes[1], nw.nodes[2]) {
				t.Fatalf("follower log %v, want the leader's %v", termsOf(nw.nodes[2]), termsOf(nw.nodes[1]))
			}
			if rejects != tt.wantRejects {
				t.Fatalf("follower sent %d rejects, want %d (one per conflicting term)", rejects, tt.wantRejects)
			}
		})
	}
}

// TestStaleReplies covers pitfall P7: duplicated, reordered and stale
// MsgAppResps never move matchIndex backwards or past what the follower
// acknowledged, never pull nextIndex below matchIndex+1, and replies from an
// earlier term (or an earlier leadership) are ignored.
func TestStaleReplies(t *testing.T) {
	resp := func(term, match uint64, success bool) Message {
		return Message{Type: MsgAppResp, From: 2, To: 1, Term: term, Success: success, MatchIndex: match}
	}
	// newLeader returns the leader of term 2 with entries 1..7 (no-op plus
	// six proposals), nothing acknowledged yet. nextIndex starts at 1: it
	// was set to lastIndex+1 before the no-op was appended.
	newLeader := func(t *testing.T) *Node {
		n := newTestNode(t, 1, 3)
		forceLeader(n, 2)
		for range 6 {
			if _, _, err := n.Propose([]byte("x")); err != nil {
				t.Fatal(err)
			}
		}
		takeMessages(n)
		return n
	}
	tests := []struct {
		name      string
		replies   []Message
		wantMatch uint64
		wantNext  uint64
	}{
		{"duplicate success", []Message{resp(2, 5, true), resp(2, 5, true)}, 5, 6},
		{"reordered successes keep the highest", []Message{resp(2, 5, true), resp(2, 3, true), resp(2, 4, true)}, 5, 6},
		{"success from an earlier term is ignored", []Message{resp(1, 7, true)}, 0, 1},
		{"reject from an earlier term is ignored", []Message{resp(1, 0, false)}, 0, 1},
		{"stale reject after a success stays above match", []Message{resp(2, 5, true), {Type: MsgAppResp, From: 2, To: 1, Term: 2, ConflictIndex: 1}}, 5, 6},
		{"duplicated stale rejects stay above match", []Message{resp(2, 4, true), resp(2, 0, false), resp(2, 0, false), resp(2, 0, false)}, 4, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newLeader(t)
			for _, m := range tt.replies {
				mustStep(t, n, m)
				takeMessages(n)
			}
			if pr := n.prs[1]; pr.match != tt.wantMatch || pr.next != tt.wantNext {
				t.Fatalf("progress match %d next %d, want %d and %d", pr.match, pr.next, tt.wantMatch, tt.wantNext)
			}
		})
	}

	t.Run("success beyond the leader's log is an error", func(t *testing.T) {
		n := newLeader(t)
		if err := n.Step(resp(2, 99, true)); err == nil {
			t.Fatal("Step accepted an acknowledgement beyond the leader's last index")
		}
		if pr := n.prs[1]; pr.match != 0 {
			t.Fatalf("match = %d after a bogus reply, want 0", pr.match)
		}
	})

	t.Run("replies from an earlier leadership are ignored", func(t *testing.T) {
		n := newLeader(t)
		// Deposed in term 3, then elected again in term 4.
		mustStep(t, n, Message{Type: MsgApp, From: 3, To: 1, Term: 3, PrevLogIndex: 99, PrevLogTerm: 3})
		takeMessages(n)
		tickUntilCampaign(t, n)
		mustStep(t, n, Message{Type: MsgVoteResp, From: 3, To: 1, Term: 4, VoteGranted: true})
		if n.role != RoleLeader || n.term != 4 {
			t.Fatalf("setup: role %v term %d, want leader of term 4", n.role, n.term)
		}
		takeMessages(n)
		mustStep(t, n, resp(2, 7, true)) // delayed from the term-2 leadership
		if pr := n.prs[1]; pr.match != 0 {
			t.Fatalf("match = %d after a term-2 reply in term 4, want 0", pr.match)
		}
	})
}

// TestLeader_StaleRejectsAreIgnored: a reject moves nextIndex back only if
// it answers the current probe (RejectIndex == nextIndex-1) and carries a
// conflict position. A reordered or duplicated reject of an earlier probe,
// and the reply to an append the leader sent in an earlier term (no
// conflict position), change nothing and send nothing (P7). Before this
// rule, the latter reset a new leader's nextIndex to 1
// (TestRegression_StaleRejectResetsNextIndex in internal/sim).
func TestLeader_StaleRejectsAreIgnored(t *testing.T) {
	tests := []struct {
		name string
		// reject builds the reject from the follower's current nextIndex.
		reject func(next uint64) Message
	}{
		{"reject of an earlier probe", func(next uint64) Message {
			return Message{RejectIndex: next + 2, ConflictIndex: 3}
		}},
		{"reply to an append of an earlier term", func(next uint64) Message {
			return Message{RejectIndex: next - 1}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 4}, Entries: logOf(1, 1, 2, 3, 3, 3)})
			if err != nil {
				t.Fatal(err)
			}
			n.vote = 1
			n.becomeLeader()
			takeMessages(n)
			pr := &n.prs[1]
			before := *pr
			m := tt.reject(pr.next)
			m.Type, m.From, m.To, m.Term = MsgAppResp, 2, 1, 4
			mustStep(t, n, m)
			if *pr != before {
				t.Fatalf("progress %+v -> %+v after a stale reject", before, *pr)
			}
			if apps := appsTo(takeMessages(n), 2); len(apps) != 0 {
				t.Fatalf("a stale reject sent %+v", apps)
			}
		})
	}
	// A duplicated reject moves nextIndex back once.
	n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 4}, Entries: logOf(1, 1, 2, 3, 3, 3)})
	if err != nil {
		t.Fatal(err)
	}
	n.vote = 1
	n.becomeLeader()
	takeMessages(n)
	pr := &n.prs[1]
	rej := Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, RejectIndex: pr.next - 1, ConflictIndex: 5}
	mustStep(t, n, rej)
	next := pr.next
	mustStep(t, n, rej)
	if next != 5 || pr.next != next {
		t.Fatalf("nextIndex %d after the reject, %d after its duplicate; want 5 both times", next, pr.next)
	}
}

// TestFollower_RejectOfAnEarlierTermHasNoConflictPosition: an append of an
// earlier term is rejected with the follower's term and no conflict
// position, so that its sender steps down and no leader backs up on it.
func TestFollower_RejectOfAnEarlierTermHasNoConflictPosition(t *testing.T) {
	n := newFollower(t, 5, logOf(1, 2, 5))
	resp := appReply(t, n, Message{From: 2, Term: 4, PrevLogIndex: 3, PrevLogTerm: 5})
	if resp.Success || resp.Term != 5 || resp.ConflictIndex != 0 || resp.ConflictTerm != 0 || resp.RejectIndex != 3 {
		t.Fatalf("reply %+v, want a reject in term 5 with RejectIndex 3 and no conflict position", resp)
	}
}
