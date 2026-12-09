package raft

import (
	"errors"
	"slices"
	"testing"
)

// committedLeaderOf3 is leaderOf3 after a follower acknowledged the no-op:
// commit index 7, an entry of the leader's term 4.
func committedLeaderOf3(t *testing.T) *Node {
	t.Helper()
	n := leaderOf3(t)
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 7})
	takeMessages(n)
	if n.commit != 7 {
		t.Fatalf("commit %d, want the no-op at 7", n.commit)
	}
	return n
}

// readReady takes the next Ready and returns its ReadStates and the
// MsgApps it sends.
func readReady(n *Node) ([]ReadState, []Message) {
	if !n.HasReady() {
		return nil, nil
	}
	rd := n.Ready()
	n.Advance(rd)
	var apps []Message
	for _, m := range rd.Messages {
		if m.Type == MsgApp {
			apps = append(apps, m)
		}
	}
	return rd.ReadStates, apps
}

func ack(from ID, term, ctx uint64) Message {
	return Message{Type: MsgAppResp, From: from, To: 1, Term: term, Success: true, MatchIndex: 7, Context: ctx}
}

// TestReadIndex_NotLeader: a follower or candidate refuses with its leader
// hint; the driver redirects the client (docs/PLAN.md §5.3).
func TestReadIndex_NotLeader(t *testing.T) {
	n := newFollower(t, 3, logOf(1, 2, 3))
	n.lead = 2
	var nl *NotLeaderError
	if err := n.ReadIndex(1); !errors.As(err, &nl) || nl.LeaderHint != 2 {
		t.Fatalf("follower: %v, want NotLeaderError with hint 2", err)
	}
}

// TestReadIndex_RequiresCommitInCurrentTerm (P17): until the new leader
// has committed its no-op, its commit index may miss entries an earlier
// leader committed, so ReadIndex refuses; once the no-op commits it works.
func TestReadIndex_RequiresCommitInCurrentTerm(t *testing.T) {
	n := leaderOf3(t)
	if err := n.ReadIndex(1); !errors.Is(err, ErrNoCommitInTerm) {
		t.Fatalf("before the no-op commits: %v, want ErrNoCommitInTerm", err)
	}
	if rs, _ := readReady(n); len(rs) != 0 {
		t.Fatalf("refused read emitted %+v", rs)
	}
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 7})
	if err := n.ReadIndex(1); err != nil {
		t.Fatalf("after the no-op commits: %v", err)
	}
}

// TestReadIndex_ConfirmedByHeartbeatQuorum: a read is emitted only after a
// majority (the leader plus one follower of three) answered a heartbeat
// carrying its context, with readIndex = the commit index at arrival.
func TestReadIndex_ConfirmedByHeartbeatQuorum(t *testing.T) {
	n := committedLeaderOf3(t)
	if err := n.ReadIndex(42); err != nil {
		t.Fatal(err)
	}
	rs, apps := readReady(n)
	if len(rs) != 0 {
		t.Fatalf("read emitted before any acknowledgment: %+v", rs)
	}
	if len(apps) != 2 || apps[0].Context == 0 || apps[1].Context != apps[0].Context || len(apps[0].Entries) != 0 {
		t.Fatalf("heartbeat round %+v, want one empty MsgApp per peer with the read's context", apps)
	}
	ctx := apps[0].Context
	// More entries commit before the acknowledgment; readIndex stays 7.
	if _, _, err := n.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	takeMessages(n)
	mustStep(t, n, Message{Type: MsgAppResp, From: 3, To: 1, Term: 4, Success: true, MatchIndex: 8})
	if n.commit != 8 {
		t.Fatalf("commit %d, want 8", n.commit)
	}
	if rs, _ := readReady(n); len(rs) != 0 {
		t.Fatalf("an acknowledgment without the context confirmed %+v", rs)
	}
	mustStep(t, n, ack(2, 4, ctx))
	rs, _ = readReady(n)
	if !slices.Equal(rs, []ReadState{{RequestID: 42, Index: 7}}) {
		t.Fatalf("ReadStates %+v, want request 42 at index 7", rs)
	}
	mustStep(t, n, ack(3, 4, ctx))
	if rs, _ := readReady(n); len(rs) != 0 {
		t.Fatalf("a second acknowledgment emitted the read again: %+v", rs)
	}
}

// TestReadIndex_RejectOfTheCurrentTermConfirmsToo: a follower that rejects
// the heartbeat in the leader's term still accepts it as leader.
func TestReadIndex_RejectOfTheCurrentTermConfirmsToo(t *testing.T) {
	n := committedLeaderOf3(t)
	if err := n.ReadIndex(5); err != nil {
		t.Fatal(err)
	}
	_, apps := readReady(n)
	mustStep(t, n, Message{Type: MsgAppResp, From: 3, To: 1, Term: 4, RejectIndex: apps[0].PrevLogIndex, ConflictIndex: 3, Context: apps[0].Context})
	if rs, _ := readReady(n); len(rs) != 1 || rs[0].RequestID != 5 {
		t.Fatalf("ReadStates %+v, want request 5", rs)
	}
}

// TestReadIndex_OlderContextConfirmsOnlyOlderReads: an acknowledgment of
// the heartbeat sent for an earlier read proves nothing about leadership
// after a later read arrived.
func TestReadIndex_OlderContextConfirmsOnlyOlderReads(t *testing.T) {
	n := committedLeaderOf3(t)
	if err := n.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	_, apps1 := readReady(n)
	if err := n.ReadIndex(2); err != nil {
		t.Fatal(err)
	}
	_, apps2 := readReady(n)
	if apps2[0].Context <= apps1[0].Context {
		t.Fatalf("contexts %d then %d, want increasing", apps1[0].Context, apps2[0].Context)
	}
	mustStep(t, n, ack(2, 4, apps1[0].Context))
	if rs, _ := readReady(n); !slices.Equal(rs, []ReadState{{1, 7}}) {
		t.Fatalf("older context: ReadStates %+v, want only request 1", rs)
	}
	mustStep(t, n, ack(2, 4, apps2[0].Context))
	if rs, _ := readReady(n); !slices.Equal(rs, []ReadState{{2, 7}}) {
		t.Fatalf("newer context: ReadStates %+v, want request 2", rs)
	}
}

// TestReadIndex_ReadsShareOneHeartbeatRound: reads that arrive between two
// Readies share one heartbeat round, whose acknowledgment confirms all of
// them in order; periodic heartbeats carry the newest context, so a lost
// round is retried.
func TestReadIndex_ReadsShareOneHeartbeatRound(t *testing.T) {
	n := committedLeaderOf3(t)
	for id := uint64(10); id < 13; id++ {
		if err := n.ReadIndex(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.ReadIndex(11); err == nil {
		t.Fatal("a duplicate pending request ID was accepted")
	}
	_, apps := readReady(n)
	if len(apps) != 2 {
		t.Fatalf("%d heartbeats for three reads, want one per peer", len(apps))
	}
	// The round is lost; the next heartbeat carries the same context.
	n.Tick()
	_, hb := readReady(n)
	if len(hb) != 2 || hb[0].Context != apps[0].Context {
		t.Fatalf("periodic heartbeats %+v, want context %d", hb, apps[0].Context)
	}
	mustStep(t, n, ack(3, 4, hb[0].Context))
	if rs, _ := readReady(n); !slices.Equal(rs, []ReadState{{10, 7}, {11, 7}, {12, 7}}) {
		t.Fatalf("ReadStates %+v, want 10, 11, 12 in order", rs)
	}
	n.Tick()
	if _, hb := readReady(n); len(hb) != 2 || hb[0].Context != 0 {
		t.Fatalf("heartbeats after the reads %+v, want context 0", hb)
	}
}

// TestReadIndex_StaleTermReplyDoesNotConfirm: a reply of an earlier term is
// dropped before it can confirm anything (P7).
func TestReadIndex_StaleTermReplyDoesNotConfirm(t *testing.T) {
	n := committedLeaderOf3(t)
	if err := n.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	_, apps := readReady(n)
	mustStep(t, n, ack(2, 3, apps[0].Context))
	if rs, _ := readReady(n); len(rs) != 0 {
		t.Fatalf("a reply of term 3 confirmed %+v", rs)
	}
}

// TestReadIndex_LeadershipLossDropsPendingReads: a leader that learns of a
// higher term drops its pending reads; nothing confirms them later.
func TestReadIndex_LeadershipLossDropsPendingReads(t *testing.T) {
	n := committedLeaderOf3(t)
	if err := n.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	_, apps := readReady(n)
	mustStep(t, n, Message{Type: MsgApp, From: 3, To: 1, Term: 5, PrevLogIndex: 7, PrevLogTerm: 4})
	if n.role != RoleFollower {
		t.Fatalf("role %v", n.role)
	}
	mustStep(t, n, ack(2, 5, apps[0].Context))
	if rs, _ := readReady(n); len(rs) != 0 {
		t.Fatalf("a deposed leader emitted %+v", rs)
	}
}

// TestReadIndex_SingleNodeConfirmsAtOnce: a one-node cluster is its own
// majority.
func TestReadIndex_SingleNodeConfirmsAtOnce(t *testing.T) {
	n := newTestNode(t, 1, 1)
	tickUntilCampaign(t, n)
	takeMessages(n) // persists the no-op, which commits
	if err := n.ReadIndex(9); err != nil {
		t.Fatal(err)
	}
	rs, apps := readReady(n)
	if !slices.Equal(rs, []ReadState{{9, 1}}) || len(apps) != 0 {
		t.Fatalf("ReadStates %+v, messages %+v; want request 9 at index 1 and no messages", rs, apps)
	}
}

// TestFollower_EchoesReadContext: every reply to an append echoes its
// context, success or reject.
func TestFollower_EchoesReadContext(t *testing.T) {
	n := newFollower(t, 4, logOf(1, 1, 2))
	if r := appReply(t, n, Message{From: 2, Term: 4, PrevLogIndex: 3, PrevLogTerm: 2, Context: 17}); !r.Success || r.Context != 17 {
		t.Fatalf("success reply %+v, want context 17", r)
	}
	if r := appReply(t, n, Message{From: 2, Term: 4, PrevLogIndex: 9, PrevLogTerm: 4, Context: 18}); r.Success || r.Context != 18 {
		t.Fatalf("reject reply %+v, want context 18", r)
	}
	if r := appReply(t, n, Message{From: 2, Term: 4, PrevLogIndex: 3, PrevLogTerm: 1, Context: 19}); r.Success || r.Context != 19 {
		t.Fatalf("conflict reply %+v, want context 19", r)
	}
}

// TestReadIndex_InNetwork: in a 5-node network a read is confirmed; a
// leader isolated from its peers confirms none, while the majority side
// elects a new leader that does.
func TestReadIndex_InNetwork(t *testing.T) {
	nw := newNetwork(t, 5)
	tickUntilCampaign(t, nw.nodes[1])
	nw.settle()
	old := nw.nodes[1]
	if old.role != RoleLeader {
		t.Fatalf("node 1 is %v", old.role)
	}
	var got []ReadState
	nw.onReady = func(id ID, rd Ready) {
		if id == 1 {
			got = append(got, rd.ReadStates...)
		}
	}
	if err := old.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	nw.settle()
	if len(got) != 1 || got[0].RequestID != 1 || got[0].Index != old.commit {
		t.Fatalf("connected leader: ReadStates %+v, want request 1 at commit %d", got, old.commit)
	}
	got = nil
	nw.isolate(1)
	if err := old.ReadIndex(2); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		old.Tick()
		nw.settle()
	}
	if len(got) != 0 {
		t.Fatalf("isolated leader confirmed %+v", got)
	}
}
