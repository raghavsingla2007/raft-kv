package raft

import (
	"fmt"
	"slices"
	"testing"
)

// compact makes node id of the network take a snapshot at its applied
// index, as a driver does, with data naming the index, and records it in
// the node's durable state.
func (nw *network) compact(id ID) uint64 {
	nw.t.Helper()
	n := nw.nodes[id]
	idx := n.applied
	if err := n.Compact(idx, []byte(fmt.Sprintf("state@%d", idx))); err != nil {
		nw.t.Fatalf("compact node %d at %d: %v", id, idx, err)
	}
	nw.durable[id].compact(*n.Snapshot())
	return idx
}

// propose proposes k commands at the leader and settles.
func (nw *network) propose(lead ID, k int) {
	nw.t.Helper()
	for i := range k {
		if _, _, err := nw.nodes[lead].Propose([]byte(fmt.Sprintf("cmd%d", i))); err != nil {
			nw.t.Fatal(err)
		}
		nw.settle()
	}
}

// electedNetwork returns a 3-node network in which node 1 leads and has
// committed its no-op everywhere.
func electedNetwork(t *testing.T) *network {
	t.Helper()
	nw := newNetwork(t, 3)
	tickUntilCampaign(t, nw.nodes[1])
	nw.settle()
	if nw.nodes[1].role != RoleLeader {
		t.Fatal("node 1 did not become leader")
	}
	return nw
}

// TestCompact_DiscardsCoveredEntriesAndKeepsLookups: after Compact the log
// starts after the snapshot; the snapshot's index still has a term (for
// consistency checks), earlier indices do not; Compact refuses indices at
// or below the snapshot and beyond what is applied.
func TestCompact_DiscardsCoveredEntriesAndKeepsLookups(t *testing.T) {
	nw := electedNetwork(t)
	nw.propose(1, 9)
	n := nw.nodes[1]
	if n.applied != 10 {
		t.Fatalf("applied %d, want 10", n.applied)
	}
	if err := n.Compact(11, nil); err == nil {
		t.Fatal("Compact beyond the applied index accepted")
	}
	if err := n.Compact(6, []byte("s6")); err != nil {
		t.Fatal(err)
	}
	st := n.Status()
	if st.SnapIndex != 6 || st.SnapTerm != 1 || st.LastIndex != 10 || n.log.firstIndex() != 7 {
		t.Fatalf("status %+v, first index %d", st, n.log.firstIndex())
	}
	if term, ok := n.LogTerm(6); !ok || term != 1 {
		t.Fatalf("LogTerm(6) = %d, %v; want the snapshot's term", term, ok)
	}
	if _, ok := n.LogTerm(5); ok {
		t.Fatal("LogTerm(5) inside the compacted prefix reported a term")
	}
	if _, err := n.Entries(5, 8); err == nil {
		t.Fatal("Entries into the compacted prefix succeeded")
	}
	if err := n.Compact(6, nil); err == nil {
		t.Fatal("Compact at the snapshot's own index accepted")
	}
	if s := n.Snapshot(); s == nil || s.Index != 6 || string(s.Data) != "s6" {
		t.Fatalf("Snapshot() = %+v", s)
	}
}

// TestSnapshot_LaggingFollowerCatchesUp: a follower that was cut off while
// the leader compacted its log gets the snapshot (InstallSnapshot), then
// the entries after it, and ends with the leader's log; its Ready hands
// the snapshot to the driver before any entry after it, and nothing at or
// below the snapshot is applied.
func TestSnapshot_LaggingFollowerCatchesUp(t *testing.T) {
	nw := electedNetwork(t)
	nw.propose(1, 3)
	nw.isolate(3)
	nw.propose(1, 20)
	idx := nw.compact(1)
	nw.compact(2)
	nw.propose(1, 2)
	var snaps []Snapshot
	var appliedAfter []uint64
	nw.onReady = func(id ID, rd Ready) {
		if id != 3 {
			return
		}
		if rd.Snapshot != nil {
			snaps = append(snaps, *rd.Snapshot)
		}
		for _, e := range rd.CommittedEntries {
			appliedAfter = append(appliedAfter, e.Index)
		}
	}
	before := len(nw.applied[3])
	nw.heal()
	for range 20 { // heartbeats carry the leader to the follower
		nw.nodes[1].Tick()
		nw.settle()
	}
	f, l := nw.nodes[3], nw.nodes[1]
	if len(snaps) == 0 || snaps[0].Index != idx || string(snaps[0].Data) != fmt.Sprintf("state@%d", idx) {
		t.Fatalf("follower got snapshots %+v, want the leader's at %d", snaps, idx)
	}
	if f.Status().SnapIndex != idx || !sameLog(f, l) || f.commit != l.commit {
		t.Fatalf("follower %+v vs leader %+v: log not caught up", f.Status(), l.Status())
	}
	if len(appliedAfter) == 0 || appliedAfter[0] != idx+1 || nw.applied[3][before-1].Index >= idx {
		t.Fatalf("follower applied %v after the snapshot (before it: up to %d); want from %d on", appliedAfter, nw.applied[3][before-1].Index, idx+1)
	}
	if f.applied != l.applied {
		t.Fatalf("follower applied %d, leader %d", f.applied, l.applied)
	}
}

// snapMsg is a MsgSnap from node 2, leader of term, to node 1.
func snapMsg(term, index, snapTerm uint64) Message {
	return Message{Type: MsgSnap, From: 2, To: 1, Term: term, Snapshot: &Snapshot{Index: index, Term: snapTerm, Data: []byte("s")}}
}

// handOver runs one Ready cycle of n (persisting into d) and returns it.
func handOver(t *testing.T, n *Node, d *durableState) Ready {
	t.Helper()
	rd := n.Ready()
	d.persist(rd)
	for _, m := range rd.Messages {
		if err := d.covers(m, n.LogTerm); err != nil {
			t.Fatal(err)
		}
	}
	n.Advance(rd)
	return rd
}

// TestInstallSnapshot_FigureThirteen covers the receiver rules of Fig. 13:
// rule 6 keeps the entries after a matching entry at the snapshot's index,
// rule 7 discards a log that does not match (and the driver's copy of it),
// and a snapshot at or below the commit index is ignored (P18).
func TestInstallSnapshot_FigureThirteen(t *testing.T) {
	tests := []struct {
		name      string
		log       []Entry
		commit    uint64
		snap      Message
		wantTerms []uint64 // the log after the snapshot
		wantSnap  bool     // the Ready carries the snapshot
		wantTrunc uint64
		wantMatch uint64
		wantLast  uint64
	}{
		{"rule 6: matching entry, suffix kept", logOf(1, 1, 1, 2, 2), 2, snapMsg(2, 3, 1), []uint64{2, 2}, true, 0, 3, 5},
		{"rule 7: conflicting entry, log discarded", logOf(1, 1, 2, 2), 1, snapMsg(3, 3, 3), []uint64{}, true, 4, 3, 3},
		{"rule 7: log too short", logOf(1, 1), 1, snapMsg(2, 5, 2), []uint64{}, true, 0, 5, 5},
		{"snapshot at the commit index ignored (P18)", logOf(1, 1, 1, 1), 3, snapMsg(2, 3, 1), []uint64{1, 1, 1, 1}, false, 0, 3, 4},
		{"older snapshot ignored, answered with the commit index (P18)", logOf(1, 1, 1, 1), 4, snapMsg(2, 2, 1), []uint64{1, 1, 1, 1}, false, 0, 4, 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			term := tt.log[len(tt.log)-1].Term
			n := newFollower(t, term, tt.log)
			d := &durableState{hs: HardState{Term: term}, ents: slices.Clone(tt.log)}
			n.commit = tt.commit
			mustStep(t, n, tt.snap)
			rd := handOver(t, n, d)
			if (rd.Snapshot != nil) != tt.wantSnap || rd.TruncateFrom != tt.wantTrunc {
				t.Fatalf("Ready snapshot %+v truncate %d; want snapshot %v truncate %d", rd.Snapshot, rd.TruncateFrom, tt.wantSnap, tt.wantTrunc)
			}
			if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgSnapResp || rd.Messages[0].MatchIndex != tt.wantMatch {
				t.Fatalf("reply %+v, want MsgSnapResp acknowledging %d", rd.Messages, tt.wantMatch)
			}
			if got := termsOf(n); !slices.Equal(got, tt.wantTerms) || n.log.lastIndex() != tt.wantLast {
				t.Fatalf("log terms %v (last %d), want %v (last %d)", got, n.log.lastIndex(), tt.wantTerms, tt.wantLast)
			}
			if tt.wantSnap {
				s := n.Status()
				if s.SnapIndex != tt.snap.Snapshot.Index || n.commit != s.SnapIndex || n.applied != s.SnapIndex {
					t.Fatalf("status %+v commit %d applied %d after installing", s, n.commit, n.applied)
				}
				// The driver's durable log matches the node's.
				if d.lastIndex() != n.log.lastIndex() {
					t.Fatalf("durable last index %d, node %d", d.lastIndex(), n.log.lastIndex())
				}
				r := restartFrom(t, 1, d)
				if !sameLog(r, n) || r.Status().SnapIndex != s.SnapIndex || r.commit != s.SnapIndex {
					t.Fatalf("restart from durable state: %+v, want %+v", r.Status(), s)
				}
			}
		})
	}
}

// TestInstallSnapshot_NothingAppliedBeforeIt: entries a follower already
// committed below a snapshot it installs are not applied separately; the
// first committed entry handed out after the snapshot is the one after
// its index.
func TestInstallSnapshot_NothingAppliedBeforeIt(t *testing.T) {
	n := newFollower(t, 1, logOf(1, 1))
	d := &durableState{hs: HardState{Term: 1}, ents: logOf(1, 1)}
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 2})
	// Commit 2 is pending application when the snapshot arrives.
	mustStep(t, n, snapMsg(1, 5, 1))
	rd := handOver(t, n, d)
	if rd.Snapshot == nil || len(rd.CommittedEntries) != 0 {
		t.Fatalf("Ready snapshot %+v committed %v; want the snapshot and nothing else to apply", rd.Snapshot, rd.CommittedEntries)
	}
	ents := []Entry{{Index: 6, Term: 1, Data: []byte("x")}}
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1, PrevLogIndex: 5, PrevLogTerm: 1, Entries: ents, LeaderCommit: 6})
	rd = handOver(t, n, d)
	rd2 := rd
	if len(rd.CommittedEntries) == 0 && n.HasReady() {
		rd2 = handOver(t, n, d)
	}
	if got := append(rd.CommittedEntries, rd2.CommittedEntries...); len(got) == 0 || got[0].Index != 6 {
		t.Fatalf("committed entries after the snapshot %v, want 6 first", got)
	}
}

// TestAppend_BelowTheFollowersSnapshot: an append whose consistency point
// is inside the follower's snapshot is checked from the snapshot on: the
// part the snapshot covers is skipped (it is committed, so it matches),
// the rest is appended, and the reply acknowledges the whole append.
func TestAppend_BelowTheFollowersSnapshot(t *testing.T) {
	n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 1}, Snapshot: &Snapshot{Index: 5, Term: 1, Data: []byte("s")}})
	if err != nil {
		t.Fatal(err)
	}
	ents := logOf(1, 1, 1, 1, 1, 1, 1)[3:] // 4..7
	r := appReply(t, n, Message{From: 2, Term: 1, PrevLogIndex: 3, PrevLogTerm: 1, Entries: ents, LeaderCommit: 7})
	if !r.Success || r.MatchIndex != 7 || n.log.lastIndex() != 7 || n.commit != 7 {
		t.Fatalf("reply %+v, last %d, commit %d; want success at 7", r, n.log.lastIndex(), n.commit)
	}
	// A heartbeat below the snapshot is a success at its own index.
	r = appReply(t, n, Message{From: 2, Term: 1, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 7})
	if !r.Success || r.MatchIndex != 2 {
		t.Fatalf("heartbeat reply %+v, want success at 2", r)
	}
}

// TestFastBackup_ToACompactedPrefixSendsTheSnapshot: a follower whose log
// ends before the leader's snapshot rejects the probe with a conflict
// index inside the compacted prefix; the leader backs up and sends its
// snapshot, which counts as the batch in flight: heartbeats meanwhile
// carry no entries and probe at the snapshot's index, and their rejects
// trigger no resend.
func TestFastBackup_ToACompactedPrefixSendsTheSnapshot(t *testing.T) {
	nw := electedNetwork(t)
	nw.isolate(3)
	nw.propose(1, 10)
	idx := nw.compact(1)
	nw.propose(1, 2)
	l := nw.nodes[1]
	l.msgs = nil
	pr := &l.prs[2]
	pr.inflight, pr.next = false, l.log.lastIndex()+1
	// The leader probes at its last index; node 3's log ends at 1.
	l.sendAppend(2)
	app := takeMessages(l)[0]
	rej := appReply(t, nw.nodes[3], app)
	if rej.Success || rej.ConflictIndex != 2 {
		t.Fatalf("reject %+v, want conflict index 2", rej)
	}
	mustStep(t, l, rej)
	msgs := takeMessages(l)
	if len(msgs) != 1 || msgs[0].Type != MsgSnap || msgs[0].Snapshot.Index != idx || !pr.inflight || pr.inflightEnd != idx {
		t.Fatalf("after the reject: %+v, progress %+v; want the snapshot at %d in flight", msgs, *pr, idx)
	}
	l.bcastHeartbeat()
	hb := appsTo(takeMessages(l), 3)
	if len(hb) != 1 || len(hb[0].Entries) != 0 || hb[0].PrevLogIndex != idx {
		t.Fatalf("heartbeat %+v, want an empty append probing at %d", hb, idx)
	}
	rej = appReply(t, nw.nodes[3], hb[0])
	mustStep(t, l, rej)
	if msgs := takeMessages(l); len(msgs) != 0 {
		t.Fatalf("a reject of the heartbeat sent %+v; want nothing", msgs)
	}
	// The snapshot's reply ends the wait and the rest follows.
	resp := Message{Type: MsgSnapResp, From: 3, To: 1, Term: l.term, MatchIndex: idx}
	mustStep(t, l, resp)
	msgs = appsTo(takeMessages(l), 3)
	if pr.match != idx || len(msgs) != 1 || msgs[0].PrevLogIndex != idx || len(msgs[0].Entries) == 0 {
		t.Fatalf("after the snapshot reply: progress %+v, sent %+v", *pr, msgs)
	}
}

// TestRestart_FromSnapshotAndLog: a node restarts from a snapshot and the
// entries after it; commit and applied start at the snapshot.
func TestRestart_FromSnapshotAndLog(t *testing.T) {
	rs := RestoredState{HardState: HardState{Term: 3, Vote: 2}, Snapshot: &Snapshot{Index: 10, Term: 2, Data: []byte("s")},
		Entries: []Entry{{Index: 11, Term: 2}, {Index: 12, Term: 3}}}
	n, err := NewNode(testConfig(1, 3), rs)
	if err != nil {
		t.Fatal(err)
	}
	st := n.Status()
	if st.SnapIndex != 10 || st.SnapTerm != 2 || st.Commit != 10 || st.Applied != 10 || st.LastIndex != 12 || n.Snapshot() == nil {
		t.Fatalf("status %+v", st)
	}
	bad := []RestoredState{
		{HardState: HardState{Term: 3}, Snapshot: &Snapshot{Index: 10, Term: 2}, Entries: []Entry{{Index: 12, Term: 2}}}, // gap
		{HardState: HardState{Term: 3}, Snapshot: &Snapshot{Index: 10, Term: 3}, Entries: []Entry{{Index: 11, Term: 2}}}, // term below the snapshot's
		{HardState: HardState{Term: 1}, Snapshot: &Snapshot{Index: 10, Term: 2}},                                         // snapshot term above currentTerm
		{HardState: HardState{Term: 1}, Snapshot: &Snapshot{Index: 0, Term: 1}},                                          // index 0
	}
	for i, rs := range bad {
		if _, err := NewNode(testConfig(1, 3), rs); err == nil {
			t.Errorf("bad restored state %d accepted", i)
		}
	}
}

// TestStep_RejectsInvalidSnapshotMessages: a MsgSnap without a snapshot,
// at index 0 or with a term above the message's is an error.
func TestStep_RejectsInvalidSnapshotMessages(t *testing.T) {
	n := newTestNode(t, 1, 3)
	for _, s := range []*Snapshot{nil, {Index: 0, Term: 1}, {Index: 3, Term: 0}, {Index: 3, Term: 5}} {
		if err := n.Step(Message{Type: MsgSnap, From: 2, To: 1, Term: 2, Snapshot: s}); err == nil {
			t.Errorf("MsgSnap with snapshot %+v accepted", s)
		}
	}
}

// TestRegression_EntriesPersistedAcrossASnapshotInstallBecomeStable: a
// follower hands entries to the driver in a Ready (its sync pending),
// then installs a snapshot that covers some of them and keeps the rest
// (rule 6), and only then does the driver finish that Ready. The kept
// entries are durable and must count as stable, or the follower never
// applies anything after the snapshot: the chaos seed
// testdata/seeds/stable-index-across-snapshot-install.txt (snapshot seed
// 180) ended with a leader stuck at applied 826 below commit 1000, because
// stableAfter stopped at the first persisted entry the snapshot had
// compacted and the snapshot's own Ready raised stableTo only to its
// index.
func TestRegression_EntriesPersistedAcrossASnapshotInstallBecomeStable(t *testing.T) {
	n := newFollower(t, 1, logOf(1, 1, 1))
	d := &durableState{hs: HardState{Term: 1}, ents: logOf(1, 1, 1)}
	more := logOf(1, 1, 1, 1, 1, 1)[3:] // 4..6
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1, PrevLogIndex: 3, PrevLogTerm: 1, Entries: more, LeaderCommit: 3})
	rd := n.Ready() // hands 4..6; the sync is pending
	if len(rd.Entries) != 3 {
		t.Fatalf("Ready entries %v, want 4..6", rd.Entries)
	}
	mustStep(t, n, snapMsg(1, 5, 1)) // covers 4 and 5, keeps 6
	d.persist(rd)
	n.Advance(rd) // the sync of 4..6 completes
	handOver(t, n, d)
	if n.applied != 5 || n.log.stableTo != 6 {
		t.Fatalf("after the snapshot: applied %d, stableTo %d; want 5 and 6 (entry 6 is durable)", n.applied, n.log.stableTo)
	}
	ents := []Entry{{Index: 7, Term: 1, Data: []byte("x")}}
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1, PrevLogIndex: 6, PrevLogTerm: 1, Entries: ents, LeaderCommit: 7})
	var applied []uint64
	for n.HasReady() {
		for _, e := range handOver(t, n, d).CommittedEntries {
			applied = append(applied, e.Index)
		}
	}
	if !slices.Equal(applied, []uint64{6, 7}) {
		t.Fatalf("applied %v after the snapshot, want [6 7]", applied)
	}
}
