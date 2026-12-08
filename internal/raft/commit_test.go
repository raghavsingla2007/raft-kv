package raft

import (
	"slices"
	"testing"
)

// pairsOf returns the (index, term) pairs of ents.
func pairsOf(ents []Entry) [][2]uint64 {
	out := make([][2]uint64, len(ents))
	for i, e := range ents {
		out[i] = [2]uint64{e.Index, e.Term}
	}
	return out
}

// TestCommit_OnlyCurrentTermByCounting checks the leader's commit rule
// (Fig. 2, Leaders rule 4, §5.4.2): the largest N with a majority of
// matchIndex >= N and log[N].term == currentTerm. Entries of earlier terms
// never commit by counting replicas (pitfall P3).
func TestCommit_OnlyCurrentTermByCounting(t *testing.T) {
	// The leader's log: terms 1 1 2 2 | 3 (no-op) 3 (proposal), term 3.
	tests := []struct {
		name    string
		matches []uint64 // by peer position; node 1 (the leader) first
		want    uint64
	}{
		{"majority on an earlier-term entry does not commit (P3)", []uint64{4, 4, 4, 0, 0}, 0},
		{"every node on an earlier-term entry does not commit (P3)", []uint64{4, 4, 4, 4, 4}, 0},
		{"minority on a current-term entry", []uint64{6, 6, 0, 0, 0}, 0},
		{"majority on a current-term entry commits it and its prefix", []uint64{6, 5, 5, 4, 0}, 5},
		{"largest qualifying index", []uint64{6, 6, 6, 5, 5}, 6},
		{"majority without the leader itself", []uint64{4, 6, 6, 6, 0}, 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(testConfig(1, 5), RestoredState{HardState: HardState{Term: 2}, Entries: logOf(1, 1, 2, 2)})
			if err != nil {
				t.Fatal(err)
			}
			n.term, n.vote = 3, 1
			n.becomeLeader()
			if _, _, err := n.Propose([]byte("p")); err != nil {
				t.Fatal(err)
			}
			if got := termsOf(n); !slices.Equal(got, []uint64{1, 1, 2, 2, 3, 3}) {
				t.Fatalf("setup: log terms %v", got)
			}
			for i, m := range tt.matches {
				n.prs[i].match = m
			}
			n.maybeCommit()
			if n.commit != tt.want {
				t.Fatalf("commitIndex = %d, want %d", n.commit, tt.want)
			}
		})
	}
}

// TestCommit_LeaderCountsItselfOnlyWhenPersisted: the leader's own entries
// count toward a majority only once the driver reported them durable
// through Advance (§4.5 of the plan).
func TestCommit_LeaderCountsItselfOnlyWhenPersisted(t *testing.T) {
	n := newTestNode(t, 1, 3)
	forceLeader(n, 1)
	idx, _, err := n.Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Success: true, MatchIndex: idx})
	if n.commit != 0 {
		t.Fatalf("commitIndex = %d before the leader persisted its entries, want 0", n.commit)
	}
	rd := n.Ready()
	if len(rd.CommittedEntries) != 0 {
		t.Fatalf("CommittedEntries = %v before anything committed", rd.CommittedEntries)
	}
	n.Advance(rd)
	if n.commit != idx {
		t.Fatalf("commitIndex = %d after the leader persisted, want %d", n.commit, idx)
	}
	rd = n.Ready()
	if got := pairsOf(rd.CommittedEntries); !slices.Equal(got, [][2]uint64{{1, 1}, {2, 1}}) {
		t.Fatalf("CommittedEntries = %v, want the no-op and the proposal", got)
	}
	n.Advance(rd)
	if n.Status().Applied != idx {
		t.Fatalf("Applied = %d, want %d", n.Status().Applied, idx)
	}
}

func TestCommit_SingleNodeCommitsItsNoopOncePersisted(t *testing.T) {
	n := newTestNode(t, 1, 1)
	tickUntilCampaign(t, n)
	if n.role != RoleLeader || n.commit != 0 {
		t.Fatalf("role %v commit %d, want leader with nothing committed yet", n.role, n.commit)
	}
	rd := n.Ready()
	if len(rd.Entries) != 1 || rd.Entries[0].Type != EntryNoop || len(rd.CommittedEntries) != 0 {
		t.Fatalf("Ready = %+v, want the unpersisted no-op and nothing to apply", rd)
	}
	n.Advance(rd)
	rd = n.Ready()
	if got := pairsOf(rd.CommittedEntries); !slices.Equal(got, [][2]uint64{{1, 1}}) {
		t.Fatalf("CommittedEntries = %v, want the no-op", got)
	}
}

// TestCommit_FollowerUsesMinOfLeaderCommitAndLastNewEntry covers Fig. 2
// AppendEntries rule 5 (pitfall P9): commitIndex = min(leaderCommit, index
// of last new entry), never decreasing, also for heartbeats (P12).
func TestCommit_FollowerUsesMinOfLeaderCommitAndLastNewEntry(t *testing.T) {
	// Entries 4..5 come from a deposed leader of term 2 and are not in the
	// new leader's log; a follower that trusted leaderCommit alone would
	// commit them.
	n := newFollower(t, 2, logOf(1, 1, 1, 2, 2))
	steps := []struct {
		name       string
		prevIndex  uint64
		prevTerm   uint64
		ents       []Entry
		leaderComm uint64
		wantCommit uint64
	}{
		{"heartbeat commits only up to its prev entry", 3, 1, nil, 10, 3},
		{"a stale heartbeat does not lower commitIndex", 1, 1, nil, 1, 3},
		{"new entries commit up to the last new one", 3, 1, []Entry{{Index: 4, Term: 3}}, 10, 4},
		{"leaderCommit below the last new entry", 3, 1, []Entry{{Index: 4, Term: 3}, {Index: 5, Term: 3}}, 4, 4},
		{"leaderCommit reaches the last entry", 5, 3, nil, 5, 5},
	}
	for _, st := range steps {
		resp := appReply(t, n, Message{From: 2, Term: 3, PrevLogIndex: st.prevIndex, PrevLogTerm: st.prevTerm, Entries: st.ents, LeaderCommit: st.leaderComm})
		if !resp.Success {
			t.Fatalf("%s: append rejected", st.name)
		}
		if n.commit != st.wantCommit {
			t.Fatalf("%s: commitIndex = %d, want %d", st.name, n.commit, st.wantCommit)
		}
	}
	if got := termsOf(n); !slices.Equal(got, []uint64{1, 1, 1, 3, 3}) {
		t.Fatalf("log terms = %v, want the term-2 entries replaced", got)
	}
}

// TestApply_CommittedEntriesInOrderAfterPersistence: CommittedEntries are
// handed out in strictly increasing, gap-free index order, each exactly
// once, and only after the entries are durable locally (§4.5 of the plan,
// persistence rule 4).
func TestApply_CommittedEntriesInOrderAfterPersistence(t *testing.T) {
	n := newFollower(t, 1, nil)
	var applied []uint64
	cycle := func() Ready {
		t.Helper()
		rd := n.Ready()
		for _, e := range rd.CommittedEntries {
			applied = append(applied, e.Index)
		}
		n.Advance(rd)
		return rd
	}
	app := func(prev uint64, ents []Entry, commit uint64) {
		t.Helper()
		prevTerm := uint64(1)
		if prev == 0 {
			prevTerm = 0
		}
		mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: ents, LeaderCommit: commit})
	}
	all := logOf(1, 1, 1, 1, 1, 1)

	app(0, all[:3], 3)
	if rd := cycle(); len(rd.Entries) != 3 || len(rd.CommittedEntries) != 0 {
		t.Fatalf("first Ready: %d entries, committed %v; want 3 entries and nothing applied before they are durable", len(rd.Entries), rd.CommittedEntries)
	}
	if rd := cycle(); len(rd.Entries) != 0 || len(rd.CommittedEntries) != 3 {
		t.Fatalf("second Ready: %d entries, %d committed; want 0 and 3", len(rd.Entries), len(rd.CommittedEntries))
	}
	app(3, all[3:], 5)
	cycle()
	cycle()
	app(6, nil, 6)
	for n.HasReady() {
		cycle()
	}
	if !slices.Equal(applied, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("applied %v, want 1..6 in order, once each", applied)
	}
	if st := n.Status(); st.Applied != 6 || st.Commit != 6 {
		t.Fatalf("status %+v, want applied and commit 6", st)
	}
}

// TestFigure8 scripts the paper's Figure 8 in a 5-node cluster. Entry X =
// (index 2, term 1) ends up stored on a majority while its creator S1 leads
// a later term, yet it must not be committed, because S5 can still win an
// election and overwrite it. A leader that committed X by counting replicas
// would apply an entry that is later lost (pitfall P3).
func TestFigure8(t *testing.T) {
	nw := figure8ToC(t, nil)
	s := nw.nodes
	// A rule that counted replicas alone would commit X here.
	for _, id := range nw.ids {
		if s[id].commit >= 2 {
			t.Fatalf("(c) S%d committed index %d: X (term 1) was committed by counting replicas", id, s[id].commit)
		}
	}
	figure8D(t, nw)

	// Heal everything; S1 learns it was deposed and is repaired too.
	nw.heal()
	for range 2 {
		s[5].Tick()
		nw.settle()
	}
	want := [][2]uint64{{1, 1}, {2, 2}, {3, 4}}
	for _, id := range nw.ids {
		if got := pairsOf(s[id].log.entries); !slices.Equal(got, want) {
			t.Fatalf("S%d log %v, want %v", id, got, want)
		}
		if s[id].commit != 3 {
			t.Fatalf("S%d commitIndex %d, want 3", id, s[id].commit)
		}
		if got := pairsOf(nw.applied[id]); !slices.Equal(got, want) {
			t.Fatalf("S%d applied %v, want %v (X must never be applied)", id, got, want)
		}
	}
}

// figure8ToC builds the 5-node cluster of TestFigure8 (one entry per
// append, so the script can deliver X without S1's no-op; mutate, if
// non-nil, adjusts each config further) and runs steps (a) to (c): X =
// (2, t1) ends up on a majority while S1 leads term 3, and S5 holds (2, t2).
func figure8ToC(t *testing.T, mutate func(*Config)) *network {
	t.Helper()
	nw := newNetworkFrom(t, 5, nil, func(c *Config) {
		c.MaxEntriesPerMsg = 1
		if mutate != nil {
			mutate(c)
		}
	})
	s := nw.nodes
	link := func(a, b ID, up bool) { nw.cut[[2]ID{a, b}], nw.cut[[2]ID{b, a}] = !up, !up }

	// (a) S1 leads term 1, commits its no-op, then replicates X only to S2.
	tickUntilCampaign(t, s[1])
	nw.settle()
	for _, id := range []ID{3, 4, 5} {
		link(1, id, false)
	}
	if idx, _, err := s[1].Propose([]byte("X")); err != nil || idx != 2 {
		t.Fatalf("Propose(X) = %d, %v; want index 2", idx, err)
	}
	nw.settle()
	if got := termsOf(s[2]); !slices.Equal(got, []uint64{1, 1}) {
		t.Fatalf("(a) S2 log terms %v, want X replicated", got)
	}

	// (b) S1 crashes. S5 wins term 2 with votes from S3 and S4, appends its
	// no-op at index 2, and crashes before replicating it.
	nw.isolate(1)
	nw.filter = func(m Message) (Message, bool) { return m, !(m.From == 5 && m.Type == MsgApp) }
	tickUntilCampaign(t, s[5])
	nw.settle()
	if s[5].role != RoleLeader || s[5].term != 2 || !slices.Equal(termsOf(s[5]), []uint64{1, 2}) {
		t.Fatalf("(b) S5: role %v term %d log %v; want leader of term 2 with (2, t2)", s[5].role, s[5].term, termsOf(s[5]))
	}
	nw.isolate(5)

	// (c) S1 restarts and wins term 3 (votes from S2, S3, S4). X reaches S3
	// and S4, but S1's own no-op (3, t3) is lost in transit.
	for _, id := range []ID{2, 3, 4} {
		link(1, id, true)
	}
	nw.filter = func(m Message) (Message, bool) {
		if m.From == 1 && m.Type == MsgApp && len(m.Entries) > 0 && m.Entries[0].Index >= 3 {
			m.Entries = nil
		}
		return m, true
	}
	s[1].Tick() // its term-1 heartbeat meets term 2 and S1 steps down
	nw.settle()
	tickUntilCampaign(t, s[1])
	nw.settle()
	if s[1].role != RoleLeader || s[1].term != 3 {
		t.Fatalf("(c) S1: role %v term %d, want leader of term 3", s[1].role, s[1].term)
	}
	holders := 0
	for _, pr := range s[1].prs {
		if pr.match >= 2 {
			holders++
		}
	}
	if holders < s[1].quorum() {
		t.Fatalf("(c) only %d nodes acknowledged X; the scenario needs a majority", holders)
	}
	return nw
}

// figure8D runs step (d) of TestFigure8: S1 crashes again, and S5 wins term
// 4 with votes from S2, S3 and S4 (its last term 2 beats their last term
// 1) and overwrites X.
func figure8D(t *testing.T, nw *network) {
	t.Helper()
	s := nw.nodes
	nw.heal()
	nw.isolate(1)
	s[5].Tick() // its term-2 heartbeat meets term 3 and S5 steps down
	nw.settle()
	tickUntilCampaign(t, s[5])
	nw.settle()
	if s[5].role != RoleLeader || s[5].term != 4 {
		t.Fatalf("(d) S5: role %v term %d, want leader of term 4", s[5].role, s[5].term)
	}
}

// TestCommit_IsolatedOldLeaderProposalsAreOverwritten: an isolated leader
// keeps accepting proposals, but they never commit, and after the partition
// heals the new leader overwrites them.
func TestCommit_IsolatedOldLeaderProposalsAreOverwritten(t *testing.T) {
	nw := newNetwork(t, 5)
	s := nw.nodes
	tickUntilCampaign(t, s[1])
	nw.settle()
	nw.isolate(1)
	var stale [][2]uint64
	for i := range 3 {
		idx, term, err := s[1].Propose([]byte{byte(i)})
		if err != nil {
			t.Fatal(err)
		}
		stale = append(stale, [2]uint64{idx, term})
	}
	s[1].Tick()
	nw.settle()

	tickUntilCampaign(t, s[2])
	nw.settle()
	if s[2].role != RoleLeader || s[2].term != 2 {
		t.Fatalf("node 2: role %v term %d, want leader of term 2", s[2].role, s[2].term)
	}
	for i := range 2 {
		if _, _, err := s[2].Propose([]byte{byte(10 + i)}); err != nil {
			t.Fatal(err)
		}
	}
	s[2].Tick()
	nw.settle()
	if s[1].role != RoleLeader || s[1].commit >= stale[0][0] {
		t.Fatalf("isolated node 1: role %v commit %d; its proposals from index %d must not commit", s[1].role, s[1].commit, stale[0][0])
	}

	nw.heal()
	// Node 2's batch to node 1 was lost in the partition; heartbeats carry
	// no entries while it is in flight, so it goes out again after
	// ResendTicks.
	for range DefaultResendTicks + 1 {
		s[2].Tick()
		nw.settle()
	}
	if st := s[1].Status(); st.Role != RoleFollower || st.Term != 2 || st.Lead != 2 {
		t.Fatalf("old leader after heal: %+v, want follower of 2 in term 2", st)
	}
	for _, id := range nw.ids {
		if !sameLog(s[id], s[2]) || s[id].commit != s[2].log.lastIndex() {
			t.Fatalf("node %d: log %v commit %d, want the leader's log %v fully committed", id, termsOf(s[id]), s[id].commit, termsOf(s[2]))
		}
		for _, e := range nw.applied[id] {
			if slices.Contains(stale, [2]uint64{e.Index, e.Term}) {
				t.Fatalf("node %d applied the isolated leader's entry (%d, t%d)", id, e.Index, e.Term)
			}
		}
	}
	for _, p := range stale {
		if term, _ := s[2].log.term(p[0]); term == p[1] {
			t.Fatalf("stale proposal (%d, t%d) survived in the new leader's log", p[0], p[1])
		}
	}
}

// TestCommit_DeposedLeadersProposalMayBeReplacedByAnOlderTermEntry scripts
// the legal history that the crash/restart scenarios first met at seed 239
// (testdata/seeds/lost-proposal-older-term.txt): a proposal accepted by the
// leader of term 2 is lost, and its index ends up holding an entry of the
// older term 1, which a later leader held uncommitted and then committed
// with its no-op. Only committed entries are permanent (§5.4); a lost
// proposal may be replaced by an entry of any term.
func TestCommit_DeposedLeadersProposalMayBeReplacedByAnOlderTermEntry(t *testing.T) {
	nw := newNetwork(t, 5)
	s := nw.nodes

	// Node 5 leads term 1 and appends (2, t1) and (3, t1), which never
	// leave it.
	tickUntilCampaign(t, s[5])
	nw.settle()
	nw.isolate(5)
	for i := range 2 {
		if _, _, err := s[5].Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	nw.settle()

	// Node 1 wins term 2 with votes from 2, 3 and 4, then appends its no-op
	// (2, t2) and the proposal P = (3, t2). None of it reaches anyone before
	// node 1 crashes.
	nw.filter = func(m Message) (Message, bool) { return m, !(m.From == 1 && m.Type == MsgApp) }
	tickUntilCampaign(t, s[1])
	nw.settle()
	pIndex, pTerm, err := s[1].Propose([]byte("P"))
	if err != nil || pIndex != 3 || pTerm != 2 {
		t.Fatalf("Propose(P) = (%d, %d, %v), want (3, 2, nil)", pIndex, pTerm, err)
	}
	nw.settle()
	nw.isolate(1)
	nw.filter = nil

	// Node 5 comes back, is deposed by term 2, and wins term 3: its last
	// entry (3, t1) is more up-to-date than the voters' (1, t1).
	for _, id := range []ID{2, 3, 4} {
		delete(nw.cut, [2]ID{5, id})
		delete(nw.cut, [2]ID{id, 5})
	}
	s[5].Tick()
	nw.settle()
	tickUntilCampaign(t, s[5])
	nw.settle()
	if s[5].role != RoleLeader || s[5].term != 3 {
		t.Fatalf("node 5: role %v term %d, want leader of term 3", s[5].role, s[5].term)
	}

	nw.heal()
	for range 2 {
		s[5].Tick()
		nw.settle()
	}
	want := [][2]uint64{{1, 1}, {2, 1}, {3, 1}, {4, 3}}
	for _, id := range nw.ids {
		if got := pairsOf(s[id].log.entries); !slices.Equal(got, want) {
			t.Fatalf("node %d log %v, want %v", id, got, want)
		}
		if got := pairsOf(nw.applied[id]); !slices.Equal(got, want) {
			t.Fatalf("node %d applied %v, want %v (P must never be applied)", id, got, want)
		}
	}
	if term, _ := s[1].log.term(pIndex); term >= pTerm {
		t.Fatalf("index %d holds term %d, want an entry older than P's term %d", pIndex, term, pTerm)
	}
}
