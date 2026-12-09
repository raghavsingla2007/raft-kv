package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// network is a tiny synchronous test harness: it runs each node's Ready
// cycle (persistence is implicit) and delivers messages in a deterministic
// order until nothing is left to do (docs/PLAN.md §7.1).
type network struct {
	t     *testing.T
	ids   []ID
	nodes map[ID]*Node
	cut   map[[2]ID]bool // directed links that drop messages
	// observe, if non-nil, sees every message that is delivered.
	observe func(Message)
	// filter, if non-nil, may rewrite a message or drop it (ok = false).
	filter func(Message) (m Message, ok bool)
	// applied records each node's CommittedEntries, in order.
	applied map[ID][]Entry
	// onReady, if non-nil, sees every Ready a node hands out.
	onReady func(ID, Ready)
	// durable models each node's stable storage; every Ready is persisted
	// into it before its messages are checked and delivered.
	durable map[ID]*durableState
	cfgs    map[ID]Config
	// checked counts messages checked against durable state.
	checked int
}

func newNetwork(t *testing.T, n int) *network {
	t.Helper()
	return newNetworkFrom(t, n, nil, nil)
}

// newNetworkFrom builds a network of n nodes. state, if non-nil, gives each
// node's restored durable state; mutate, if non-nil, adjusts each config.
func newNetworkFrom(t *testing.T, n int, state func(ID) RestoredState, mutate func(*Config)) *network {
	t.Helper()
	nw := &network{t: t, nodes: make(map[ID]*Node), cut: make(map[[2]ID]bool), applied: make(map[ID][]Entry),
		durable: make(map[ID]*durableState), cfgs: make(map[ID]Config)}
	for i := 1; i <= n; i++ {
		id := ID(i)
		cfg := testConfig(id, n)
		if mutate != nil {
			mutate(&cfg)
		}
		var rs RestoredState
		if state != nil {
			rs = state(id)
		}
		nd, err := NewNode(cfg, rs)
		if err != nil {
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		nw.ids = append(nw.ids, id)
		nw.nodes[id] = nd
		nw.cfgs[id] = cfg
		nw.durable[id] = &durableState{hs: rs.HardState, ents: slices.Clone(rs.Entries)}
	}
	return nw
}

// restart replaces node id with a new Node built from its durable state,
// as after a crash: volatile state and any unpersisted Ready are lost.
func (nw *network) restart(id ID) {
	nw.t.Helper()
	d := nw.durable[id]
	nd, err := NewNode(nw.cfgs[id], RestoredState{HardState: d.hs, Entries: slices.Clone(d.ents)})
	if err != nil {
		nw.t.Fatalf("restart %d: %v", id, err)
	}
	nw.nodes[id] = nd
}

// heal restores every link and removes the filter.
func (nw *network) heal() {
	nw.cut = make(map[[2]ID]bool)
	nw.filter = nil
}

// isolate cuts every link to and from id.
func (nw *network) isolate(id ID) {
	for _, o := range nw.ids {
		if o != id {
			nw.cut[[2]ID{id, o}] = true
			nw.cut[[2]ID{o, id}] = true
		}
	}
}

// settle runs Ready cycles and delivers messages until quiescent.
func (nw *network) settle() {
	nw.t.Helper()
	for range 10_000 {
		var inflight []Message
		for _, id := range nw.ids {
			n := nw.nodes[id]
			for n.HasReady() {
				rd := n.Ready()
				nw.durable[id].persist(rd)
				for _, m := range rd.Messages {
					if err := nw.durable[id].covers(m, n.log.term); err != nil {
						nw.t.Fatal(err)
					}
					nw.checked++
				}
				inflight = append(inflight, rd.Messages...)
				nw.applied[id] = append(nw.applied[id], rd.CommittedEntries...)
				if nw.onReady != nil {
					nw.onReady(id, rd)
				}
				n.Advance(rd)
			}
		}
		if len(inflight) == 0 {
			return
		}
		for _, m := range inflight {
			if nw.cut[[2]ID{m.From, m.To}] {
				continue
			}
			if nw.filter != nil {
				var ok bool
				if m, ok = nw.filter(m); !ok {
					continue
				}
			}
			if nw.observe != nil {
				nw.observe(m)
			}
			if err := nw.nodes[m.To].Step(m); err != nil {
				nw.t.Fatalf("Step(%+v): %v", m, err)
			}
		}
	}
	nw.t.Fatal("network did not settle")
}

// tickUntilCampaign ticks node id until it starts an election.
func tickUntilCampaign(t *testing.T, n *Node) {
	t.Helper()
	start := n.term
	for range 1000 {
		n.Tick()
		if n.term > start {
			return
		}
	}
	t.Fatal("node never started an election")
}

// takeMessages runs one Ready cycle and returns its messages.
func takeMessages(n *Node) []Message {
	if !n.HasReady() {
		return nil
	}
	rd := n.Ready()
	n.Advance(rd)
	return rd.Messages
}

func TestElection_FollowerCampaignsAfterRandomizedTimeout(t *testing.T) {
	n := newTestNode(t, 1, 3)
	timeout := n.randomizedElectionTimeout
	for range timeout - 1 {
		n.Tick()
	}
	if n.role != RoleFollower || n.HasReady() {
		t.Fatal("node campaigned before its election timeout")
	}
	n.Tick()
	if n.role != RoleCandidate || n.term != 1 || n.vote != 1 {
		t.Fatalf("after timeout: role %v term %d vote %d, want candidate/1/1", n.role, n.term, n.vote)
	}
	rd := n.Ready()
	// The vote requests share a Ready with the new term and self-vote, so the
	// driver persists them before sending (§4.5 of the plan, rule 1).
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 1, Vote: 1}) {
		t.Fatalf("HardState = %v, want {1 1}", rd.HardState)
	}
	if len(rd.Messages) != 2 {
		t.Fatalf("sent %d messages, want MsgVote to both peers", len(rd.Messages))
	}
	for i, m := range rd.Messages {
		want := Message{Type: MsgVote, From: 1, To: ID(i + 2), Term: 1}
		if m.Type != want.Type || m.From != want.From || m.To != want.To || m.Term != want.Term {
			t.Fatalf("message %d = %+v, want %+v", i, m, want)
		}
	}
}

func TestElection_TimeoutIsRandomizedInRange(t *testing.T) {
	seen := make(map[int]bool)
	for seed := range uint64(500) {
		cfg := testConfig(1, 3)
		cfg.Rand = rand.New(rand.NewPCG(seed, 1))
		n, err := NewNode(cfg, RestoredState{})
		if err != nil {
			t.Fatal(err)
		}
		to := n.randomizedElectionTimeout
		if to < cfg.ElectionTicks || to >= 2*cfg.ElectionTicks {
			t.Fatalf("timeout %d outside [%d,%d)", to, cfg.ElectionTicks, 2*cfg.ElectionTicks)
		}
		seen[to] = true
	}
	if len(seen) != 10 {
		t.Fatalf("saw %d distinct timeouts, want all 10 values in [10,20)", len(seen))
	}
}

func TestElection_SingleNodeElectsItself(t *testing.T) {
	n := newTestNode(t, 1, 1)
	tickUntilCampaign(t, n)
	if n.role != RoleLeader || n.lead != 1 || n.term != 1 {
		t.Fatalf("single node: role %v lead %d term %d, want leader of term 1", n.role, n.lead, n.term)
	}
}

func TestElection_CandidateWinsWithMajority(t *testing.T) {
	nw := newNetwork(t, 5)
	tickUntilCampaign(t, nw.nodes[1])
	nw.settle()
	for _, id := range nw.ids {
		st := nw.nodes[id].Status()
		if st.Term != 1 || st.Lead != 1 {
			t.Fatalf("node %d: term %d lead %d, want term 1 lead 1", id, st.Term, st.Lead)
		}
	}
	if nw.nodes[1].role != RoleLeader {
		t.Fatal("candidate with all votes did not become leader")
	}
}

func TestElection_CandidateNeedsMajority(t *testing.T) {
	tests := []struct {
		name       string
		grants     []ID // voters that grant
		rejects    []ID
		wantLeader bool
	}{
		{"self only", nil, []ID{2, 3, 4, 5}, false},
		{"self plus one of five", []ID{2}, []ID{3, 4, 5}, false},
		{"self plus two of five", []ID{2, 3}, nil, true},
		{"rejections never elect", nil, []ID{2, 3, 4}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t, 1, 5)
			tickUntilCampaign(t, n)
			for _, v := range tt.grants {
				mustStep(t, n, Message{Type: MsgVoteResp, From: v, To: 1, Term: 1, VoteGranted: true})
			}
			for _, v := range tt.rejects {
				mustStep(t, n, Message{Type: MsgVoteResp, From: v, To: 1, Term: 1})
			}
			if got := n.role == RoleLeader; got != tt.wantLeader {
				t.Fatalf("leader = %v, want %v", got, tt.wantLeader)
			}
		})
	}
}

func TestElection_SplitVoteStartsNewTerm(t *testing.T) {
	n := newTestNode(t, 1, 3)
	tickUntilCampaign(t, n)
	mustStep(t, n, Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1})
	takeMessages(n)
	tickUntilCampaign(t, n)
	if n.role != RoleCandidate || n.term != 2 || n.vote != 1 {
		t.Fatalf("role %v term %d vote %d, want candidate in term 2 voting for itself", n.role, n.term, n.vote)
	}
}

func mustStep(t *testing.T, n *Node, m Message) {
	t.Helper()
	if err := n.Step(m); err != nil {
		t.Fatalf("Step(%+v): %v", m, err)
	}
}

// voteReply delivers m and returns the node's single MsgVoteResp.
func voteReply(t *testing.T, n *Node, m Message) Message {
	t.Helper()
	mustStep(t, n, m)
	msgs := takeMessages(n)
	if len(msgs) != 1 || msgs[0].Type != MsgVoteResp {
		t.Fatalf("replies = %+v, want one MsgVoteResp", msgs)
	}
	return msgs[0]
}

// TestVote_GrantRules covers Fig. 2 RequestVote: term, votedFor and the
// §5.4.1 up-to-date check, which compares (lastTerm, lastIndex), not length
// (pitfall P4).
func TestVote_GrantRules(t *testing.T) {
	// The voter's log ends at index 3, term 2.
	voterLog := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}}
	tests := []struct {
		name         string
		hs           HardState
		reqTerm      uint64
		lastLogIndex uint64
		lastLogTerm  uint64
		want         bool
	}{
		{"stale term", HardState{Term: 3}, 2, 9, 9, false},
		{"already voted for another", HardState{Term: 3, Vote: 3}, 3, 9, 9, false},
		{"repeat request from the same candidate", HardState{Term: 3, Vote: 2}, 3, 3, 2, true},
		{"identical log", HardState{Term: 3}, 3, 3, 2, true},
		{"higher last term, shorter log", HardState{Term: 3}, 3, 2, 3, true},
		{"lower last term, longer log (P4)", HardState{Term: 3}, 3, 10, 1, false},
		{"same last term, shorter log", HardState{Term: 3}, 3, 2, 2, false},
		{"same last term, longer log", HardState{Term: 3}, 3, 4, 2, true},
		{"higher term clears an old vote", HardState{Term: 3, Vote: 3}, 4, 3, 2, true},
		{"higher term but stale log", HardState{Term: 3}, 4, 3, 1, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(testConfig(1, 3), RestoredState{HardState: tt.hs, Entries: voterLog})
			if err != nil {
				t.Fatal(err)
			}
			resp := voteReply(t, n, Message{Type: MsgVote, From: 2, To: 1, Term: tt.reqTerm, LastLogIndex: tt.lastLogIndex, LastLogTerm: tt.lastLogTerm})
			if resp.VoteGranted != tt.want {
				t.Fatalf("VoteGranted = %v, want %v", resp.VoteGranted, tt.want)
			}
			if resp.Term != n.term || resp.Term < tt.reqTerm {
				t.Fatalf("reply term %d, node term %d, request term %d", resp.Term, n.term, tt.reqTerm)
			}
			if tt.want && n.vote != 2 {
				t.Fatalf("vote = %d after granting, want 2", n.vote)
			}
		})
	}
}

func TestVote_GrantIsPersistedBeforeReply(t *testing.T) {
	n := newTestNode(t, 1, 3)
	mustStep(t, n, Message{Type: MsgVote, From: 2, To: 1, Term: 1})
	rd := n.Ready()
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 1, Vote: 2}) {
		t.Fatalf("HardState = %v, want {1 2} in the same Ready as the grant", rd.HardState)
	}
	if len(rd.Messages) != 1 || !rd.Messages[0].VoteGranted {
		t.Fatalf("Messages = %+v, want one granted MsgVoteResp", rd.Messages)
	}
}

// TestTimer_ResetRules checks when the election timer is reset (Fig. 2,
// Followers rule 2): on a granted vote (P6) and on a MsgApp from the current
// leader, but not on a rejected vote or a stale MsgApp (P5).
func TestTimer_ResetRules(t *testing.T) {
	staleLog := []Entry{{Index: 1, Term: 2}}
	tests := []struct {
		name      string
		rs        RestoredState
		m         Message
		wantReset bool
	}{
		{"granted vote resets (P6)", RestoredState{HardState: HardState{Term: 2}},
			Message{Type: MsgVote, From: 2, Term: 2}, true},
		{"vote rejected for stale log does not reset (P5)", RestoredState{HardState: HardState{Term: 2}, Entries: staleLog},
			Message{Type: MsgVote, From: 2, Term: 3, LastLogIndex: 5, LastLogTerm: 1}, false},
		{"vote rejected for an existing vote does not reset (P5)", RestoredState{HardState: HardState{Term: 2, Vote: 3}},
			Message{Type: MsgVote, From: 2, Term: 2}, false},
		{"stale-term vote does not reset (P5)", RestoredState{HardState: HardState{Term: 2}},
			Message{Type: MsgVote, From: 2, Term: 1}, false},
		{"MsgApp from current leader resets", RestoredState{HardState: HardState{Term: 2}},
			Message{Type: MsgApp, From: 2, Term: 2}, true},
		{"MsgApp from a higher-term leader resets", RestoredState{HardState: HardState{Term: 2}},
			Message{Type: MsgApp, From: 2, Term: 3}, true},
		{"stale MsgApp does not reset (P5)", RestoredState{HardState: HardState{Term: 2}},
			Message{Type: MsgApp, From: 2, Term: 1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(testConfig(1, 3), tt.rs)
			if err != nil {
				t.Fatal(err)
			}
			for range 5 {
				n.Tick()
			}
			tt.m.To = 1
			mustStep(t, n, tt.m)
			if reset := n.electionElapsed == 0; reset != tt.wantReset {
				t.Fatalf("timer reset = %v (elapsed %d), want %v", reset, n.electionElapsed, tt.wantReset)
			}
		})
	}
}

func TestTimer_StaleMsgAppIsRejectedWithCurrentTerm(t *testing.T) {
	n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 5}})
	if err != nil {
		t.Fatal(err)
	}
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 4})
	msgs := takeMessages(n)
	if len(msgs) != 1 || msgs[0].Type != MsgAppResp || msgs[0].Success || msgs[0].Term != 5 {
		t.Fatalf("replies = %+v, want one failed MsgAppResp with term 5", msgs)
	}
	if n.lead != None {
		t.Fatalf("lead = %d; a stale MsgApp must not set the leader", n.lead)
	}
}

// TestVoteResp_IgnoresVotesFromEarlierTerms covers pitfall P11: a vote
// granted in an earlier election must not count toward the current one.
func TestVoteResp_IgnoresVotesFromEarlierTerms(t *testing.T) {
	n := newTestNode(t, 1, 5)
	tickUntilCampaign(t, n) // term 1
	takeMessages(n)
	tickUntilCampaign(t, n) // term 2
	for _, v := range []ID{2, 3, 4} {
		mustStep(t, n, Message{Type: MsgVoteResp, From: v, To: 1, Term: 1, VoteGranted: true})
	}
	if n.role == RoleLeader {
		t.Fatal("candidate of term 2 won with votes from term 1")
	}
	mustStep(t, n, Message{Type: MsgVoteResp, From: 2, To: 1, Term: 2, VoteGranted: true})
	mustStep(t, n, Message{Type: MsgVoteResp, From: 3, To: 1, Term: 2, VoteGranted: true})
	if n.role != RoleLeader {
		t.Fatal("candidate did not win with a majority of current-term votes")
	}
}

func TestVoteResp_DuplicateVoteCountsOnce(t *testing.T) {
	n := newTestNode(t, 1, 5)
	tickUntilCampaign(t, n)
	for range 3 {
		mustStep(t, n, Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, VoteGranted: true})
	}
	if n.role == RoleLeader {
		t.Fatal("duplicated vote from one voter elected a leader")
	}
}

// TestStepDown_OnHigherTerm covers §5.1 and pitfall P13: any message with a
// higher term, including a response, makes a leader or candidate step down.
func TestStepDown_OnHigherTerm(t *testing.T) {
	msgs := []struct {
		name string
		m    Message
	}{
		{"MsgVoteResp", Message{Type: MsgVoteResp, From: 2, To: 1, Term: 7}},
		{"MsgAppResp", Message{Type: MsgAppResp, From: 2, To: 1, Term: 7}},
		{"MsgSnapResp", Message{Type: MsgSnapResp, From: 2, To: 1, Term: 7}},
		{"MsgVote with a stale log", Message{Type: MsgVote, From: 2, To: 1, Term: 7}},
		{"MsgApp", Message{Type: MsgApp, From: 2, To: 1, Term: 7}},
	}
	roles := []struct {
		name string
		make func(t *testing.T) *Node
	}{
		{"leader", func(t *testing.T) *Node {
			n := newTestNode(t, 1, 3)
			tickUntilCampaign(t, n)
			mustStep(t, n, Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1, VoteGranted: true})
			if n.role != RoleLeader {
				t.Fatal("setup: not leader")
			}
			// The leader's no-op already makes the MsgVote's empty log stale.
			if n.log.lastIndex() == 0 {
				t.Fatal("setup: the new leader did not append its no-op")
			}
			return n
		}},
		{"candidate", func(t *testing.T) *Node {
			n := newTestNode(t, 1, 3)
			tickUntilCampaign(t, n)
			n.log.append(Entry{Index: 1, Term: 1})
			return n
		}},
	}
	for _, r := range roles {
		for _, tt := range msgs {
			t.Run(r.name+"/"+tt.name, func(t *testing.T) {
				n := r.make(t)
				mustStep(t, n, tt.m)
				if n.role != RoleFollower || n.term != 7 {
					t.Fatalf("role %v term %d, want follower in term 7", n.role, n.term)
				}
				if tt.m.Type != MsgVote && n.vote != None {
					t.Fatalf("vote = %d, want None in the new term", n.vote)
				}
				wantLead := None
				if tt.m.Type == MsgApp {
					wantLead = 2
				}
				if n.lead != wantLead {
					t.Fatalf("lead = %d, want %d", n.lead, wantLead)
				}
			})
		}
	}
}

func TestStepDown_CandidateOnCurrentTermLeader(t *testing.T) {
	n := newTestNode(t, 1, 3)
	tickUntilCampaign(t, n)
	mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 1})
	if n.role != RoleFollower || n.lead != 2 || n.term != 1 || n.vote != 1 {
		t.Fatalf("role %v lead %d term %d vote %d, want follower of 2 in term 1 keeping its vote", n.role, n.lead, n.term, n.vote)
	}
}

func TestLeader_SendsHeartbeatsEveryHeartbeatTick(t *testing.T) {
	n := newTestNode(t, 1, 3)
	tickUntilCampaign(t, n)
	mustStep(t, n, Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, VoteGranted: true})
	msgs := takeMessages(n)
	apps := 0
	for _, m := range msgs {
		if m.Type == MsgApp {
			apps++
		}
	}
	if apps != 2 {
		t.Fatalf("new leader sent %d MsgApps, want an immediate heartbeat to both peers", apps)
	}
	for range 3 {
		n.Tick()
		msgs := takeMessages(n)
		if len(msgs) != 2 || msgs[0].Type != MsgApp || msgs[0].To != 2 || msgs[1].To != 3 {
			t.Fatalf("heartbeat tick sent %+v, want MsgApp to 2 and 3", msgs)
		}
	}
}

func TestElection_IsolatedLeaderIsReplaced(t *testing.T) {
	nw := newNetwork(t, 3)
	tickUntilCampaign(t, nw.nodes[1])
	nw.settle()
	nw.isolate(1)
	tickUntilCampaign(t, nw.nodes[2])
	nw.settle()
	if nw.nodes[2].role != RoleLeader || nw.nodes[2].term != 2 {
		t.Fatalf("node 2: role %v term %d, want leader of term 2", nw.nodes[2].role, nw.nodes[2].term)
	}
	if nw.nodes[1].role != RoleLeader || nw.nodes[1].term != 1 {
		t.Fatal("isolated old leader should still believe it leads term 1")
	}
	// Healing: the new leader's heartbeat carries term 2 and deposes node 1.
	nw.cut = make(map[[2]ID]bool)
	nw.nodes[2].Tick()
	nw.settle()
	if st := nw.nodes[1].Status(); st.Role != RoleFollower || st.Term != 2 || st.Lead != 2 {
		t.Fatalf("old leader after heal: %+v, want follower of 2 in term 2", st)
	}
}

func TestStep_UnknownMessageTypeIsAnError(t *testing.T) {
	n := newTestNode(t, 1, 3)
	if err := n.Step(Message{Type: 99, From: 2, To: 1}); err == nil {
		t.Fatal("Step accepted an unknown message type")
	}
}
