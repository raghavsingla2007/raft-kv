package raft

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

// testConfig returns a valid config for node id in a cluster of n nodes
// (IDs 1..n) with a fixed-seed Rand.
func testConfig(id ID, n int) Config {
	peers := make([]ID, n)
	for i := range peers {
		peers[i] = ID(i + 1)
	}
	return Config{
		ID:             id,
		Peers:          peers,
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Rand:           rand.New(rand.NewPCG(uint64(id), 42)),
	}
}

func newTestNode(t *testing.T, id ID, n int) *Node {
	t.Helper()
	nd, err := NewNode(testConfig(id, n), RestoredState{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	return nd
}

// forceLeader makes a node the leader of term directly, for tests that do
// not depend on elections. Its first appends are dropped.
func forceLeader(n *Node, term uint64) {
	n.term = term
	n.vote = n.id
	n.becomeLeader()
	n.msgs = nil
	for i := range n.prs {
		n.prs[i].inflight = false
	}
}

func TestNewNode_ValidatesConfig(t *testing.T) {
	valid := testConfig(1, 3)
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"zero ID", func(c *Config) { c.ID = None }},
		{"empty peers", func(c *Config) { c.Peers = nil }},
		{"ID not in peers", func(c *Config) { c.ID = 9 }},
		{"duplicate peer", func(c *Config) { c.Peers = []ID{1, 2, 2} }},
		{"None in peers", func(c *Config) { c.Peers = []ID{0, 1, 2} }},
		{"zero heartbeat", func(c *Config) { c.HeartbeatTicks = 0 }},
		{"election not above heartbeat", func(c *Config) { c.ElectionTicks = 1 }},
		{"negative max entries", func(c *Config) { c.MaxEntriesPerMsg = -1 }},
		{"negative resend ticks", func(c *Config) { c.ResendTicks = -1 }},
		{"nil rand", func(c *Config) { c.Rand = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			cfg.Peers = slices.Clone(valid.Peers)
			tt.mutate(&cfg)
			if _, err := NewNode(cfg, RestoredState{}); err == nil {
				t.Fatal("NewNode accepted an invalid config")
			}
		})
	}
	if _, err := NewNode(valid, RestoredState{}); err != nil {
		t.Fatalf("NewNode rejected a valid config: %v", err)
	}
}

func TestNewNode_SortsPeers(t *testing.T) {
	cfg := testConfig(2, 3)
	cfg.Peers = []ID{3, 1, 2}
	n, err := NewNode(cfg, RestoredState{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(n.peers, []ID{1, 2, 3}) {
		t.Fatalf("peers = %v, want sorted [1 2 3]", n.peers)
	}
	if cfg.Peers[0] != 3 {
		t.Fatal("NewNode modified the caller's Peers slice")
	}
}

func TestNewNode_RestoresDurableState(t *testing.T) {
	rs := RestoredState{
		HardState: HardState{Term: 5, Vote: 2},
		Entries: []Entry{
			{Index: 1, Term: 1},
			{Index: 2, Term: 3},
			{Index: 3, Term: 5},
		},
	}
	n, err := NewNode(testConfig(1, 3), rs)
	if err != nil {
		t.Fatal(err)
	}
	st := n.Status()
	want := Status{ID: 1, Role: RoleFollower, Term: 5, Vote: 2, LastIndex: 3, LastTerm: 5}
	if st != want {
		t.Fatalf("status = %+v, want %+v", st, want)
	}
	if n.HasReady() {
		t.Fatal("a freshly restored node must have nothing to persist or send")
	}
}

func TestNewNode_RejectsInconsistentDurableState(t *testing.T) {
	tests := []struct {
		name string
		rs   RestoredState
	}{
		{"index gap", RestoredState{HardState: HardState{Term: 1}, Entries: []Entry{{Index: 1, Term: 1}, {Index: 3, Term: 1}}}},
		{"log does not start at 1", RestoredState{HardState: HardState{Term: 1}, Entries: []Entry{{Index: 2, Term: 1}}}},
		{"decreasing terms", RestoredState{HardState: HardState{Term: 3}, Entries: []Entry{{Index: 1, Term: 3}, {Index: 2, Term: 2}}}},
		{"log term above currentTerm", RestoredState{HardState: HardState{Term: 1}, Entries: []Entry{{Index: 1, Term: 2}}}},
		{"vote for unknown node", RestoredState{HardState: HardState{Term: 1, Vote: 9}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewNode(testConfig(1, 3), tt.rs); err == nil {
				t.Fatal("NewNode accepted inconsistent durable state")
			}
		})
	}
}

func TestPropose_NotLeaderReturnsHint(t *testing.T) {
	n := newTestNode(t, 1, 3)
	_, _, err := n.Propose([]byte("x"))
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.LeaderHint != None {
		t.Fatalf("err = %v, want NotLeaderError with no hint", err)
	}
	n.lead = 3
	_, _, err = n.Propose([]byte("x"))
	if !errors.As(err, &nle) || nle.LeaderHint != 3 {
		t.Fatalf("err = %v, want NotLeaderError with hint 3", err)
	}
}

func TestPropose_CopiesCommand(t *testing.T) {
	n := newTestNode(t, 1, 3)
	forceLeader(n, 1)
	cmd := []byte("abc")
	idx, term, err := n.Propose(cmd)
	// Index 1 holds the leader's no-op (§8).
	if err != nil || idx != 2 || term != 1 {
		t.Fatalf("Propose = (%d, %d, %v), want (2, 1, nil)", idx, term, err)
	}
	cmd[0] = 'z'
	if got := string(n.log.entries[idx-1].Data); got != "abc" {
		t.Fatalf("entry data = %q; Propose must copy the command", got)
	}
}

func TestReady_OneOutstandingAtATime(t *testing.T) {
	n := newTestNode(t, 1, 3)
	forceLeader(n, 2)
	if _, _, err := n.Propose([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if !n.HasReady() {
		t.Fatal("HasReady = false after a proposal")
	}
	rd := n.Ready()
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 2, Vote: 1}) {
		t.Fatalf("HardState = %v, want {2 1}", rd.HardState)
	}
	// The leader's no-op (§8) and the proposal.
	if len(rd.Entries) != 2 || rd.Entries[0].Type != EntryNoop || rd.Entries[1].Index != 2 {
		t.Fatalf("Entries = %v, want the no-op at 1 and the proposal at 2", rd.Entries)
	}

	// While the Ready is outstanding, new work accumulates but no new Ready
	// is emitted.
	if _, _, err := n.Propose([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if n.HasReady() {
		t.Fatal("HasReady = true while a Ready is outstanding")
	}
	if rd2 := n.Ready(); !rd2.IsEmpty() {
		t.Fatalf("Ready while outstanding = %+v, want empty", rd2)
	}

	n.Advance(rd)
	if !n.HasReady() {
		t.Fatal("HasReady = false after Advance with new work pending")
	}
	rd = n.Ready()
	if rd.HardState != nil {
		t.Fatalf("HardState = %v, want nil (unchanged)", rd.HardState)
	}
	if len(rd.Entries) != 1 || rd.Entries[0].Index != 3 {
		t.Fatalf("Entries = %v, want only entry 3", rd.Entries)
	}
	n.Advance(rd)
	if n.HasReady() {
		t.Fatal("HasReady = true with nothing left to do")
	}
}

func TestReady_EmptyWhenNothingToDo(t *testing.T) {
	n := newTestNode(t, 1, 3)
	if n.HasReady() {
		t.Fatal("HasReady = true on a fresh node")
	}
	if rd := n.Ready(); !rd.IsEmpty() {
		t.Fatalf("Ready = %+v, want empty", rd)
	}
	// An empty Ready is not outstanding, so Advance would be a driver bug.
	defer func() {
		if recover() == nil {
			t.Fatal("Advance without an outstanding Ready did not panic")
		}
	}()
	n.Advance(Ready{})
}

func TestReady_MustPersist(t *testing.T) {
	hs := HardState{Term: 1}
	tests := []struct {
		name string
		rd   Ready
		want bool
	}{
		{"empty", Ready{}, false},
		{"messages only", Ready{Messages: []Message{{Type: MsgApp}}}, false},
		{"committed only", Ready{CommittedEntries: []Entry{{Index: 1}}}, false},
		{"hard state", Ready{HardState: &hs}, true},
		{"truncate", Ready{TruncateFrom: 3}, true},
		{"entries", Ready{Entries: []Entry{{Index: 1}}}, true},
		{"snapshot", Ready{Snapshot: &Snapshot{Index: 1}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.rd.MustPersist(); got != tt.want {
				t.Fatalf("MustPersist = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestReady_TruncationWhileOutstandingIsPersisted(t *testing.T) {
	n := newTestNode(t, 1, 3)
	forceLeader(n, 1)
	for range 3 {
		if _, _, err := n.Propose(nil); err != nil {
			t.Fatal(err)
		}
	}
	rd := n.Ready() // entries 1..3 handed to the driver, not yet durable

	// While the Ready is outstanding, the log loses entries 2..3 and gets a
	// different entry 2 (as a follower would on a conflicting MsgApp).
	n.log.truncateFrom(2)
	n.log.append(Entry{Index: 2, Term: 2})

	n.Advance(rd) // the driver persisted the old entries 1..3
	if n.log.stableTo != 1 {
		t.Fatalf("stableTo = %d, want 1 (entries 2..3 of the Ready were replaced)", n.log.stableTo)
	}
	rd = n.Ready()
	if rd.TruncateFrom != 2 {
		t.Fatalf("TruncateFrom = %d, want 2: the driver holds stale entries 2..3", rd.TruncateFrom)
	}
	if len(rd.Entries) != 1 || rd.Entries[0].Index != 2 || rd.Entries[0].Term != 2 {
		t.Fatalf("Entries = %v, want the replacement entry 2", rd.Entries)
	}
	n.Advance(rd)
	if n.log.stableTo != 2 || n.HasReady() {
		t.Fatalf("stableTo = %d, HasReady = %v; want 2, false", n.log.stableTo, n.HasReady())
	}
}

func TestReady_TruncationOfUnhandedEntriesNeedsNoTruncate(t *testing.T) {
	n := newTestNode(t, 1, 3)
	forceLeader(n, 1)
	for range 3 {
		if _, _, err := n.Propose(nil); err != nil {
			t.Fatal(err)
		}
	}
	n.log.truncateFrom(2) // entries 2..3 never left the node
	rd := n.Ready()
	if rd.TruncateFrom != 0 || len(rd.Entries) != 1 {
		t.Fatalf("Ready = %+v, want only entry 1 and no truncation", rd)
	}
}

func TestStep_RejectsMisaddressedMessages(t *testing.T) {
	n := newTestNode(t, 1, 3)
	tests := []struct {
		name string
		m    Message
	}{
		{"wrong recipient", Message{Type: MsgVote, From: 2, To: 3}},
		{"from itself", Message{Type: MsgVote, From: 1, To: 1}},
		{"unknown sender", Message{Type: MsgVote, From: 9, To: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := n.Step(tt.m); err == nil {
				t.Fatal("Step accepted a misaddressed message")
			}
		})
	}
}

func TestEntries_ReturnsACopyOfTheRange(t *testing.T) {
	n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 2}, Entries: logOf(1, 1, 2)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := n.Entries(2, 4)
	if err != nil || len(got) != 2 || got[0].Index != 2 || got[1].Term != 2 {
		t.Fatalf("Entries(2, 4) = %v, %v; want entries 2..3", got, err)
	}
	got[0].Term = 9
	if n.log.entries[1].Term != 1 {
		t.Fatal("Entries returned a slice aliasing the log")
	}
	if got, err := n.Entries(4, 4); err != nil || len(got) != 0 {
		t.Fatalf("Entries(4, 4) = %v, %v; want empty", got, err)
	}
	for _, r := range [][2]uint64{{0, 2}, {2, 5}, {3, 2}} {
		if _, err := n.Entries(r[0], r[1]); err == nil {
			t.Fatalf("Entries(%d, %d) accepted a range outside the log", r[0], r[1])
		}
	}
}
