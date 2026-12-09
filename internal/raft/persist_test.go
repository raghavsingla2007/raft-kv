package raft

import (
	"fmt"
	"slices"
	"testing"
)

// durableState models a driver's stable storage in tests: what a node
// would restart from after a crash.
type durableState struct {
	hs   HardState
	snap *Snapshot // nil: none
	ents []Entry   // the entries after snap
}

func (d *durableState) base() (index, term uint64) {
	if d.snap == nil {
		return 0, 0
	}
	return d.snap.Index, d.snap.Term
}

func (d *durableState) lastIndex() uint64 {
	b, _ := d.base()
	return b + uint64(len(d.ents))
}

// persist applies rd's persistence obligations, as a driver does before
// sending rd's messages (§4.2 of the plan, step 1): the hard state, the
// snapshot (keeping the entries after it only if the entry at its index
// matches, Fig. 13), the truncation, the entries.
func (d *durableState) persist(rd Ready) {
	if rd.HardState != nil {
		d.hs = *rd.HardState
	}
	if s := rd.Snapshot; s != nil {
		d.installSnapshot(*s)
	}
	if rd.TruncateFrom != 0 {
		b, _ := d.base()
		if rd.TruncateFrom <= d.lastIndex() {
			d.ents = d.ents[:rd.TruncateFrom-1-b]
		}
	}
	d.ents = append(d.ents, rd.Entries...)
}

func (d *durableState) installSnapshot(s Snapshot) {
	b, _ := d.base()
	if t, ok := d.termAt(s.Index); ok && t == s.Term && s.Index >= b {
		d.ents = slices.Clone(d.ents[s.Index-b:])
	} else {
		d.ents = nil
	}
	d.snap = &s
}

// compact records a snapshot the node took (Node.Compact): the covered
// entries are dropped.
func (d *durableState) compact(s Snapshot) { d.installSnapshot(s) }

func (d *durableState) restored() RestoredState {
	rs := RestoredState{HardState: d.hs, Entries: slices.Clone(d.ents)}
	if d.snap != nil {
		s := *d.snap
		rs.Snapshot = &s
	}
	return rs
}

// termAt returns the term of the durable entry at index i (0 for i = 0),
// including the snapshot's last included entry; ok is false beyond the
// log and inside the compacted prefix.
func (d *durableState) termAt(i uint64) (uint64, bool) {
	b, bt := d.base()
	switch {
	case i == b:
		return bt, true
	case i < b || i > d.lastIndex():
		return 0, false
	}
	return d.ents[i-1-b].Term, true
}

// covers reports whether m may leave given what is durable (§4.5 of the
// plan, persistence rules 1 and 2): its term is durable (P2); a vote request
// or granted vote is durable (P1); and the log positions m announces, sends
// or acknowledges are durable with the same term, not just the same length
// (a follower that truncates at i and writes a new entry at i keeps its
// length). logTerm is the sender's log right after the Ready was taken; it
// gives the term of the entry a success reply acknowledges. A higher
// durable term covers everything of older terms, and a durable entry of
// the vote's own term ends a candidacy (the term has a leader).
func (d *durableState) covers(m Message, logTerm func(uint64) (uint64, bool)) error {
	fail := func(why string) error {
		return fmt.Errorf("%v %d->%d term %d sent with durable %+v, last index %d: %s", m.Type, m.From, m.To, m.Term, d.hs, d.lastIndex(), why)
	}
	b, _ := d.base()
	at := func(i, term uint64) bool {
		if i < b {
			return true // covered by the durable snapshot: committed
		}
		got, ok := d.termAt(i)
		return ok && got == term
	}
	switch {
	case d.hs.Term < m.Term:
		return fail("term not durable (P2)")
	case d.hs.Term > m.Term:
		return nil
	case m.Type == MsgVote && d.hs.Vote != m.From:
		return fail("self-vote not durable (P1)")
	case m.Type == MsgVote && len(d.ents) > 0 && d.ents[len(d.ents)-1].Term == m.Term:
		return nil // candidacy over
	case m.Type == MsgVote && !at(m.LastLogIndex, m.LastLogTerm):
		return fail("announced last log position not durable")
	case m.Type == MsgVoteResp && m.VoteGranted && d.hs.Vote != m.To:
		return fail("granted vote not durable (P1)")
	case m.Type == MsgApp:
		if !at(m.PrevLogIndex, m.PrevLogTerm) {
			return fail("prevLog position not durable")
		}
		for _, e := range m.Entries {
			if !at(e.Index, e.Term) {
				return fail("sent entries not durable")
			}
		}
	case m.Type == MsgAppResp && m.Success, m.Type == MsgSnapResp && m.MatchIndex > 0:
		want, ok := logTerm(m.MatchIndex)
		if m.MatchIndex >= b && (!ok || !at(m.MatchIndex, want)) {
			return fail("acknowledged entries not durable")
		}
	case m.Type == MsgSnap:
		if b < m.Snapshot.Index && !at(m.Snapshot.Index, m.Snapshot.Term) {
			return fail("sent snapshot not durable")
		}
	}
	return nil
}

func TestPersist_DurableStateCoversCatchesViolations(t *testing.T) {
	d := &durableState{hs: HardState{Term: 3, Vote: 2}, ents: logOf(1, 1, 2)}
	// The sender's in-memory log: entry 3 was replaced in term 3.
	mem := func(i uint64) (uint64, bool) { return []uint64{0, 1, 1, 3, 3}[i], i <= 4 }
	tests := []struct {
		name string
		m    Message
		ok   bool
	}{
		{"term not durable", Message{Type: MsgApp, From: 1, Term: 4}, false},
		{"self-vote not durable", Message{Type: MsgVote, From: 1, Term: 3}, false},
		{"grant not durable", Message{Type: MsgVoteResp, From: 1, To: 3, Term: 3, VoteGranted: true}, false},
		{"entries not durable", Message{Type: MsgApp, From: 1, Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, Entries: []Entry{{Index: 4, Term: 3}}}, false},
		{"ack not durable", Message{Type: MsgAppResp, From: 1, Term: 3, Success: true, MatchIndex: 4}, false},
		{"ack of a replaced entry at the same length", Message{Type: MsgAppResp, From: 1, Term: 3, Success: true, MatchIndex: 3}, false},
		{"vote request announcing a position not durable", Message{Type: MsgVote, From: 2, Term: 3, LastLogIndex: 3, LastLogTerm: 1}, false},
		{"vote request announcing the durable position", Message{Type: MsgVote, From: 2, Term: 3, LastLogIndex: 3, LastLogTerm: 2}, true},
		{"grant durable", Message{Type: MsgVoteResp, From: 1, To: 2, Term: 3, VoteGranted: true}, true},
		{"ack durable", Message{Type: MsgAppResp, From: 1, Term: 3, Success: true, MatchIndex: 2}, true},
		{"older term covered", Message{Type: MsgVote, From: 1, Term: 2}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := d.covers(tt.m, mem); (err == nil) != tt.ok {
				t.Fatalf("covers = %v, want ok=%v", err, tt.ok)
			}
		})
	}
}

// restartFrom builds node id of a 3-node cluster from durable state, as a
// driver does after a crash.
func restartFrom(t *testing.T, id ID, d *durableState) *Node {
	t.Helper()
	n, err := NewNode(testConfig(id, 3), d.restored())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// cycle persists the node's next Ready into d, checks that every message
// is covered by it, and returns the messages.
func cycle(t *testing.T, n *Node, d *durableState) []Message {
	t.Helper()
	rd := n.Ready()
	d.persist(rd)
	for _, m := range rd.Messages {
		if err := d.covers(m, n.LogTerm); err != nil {
			t.Fatal(err)
		}
	}
	n.Advance(rd)
	return rd.Messages
}

// TestPersist_VoteIsDurableBeforeTheGrantLeaves covers pitfall P1. The vote
// and the grant share a Ready, so: if the node crashes before that Ready is
// durable, the grant never left and the node may legally vote again; once
// it is durable, a restarted node refuses a second candidate in that term.
func TestPersist_VoteIsDurableBeforeTheGrantLeaves(t *testing.T) {
	voteReq := func(from ID) Message { return Message{Type: MsgVote, From: from, To: 1, Term: 1} }

	t.Run("crash before the Ready is durable", func(t *testing.T) {
		d := &durableState{}
		n := restartFrom(t, 1, d)
		mustStep(t, n, voteReq(2))
		rd := n.Ready()
		if len(rd.Messages) != 1 || !rd.Messages[0].VoteGranted || rd.HardState == nil || rd.HardState.Vote != 2 {
			t.Fatalf("Ready = %+v, want the grant together with HardState{Term: 1, Vote: 2}", rd)
		}
		// Crash: rd is lost, nothing was persisted or sent.
		n = restartFrom(t, 1, d)
		mustStep(t, n, voteReq(3))
		if msgs := cycle(t, n, d); len(msgs) != 1 || !msgs[0].VoteGranted {
			t.Fatalf("after losing the unsent grant: %+v, want a grant to 3", msgs)
		}
	})

	t.Run("crash after the Ready is durable", func(t *testing.T) {
		d := &durableState{}
		n := restartFrom(t, 1, d)
		mustStep(t, n, voteReq(2))
		if msgs := cycle(t, n, d); len(msgs) != 1 || !msgs[0].VoteGranted {
			t.Fatalf("replies = %+v, want a grant to 2", msgs)
		}
		n = restartFrom(t, 1, d)
		if st := n.Status(); st.Term != 1 || st.Vote != 2 {
			t.Fatalf("restarted with term %d vote %d, want 1 and 2", st.Term, st.Vote)
		}
		mustStep(t, n, voteReq(3))
		if msgs := cycle(t, n, d); len(msgs) != 1 || msgs[0].VoteGranted {
			t.Fatalf("restarted node answered %+v to a second candidate in term 1, want a rejection (P1)", msgs)
		}
	})
}

// TestPersist_TermIsDurableBeforeMessagesCarryIt covers pitfall P2: every
// message that carries a new term shares its Ready with that term, so a
// restarted node never goes back to a term below one it sent.
func TestPersist_TermIsDurableBeforeMessagesCarryIt(t *testing.T) {
	tests := []struct {
		name  string
		drive func(t *testing.T, n *Node) // makes the node send in a new term
		term  uint64
	}{
		{"candidate's vote requests", func(t *testing.T, n *Node) { tickUntilCampaign(t, n) }, 3},
		{"reply to a higher-term append", func(t *testing.T, n *Node) {
			mustStep(t, n, Message{Type: MsgApp, From: 2, To: 1, Term: 5})
		}, 5},
		{"rejection of a higher-term vote request", func(t *testing.T, n *Node) {
			mustStep(t, n, Message{Type: MsgVote, From: 2, To: 1, Term: 7})
		}, 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A log of term 2 makes the term-7 vote request stale.
			d := &durableState{hs: HardState{Term: 2}, ents: logOf(1, 2)}
			n := restartFrom(t, 1, d)
			tt.drive(t, n)
			rd := n.Ready()
			if rd.HardState == nil || rd.HardState.Term != tt.term {
				t.Fatalf("Ready.HardState = %v, want term %d with the messages", rd.HardState, tt.term)
			}
			for _, m := range rd.Messages {
				if m.Term != tt.term {
					t.Fatalf("message %+v, want term %d", m, tt.term)
				}
			}
			// Crash before the Ready is durable: the term is lost, but so
			// are the messages that carried it.
			if st := restartFrom(t, 1, d).Status(); st.Term != 2 {
				t.Fatalf("restart before persisting: term %d, want 2", st.Term)
			}
			// Crash after it is durable: the term survives.
			d.persist(rd)
			for _, m := range rd.Messages {
				if err := d.covers(m, n.log.term); err != nil {
					t.Fatal(err)
				}
			}
			n = restartFrom(t, 1, d)
			if st := n.Status(); st.Term != tt.term {
				t.Fatalf("restart after persisting: term %d, want %d", st.Term, tt.term)
			}
			// The restarted node rejects a leader of the term just below.
			mustStep(t, n, Message{Type: MsgApp, From: 3, To: 1, Term: tt.term - 1})
			if msgs := cycle(t, n, d); len(msgs) != 1 || msgs[0].Success || msgs[0].Term != tt.term {
				t.Fatalf("replies %+v, want a rejection carrying term %d", msgs, tt.term)
			}
		})
	}
}

// TestPersist_MessagesNeverOutrunTheirReady drives a 5-node network through
// elections, replication, partitions and restarts. The network persists
// every Ready into a model of stable storage and checks every message
// against it before delivery (P1, P2 and the ack rule), so this test fails
// if the core ever puts a message in an earlier Ready than the state it
// depends on.
func TestPersist_MessagesNeverOutrunTheirReady(t *testing.T) {
	nw := newNetwork(t, 5)
	for round := range 6 {
		lead := nw.ids[round%5]
		nw.heal()
		tickUntilCampaign(t, nw.nodes[lead])
		nw.settle()
		for i := range 5 {
			if _, _, err := nw.nodes[lead].Propose([]byte{byte(round), byte(i)}); err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
		nw.settle()
		// Partition the leader away with one follower, propose on both
		// sides, and restart a node from its durable state.
		other := nw.ids[(round+1)%5]
		for _, a := range []ID{lead, other} {
			for _, b := range nw.ids {
				if b != lead && b != other {
					nw.cut[[2]ID{a, b}], nw.cut[[2]ID{b, a}] = true, true
				}
			}
		}
		if _, _, err := nw.nodes[lead].Propose([]byte("minority")); err != nil {
			t.Fatal(err)
		}
		nw.settle()
		nw.restart(other)
		nw.restart(nw.ids[(round+3)%5])
		nw.settle()
	}
	// Node 1 leads the last round; node 2 takes over after the heal.
	nw.heal()
	tickUntilCampaign(t, nw.nodes[2])
	nw.settle()
	nw.nodes[2].Tick()
	nw.settle()
	if nw.nodes[2].role != RoleLeader {
		t.Fatal("node 2 did not become leader after the heal")
	}
	for _, id := range nw.ids {
		if !sameLog(nw.nodes[id], nw.nodes[2]) {
			t.Fatalf("node %d log %v, want leader's %v", id, termsOf(nw.nodes[id]), termsOf(nw.nodes[2]))
		}
	}
	if nw.checked < 200 {
		t.Fatalf("only %d messages were checked against durable state", nw.checked)
	}
}
