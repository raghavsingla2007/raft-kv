package raft

import "testing"

// dupCopies is how many copies of one message the duplication tests
// deliver.
const dupCopies = 5

// leaderOf3 returns node 1 as the leader of term 4 of a 3-node cluster with
// log terms 1 1 2 3 3 3 plus its no-op at index 7; its first appends are
// taken, so every peer has the no-op batch in flight, sent at nextIndex 7 (set
// before the no-op was appended).
func leaderOf3(t *testing.T) *Node {
	t.Helper()
	n, err := NewNode(testConfig(1, 3), RestoredState{HardState: HardState{Term: 4}, Entries: logOf(1, 1, 2, 3, 3, 3)})
	if err != nil {
		t.Fatal(err)
	}
	n.vote = 1
	n.becomeLeader()
	takeMessages(n)
	return n
}

// TestLeader_DuplicatedRejectsResendOnce: N copies of one reject send
// exactly one append, whether the reject moves nextIndex back or cannot
// (nextIndex is already matchIndex+1, because the follower lost an entry it
// acknowledged). Before the cap, every copy of a reject that could not move
// nextIndex back sent another append, and with duplication the appends and
// their rejects grew exponentially (the chunk-5 end-to-end FsyncOff storm,
// TestRegression_EndToEndMessageStorm).
func TestLeader_DuplicatedRejectsResendOnce(t *testing.T) {
	tests := []struct {
		name string
		// prepare runs before the rejects; reject is then built from the
		// peer's nextIndex.
		prepare  func(t *testing.T, n *Node)
		reject   func(next uint64) Message
		wantNext uint64
	}{
		{
			name:     "reject that backs up",
			prepare:  func(*testing.T, *Node) {},
			reject:   func(next uint64) Message { return Message{RejectIndex: next - 1, ConflictIndex: 5} },
			wantNext: 5,
		},
		{
			name: "reject that cannot back up (acknowledged entry lost)",
			prepare: func(t *testing.T, n *Node) {
				// The follower acknowledges the no-op: matchIndex 7,
				// nextIndex 8. Then a new entry is proposed, so the
				// resend carries entries, as in the storm.
				mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 7})
				if _, _, err := n.Propose([]byte("x")); err != nil {
					t.Fatal(err)
				}
				takeMessages(n)
			},
			// The follower's log ends at 4: it rejects the probe at 7
			// (= matchIndex) with ConflictIndex 5.
			reject:   func(next uint64) Message { return Message{RejectIndex: next - 1, ConflictIndex: 5} },
			wantNext: 8,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := leaderOf3(t)
			tt.prepare(t, n)
			pr := &n.prs[1]
			rej := tt.reject(pr.next)
			rej.Type, rej.From, rej.To, rej.Term = MsgAppResp, 2, 1, 4
			for range dupCopies {
				mustStep(t, n, rej)
			}
			apps := appsTo(takeMessages(n), 2)
			if len(apps) != 1 {
				t.Fatalf("%d copies of one reject sent %d appends, want exactly 1: %+v", dupCopies, len(apps), apps)
			}
			if pr.next != tt.wantNext || apps[0].PrevLogIndex != tt.wantNext-1 {
				t.Fatalf("nextIndex %d, resend at %d; want nextIndex %d", pr.next, apps[0].PrevLogIndex, tt.wantNext)
			}
		})
	}
}

// TestLeader_RejectOfAnOlderProbeSendsNothing: once a reject moved
// nextIndex back and the leader probed again, a late reject of the earlier
// probe (here the reply to a heartbeat sent before the backup, with other
// conflict information) sends nothing and changes nothing.
func TestLeader_RejectOfAnOlderProbeSendsNothing(t *testing.T) {
	n := leaderOf3(t)
	pr := &n.prs[1]
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, RejectIndex: 6, ConflictIndex: 5})
	if apps := appsTo(takeMessages(n), 2); len(apps) != 1 || pr.next != 5 {
		t.Fatalf("first reject: nextIndex %d, appends %+v; want nextIndex 5 and one append", pr.next, apps)
	}
	before := *pr
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, RejectIndex: 6, ConflictIndex: 6, ConflictTerm: 3})
	if apps := appsTo(takeMessages(n), 2); len(apps) != 0 {
		t.Fatalf("a reject of an older probe sent %+v", apps)
	}
	if *pr != before {
		t.Fatalf("progress %+v -> %+v after a reject of an older probe", before, *pr)
	}
}

// TestDuplicates_NoMessageAmplification: duplicated copies of any message
// never produce more than one outgoing message per copy, and a duplicated
// reply produces at most what its first copy produces. A request is
// answered once per copy (the answers are identical); a reply acts once.
// Together with the cap on resends after a reject, no message can
// multiply in a loop between two nodes, so duplication alone cannot start
// a message storm.
func TestDuplicates_NoMessageAmplification(t *testing.T) {
	tests := []struct {
		name string
		// setup returns the node and the message to duplicate.
		setup func(t *testing.T) (*Node, Message)
		// want is the number of outgoing messages after dupCopies copies.
		want int
	}{
		{"MsgVote: one reply per copy", func(t *testing.T) (*Node, Message) {
			return newTestNode(t, 1, 3), Message{Type: MsgVote, From: 2, To: 1, Term: 1}
		}, dupCopies},
		{"MsgVoteResp grant short of a quorum: nothing", func(t *testing.T) (*Node, Message) {
			n := newTestNode(t, 1, 5)
			tickUntilCampaign(t, n)
			takeMessages(n)
			return n, Message{Type: MsgVoteResp, From: 2, To: 1, Term: n.term, VoteGranted: true}
		}, 0},
		{"MsgVoteResp grant that wins: one append per peer, once", func(t *testing.T) (*Node, Message) {
			n := newTestNode(t, 1, 3)
			tickUntilCampaign(t, n)
			takeMessages(n)
			return n, Message{Type: MsgVoteResp, From: 2, To: 1, Term: n.term, VoteGranted: true}
		}, 2},
		{"MsgApp heartbeat: one reply per copy", func(t *testing.T) (*Node, Message) {
			return newFollower(t, 4, logOf(1, 1, 2)), Message{Type: MsgApp, From: 2, To: 1, Term: 4, PrevLogIndex: 3, PrevLogTerm: 2}
		}, dupCopies},
		{"MsgApp with entries: one reply per copy", func(t *testing.T) (*Node, Message) {
			return newFollower(t, 4, logOf(1, 1, 2)), Message{Type: MsgApp, From: 2, To: 1, Term: 4, PrevLogIndex: 3, PrevLogTerm: 2,
				Entries: []Entry{{Index: 4, Term: 4}, {Index: 5, Term: 4}}}
		}, dupCopies},
		{"MsgApp rejected: one reply per copy", func(t *testing.T) (*Node, Message) {
			return newFollower(t, 4, logOf(1, 1, 2)), Message{Type: MsgApp, From: 2, To: 1, Term: 4, PrevLogIndex: 9, PrevLogTerm: 3}
		}, dupCopies},
		{"MsgApp of an earlier term: one reply per copy", func(t *testing.T) (*Node, Message) {
			return newFollower(t, 4, logOf(1, 1, 2)), Message{Type: MsgApp, From: 2, To: 1, Term: 3, PrevLogIndex: 3, PrevLogTerm: 2}
		}, dupCopies},
		{"MsgAppResp success that ends the batch: the next batch, once", func(t *testing.T) (*Node, Message) {
			n := leaderOf3(t)
			if _, _, err := n.Propose([]byte("x")); err != nil {
				t.Fatal(err)
			}
			takeMessages(n)
			return n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 7}
		}, 1},
		{"MsgAppResp reject: one resend", func(t *testing.T) (*Node, Message) {
			return leaderOf3(t), Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, RejectIndex: 6, ConflictIndex: 5}
		}, 1},
		{"MsgAppResp of an earlier term: nothing", func(t *testing.T) (*Node, Message) {
			return leaderOf3(t), Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, RejectIndex: 6, ConflictIndex: 5}
		}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, m := tt.setup(t)
			for range dupCopies {
				mustStep(t, n, m)
			}
			if got := takeMessages(n); len(got) != tt.want {
				t.Fatalf("%d copies sent %d messages, want %d: %+v", dupCopies, len(got), tt.want, got)
			}
		})
	}
}
