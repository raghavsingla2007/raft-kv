//go:build raftbugs

package raft

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Tests of the raftbugs build (docs/PLAN.md §7.6): each knob changes the
// core's behaviour exactly as documented on Bugs, and the two knobs the
// generic chaos profiles catch only rarely (CommitOldTerm, AcceptStaleReplies)
// are caught by tailored scripted scenarios, named as such.

// buggyNode returns node id of an n-node cluster with the given bugs,
// restored from rs.
func buggyNode(t *testing.T, id ID, n int, bugs Bugs, rs RestoredState) *Node {
	t.Helper()
	cfg := testConfig(id, n)
	cfg.Bugs = bugs
	nd, err := NewNode(cfg, rs)
	if err != nil {
		t.Fatal(err)
	}
	return nd
}

// TestBugs_PersistKnobsHideStateFromTheDriver: with SkipVotePersist the
// Ready carries no vote, with SkipTermPersist no term (P1, P2).
func TestBugs_PersistKnobsHideStateFromTheDriver(t *testing.T) {
	tests := []struct {
		name string
		bugs Bugs
		want HardState
	}{
		{"none", Bugs{}, HardState{Term: 1, Vote: 1}},
		{"SkipVotePersist", Bugs{SkipVotePersist: true}, HardState{Term: 1, Vote: None}},
		{"SkipTermPersist", Bugs{SkipTermPersist: true}, HardState{Term: 0, Vote: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := buggyNode(t, 1, 3, tt.bugs, RestoredState{})
			tickUntilCampaign(t, n)
			rd := n.Ready()
			if rd.HardState == nil || *rd.HardState != tt.want {
				t.Fatalf("Ready.HardState = %v, want %v", rd.HardState, tt.want)
			}
			if n.term != 1 || n.vote != 1 {
				t.Fatalf("in memory: term %d vote %d, want 1 and 1", n.term, n.vote)
			}
		})
	}
}

// TestBugs_NaiveUpToDateGrantsALongerOlderLog: the voter's log ends at
// (2, t3); a candidate whose log ends at (3, t2) is longer but older. The
// §5.4.1 rule refuses it; NaiveUpToDate grants it (P4).
func TestBugs_NaiveUpToDateGrantsALongerOlderLog(t *testing.T) {
	for _, naive := range []bool{false, true} {
		n := buggyNode(t, 1, 3, Bugs{NaiveUpToDate: naive}, RestoredState{HardState: HardState{Term: 3}, Entries: logOf(1, 3)})
		r := voteReply(t, n, Message{Type: MsgVote, From: 2, To: 1, Term: 4, LastLogIndex: 3, LastLogTerm: 2})
		if r.VoteGranted != naive {
			t.Fatalf("NaiveUpToDate=%v: granted %v", naive, r.VoteGranted)
		}
	}
}

// TestBugs_AlwaysTruncateDropsMatchingEntries: deliver AE(1..3) after the
// follower holds 1..5 of the same term. Fig. 2 keeps 4 and 5; AlwaysTruncate
// drops them (P8).
func TestBugs_AlwaysTruncateDropsMatchingEntries(t *testing.T) {
	for _, always := range []bool{false, true} {
		n := buggyNode(t, 1, 3, Bugs{AlwaysTruncate: always}, RestoredState{HardState: HardState{Term: 1}, Entries: logOf(1, 1, 1, 1, 1)})
		r := appReply(t, n, Message{From: 2, Term: 1, PrevLogIndex: 0, PrevLogTerm: 0, Entries: logOf(1, 1, 1)})
		want := uint64(5)
		if always {
			want = 3
		}
		if !r.Success || n.log.lastIndex() != want {
			t.Fatalf("AlwaysTruncate=%v: success %v, last index %d, want %d", always, r.Success, n.log.lastIndex(), want)
		}
	}
}

// TestBugs_CommitOldTermCountsReplicasOfAnOldEntry: a leader of term 2
// whose log is [(1, t1)] plus its no-op learns that a majority holds index
// 1. Only CommitOldTerm commits it before the no-op is acknowledged (P3).
func TestBugs_CommitOldTermCountsReplicasOfAnOldEntry(t *testing.T) {
	for _, bug := range []bool{false, true} {
		n := buggyNode(t, 1, 3, Bugs{CommitOldTerm: bug}, RestoredState{HardState: HardState{Term: 1}, Entries: logOf(1)})
		forceLeader(n, 2)
		n.Advance(n.Ready()) // the no-op is durable: the leader's own match is 2
		mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Success: true, MatchIndex: 1})
		want := uint64(0)
		if bug {
			want = 1
		}
		if n.commit != want {
			t.Fatalf("CommitOldTerm=%v: commit %d, want %d", bug, n.commit, want)
		}
	}
}

// TestBugs_AcceptStaleRepliesMovesMatchBackwards: a reordered success
// reply with a lower MatchIndex is ignored by Fig. 2; AcceptStaleReplies
// lets it move matchIndex back (P7).
func TestBugs_AcceptStaleRepliesMovesMatchBackwards(t *testing.T) {
	for _, bug := range []bool{false, true} {
		n := buggyNode(t, 1, 3, Bugs{AcceptStaleReplies: bug}, RestoredState{HardState: HardState{Term: 1}, Entries: logOf(1, 1, 1)})
		forceLeader(n, 2)
		mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Success: true, MatchIndex: 4})
		mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Success: true, MatchIndex: 2})
		i, _ := n.peerIndex(2)
		want := uint64(4)
		if bug {
			want = 2
		}
		if n.prs[i].match != want {
			t.Fatalf("AcceptStaleReplies=%v: match %d, want %d", bug, n.prs[i].match, want)
		}
	}
}

// TestHarnessCatches_TailoredFigure8_CommitOldTerm is a TAILORED scenario,
// not generic chaos: the scripted Figure 8 of TestFigure8, run with
// CommitOldTerm (P3). S1, leader of term 3, commits X = (2, t1) by counting
// replicas, applies it and tells S2-S4; S5 then wins term 4 without X, and
// its append makes a follower truncate the committed X, which the core's
// own assertion stops (a committed entry would be lost: Leader
// Completeness). The generic chaos profiles catch this knob only rarely
// (docs/PLAN.md §7.6): the leader's no-op travels in the same batch as the
// old entries it replicates, so they commit with it.
func TestHarnessCatches_TailoredFigure8_CommitOldTerm(t *testing.T) {
	nw := figure8ToC(t, func(c *Config) { c.Bugs.CommitOldTerm = true })
	s := nw.nodes
	if s[1].commit < 2 {
		t.Fatalf("S1 commit %d: CommitOldTerm did not commit X", s[1].commit)
	}
	if got := pairsOf(nw.applied[1]); !slices.Contains(got, [2]uint64{2, 1}) {
		t.Fatalf("S1 applied %v, want X = (2, t1) among them", got)
	}
	caught := func() (msg string) {
		defer func() {
			if r := recover(); r != nil {
				msg = fmt.Sprint(r)
			}
		}()
		figure8D(t, nw)
		return ""
	}()
	if !strings.Contains(caught, "would truncate committed entry 2") {
		t.Fatalf("S5's overwrite of X was not stopped: %q", caught)
	}
	if s[5].role != RoleLeader || s[5].term != 4 {
		t.Fatalf("S5 %v in term %d, want the leader of term 4", s[5].role, s[5].term)
	}
	if term, _ := s[5].log.term(2); term != 2 {
		t.Fatalf("S5 holds term %d at index 2, want its own (2, t2)", term)
	}
	t.Logf("caught: S1 applied X = (2, t1), S5 leads term 4 without it, and a follower stopped with %q", caught)
}

// TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies is a TAILORED
// scenario, not generic chaos: with AcceptStaleReplies (P7) a candidate
// counts a vote granted in an earlier term. S1 campaigns in term 1 and S2's
// grant is delayed; S1 campaigns again in term 2 and the term-1 grant
// arrives. S1 counts it and leads term 2 without S2 having voted in term 2;
// S2 then wins term 2 with S3's vote: two leaders in one term (Election
// Safety). Without the knob the stale grant is dropped.
func TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies(t *testing.T) {
	for _, bug := range []bool{false, true} {
		nw := newNetworkFrom(t, 3, nil, func(c *Config) { c.Bugs.AcceptStaleReplies = bug })
		s := nw.nodes
		var delayed []Message
		nw.filter = func(m Message) (Message, bool) {
			if m.Type == MsgVoteResp && m.From == 2 && m.To == 1 && m.Term == 1 {
				delayed = append(delayed, m)
				return m, false
			}
			return m, true
		}
		nw.cut[[2]ID{1, 3}] = true
		tickUntilCampaign(t, s[1]) // term 1: S2 grants, the grant is delayed
		nw.settle()
		if len(delayed) != 1 || s[1].role != RoleCandidate {
			t.Fatalf("bug=%v: delayed %d grants, S1 %v; want one delayed grant and a candidate", bug, len(delayed), s[1].role)
		}
		nw.isolate(1)
		tickUntilCampaign(t, s[1]) // term 2: nobody hears S1
		nw.settle()
		mustStep(t, s[1], delayed[0]) // the term-1 grant arrives
		nw.settle()
		tickUntilCampaign(t, s[2]) // term 2: S3 grants S2
		nw.settle()
		if s[2].role != RoleLeader || s[2].term != 2 {
			t.Fatalf("bug=%v: S2 %v in term %d, want the leader of term 2", bug, s[2].role, s[2].term)
		}
		both := s[1].role == RoleLeader && s[1].term == 2
		if both != bug {
			t.Fatalf("bug=%v: S1 %v in term %d; two leaders of term 2 = %v", bug, s[1].role, s[1].term, both)
		}
	}
	t.Logf("caught: with the knob S1 and S2 both lead term 2 (Election Safety)")
}

// buggyLeaderOf3 is leaderOf3 with bugs: node 1 leads term 4 of a 3-node
// cluster, its no-op at index 7 not yet committed.
func buggyLeaderOf3(t *testing.T, bugs Bugs) *Node {
	t.Helper()
	n := buggyNode(t, 1, 3, bugs, RestoredState{HardState: HardState{Term: 4}, Entries: logOf(1, 1, 2, 3, 3, 3)})
	n.vote = 1
	n.becomeLeader()
	takeMessages(n)
	return n
}

// TestBugs_ReadIndexBeforeNoop: ReadIndex proceeds before the leader has
// committed its no-op, with a readIndex (here 0) that may miss what an
// earlier leader committed (P17).
func TestBugs_ReadIndexBeforeNoop(t *testing.T) {
	n := buggyLeaderOf3(t, Bugs{ReadIndexBeforeNoop: true})
	if err := n.ReadIndex(1); err != nil {
		t.Fatalf("ReadIndex before the no-op commits: %v, want it accepted with the knob", err)
	}
	_, apps := readReady(n)
	mustStep(t, n, ack(2, 4, apps[0].Context))
	if rs, _ := readReady(n); !slices.Equal(rs, []ReadState{{1, 0}}) {
		t.Fatalf("ReadStates %+v, want request 1 at the stale commit index 0", rs)
	}
}

// TestBugs_ReadIndexSkipQuorum: a read is confirmed at once, without the
// heartbeat round, so a deposed leader would serve its stale state (P16 on
// the ReadIndex path).
func TestBugs_ReadIndexSkipQuorum(t *testing.T) {
	n := buggyLeaderOf3(t, Bugs{ReadIndexSkipQuorum: true})
	mustStep(t, n, Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, MatchIndex: 7})
	takeMessages(n)
	if err := n.ReadIndex(3); err != nil {
		t.Fatal(err)
	}
	if rs, apps := readReady(n); !slices.Equal(rs, []ReadState{{3, 7}}) || len(apps) != 0 {
		t.Fatalf("ReadStates %+v, heartbeats %+v; want request 3 confirmed without a round", rs, apps)
	}
}

// TestHarnessCatches_TailoredNewLeader_ReadIndexBeforeNoop is a tailored
// scripted scenario (not the generic chaos profile) for P17: leader 1 of
// term 2 commits entry 2 with node 2's acknowledgment and answers its
// client, but crashes before node 2 learns the new commit index. Node 2
// wins term 3. Before its no-op commits, its commit index is still 1, so
// a ReadIndex read there would miss the acknowledged entry 2. Correct code
// refuses (ErrNoCommitInTerm) until the no-op commits and then reads at
// index 3 >= 2; with ReadIndexBeforeNoop the read is confirmed at index 1.
func TestHarnessCatches_TailoredNewLeader_ReadIndexBeforeNoop(t *testing.T) {
	for _, knob := range []bool{false, true} {
		t.Run(fmt.Sprintf("knob=%v", knob), func(t *testing.T) {
			nw := newNetworkFrom(t, 3, nil, func(c *Config) { c.Bugs.ReadIndexBeforeNoop = knob })
			n1 := nw.nodes[1]
			tickUntilCampaign(t, n1)
			nw.settle() // node 1 leads term 1 and commits its no-op (index 1) everywhere
			// Node 3 is cut off; node 1 replicates entry 2 to node 2 and
			// commits it, but node 2 never hears the new commit index.
			nw.isolate(3)
			nw.filter = func(m Message) (Message, bool) {
				if m.From == 1 && m.To == 2 && m.Type == MsgApp && m.LeaderCommit >= 2 {
					return m, false
				}
				return m, true
			}
			if _, _, err := n1.Propose([]byte("acknowledged write")); err != nil {
				t.Fatal(err)
			}
			nw.settle()
			if n1.commit != 2 || nw.nodes[2].commit != 1 || nw.nodes[2].log.lastIndex() != 2 {
				t.Fatalf("setup: node 1 commit %d, node 2 commit %d last %d", n1.commit, nw.nodes[2].commit, nw.nodes[2].log.lastIndex())
			}
			// Node 1 crashes; node 2 wins with node 3's vote.
			nw.heal()
			nw.isolate(1)
			n2 := nw.nodes[2]
			nw.filter = func(m Message) (Message, bool) {
				// Hold back node 3's acknowledgments of appends that carry
				// no read context: the no-op stays uncommitted while the
				// read arrives, but the read's heartbeat round (which
				// acknowledges only index 2) gets through.
				return m, !(m.From == 3 && m.Type == MsgAppResp && m.Success && m.Context == 0)
			}
			tickUntilCampaign(t, n2)
			nw.settle()
			if n2.role != RoleLeader || n2.commit != 1 {
				t.Fatalf("node 2 is %v with commit %d", n2.role, n2.commit)
			}
			var got []ReadState
			nw.onReady = func(id ID, rd Ready) {
				if id == 2 {
					got = append(got, rd.ReadStates...)
				}
			}
			err := n2.ReadIndex(7)
			if !knob {
				if !errors.Is(err, ErrNoCommitInTerm) {
					t.Fatalf("correct code: %v, want ErrNoCommitInTerm before the no-op commits", err)
				}
				nw.filter = nil
				for range 2 * DefaultResendTicks { // the no-op is resent and commits
					n2.Tick()
					nw.settle()
				}
				if err := n2.ReadIndex(7); err != nil {
					t.Fatal(err)
				}
				nw.settle()
				if len(got) != 1 || got[0].Index < 2 {
					t.Fatalf("correct code: ReadStates %+v, want readIndex >= 2", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			nw.settle()
			if len(got) != 1 || got[0].Index >= 2 {
				t.Fatalf("knob: ReadStates %+v, want a read at index 1 that misses acknowledged entry 2", got)
			}
			t.Logf("caught: the read is confirmed at index %d, before acknowledged entry 2", got[0].Index)
		})
	}
}

// TestBugs_InstallOlderSnapshot: with the knob, a follower installs a
// snapshot at or below its commit index instead of ignoring it, and its
// commit index and state machine go back to the snapshot (P18); correct
// code ignores it.
func TestBugs_InstallOlderSnapshot(t *testing.T) {
	for _, knob := range []bool{false, true} {
		rs := RestoredState{HardState: HardState{Term: 1}, Entries: logOf(1, 1, 1, 1, 1)}
		n := buggyNode(t, 1, 3, Bugs{InstallOlderSnapshot: knob}, rs)
		n.commit = 4
		mustStep(t, n, snapMsg(1, 2, 1))
		rd := n.Ready()
		n.Advance(rd)
		if knob {
			if rd.Snapshot == nil || n.commit != 2 || n.applied != 2 {
				t.Fatalf("knob: snapshot %+v, commit %d, applied %d; want the old snapshot installed at 2", rd.Snapshot, n.commit, n.applied)
			}
		} else if rd.Snapshot != nil || n.commit != 4 || rd.Messages[0].MatchIndex != 4 {
			t.Fatalf("correct code installed an old snapshot: %+v, commit %d", rd, n.commit)
		}
	}
}
