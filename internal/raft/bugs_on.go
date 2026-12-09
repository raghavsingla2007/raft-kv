//go:build raftbugs

package raft

// Bugs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6, §7.7), set only by the harness self-test. Each one
// reintroduces a classic Raft pitfall.
type Bugs struct {
	// SkipVotePersist hands votedFor to the driver as None, so a vote is
	// never made durable (P1).
	SkipVotePersist bool
	// SkipTermPersist hands currentTerm to the driver as 0, so a new term
	// is never made durable (P2).
	SkipTermPersist bool
	// CommitOldTerm lets the leader commit an entry of an earlier term by
	// counting replicas (Fig. 8, P3).
	CommitOldTerm bool
	// NaiveUpToDate grants a vote to any candidate whose log is at least as
	// long, ignoring the last term (P4).
	NaiveUpToDate bool
	// AcceptStaleReplies processes MsgVoteResp and MsgAppResp of earlier
	// terms as if they were current, acts on rejects that do not answer
	// the current probe, and lets a reply move matchIndex backwards (P7).
	AcceptStaleReplies bool
	// AlwaysTruncate makes a follower drop its log after PrevLogIndex on
	// every MsgApp that carries entries, even where they match (P8).
	AlwaysTruncate bool
	// ReadIndexBeforeNoop lets ReadIndex proceed before the leader has
	// committed an entry of its term, so its readIndex may be behind
	// entries an earlier leader committed (P17).
	ReadIndexBeforeNoop bool
	// ReadIndexSkipQuorum confirms a ReadIndex request at once, without
	// the heartbeat round: a deposed leader serves reads from its stale
	// state (P16 on the ReadIndex path).
	ReadIndexSkipQuorum bool
	// InstallOlderSnapshot installs a snapshot at or below the commit
	// index instead of ignoring it: commitIndex and the state machine go
	// back to it (P18).
	InstallOlderSnapshot bool
}

func (b Bugs) persisted(hs HardState) HardState {
	if b.SkipVotePersist {
		hs.Vote = None
	}
	if b.SkipTermPersist {
		hs.Term = 0
	}
	return hs
}

func (b Bugs) commitOldTerm() bool        { return b.CommitOldTerm }
func (b Bugs) naiveUpToDate() bool        { return b.NaiveUpToDate }
func (b Bugs) acceptStaleReplies() bool   { return b.AcceptStaleReplies }
func (b Bugs) alwaysTruncate() bool       { return b.AlwaysTruncate }
func (b Bugs) readIndexBeforeNoop() bool  { return b.ReadIndexBeforeNoop }
func (b Bugs) readIndexSkipQuorum() bool  { return b.ReadIndexSkipQuorum }
func (b Bugs) installOlderSnapshot() bool { return b.InstallOlderSnapshot }
