package raft

import "fmt"

// ID identifies a node in the cluster. The zero value None means "no node".
type ID uint64

// None is the zero ID: no vote, no known leader.
const None ID = 0

// Rand is the source of randomness injected into a Node (election jitter).
// *math/rand/v2.Rand satisfies it; the core never uses global randomness.
type Rand interface {
	// IntN returns a uniformly distributed value in [0, n). It panics if n <= 0.
	IntN(n int) int
}

// EntryType distinguishes client commands from internal entries.
type EntryType uint8

const (
	// EntryNormal carries an opaque client command in Data.
	EntryNormal EntryType = iota
	// EntryNoop is the empty entry a new leader appends in its term (§8).
	EntryNoop
)

// String returns the entry type's name.
func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "Normal"
	case EntryNoop:
		return "Noop"
	default:
		return fmt.Sprintf("EntryType(%d)", uint8(t))
	}
}

// Entry is one log entry (Fig. 2 "log[]"). Index and Term never change once
// assigned; Data is never mutated by the core after the entry is created.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// HardState is the persistent per-node state of Fig. 2 besides the log.
type HardState struct {
	// Term is currentTerm: the latest term the node has seen.
	Term uint64
	// Vote is votedFor: the candidate that received this node's vote in Term,
	// or None.
	Vote ID
}

// IsZero reports whether hs is the initial, empty hard state.
func (hs HardState) IsZero() bool { return hs == HardState{} }

// Snapshot is a state-machine snapshot covering the log up to Index (§7).
type Snapshot struct {
	// Index is lastIncludedIndex.
	Index uint64
	// Term is lastIncludedTerm.
	Term uint64
	// Data is the serialized state machine.
	Data []byte
}

// RestoredState is what Storage.Load returns and NewNode starts from.
type RestoredState struct {
	HardState HardState
	// Snapshot is the newest durable snapshot, or nil.
	Snapshot *Snapshot
	// Entries are the durable log entries after the snapshot, in index order.
	Entries []Entry
}

// MessageType is the kind of a Raft message (§4.4 of the plan).
type MessageType uint8

const (
	// MsgVote is RequestVote (Fig. 2, §5.2).
	MsgVote MessageType = iota + 1
	// MsgVoteResp is the RequestVote reply.
	MsgVoteResp
	// MsgApp is AppendEntries, also used as the heartbeat (§5.3).
	MsgApp
	// MsgAppResp is the AppendEntries reply.
	MsgAppResp
	// MsgSnap is InstallSnapshot (Fig. 13, §7).
	MsgSnap
	// MsgSnapResp is the InstallSnapshot reply.
	MsgSnapResp
)

// String returns the message type's name.
func (t MessageType) String() string {
	switch t {
	case MsgVote:
		return "MsgVote"
	case MsgVoteResp:
		return "MsgVoteResp"
	case MsgApp:
		return "MsgApp"
	case MsgAppResp:
		return "MsgAppResp"
	case MsgSnap:
		return "MsgSnap"
	case MsgSnapResp:
		return "MsgSnapResp"
	default:
		return fmt.Sprintf("MessageType(%d)", uint8(t))
	}
}

// IsResponse reports whether t is a reply to a request.
func (t MessageType) IsResponse() bool {
	return t == MsgVoteResp || t == MsgAppResp || t == MsgSnapResp
}

// Message is a Raft RPC request or reply. Field names follow Fig. 2; each
// message type uses only the fields listed next to it.
type Message struct {
	Type MessageType
	From ID
	To   ID
	// Term is the sender's currentTerm (all types).
	Term uint64

	// MsgVote: the candidate's last log position (§5.4.1).
	LastLogIndex uint64
	LastLogTerm  uint64

	// MsgVoteResp.
	VoteGranted bool

	// MsgApp.
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64

	// MsgAppResp. MatchIndex echoes PrevLogIndex+len(Entries) of the request;
	// ConflictIndex/ConflictTerm drive fast backup (end of §5.3). A reject
	// echoes the request's PrevLogIndex in RejectIndex, so the leader can
	// tell whether it answers its current probe. A reject of an append of
	// an earlier term carries no conflict position (ConflictIndex 0).
	Success       bool
	MatchIndex    uint64
	ConflictIndex uint64
	ConflictTerm  uint64
	RejectIndex   uint64

	// MsgSnap: the leader's whole snapshot, in one message (Fig. 13
	// without offset/done, docs/PLAN.md §6). A MsgSnapResp acknowledges it
	// in MatchIndex: the snapshot's index, or the follower's commit index
	// if it ignored a snapshot it no longer needed (P18).
	Snapshot *Snapshot

	// Context links a MsgApp (or MsgSnap) to the ReadIndex requests it
	// confirms: the leader sets it to the context number of its newest
	// pending read (0 if none) and the follower echoes it in its reply
	// (ReadIndex, [Thesis] §6.4).
	Context uint64
}

// Role is a node's role in its current term.
type Role uint8

const (
	// RoleFollower is the initial role (§5.2).
	RoleFollower Role = iota
	// RoleCandidate is a node campaigning for leadership.
	RoleCandidate
	// RoleLeader is the elected leader of the current term.
	RoleLeader
)

// String returns the role's name.
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", uint8(r))
	}
}

// Ready bundles everything the driver must do for the node (§4.2 of the
// plan). Messages may be sent only after HardState, TruncateFrom, Entries and
// Snapshot are durable.
type Ready struct {
	// HardState is the new hard state to persist, or nil if unchanged.
	HardState *HardState
	// TruncateFrom, if non-zero, means: delete durable entries with index >=
	// TruncateFrom before appending Entries.
	TruncateFrom uint64
	// Entries are log entries to append durably, in index order.
	Entries []Entry
	// Snapshot is a snapshot received from the leader, to persist and restore.
	Snapshot *Snapshot
	// Messages are to be sent only after the above are durable.
	Messages []Message
	// CommittedEntries are to be applied in index order after persistence.
	CommittedEntries []Entry
	// ReadStates are confirmed ReadIndex requests: each read may be served
	// once the state machine has applied its Index.
	ReadStates []ReadState
}

// MustPersist reports whether the Ready has anything to persist. Drivers skip
// the write and the fsync when it returns false.
func (rd Ready) MustPersist() bool {
	return rd.HardState != nil || rd.TruncateFrom != 0 || len(rd.Entries) > 0 || rd.Snapshot != nil
}

// IsEmpty reports whether the Ready asks the driver to do nothing at all.
func (rd Ready) IsEmpty() bool {
	return !rd.MustPersist() && len(rd.Messages) == 0 && len(rd.CommittedEntries) == 0 && len(rd.ReadStates) == 0
}

// Status is a read-only view of a node's state, for drivers, tests and the
// simulator's invariant checks.
type Status struct {
	ID        ID
	Role      Role
	Term      uint64
	Vote      ID
	Lead      ID
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	LastTerm  uint64
	// SnapIndex and SnapTerm are the newest snapshot's last included
	// index and term (0 if none): the log holds only entries after it.
	SnapIndex uint64
	SnapTerm  uint64
}

// NotLeaderError is returned by Propose on a node that is not the leader.
type NotLeaderError struct {
	// LeaderHint is the leader this node knows of in its current term, or None.
	LeaderHint ID
}

// Error implements error.
func (e *NotLeaderError) Error() string {
	if e.LeaderHint == None {
		return "raft: not the leader (leader unknown)"
	}
	return fmt.Sprintf("raft: not the leader (leader hint %d)", e.LeaderHint)
}
