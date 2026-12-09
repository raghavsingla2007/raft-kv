package raft

import (
	"fmt"
	"slices"
)

// Node is one Raft peer. It is not safe for concurrent use: the driver owns it
// and calls it from a single goroutine (§4.1 of the plan).
type Node struct {
	id    ID
	peers []ID // sorted, includes id
	cfg   Config

	// Persistent state (Fig. 2).
	term uint64
	vote ID
	log  *raftLog

	// Volatile state (Fig. 2).
	commit  uint64
	applied uint64

	role  Role
	lead  ID
	votes []voteState // candidate only: one slot per peer, by sorted position
	prs   []progress  // leader only: one slot per peer, by sorted position

	// Timers, counted in ticks (§5.2).
	electionElapsed           int
	randomizedElectionTimeout int
	heartbeatElapsed          int

	// ReadIndex ([Thesis] §6.4): pending requests (leader only), the last
	// context number handed out, whether a heartbeat round for new
	// requests is due, and confirmed reads not yet handed to the driver.
	reads      []readRequest
	readCtx    uint64
	readBcast  bool
	readStates []ReadState

	// Ready bookkeeping (§4.2 of the plan).
	msgs        []Message
	prevHS      HardState // the hard state last handed to the driver
	outstanding bool      // a Ready was returned and not yet advanced
	applying    uint64    // last index handed out in CommittedEntries
}

// NewNode creates a node from its configuration and the durable state
// returned by Storage.Load. A fresh node passes a zero RestoredState.
func NewNode(cfg Config, rs RestoredState) (*Node, error) {
	peers, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	if cfg.MaxEntriesPerMsg == 0 {
		cfg.MaxEntriesPerMsg = DefaultMaxEntriesPerMsg
	}
	if cfg.ResendTicks == 0 {
		cfg.ResendTicks = DefaultResendTicks
	}
	l, err := newRaftLog(rs.Snapshot, rs.Entries)
	if err != nil {
		return nil, err
	}
	if rs.HardState.Vote != None {
		if _, found := slices.BinarySearch(peers, rs.HardState.Vote); !found {
			return nil, fmt.Errorf("raft: restored vote for unknown node %d", rs.HardState.Vote)
		}
	}
	if l.lastTerm() > rs.HardState.Term {
		return nil, fmt.Errorf("raft: restored log term %d exceeds currentTerm %d", l.lastTerm(), rs.HardState.Term)
	}
	n := &Node{
		id:     cfg.ID,
		peers:  peers,
		cfg:    cfg,
		term:   rs.HardState.Term,
		vote:   rs.HardState.Vote,
		log:    l,
		prevHS: rs.HardState,
		role:   RoleFollower,
	}
	// Fig. 2: commitIndex and lastApplied are volatile; after a restart they
	// start from the snapshot and entries are re-committed (§4.5 of the plan).
	n.commit = l.snapIndex
	n.applied = l.snapIndex
	n.applying = l.snapIndex
	n.resetElectionTimer()
	return n, nil
}

// ID returns the node's ID.
func (n *Node) ID() ID { return n.id }

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	return Status{
		ID:        n.id,
		Role:      n.role,
		Term:      n.term,
		Vote:      n.vote,
		Lead:      n.lead,
		Commit:    n.commit,
		Applied:   n.applied,
		LastIndex: n.log.lastIndex(),
		LastTerm:  n.log.lastTerm(),
	}
}

// Entries returns a copy of the log entries with indices in [lo, hi), for
// drivers and invariant checks. It returns an error if the range is not
// inside the log. The entries' Data is shared and must not be modified.
func (n *Node) Entries(lo, hi uint64) ([]Entry, error) {
	if lo < n.log.firstIndex() || hi > n.log.lastIndex()+1 || lo > hi {
		return nil, fmt.Errorf("raft: entries [%d,%d) outside log [%d,%d]", lo, hi, n.log.firstIndex(), n.log.lastIndex())
	}
	return slices.Clone(n.log.slice(lo, hi)), nil
}

// hardState returns the current persistent state besides the log.
func (n *Node) hardState() HardState { return HardState{Term: n.term, Vote: n.vote} }

// peerIndex returns the position of id in the sorted peer list.
func (n *Node) peerIndex(id ID) (int, bool) { return slices.BinarySearch(n.peers, id) }

// resetElectionTimer restarts the election timer with a fresh random timeout
// in [ElectionTicks, 2*ElectionTicks) (§5.2).
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.randomizedElectionTimeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	if n.role == RoleLeader {
		n.tickHeartbeat()
		return
	}
	n.tickElection()
}

// Step delivers a message from a peer. It returns an error for a message that
// is not addressed to this node or does not come from a known peer; such
// messages are otherwise ignored.
func (n *Node) Step(m Message) error {
	if m.To != n.id {
		return fmt.Errorf("raft: message for node %d delivered to node %d", m.To, n.id)
	}
	if m.From == n.id {
		return fmt.Errorf("raft: node %d received a message from itself", n.id)
	}
	if _, ok := n.peerIndex(m.From); !ok {
		return fmt.Errorf("raft: message from unknown node %d", m.From)
	}
	if m.Type == MsgApp {
		if err := validateApp(m); err != nil {
			return err
		}
	}
	if !n.stepTerm(m) {
		return nil
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		n.handleApp(m)
	case MsgAppResp:
		return n.handleAppResp(m)
	case MsgSnap, MsgSnapResp:
		// Snapshots (chunk 7) handle these; the term rules above already
		// applied.
	default:
		return fmt.Errorf("raft: unknown message type %v", m.Type)
	}
	return nil
}

// Propose appends a client command to the leader's log and returns its index
// and term. A node that is not the leader returns a *NotLeaderError.
func (n *Node) Propose(cmd []byte) (index, term uint64, err error) {
	if n.role != RoleLeader {
		return 0, 0, &NotLeaderError{LeaderHint: n.lead}
	}
	e := Entry{
		Index: n.log.lastIndex() + 1,
		Term:  n.term,
		Type:  EntryNormal,
		Data:  slices.Clone(cmd),
	}
	n.log.append(e)
	n.sendToIdle()
	return e.Index, e.Term, nil
}

// committedToApply returns the next committed entries to apply: committed,
// durable locally (§4.5 of the plan, persistence rule 4) and not yet handed
// out.
func (n *Node) committedToApply() []Entry {
	hi := min(n.commit, n.log.stableTo)
	if hi <= n.applying {
		return nil
	}
	return n.log.slice(n.applying+1, hi+1)
}

// HasReady reports whether Ready would return a non-empty Ready. It is false
// while a Ready is outstanding (returned and not yet advanced).
func (n *Node) HasReady() bool {
	if n.outstanding {
		return false
	}
	return n.hardState() != n.prevHS ||
		n.log.pendingTruncate != 0 ||
		len(n.log.unstableEntries()) > 0 ||
		len(n.msgs) > 0 ||
		n.readBcast ||
		len(n.readStates) > 0 ||
		len(n.committedToApply()) > 0
}

// Ready returns the work the driver must do next (see the package doc). If
// HasReady is false it returns an empty Ready and nothing becomes
// outstanding. Otherwise the returned Ready is outstanding until Advance.
func (n *Node) Ready() Ready {
	if !n.HasReady() {
		return Ready{}
	}
	var rd Ready
	if hs := n.hardState(); hs != n.prevHS {
		n.prevHS = hs
		// Unchanged outside the raftbugs build.
		out := n.cfg.Bugs.persisted(hs)
		rd.HardState = &out
	}
	rd.TruncateFrom = n.log.pendingTruncate
	n.log.pendingTruncate = 0
	rd.Entries = n.log.takeUnstable()
	n.flushReadHeartbeats()
	rd.Messages = n.msgs
	n.msgs = nil
	rd.ReadStates = n.readStates
	n.readStates = nil
	rd.CommittedEntries = slices.Clone(n.committedToApply())
	if k := len(rd.CommittedEntries); k > 0 {
		n.applying = rd.CommittedEntries[k-1].Index
	}
	n.outstanding = true
	return rd
}

// Advance tells the node that the driver has carried out rd: its state is
// durable, its messages were sent and its committed entries applied. rd must
// be the outstanding Ready; calling Advance without one is a driver bug.
func (n *Node) Advance(rd Ready) {
	if !n.outstanding {
		panic("raft: invariant violated: Advance called without an outstanding Ready")
	}
	n.outstanding = false
	n.log.stableAfter(rd.Entries)
	n.selfPersisted()
	if k := len(rd.CommittedEntries); k > 0 {
		n.applied = rd.CommittedEntries[k-1].Index
	}
}
