package raft

import (
	"errors"
	"fmt"
	"slices"
)

// DefaultMaxEntriesPerMsg bounds the entries carried by one MsgApp (§4.5 of
// the plan).
const DefaultMaxEntriesPerMsg = 256

// DefaultResendTicks is how many ticks the leader waits for the reply to a
// batch of entries before it sends the batch again (§4.5 of the plan).
const DefaultResendTicks = 5

// Config configures a Node.
type Config struct {
	// ID is this node's ID; it must appear in Peers.
	ID ID
	// Peers lists every member of the cluster, including ID. Order does not
	// matter; the node keeps a sorted copy.
	Peers []ID
	// ElectionTicks is the base election timeout. The randomized timeout is
	// drawn uniformly from [ElectionTicks, 2*ElectionTicks) (§5.2).
	ElectionTicks int
	// HeartbeatTicks is the leader's heartbeat interval. It must be smaller
	// than ElectionTicks (§5.6: broadcastTime << electionTimeout).
	HeartbeatTicks int
	// MaxEntriesPerMsg bounds entries per MsgApp; 0 means
	// DefaultMaxEntriesPerMsg.
	MaxEntriesPerMsg int
	// ResendTicks is how long, in ticks, the leader waits for the reply to
	// an unacknowledged batch of entries before resending it; heartbeats
	// in between carry no entries. 0 means DefaultResendTicks.
	ResendTicks int
	// Rand supplies election jitter. It must not be nil.
	Rand Rand
	// Bugs injects deliberate bugs for the harness self-test; it has
	// fields only in the raftbugs build (docs/PLAN.md §7.6).
	Bugs Bugs
}

// validate checks cfg and returns the sorted peer list.
func (cfg Config) validate() ([]ID, error) {
	if cfg.ID == None {
		return nil, errors.New("raft: config: ID must not be None")
	}
	if len(cfg.Peers) == 0 {
		return nil, errors.New("raft: config: Peers must not be empty")
	}
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	for i, p := range peers {
		if p == None {
			return nil, errors.New("raft: config: Peers must not contain None")
		}
		if i > 0 && peers[i-1] == p {
			return nil, fmt.Errorf("raft: config: duplicate peer %d", p)
		}
	}
	if _, found := slices.BinarySearch(peers, cfg.ID); !found {
		return nil, fmt.Errorf("raft: config: ID %d is not in Peers", cfg.ID)
	}
	if cfg.HeartbeatTicks < 1 {
		return nil, errors.New("raft: config: HeartbeatTicks must be >= 1")
	}
	if cfg.ElectionTicks <= cfg.HeartbeatTicks {
		return nil, errors.New("raft: config: ElectionTicks must be > HeartbeatTicks")
	}
	if cfg.MaxEntriesPerMsg < 0 {
		return nil, errors.New("raft: config: MaxEntriesPerMsg must be >= 0")
	}
	if cfg.ResendTicks < 0 {
		return nil, errors.New("raft: config: ResendTicks must be >= 0")
	}
	if cfg.Rand == nil {
		return nil, errors.New("raft: config: Rand must not be nil")
	}
	return peers, nil
}
