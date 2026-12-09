// Package storage defines how a Raft node's durable state is persisted
// (docs/PLAN.md §4.6) and provides MemStorage, the simulator's in-memory
// storage with an explicit crash model.
package storage

import "github.com/raghavsingla2007/raft-kv/internal/raft"

// Storage persists a node's HardState, log and snapshot.
//
// Drivers call Save once per Ready that has something to persist
// (raft.Ready.MustPersist) and never for an empty Ready. Messages of that
// Ready may leave the node only after the saved state is durable.
type Storage interface {
	// Load returns the durable state a node restarts from.
	Load() (raft.RestoredState, error)
	// Save persists one Ready's state as a unit, in this order: hs (if
	// non-nil); snap (if non-nil, a snapshot installed from the leader),
	// which drops the entries it covers and keeps the entries after its
	// index only if the entry at its index has its term, otherwise the
	// whole log (Fig. 13, rules 6 and 7); the truncation of entries with
	// index >= truncateFrom (if non-zero; after a snapshot in the same
	// Save it may lie beyond the log, and then removes nothing); then
	// ents.
	Save(hs *raft.HardState, truncateFrom uint64, ents []raft.Entry, snap *raft.Snapshot) error
	// Compact persists a snapshot the node took of its own state machine
	// (raft.Node.Compact) and drops the log entries it covers. The entry
	// at snap.Index must be durable with snap.Term.
	Compact(snap raft.Snapshot) error
}
