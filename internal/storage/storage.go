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
	// Save persists one Ready's state as a unit: hs (if non-nil), then the
	// truncation of entries with index >= truncateFrom (if non-zero), then
	// ents. snap is reserved for InstallSnapshot (chunk 7) and must be nil
	// until then.
	Save(hs *raft.HardState, truncateFrom uint64, ents []raft.Entry, snap *raft.Snapshot) error
}
