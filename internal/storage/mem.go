package storage

import (
	"errors"
	"fmt"
	"slices"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// CrashMode selects what a simulated power loss does to writes that were
// saved but whose sync has not completed (docs/PLAN.md §4.6).
type CrashMode uint8

const (
	// CrashLoseUnsynced discards every pending write.
	CrashLoseUnsynced CrashMode = iota
	// CrashKeepPrefix keeps a random prefix of the pending records, as a
	// real disk may persist some unsynced writes. The last kept record may
	// be torn, in which case recovery discards it, exactly as WAL recovery
	// treats a torn last record as absent.
	CrashKeepPrefix
)

// String returns the crash mode's name.
func (m CrashMode) String() string {
	switch m {
	case CrashLoseUnsynced:
		return "LoseUnsynced"
	case CrashKeepPrefix:
		return "KeepPrefix"
	default:
		return fmt.Sprintf("CrashMode(%d)", uint8(m))
	}
}

// DefaultTornPercent is the probability, in percent, that CrashKeepPrefix
// tears the last kept record.
const DefaultTornPercent = 30

// ErrNothingPending is returned by CompleteSync when no write is pending.
var ErrNothingPending = errors.New("storage: no pending sync")

type recordKind uint8

const (
	recHardState recordKind = iota + 1
	recTruncate
	recEntry
)

// record is one unit of a write, the granularity at which CrashKeepPrefix
// cuts (one WAL record in the real storage).
type record struct {
	kind         recordKind
	hs           raft.HardState
	truncateFrom uint64
	entry        raft.Entry
}

// memState is a materialized durable state.
type memState struct {
	hs      raft.HardState
	entries []raft.Entry // entries[i].Index == i+1
}

func (st *memState) lastIndex() uint64 { return uint64(len(st.entries)) }

func (st *memState) apply(r record) {
	switch r.kind {
	case recHardState:
		st.hs = r.hs
	case recTruncate:
		st.entries = st.entries[:r.truncateFrom-1]
	case recEntry:
		st.entries = append(st.entries, r.entry)
	}
}

// CrashReport describes what a Crash did to the pending writes.
type CrashReport struct {
	Mode CrashMode
	// Pending is the number of pending records at the time of the crash.
	Pending int
	// Kept is the number of pending records that survived.
	Kept int
	// Torn reports whether the last surviving record was torn and dropped
	// (it is not counted in Kept).
	Torn bool
}

// MemStorage is the simulator's storage (docs/PLAN.md §4.6). It keeps two
// layers: durable and pending. Save appends one batch to pending;
// CompleteSync folds the oldest pending batch into durable (FIFO, like a
// single disk queue). Crash models a power loss at any moment, including
// between Save and the completion of its sync.
//
// MemStorage is not safe for concurrent use.
type MemStorage struct {
	durable memState
	pending [][]record
	// logicalLast is the last index of the log as it will be once every
	// pending batch is synced; Save validates against it.
	logicalLast uint64
	tornPercent int
}

var _ Storage = (*MemStorage)(nil)

// NewMemStorage returns an empty MemStorage that tears the last kept record
// in CrashKeepPrefix with probability DefaultTornPercent.
func NewMemStorage() *MemStorage {
	return &MemStorage{tornPercent: DefaultTornPercent}
}

// SetTornPercent sets the probability, in percent (0..100), that
// CrashKeepPrefix tears the last kept record.
func (s *MemStorage) SetTornPercent(p int) error {
	if p < 0 || p > 100 {
		return fmt.Errorf("storage: torn percent %d outside [0,100]", p)
	}
	s.tornPercent = p
	return nil
}

// Save records one Ready's persistence as a pending batch. Nothing in it is
// durable until CompleteSync folds it in.
func (s *MemStorage) Save(hs *raft.HardState, truncateFrom uint64, ents []raft.Entry, snap *raft.Snapshot) error {
	if snap != nil {
		return errors.New("storage: snapshots are not supported yet (chunk 7)")
	}
	if hs == nil && truncateFrom == 0 && len(ents) == 0 {
		return errors.New("storage: empty Save (drivers must skip Readys with nothing to persist)")
	}
	last := s.logicalLast
	if truncateFrom != 0 {
		if truncateFrom > last {
			return fmt.Errorf("storage: truncate from %d beyond last index %d", truncateFrom, last)
		}
		last = truncateFrom - 1
	}
	for _, e := range ents {
		if e.Index != last+1 {
			return fmt.Errorf("storage: entry index %d does not follow index %d", e.Index, last)
		}
		last = e.Index
	}

	batch := make([]record, 0, 2+len(ents))
	if hs != nil {
		batch = append(batch, record{kind: recHardState, hs: *hs})
	}
	if truncateFrom != 0 {
		batch = append(batch, record{kind: recTruncate, truncateFrom: truncateFrom})
	}
	for _, e := range ents {
		e.Data = slices.Clone(e.Data)
		batch = append(batch, record{kind: recEntry, entry: e})
	}
	s.pending = append(s.pending, batch)
	s.logicalLast = last
	return nil
}

// HasPending reports whether some saved batch has not completed its sync.
func (s *MemStorage) HasPending() bool { return len(s.pending) > 0 }

// PendingBatches returns the number of saved batches whose sync has not
// completed.
func (s *MemStorage) PendingBatches() int { return len(s.pending) }

// CompleteSync makes the oldest pending batch durable. It returns
// ErrNothingPending if there is none.
func (s *MemStorage) CompleteSync() error {
	if len(s.pending) == 0 {
		return ErrNothingPending
	}
	for _, r := range s.pending[0] {
		s.durable.apply(r)
	}
	s.pending[0] = nil
	s.pending = s.pending[1:]
	return nil
}

// Crash simulates a power loss. With CrashLoseUnsynced every pending record
// is lost. With CrashKeepPrefix a prefix of the pending records, chosen with
// r, survives, and its last record is torn (dropped) with the configured
// probability. Afterwards nothing is pending.
func (s *MemStorage) Crash(mode CrashMode, r raft.Rand) CrashReport {
	var recs []record
	for _, b := range s.pending {
		recs = append(recs, b...)
	}
	rep := CrashReport{Mode: mode, Pending: len(recs)}
	if mode == CrashKeepPrefix && len(recs) > 0 {
		k := r.IntN(len(recs) + 1)
		if k > 0 && r.IntN(100) < s.tornPercent {
			k--
			rep.Torn = true
		}
		for _, rec := range recs[:k] {
			s.durable.apply(rec)
		}
		rep.Kept = k
	}
	s.pending = nil
	s.logicalLast = s.durable.lastIndex()
	return rep
}

// Load returns a copy of the durable state. It fails if writes are pending:
// a node restarts only after a crash, which resolves them.
func (s *MemStorage) Load() (raft.RestoredState, error) {
	if len(s.pending) > 0 {
		return raft.RestoredState{}, errors.New("storage: Load with pending writes (crash first)")
	}
	ents := make([]raft.Entry, len(s.durable.entries))
	for i, e := range s.durable.entries {
		e.Data = slices.Clone(e.Data)
		ents[i] = e
	}
	return raft.RestoredState{HardState: s.durable.hs, Entries: ents}, nil
}

// DurableHardState returns the durable HardState (for invariant checks).
func (s *MemStorage) DurableHardState() raft.HardState { return s.durable.hs }

// DurableLastIndex returns the last durable log index.
func (s *MemStorage) DurableLastIndex() uint64 { return s.durable.lastIndex() }

// DurableTerm returns the term of the durable entry at index i. ok is false
// if the durable log has no entry at i. Index 0 (the empty prefix) has term
// 0, as in the Raft log.
func (s *MemStorage) DurableTerm(i uint64) (term uint64, ok bool) {
	if i == 0 {
		return 0, true
	}
	if i > s.durable.lastIndex() {
		return 0, false
	}
	return s.durable.entries[i-1].Term, true
}
