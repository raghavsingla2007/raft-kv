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
	recSnapshot
	// recReset (the WAL's snapshot marker) resets the log to an empty log
	// after a snapshot's (index, term); the WAL writes it at the start of
	// the segment that a compaction or an installed snapshot rewrites.
	recReset
)

// record is one unit of a write, the granularity at which CrashKeepPrefix
// cuts (one WAL record in the real storage; a snapshot is one record,
// written atomically).
type record struct {
	kind         recordKind
	hs           raft.HardState
	truncateFrom uint64
	entry        raft.Entry
	snap         raft.Snapshot
}

// memState is a materialized durable state: a snapshot (index 0: none)
// and the entries after it.
type memState struct {
	hs      raft.HardState
	snap    raft.Snapshot
	entries []raft.Entry // entries[i].Index == snap.Index+1+i
}

func (st *memState) lastIndex() uint64 { return st.snap.Index + uint64(len(st.entries)) }

// term returns the term at index i, including the snapshot's index; ok is
// false beyond the log and inside the compacted prefix.
func (st *memState) term(i uint64) (uint64, bool) {
	switch {
	case i == st.snap.Index:
		return st.snap.Term, true
	case i < st.snap.Index || i > st.lastIndex():
		return 0, false
	}
	return st.entries[i-st.snap.Index-1].Term, true
}

func (st *memState) apply(r record) {
	switch r.kind {
	case recHardState:
		st.hs = r.hs
	case recTruncate:
		if r.truncateFrom <= st.lastIndex() {
			st.entries = st.entries[:r.truncateFrom-1-st.snap.Index]
		}
	case recEntry:
		st.entries = append(st.entries, r.entry)
	case recSnapshot:
		// Fig. 13: keep the entries after the snapshot's index only if
		// the entry there has the snapshot's term.
		if t, ok := st.term(r.snap.Index); ok && t == r.snap.Term && r.snap.Index >= st.snap.Index {
			st.entries = slices.Clone(st.entries[r.snap.Index-st.snap.Index:])
		} else {
			st.entries = nil
		}
		st.snap = r.snap
	case recReset:
		st.entries = nil
		st.snap = r.snap
	}
}

// clone returns a deep enough copy for validation (entries are never
// modified in place).
func (st *memState) clone() memState {
	c := *st
	c.entries = slices.Clone(st.entries)
	return c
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
	// logical is the state as it will be once every pending batch is
	// synced; Save validates against it.
	logical     memState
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
	batch, err := validateSave(&s.logical, hs, truncateFrom, ents, snap)
	if err != nil {
		return err
	}
	for _, r := range batch {
		s.logical.apply(r)
	}
	s.pending = append(s.pending, batch)
	return nil
}

// validateSave checks one Save against st (the state it applies to) and
// returns its records. It changes nothing (and copies no entries: it is
// on the path of every write).
func validateSave(st *memState, hs *raft.HardState, truncateFrom uint64, ents []raft.Entry, snap *raft.Snapshot) ([]record, error) {
	if hs == nil && truncateFrom == 0 && len(ents) == 0 && snap == nil {
		return nil, errors.New("storage: empty Save (drivers must skip Readys with nothing to persist)")
	}
	batch := make([]record, 0, 3+len(ents))
	if hs != nil {
		batch = append(batch, record{kind: recHardState, hs: *hs})
	}
	base, last := st.snap.Index, st.lastIndex()
	if snap != nil {
		if snap.Index == 0 || snap.Term == 0 {
			return nil, fmt.Errorf("storage: snapshot at (%d, t%d)", snap.Index, snap.Term)
		}
		c := *snap
		c.Data = slices.Clone(snap.Data)
		batch = append(batch, record{kind: recSnapshot, snap: c})
		// The rule of memState.apply: the entries after the snapshot stay
		// only if the entry at its index has its term.
		if t, ok := st.term(snap.Index); !ok || t != snap.Term || snap.Index < base {
			last = snap.Index
		}
		base = snap.Index
	}
	if truncateFrom != 0 {
		switch {
		case truncateFrom <= base:
			return nil, fmt.Errorf("storage: truncate from %d inside the snapshot (index %d)", truncateFrom, base)
		case truncateFrom > last && snap == nil:
			return nil, fmt.Errorf("storage: truncate from %d beyond last index %d", truncateFrom, last)
		}
		batch = append(batch, record{kind: recTruncate, truncateFrom: truncateFrom})
		last = min(last, truncateFrom-1)
	}
	for _, e := range ents {
		if e.Index != last+1 {
			return nil, fmt.Errorf("storage: entry index %d does not follow index %d", e.Index, last)
		}
		last = e.Index
		e.Data = slices.Clone(e.Data)
		batch = append(batch, record{kind: recEntry, entry: e})
	}
	return batch, nil
}

// Compact makes a snapshot the node took durable at once and drops the
// log entries it covers (Storage.Compact): the simulator's driver takes
// snapshots only between Readies, with no write pending, and models the
// real server's synchronous snapshot file (written, fsynced and renamed
// before the next Ready).
func (s *MemStorage) Compact(snap raft.Snapshot) error {
	if len(s.pending) > 0 {
		return errors.New("storage: Compact with writes pending")
	}
	if snap.Index <= s.durable.snap.Index {
		return fmt.Errorf("storage: compact at %d: already compacted to %d", snap.Index, s.durable.snap.Index)
	}
	if t, ok := s.durable.term(snap.Index); !ok || t != snap.Term {
		return fmt.Errorf("storage: compact at (%d, t%d): the durable log does not hold that entry", snap.Index, snap.Term)
	}
	snap.Data = slices.Clone(snap.Data)
	r := record{kind: recSnapshot, snap: snap}
	s.durable.apply(r)
	s.logical = s.durable.clone()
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
	s.logical = s.durable.clone()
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
	rs := raft.RestoredState{HardState: s.durable.hs, Entries: ents}
	if s.durable.snap.Index != 0 {
		snap := s.durable.snap
		snap.Data = slices.Clone(snap.Data)
		rs.Snapshot = &snap
	}
	return rs, nil
}

// DurableSnapshot returns the durable snapshot's index and term (0, 0 if
// none): the durable log holds only the entries after it.
func (s *MemStorage) DurableSnapshot() (index, term uint64) {
	return s.durable.snap.Index, s.durable.snap.Term
}

// DurableSnapshotData returns the durable snapshot's data (nil if none).
func (s *MemStorage) DurableSnapshotData() []byte { return s.durable.snap.Data }

// DurableHardState returns the durable HardState (for invariant checks).
func (s *MemStorage) DurableHardState() raft.HardState { return s.durable.hs }

// DurableLastIndex returns the last durable log index.
func (s *MemStorage) DurableLastIndex() uint64 { return s.durable.lastIndex() }

// DurableTerm returns the term of the durable entry at index i, including
// the durable snapshot's last included entry. ok is false if the durable
// log has no entry at i (beyond it, or inside the compacted prefix).
// Index 0 (the empty prefix) has term 0, as in the Raft log.
func (s *MemStorage) DurableTerm(i uint64) (term uint64, ok bool) {
	return s.durable.term(i)
}
