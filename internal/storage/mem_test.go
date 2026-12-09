package storage

import (
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// scriptedRand returns the given values in order from IntN.
type scriptedRand struct{ vals []int }

func (r *scriptedRand) IntN(n int) int {
	if len(r.vals) == 0 {
		panic("scriptedRand: out of values")
	}
	v := r.vals[0]
	r.vals = r.vals[1:]
	if v >= n {
		panic("scriptedRand: value out of range")
	}
	return v
}

func ents(term uint64, from, to uint64) []raft.Entry {
	var out []raft.Entry
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Index: i, Term: term, Data: []byte{byte(i)}})
	}
	return out
}

func hs(term uint64, vote raft.ID) *raft.HardState {
	return &raft.HardState{Term: term, Vote: vote}
}

func mustSave(t *testing.T, s *MemStorage, h *raft.HardState, trunc uint64, es []raft.Entry) {
	t.Helper()
	if err := s.Save(h, trunc, es, nil); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func mustSync(t *testing.T, s *MemStorage) {
	t.Helper()
	if err := s.CompleteSync(); err != nil {
		t.Fatalf("CompleteSync: %v", err)
	}
}

func mustLoad(t *testing.T, s *MemStorage) raft.RestoredState {
	t.Helper()
	rs, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return rs
}

// summary is a comparable view of a RestoredState: (index, term) pairs.
func summary(rs raft.RestoredState) (raft.HardState, [][2]uint64) {
	var out [][2]uint64
	for _, e := range rs.Entries {
		out = append(out, [2]uint64{e.Index, e.Term})
	}
	return rs.HardState, out
}

func equalPairs(a, b [][2]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestMemStorage_SaveIsDurableOnlyAfterSync(t *testing.T) {
	s := NewMemStorage()
	mustSave(t, s, hs(1, 1), 0, ents(1, 1, 3))
	if !s.HasPending() {
		t.Fatal("HasPending = false after Save")
	}
	if _, err := s.Load(); err == nil {
		t.Fatal("Load succeeded with pending writes")
	}
	if got := s.DurableHardState(); !got.IsZero() {
		t.Fatalf("durable HardState = %+v before sync, want zero", got)
	}
	mustSync(t, s)
	if s.HasPending() {
		t.Fatal("HasPending = true after CompleteSync")
	}
	h, pairs := summary(mustLoad(t, s))
	if h != *hs(1, 1) || !equalPairs(pairs, [][2]uint64{{1, 1}, {2, 1}, {3, 1}}) {
		t.Fatalf("loaded %+v %v", h, pairs)
	}
}

func TestMemStorage_CrashBetweenSaveAndSyncLosesPendingWrites(t *testing.T) {
	s := NewMemStorage()
	mustSave(t, s, hs(1, 1), 0, ents(1, 1, 2))
	mustSync(t, s)
	// A second Ready is saved, then the node crashes before its sync
	// completes: with CrashLoseUnsynced none of it survives.
	mustSave(t, s, hs(2, 3), 0, ents(2, 3, 4))
	rep := s.Crash(CrashLoseUnsynced, nil)
	if rep.Pending != 3 || rep.Kept != 0 || rep.Torn {
		t.Fatalf("report = %+v, want 3 pending, 0 kept", rep)
	}
	if s.HasPending() {
		t.Fatal("pending writes survived a crash")
	}
	h, pairs := summary(mustLoad(t, s))
	if h != *hs(1, 1) || !equalPairs(pairs, [][2]uint64{{1, 1}, {2, 1}}) {
		t.Fatalf("after crash: %+v %v, want only the synced state", h, pairs)
	}
	// The storage keeps working after the crash, from the durable state.
	mustSave(t, s, nil, 0, ents(3, 3, 3))
	mustSync(t, s)
	if got := s.DurableLastIndex(); got != 3 {
		t.Fatalf("last index = %d, want 3", got)
	}
}

func TestMemStorage_CrashKeepPrefix(t *testing.T) {
	// Pending records in order: HardState{2,3}, Truncate(2), Entry 2, Entry 3.
	base := func(t *testing.T) *MemStorage {
		s := NewMemStorage()
		mustSave(t, s, hs(1, 1), 0, ents(1, 1, 3))
		mustSync(t, s)
		mustSave(t, s, hs(2, 3), 2, ents(2, 2, 3))
		return s
	}
	tests := []struct {
		name      string
		rand      []int // k, then the torn draw if k > 0
		wantHS    raft.HardState
		wantPairs [][2]uint64
		wantKept  int
		wantTorn  bool
	}{
		{"nothing kept", []int{0}, *hs(1, 1), [][2]uint64{{1, 1}, {2, 1}, {3, 1}}, 0, false},
		{"hard state kept", []int{1, 99}, *hs(2, 3), [][2]uint64{{1, 1}, {2, 1}, {3, 1}}, 1, false},
		{"hard state torn", []int{1, 0}, *hs(1, 1), [][2]uint64{{1, 1}, {2, 1}, {3, 1}}, 0, true},
		{"truncate kept", []int{2, 99}, *hs(2, 3), [][2]uint64{{1, 1}}, 2, false},
		{"one new entry kept", []int{3, 99}, *hs(2, 3), [][2]uint64{{1, 1}, {2, 2}}, 3, false},
		{"last entry torn", []int{4, 0}, *hs(2, 3), [][2]uint64{{1, 1}, {2, 2}}, 3, true},
		{"everything kept", []int{4, 99}, *hs(2, 3), [][2]uint64{{1, 1}, {2, 2}, {3, 2}}, 4, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := base(t)
			rep := s.Crash(CrashKeepPrefix, &scriptedRand{vals: tt.rand})
			if rep.Pending != 4 || rep.Kept != tt.wantKept || rep.Torn != tt.wantTorn {
				t.Fatalf("report = %+v, want kept %d torn %v", rep, tt.wantKept, tt.wantTorn)
			}
			h, pairs := summary(mustLoad(t, s))
			if h != tt.wantHS || !equalPairs(pairs, tt.wantPairs) {
				t.Fatalf("after crash: %+v %v, want %+v %v", h, pairs, tt.wantHS, tt.wantPairs)
			}
		})
	}
}

func TestMemStorage_CrashKeepPrefixAcrossBatches(t *testing.T) {
	s := NewMemStorage()
	if err := s.SetTornPercent(0); err != nil {
		t.Fatal(err)
	}
	mustSave(t, s, hs(1, 1), 0, nil)      // record 0
	mustSave(t, s, nil, 0, ents(1, 1, 2)) // records 1, 2
	if s.PendingBatches() != 2 {
		t.Fatalf("PendingBatches = %d, want 2", s.PendingBatches())
	}
	rep := s.Crash(CrashKeepPrefix, &scriptedRand{vals: []int{2, 50}})
	if rep.Kept != 2 {
		t.Fatalf("kept %d, want 2", rep.Kept)
	}
	h, pairs := summary(mustLoad(t, s))
	if h != *hs(1, 1) || !equalPairs(pairs, [][2]uint64{{1, 1}}) {
		t.Fatalf("after crash: %+v %v; want the first batch and one entry of the second", h, pairs)
	}
}

func TestMemStorage_CrashKeepPrefixAlwaysLeavesAValidPrefix(t *testing.T) {
	for seed := range uint64(200) {
		r := rand.New(rand.NewPCG(seed, 7))
		s := NewMemStorage()
		mustSave(t, s, hs(1, 1), 0, ents(1, 1, 5))
		mustSync(t, s)
		mustSave(t, s, hs(3, 2), 3, ents(3, 3, 6))
		mustSave(t, s, nil, 0, ents(3, 7, 8))
		s.Crash(CrashKeepPrefix, r)
		rs := mustLoad(t, s)
		for i, e := range rs.Entries {
			if e.Index != uint64(i+1) {
				t.Fatalf("seed %d: entry %d has index %d", seed, i, e.Index)
			}
		}
		if n := len(rs.Entries); n < 2 || n > 8 {
			t.Fatalf("seed %d: %d entries survived, want between 2 and 8", seed, n)
		}
	}
}

func TestMemStorage_SyncCompletesInFIFOOrder(t *testing.T) {
	s := NewMemStorage()
	mustSave(t, s, hs(1, 1), 0, nil)
	mustSave(t, s, hs(2, 2), 0, nil)
	mustSync(t, s)
	if got := s.DurableHardState(); got != *hs(1, 1) {
		t.Fatalf("after first sync: %+v, want {1 1}", got)
	}
	mustSync(t, s)
	if got := s.DurableHardState(); got != *hs(2, 2) {
		t.Fatalf("after second sync: %+v, want {2 2}", got)
	}
	if err := s.CompleteSync(); !errors.Is(err, ErrNothingPending) {
		t.Fatalf("CompleteSync with nothing pending = %v, want ErrNothingPending", err)
	}
}

func TestMemStorage_TruncateAndAppend(t *testing.T) {
	s := NewMemStorage()
	mustSave(t, s, nil, 0, ents(1, 1, 4))
	mustSave(t, s, nil, 3, ents(2, 3, 3))
	mustSync(t, s)
	mustSync(t, s)
	_, pairs := summary(mustLoad(t, s))
	if !equalPairs(pairs, [][2]uint64{{1, 1}, {2, 1}, {3, 2}}) {
		t.Fatalf("entries = %v", pairs)
	}
}

func TestMemStorage_SaveRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name  string
		trunc uint64
		es    []raft.Entry
		snap  *raft.Snapshot
		h     *raft.HardState
	}{
		{"empty save", 0, nil, nil, nil},
		{"gap after last", 0, ents(1, 4, 4), nil, nil},
		{"entries not contiguous", 0, []raft.Entry{{Index: 3, Term: 1}, {Index: 5, Term: 1}}, nil, nil},
		{"truncate beyond last", 4, nil, nil, nil},
		{"entries do not follow truncation", 2, ents(1, 3, 3), nil, nil},
		{"snapshot at index 0", 0, nil, &raft.Snapshot{Index: 0, Term: 1}, nil},
		{"truncate inside the snapshot", 2, nil, &raft.Snapshot{Index: 3, Term: 1}, nil},
		{"entries do not follow the snapshot", 0, ents(1, 3, 3), &raft.Snapshot{Index: 5, Term: 1}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewMemStorage()
			mustSave(t, s, nil, 0, ents(1, 1, 2)) // pending, counts for validation
			if err := s.Save(tt.h, tt.trunc, tt.es, tt.snap); err == nil {
				t.Fatal("Save accepted invalid input")
			}
		})
	}
	if err := NewMemStorage().SetTornPercent(101); err == nil {
		t.Fatal("SetTornPercent accepted 101")
	}
}

func TestMemStorage_DoesNotAliasCallerData(t *testing.T) {
	s := NewMemStorage()
	es := ents(1, 1, 1)
	mustSave(t, s, nil, 0, es)
	es[0].Data[0] = 99
	mustSync(t, s)
	rs := mustLoad(t, s)
	if rs.Entries[0].Data[0] != 1 {
		t.Fatal("MemStorage kept a reference to the caller's entry data")
	}
	rs.Entries[0].Data[0] = 42
	if mustLoad(t, s).Entries[0].Data[0] != 1 {
		t.Fatal("Load returned a reference to the stored entry data")
	}
}

func TestCrashMode_String(t *testing.T) {
	if CrashLoseUnsynced.String() != "LoseUnsynced" || CrashKeepPrefix.String() != "KeepPrefix" {
		t.Fatal("unexpected CrashMode names")
	}
}

// TestMemStorage_DurableTermSeesOnlySyncedEntries: after a truncate-and-
// replace is saved but not synced, the durable log has the same length but
// still holds the old entry at the replaced index.
func TestMemStorage_DurableTermSeesOnlySyncedEntries(t *testing.T) {
	s := NewMemStorage()
	mustSave(t, s, hs(1, 1), 0, ents(1, 1, 2))
	mustSync(t, s)
	mustSave(t, s, hs(2, 0), 2, ents(2, 2, 2))
	tests := []struct {
		index uint64
		term  uint64
		ok    bool
	}{{0, 0, true}, {1, 1, true}, {2, 1, true}, {3, 0, false}}
	check := func(stage string, want func(i uint64) (uint64, bool)) {
		for _, tt := range tests {
			wt, wok := want(tt.index)
			if got, ok := s.DurableTerm(tt.index); got != wt || ok != wok {
				t.Fatalf("%s: DurableTerm(%d) = %d, %v; want %d, %v", stage, tt.index, got, ok, wt, wok)
			}
		}
	}
	check("before sync", func(i uint64) (uint64, bool) {
		for _, tt := range tests {
			if tt.index == i {
				return tt.term, tt.ok
			}
		}
		return 0, false
	})
	if s.DurableLastIndex() != 2 {
		t.Fatalf("durable last index %d, want 2 (same length as after the replace)", s.DurableLastIndex())
	}
	mustSync(t, s)
	check("after sync", func(i uint64) (uint64, bool) {
		switch i {
		case 0:
			return 0, true
		case 1:
			return 1, true
		case 2:
			return 2, true
		}
		return 0, false
	})
}

func snapOf(index, term uint64, data string) *raft.Snapshot {
	return &raft.Snapshot{Index: index, Term: term, Data: []byte(data)}
}

// TestMemStorage_SnapshotKeepsOrDiscardsTheLog: a saved snapshot drops
// the entries it covers; it keeps the entries after its index only if the
// entry there has its term (Fig. 13, rules 6 and 7); a truncation after a
// snapshot in the same Save may lie beyond the log; Load returns the
// snapshot and the entries after it, and DurableTerm sees the snapshot's
// index but not the compacted prefix.
func TestMemStorage_SnapshotKeepsOrDiscardsTheLog(t *testing.T) {
	tests := []struct {
		name  string
		snap  *raft.Snapshot
		trunc uint64
		es    []raft.Entry
		want  [][2]uint64
		last  uint64
	}{
		{"matching entry: suffix kept", snapOf(3, 1, "s"), 0, nil, [][2]uint64{{4, 2}, {5, 2}}, 5},
		{"conflicting entry: log discarded", snapOf(4, 3, "s"), 0, nil, nil, 4},
		{"beyond the log", snapOf(9, 2, "s"), 0, nil, nil, 9},
		{"truncation beyond the log after it", snapOf(9, 2, "s"), 10, ents(3, 10, 11), [][2]uint64{{10, 3}, {11, 3}}, 11},
		{"suffix kept, then truncated and replaced", snapOf(3, 1, "s"), 5, ents(3, 5, 5), [][2]uint64{{4, 2}, {5, 3}}, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewMemStorage()
			mustSave(t, s, hs(2, 0), 0, append(ents(1, 1, 3), ents(2, 4, 5)...))
			mustSync(t, s)
			if err := s.Save(nil, tt.trunc, tt.es, tt.snap); err != nil {
				t.Fatal(err)
			}
			mustSync(t, s)
			rs := mustLoad(t, s)
			if rs.Snapshot == nil || rs.Snapshot.Index != tt.snap.Index || string(rs.Snapshot.Data) != "s" {
				t.Fatalf("snapshot %+v, want %+v", rs.Snapshot, tt.snap)
			}
			if _, pairs := summary(rs); !equalPairs(pairs, tt.want) || s.DurableLastIndex() != tt.last {
				t.Fatalf("entries %v (last %d), want %v (last %d)", pairs, s.DurableLastIndex(), tt.want, tt.last)
			}
			if term, ok := s.DurableTerm(tt.snap.Index); !ok || term != tt.snap.Term {
				t.Fatalf("DurableTerm(snapshot index) = %d, %v", term, ok)
			}
			if _, ok := s.DurableTerm(tt.snap.Index - 1); ok {
				t.Fatal("DurableTerm reports a term inside the compacted prefix")
			}
		})
	}
}

// TestMemStorage_CompactIsDurableAtOnce: Compact drops the covered entries
// of the durable log immediately; it refuses to run with writes pending,
// at or below the current snapshot, and at an entry the durable log does
// not hold with that term.
func TestMemStorage_CompactIsDurableAtOnce(t *testing.T) {
	s := NewMemStorage()
	mustSave(t, s, hs(1, 0), 0, ents(1, 1, 6))
	if err := s.Compact(*snapOf(3, 1, "x")); err == nil {
		t.Fatal("Compact with a write pending accepted")
	}
	mustSync(t, s)
	for _, bad := range []*raft.Snapshot{snapOf(7, 1, ""), snapOf(3, 2, "")} {
		if err := s.Compact(*bad); err == nil {
			t.Fatalf("Compact(%+v) accepted", bad)
		}
	}
	if err := s.Compact(*snapOf(4, 1, "x")); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(*snapOf(4, 1, "x")); err == nil {
		t.Fatal("Compact at the current snapshot's index accepted")
	}
	rs := mustLoad(t, s)
	if _, pairs := summary(rs); rs.Snapshot.Index != 4 || !equalPairs(pairs, [][2]uint64{{5, 1}, {6, 1}}) {
		t.Fatalf("after Compact: snapshot %+v, entries %v", rs.Snapshot, pairs)
	}
	if i, term := s.DurableSnapshot(); i != 4 || term != 1 || string(s.DurableSnapshotData()) != "x" {
		t.Fatalf("DurableSnapshot = %d, %d", i, term)
	}
}

// TestMemStorage_CrashWithAPendingSnapshot: a crash before the sync of a
// Save that installs a snapshot loses it (LoseUnsynced) or keeps a prefix
// of its records (KeepPrefix: the hard state, the snapshot as one whole
// record, the truncation, the entries). Every outcome is the old state or
// the snapshot with what the rules leave after it, and a node restarts
// from each.
func TestMemStorage_CrashWithAPendingSnapshot(t *testing.T) {
	setup := func() *MemStorage {
		s := NewMemStorage()
		if err := s.SetTornPercent(0); err != nil {
			t.Fatal(err)
		}
		mustSave(t, s, hs(1, 0), 0, ents(1, 1, 5))
		mustSync(t, s)
		// Install (4, t3), which conflicts with (4, t1) (rule 7), with
		// the entries after it replaced.
		if err := s.Save(hs(3, 0), 5, ents(3, 5, 6), snapOf(4, 3, "s")); err != nil {
			t.Fatal(err)
		}
		return s
	}
	restart := func(rs raft.RestoredState) {
		t.Helper()
		cfg := raft.Config{ID: 1, Peers: []raft.ID{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1, Rand: &scriptedRand{vals: []int{0}}}
		if _, err := raft.NewNode(cfg, rs); err != nil {
			t.Fatalf("restart from %+v: %v", rs, err)
		}
	}
	s := setup()
	s.Crash(CrashLoseUnsynced, nil)
	if rs := mustLoad(t, s); rs.Snapshot != nil || len(rs.Entries) != 5 || rs.HardState.Term != 1 {
		t.Fatalf("LoseUnsynced: %+v", rs)
	} else {
		restart(rs)
	}
	// Records: hard state, snapshot, truncation, entry 5, entry 6.
	want := []struct {
		term     uint64
		snap     uint64
		entries  [][2]uint64
		lastIdx  uint64
		describe string
	}{
		{1, 0, [][2]uint64{{1, 1}, {2, 1}, {3, 1}, {4, 1}, {5, 1}}, 5, "nothing kept"},
		{3, 0, [][2]uint64{{1, 1}, {2, 1}, {3, 1}, {4, 1}, {5, 1}}, 5, "hard state"},
		{3, 4, nil, 4, "snapshot: the conflicting log discarded"},
		{3, 4, nil, 4, "truncation beyond the log: a no-op"},
		{3, 4, [][2]uint64{{5, 3}}, 5, "entry 5"},
		{3, 4, [][2]uint64{{5, 3}, {6, 3}}, 6, "everything"},
	}
	for keep, w := range want {
		s := setup()
		vals := []int{keep}
		if keep > 0 {
			vals = append(vals, 99) // not torn
		}
		if rep := s.Crash(CrashKeepPrefix, &scriptedRand{vals: vals}); rep.Kept != keep || rep.Pending != 5 {
			t.Fatalf("keep %d: report %+v", keep, rep)
		}
		rs := mustLoad(t, s)
		var snap uint64
		if rs.Snapshot != nil {
			snap = rs.Snapshot.Index
		}
		h, pairs := summary(rs)
		if h.Term != w.term || snap != w.snap || !equalPairs(pairs, w.entries) || s.DurableLastIndex() != w.lastIdx {
			t.Fatalf("keep %d (%s): term %d, snapshot %d, entries %v, last %d", keep, w.describe, h.Term, snap, pairs, s.DurableLastIndex())
		}
		restart(rs)
	}
}
