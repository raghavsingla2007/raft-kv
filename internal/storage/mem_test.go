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
		{"snapshot not supported yet", 0, nil, &raft.Snapshot{Index: 1, Term: 1}, nil},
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
