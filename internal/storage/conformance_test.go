package storage

import (
	"slices"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// harness adapts one Storage implementation to the shared conformance
// suite: sync makes everything saved durable (MemStorage completes its
// pending syncs; the WAL's Save is already durable), and restart simulates
// a clean process restart and returns the storage to Load from.
type harness struct {
	s       Storage
	sync    func(t *testing.T)
	restart func(t *testing.T) Storage
}

// conformanceImpls are the Storage implementations every conformance test
// runs against.
var conformanceImpls = []struct {
	name string
	new  func(t *testing.T) *harness
}{
	{"MemStorage", func(t *testing.T) *harness {
		m := NewMemStorage()
		return &harness{
			s: m,
			sync: func(t *testing.T) {
				for m.HasPending() {
					mustSync(t, m)
				}
			},
			restart: func(*testing.T) Storage { return m },
		}
	}},
	{"WAL", func(t *testing.T) *harness {
		dir := t.TempDir()
		w, err := OpenWAL(dir, WALOptions{SegmentBytes: 64})
		if err != nil {
			t.Fatal(err)
		}
		h := &harness{s: w, sync: func(*testing.T) {}}
		h.restart = func(t *testing.T) Storage {
			if err := h.s.(*WAL).Close(); err != nil {
				t.Fatal(err)
			}
			w, err := OpenWAL(dir, WALOptions{SegmentBytes: 64})
			if err != nil {
				t.Fatal(err)
			}
			h.s = w
			t.Cleanup(func() { w.Close() })
			return w
		}
		t.Cleanup(func() { h.s.(*WAL).Close() })
		return h
	}},
}

// saveOp is one Save call of a conformance script.
type saveOp struct {
	hs    *raft.HardState
	trunc uint64
	ents  []raft.Entry
}

// TestStorageConformance runs the same scripts against every Storage
// implementation: a script of valid Saves must load back as the state the
// Saves describe, after a restart, and invalid Saves must be rejected
// without changing anything.
func TestStorageConformance(t *testing.T) {
	scripts := []struct {
		name   string
		ops    []saveOp
		wantHS raft.HardState
		want   [][2]uint64 // (index, term)
	}{
		{"empty", nil, raft.HardState{}, nil},
		{"hard state only", []saveOp{{hs: hs(3, 2)}}, *hs(3, 2), nil},
		{"latest hard state wins", []saveOp{{hs: hs(1, 1)}, {hs: hs(2, 0)}, {hs: hs(2, 3)}}, *hs(2, 3), nil},
		{"entries in batches", []saveOp{{hs: hs(1, 1), ents: ents(1, 1, 3)}, {ents: ents(1, 4, 5)}}, *hs(1, 1),
			[][2]uint64{{1, 1}, {2, 1}, {3, 1}, {4, 1}, {5, 1}}},
		{"truncate and replace (same length, new term)", []saveOp{{hs: hs(1, 1), ents: ents(1, 1, 3)}, {hs: hs(2, 2), trunc: 3, ents: ents(2, 3, 3)}}, *hs(2, 2),
			[][2]uint64{{1, 1}, {2, 1}, {3, 2}}},
		{"truncate to empty", []saveOp{{hs: hs(1, 1), ents: ents(1, 1, 3)}, {hs: hs(2, 0), trunc: 1}}, *hs(2, 0), nil},
		{"many batches across segments", manyBatches(40), *hs(4, 1), manyPairs(40)},
	}
	for _, impl := range conformanceImpls {
		for _, sc := range scripts {
			t.Run(impl.name+"/"+sc.name, func(t *testing.T) {
				h := impl.new(t)
				for i, op := range sc.ops {
					if err := h.s.Save(op.hs, op.trunc, op.ents, nil); err != nil {
						t.Fatalf("Save %d: %v", i, err)
					}
					h.sync(t)
				}
				rs, err := h.restart(t).Load()
				if err != nil {
					t.Fatal(err)
				}
				gotHS, got := summary(rs)
				if gotHS != sc.wantHS || !equalPairs(got, sc.want) {
					t.Fatalf("loaded %+v %v, want %+v %v", gotHS, got, sc.wantHS, sc.want)
				}
				for i, e := range rs.Entries {
					if want := []byte{byte(e.Index)}; !slices.Equal(e.Data, want) || e.Type != raft.EntryNormal {
						t.Fatalf("entry %d: data %v type %v, want %v Normal", i, e.Data, e.Type, want)
					}
				}
			})
		}
	}
}

func manyBatches(n uint64) []saveOp {
	ops := []saveOp{{hs: hs(4, 1)}}
	for i := uint64(1); i <= n; i++ {
		ops = append(ops, saveOp{ents: ents(4, i, i)})
	}
	return ops
}

func manyPairs(n uint64) [][2]uint64 {
	var out [][2]uint64
	for i := uint64(1); i <= n; i++ {
		out = append(out, [2]uint64{i, 4})
	}
	return out
}

// TestStorageConformance_RejectsInvalidSaves: every implementation rejects
// the same invalid Saves, and a rejected Save changes nothing.
func TestStorageConformance_RejectsInvalidSaves(t *testing.T) {
	bad := []struct {
		name string
		op   saveOp
		snap *raft.Snapshot
	}{
		{"empty save", saveOp{}, nil},
		{"gap after the last index", saveOp{ents: ents(1, 5, 5)}, nil},
		{"entries out of order", saveOp{ents: []raft.Entry{{Index: 4, Term: 1}, {Index: 6, Term: 1}}}, nil},
		{"truncate beyond the log", saveOp{trunc: 4}, nil},
		{"snapshot at index 0", saveOp{hs: hs(2, 0)}, &raft.Snapshot{Index: 0, Term: 1}},
		{"truncation inside the snapshot", saveOp{trunc: 2}, &raft.Snapshot{Index: 2, Term: 1}},
	}
	for _, impl := range conformanceImpls {
		for _, b := range bad {
			t.Run(impl.name+"/"+b.name, func(t *testing.T) {
				h := impl.new(t)
				if err := h.s.Save(hs(1, 1), 0, ents(1, 1, 3), nil); err != nil {
					t.Fatal(err)
				}
				h.sync(t)
				if err := h.s.Save(b.op.hs, b.op.trunc, b.op.ents, b.snap); err == nil {
					t.Fatal("invalid Save accepted")
				}
				// The storage still works after a rejected Save.
				if err := h.s.Save(nil, 0, ents(1, 4, 4), nil); err != nil {
					t.Fatalf("Save after a rejected one: %v", err)
				}
				h.sync(t)
				gotHS, got := summary(mustLoadStorage(t, h.restart(t)))
				if gotHS != *hs(1, 1) || !equalPairs(got, [][2]uint64{{1, 1}, {2, 1}, {3, 1}, {4, 1}}) {
					t.Fatalf("after a rejected Save: %+v %v", gotHS, got)
				}
			})
		}
	}
}

func mustLoadStorage(t *testing.T, s Storage) raft.RestoredState {
	t.Helper()
	rs, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return rs
}
