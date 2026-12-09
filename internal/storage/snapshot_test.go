package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// snapScript is one conformance script with snapshots: save and compact
// steps, then the state a restart must load.
type snapStep struct {
	save    *saveOp
	snap    *raft.Snapshot // with save: installed in the same Save
	compact *raft.Snapshot // a Compact instead of a Save
}

// TestStorageConformance_Snapshots: every Storage keeps a snapshot and the
// entries after it across a restart, for its own snapshots (Compact) and
// for installed ones (Save with a snapshot: Fig. 13 rule 6 keeps a
// matching suffix, rule 7 discards the log), and rejects a Compact at or
// below its snapshot or at an entry it does not hold.
func TestStorageConformance_Snapshots(t *testing.T) {
	mixed := append(ents(1, 1, 3), ents(2, 4, 5)...)
	scripts := []struct {
		name     string
		steps    []snapStep
		wantHS   raft.HardState
		wantSnap uint64
		want     [][2]uint64
	}{
		{"compact", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}}, {compact: snapOf(3, 1, "s3")}},
			*hs(2, 1), 3, [][2]uint64{{4, 2}, {5, 2}}},
		{"compact, append, compact again", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}}, {compact: snapOf(3, 1, "s3")},
			{save: &saveOp{ents: ents(2, 6, 8)}}, {compact: snapOf(6, 2, "s6")}},
			*hs(2, 1), 6, [][2]uint64{{7, 2}, {8, 2}}},
		{"compact everything", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}}, {compact: snapOf(5, 2, "s5")}}, *hs(2, 1), 5, nil},
		{"install, rule 6: matching suffix kept", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}}, {save: &saveOp{hs: hs(3, 0)}, snap: snapOf(3, 1, "s3")}},
			*hs(3, 0), 3, [][2]uint64{{4, 2}, {5, 2}}},
		{"install, rule 7: log discarded, new entries after it", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}},
			{save: &saveOp{hs: hs(3, 0), trunc: 5, ents: ents(3, 5, 6)}, snap: snapOf(4, 3, "s4")}},
			*hs(3, 0), 4, [][2]uint64{{5, 3}, {6, 3}}},
		{"install beyond the log", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}}, {save: &saveOp{}, snap: snapOf(9, 2, "s9")}},
			*hs(2, 1), 9, nil},
		{"install over an earlier snapshot", []snapStep{{save: &saveOp{hs: hs(2, 1), ents: mixed}}, {compact: snapOf(3, 1, "s3")},
			{save: &saveOp{ents: ents(2, 10, 10)}, snap: snapOf(9, 2, "s9")}},
			*hs(2, 1), 9, [][2]uint64{{10, 2}}},
	}
	for _, impl := range conformanceImpls {
		for _, sc := range scripts {
			t.Run(impl.name+"/"+sc.name, func(t *testing.T) {
				h := impl.new(t)
				var last *raft.Snapshot
				for i, st := range sc.steps {
					var err error
					if st.compact != nil {
						err, last = h.s.Compact(*st.compact), st.compact
					} else {
						err = h.s.Save(st.save.hs, st.save.trunc, st.save.ents, st.snap)
						if st.snap != nil {
							last = st.snap
						}
					}
					if err != nil {
						t.Fatalf("step %d: %v", i, err)
					}
					h.sync(t)
				}
				rs, err := h.restart(t).Load()
				if err != nil {
					t.Fatal(err)
				}
				gotHS, got := summary(rs)
				if rs.Snapshot == nil || rs.Snapshot.Index != sc.wantSnap || string(rs.Snapshot.Data) != string(last.Data) {
					t.Fatalf("snapshot %+v, want index %d data %q", rs.Snapshot, sc.wantSnap, last.Data)
				}
				if gotHS != sc.wantHS || !equalPairs(got, sc.want) {
					t.Fatalf("loaded %+v %v, want %+v %v", gotHS, got, sc.wantHS, sc.want)
				}
			})
		}
		t.Run(impl.name+"/invalid compactions", func(t *testing.T) {
			h := impl.new(t)
			if err := h.s.Save(hs(2, 1), 0, append(ents(1, 1, 3), ents(2, 4, 5)...), nil); err != nil {
				t.Fatal(err)
			}
			h.sync(t)
			if err := h.s.Compact(*snapOf(4, 2, "s4")); err != nil {
				t.Fatal(err)
			}
			for _, bad := range []*raft.Snapshot{snapOf(4, 2, ""), snapOf(3, 1, ""), snapOf(5, 1, ""), snapOf(6, 2, "")} {
				if err := h.s.Compact(*bad); err == nil {
					t.Fatalf("Compact(%+v) accepted", bad)
				}
			}
		})
	}
}

// walFiles lists the WAL directory: segments, snapshot files and others.
func walFiles(t *testing.T, dir string) (segs, snaps, other []string) {
	t.Helper()
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range des {
		switch n := de.Name(); {
		case strings.HasPrefix(n, "wal-"):
			segs = append(segs, n)
		case strings.HasPrefix(n, "snap-"):
			snaps = append(snaps, n)
		default:
			other = append(other, n)
		}
	}
	return segs, snaps, other
}

// TestWAL_CompactionDeletesOldSegmentsAndSnapshots: after a compaction
// the directory holds one segment (the rewritten log) and one snapshot
// file, however many segments there were, and a reopened WAL loads the
// snapshot and the entries after it.
func TestWAL_CompactionDeletesOldSegmentsAndSnapshots(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir, WALOptions{SegmentBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 30; i++ {
		if err := w.Save(hs(1, 1), 0, ents(1, i, i), nil); err != nil {
			t.Fatal(err)
		}
	}
	if segs, _, _ := walFiles(t, dir); len(segs) < 10 {
		t.Fatalf("%d segments before compacting, want many", len(segs))
	}
	if err := w.Compact(*snapOf(10, 1, "s10")); err != nil {
		t.Fatal(err)
	}
	if err := w.Save(nil, 0, ents(1, 31, 31), nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Compact(*snapOf(25, 1, "s25")); err != nil {
		t.Fatal(err)
	}
	segs, snaps, other := walFiles(t, dir)
	if len(segs) != 1 || len(snaps) != 1 || snaps[0] != snapshotName(25, 1) || len(other) != 0 {
		t.Fatalf("files after compacting: segments %v, snapshots %v, other %v", segs, snaps, other)
	}
	w.Close()
	r, err := OpenWAL(dir, WALOptions{SegmentBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rs, _ := r.Load()
	if _, pairs := summary(rs); rs.Snapshot.Index != 25 || string(rs.Snapshot.Data) != "s25" || len(pairs) != 6 || pairs[0][0] != 26 || rs.HardState != *hs(1, 1) {
		t.Fatalf("reloaded: snapshot %+v, entries %v, hs %+v", rs.Snapshot, pairs, rs.HardState)
	}
}

// TestWAL_DamagedSnapshotFileIsCorruption: the snapshot file the last
// marker names must exist and be intact (it was durable before the
// marker); a flipped bit anywhere in it, or its absence, makes OpenWAL
// refuse to start.
func TestWAL_DamagedSnapshotFileIsCorruption(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir, WALOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Save(hs(1, 1), 0, ents(1, 1, 5), nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Compact(*snapOf(3, 1, "snapshot data")); err != nil {
		t.Fatal(err)
	}
	w.Close()
	path := filepath.Join(dir, snapshotName(3, 1))
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range len(good) * 8 {
		b := append([]byte(nil), good...)
		b[i/8] ^= 1 << (i % 8)
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenWAL(dir, WALOptions{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bit %d flipped: err = %v, want ErrCorrupt", i, err)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWAL(dir, WALOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("snapshot file missing: err = %v, want ErrCorrupt", err)
	}
}

// errCrash is returned by crashFS once the simulated crash happened.
var errCrash = errors.New("injected crash")

// crashFS counts the mutating operations (Create, Write, Sync, SyncDir,
// Rename, Remove, Truncate) once armed and "crashes" at the crashAt-th:
// that operation does nothing (a Write writes half of its buffer, as a
// torn write) and fails, and so does every later one. The process then
// restarts and reopens the directory with the real file system.
type crashFS struct {
	OSFS
	armed   bool
	crashAt int
	ops     int
}

func (c *crashFS) step() error {
	if !c.armed {
		return nil
	}
	c.ops++
	if c.crashAt > 0 && c.ops >= c.crashAt {
		return errCrash
	}
	return nil
}

type crashFile struct {
	f File
	c *crashFS
}

func (c *crashFS) Create(path string) (File, error) {
	if err := c.step(); err != nil {
		return nil, err
	}
	f, err := c.OSFS.Create(path)
	if err != nil {
		return nil, err
	}
	return &crashFile{f: f, c: c}, nil
}

func (c *crashFS) OpenAppend(path string) (File, error) {
	f, err := c.OSFS.OpenAppend(path)
	if err != nil {
		return nil, err
	}
	return &crashFile{f: f, c: c}, nil
}

func (c *crashFS) SyncDir(dir string) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.OSFS.SyncDir(dir)
}

func (c *crashFS) Rename(o, n string) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.OSFS.Rename(o, n)
}

func (c *crashFS) Remove(p string) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.OSFS.Remove(p)
}

func (c *crashFS) Truncate(p string, size int64) error {
	if err := c.step(); err != nil {
		return err
	}
	return c.OSFS.Truncate(p, size)
}

func (f *crashFile) Write(p []byte) (int, error) {
	if err := f.c.step(); err != nil {
		n, _ := f.f.Write(p[:len(p)/2]) // torn
		return n, err
	}
	return f.f.Write(p)
}

func (f *crashFile) Sync() error {
	if err := f.c.step(); err != nil {
		return err
	}
	return f.f.Sync()
}

func (f *crashFile) Close() error { return f.f.Close() }

// copyDir copies the files of src into a new temporary directory.
func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	des, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range des {
		b, err := os.ReadFile(filepath.Join(src, de.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, de.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

// TestWAL_CrashAtEveryStepOfACompaction: a crash at every step of a
// compaction (writing the snapshot's tmp file, its fsync, its rename, the
// directory fsync, writing the rewritten segment's tmp file, its fsync,
// the rename that commits it, the directory fsync, each deletion of an
// old segment and of the old snapshot file, and the last directory fsync)
// and of a snapshot install leaves a directory the WAL reopens: it loads
// either the old state or the new one, both with the same entries after
// the snapshot, never anything else; it removes what the interrupted step
// left behind (tmp files, older segments and snapshot files) and keeps
// working.
func TestWAL_CrashAtEveryStepOfACompaction(t *testing.T) {
	type op struct {
		name string
		run  func(w *WAL) error
		// the two acceptable outcomes: (snapshot index, entries)
		oldSnap, newSnap uint64
		oldEnts, newEnts [][2]uint64
	}
	pairs := func(from, to, term uint64) [][2]uint64 {
		var out [][2]uint64
		for i := from; i <= to; i++ {
			out = append(out, [2]uint64{i, term})
		}
		return out
	}
	ops := []op{
		{"compact", func(w *WAL) error { return w.Compact(*snapOf(25, 1, "s25")) }, 10, 25, pairs(11, 30, 1), pairs(26, 30, 1)},
		{"install a conflicting snapshot", func(w *WAL) error {
			return w.Save(hs(3, 0), 33, ents(3, 33, 34), snapOf(32, 3, "s32"))
		}, 10, 32, pairs(11, 30, 1), pairs(33, 34, 3)},
	}
	// The directory every crash starts from: 30 entries over many
	// segments, a first compaction at 10 (so an old snapshot file exists).
	base := t.TempDir()
	w, err := OpenWAL(base, WALOptions{SegmentBytes: 128})
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 30; i += 5 {
		if err := w.Save(hs(2, 1), 0, ents(1, i, i+4), nil); err != nil {
			t.Fatal(err)
		}
		if i == 6 {
			if err := w.Compact(*snapOf(10, 1, "s10")); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.Close()
	if segs, snaps, _ := walFiles(t, base); len(segs) < 3 || len(snaps) != 1 {
		t.Fatalf("base: segments %v, snapshots %v; want several segments and one snapshot", segs, snaps)
	}
	for _, o := range ops {
		// Count the operations of a run without a crash.
		total := func() int {
			dir := copyDir(t, base)
			fs := &crashFS{}
			w, err := OpenWAL(dir, WALOptions{FS: fs, SegmentBytes: 128})
			if err != nil {
				t.Fatal(err)
			}
			fs.armed = true
			if err := o.run(w); err != nil {
				t.Fatal(err)
			}
			w.Close()
			return fs.ops
		}()
		if total < 10 {
			t.Fatalf("%s: only %d operations", o.name, total)
		}
		sawOld, sawNew := false, false
		for k := 1; k <= total+1; k++ {
			t.Run(fmt.Sprintf("%s/crash at op %d of %d", o.name, k, total), func(t *testing.T) {
				dir := copyDir(t, base)
				fs := &crashFS{crashAt: k}
				w, err := OpenWAL(dir, WALOptions{FS: fs, SegmentBytes: 128})
				if err != nil {
					t.Fatal(err)
				}
				fs.armed = true
				err = o.run(w)
				if (err != nil) != (k <= total) {
					t.Fatalf("run: %v", err)
				}
				if err != nil && !errors.Is(err, ErrFatal) {
					t.Fatalf("a failed step returned %v, want an error wrapping ErrFatal", err)
				}
				w.Close()
				// Restart: reopen with the real file system.
				r, err := OpenWAL(dir, WALOptions{SegmentBytes: 128})
				if err != nil {
					t.Fatalf("reopen after the crash: %v", err)
				}
				rs, err := r.Load()
				if err != nil {
					t.Fatal(err)
				}
				_, got := summary(rs)
				switch {
				case rs.Snapshot != nil && rs.Snapshot.Index == o.oldSnap && equalPairs(got, o.oldEnts):
					sawOld = true
				case rs.Snapshot != nil && rs.Snapshot.Index == o.newSnap && equalPairs(got, o.newEnts):
					sawNew = true
				default:
					t.Fatalf("recovered snapshot %+v with entries %v: neither the old nor the new state", rs.Snapshot, got)
				}
				if want := fmt.Sprintf("s%d", rs.Snapshot.Index); string(rs.Snapshot.Data) != want {
					t.Fatalf("snapshot data %q, want %q", rs.Snapshot.Data, want)
				}
				if rs.HardState.Term < 2 {
					t.Fatalf("hard state %+v lost", rs.HardState)
				}
				segs, snaps, other := walFiles(t, dir)
				if len(snaps) != 1 || len(other) != 0 {
					t.Fatalf("after recovery: segments %v, snapshots %v, other files %v; want one snapshot and no leftovers", segs, snaps, other)
				}
				// It keeps working: a write, then another restart.
				next := rs.Snapshot.Index + uint64(len(rs.Entries)) + 1
				if err := r.Save(nil, 0, ents(rs.HardState.Term, next, next), nil); err != nil {
					t.Fatal(err)
				}
				r.Close()
				r2, err := OpenWAL(dir, WALOptions{SegmentBytes: 128})
				if err != nil {
					t.Fatal(err)
				}
				rs2, _ := r2.Load()
				r2.Close()
				if n := len(rs2.Entries); n != len(rs.Entries)+1 || rs2.Entries[n-1].Index != next {
					t.Fatalf("after a write and a restart: %d entries, want %d", n, len(rs.Entries)+1)
				}
			})
		}
		if !sawOld || !sawNew {
			t.Fatalf("%s: outcomes old %v new %v; want both across the crash points", o.name, sawOld, sawNew)
		}
	}
}
