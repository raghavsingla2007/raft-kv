package storage

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// faultFS wraps the real file system in a temp dir and injects faults:
// the n-th Write (1-based, counted over all files) fails after writing
// shortBytes of its buffer (0: nothing written), the n-th Sync or SyncDir
// fails. It counts every call.
type faultFS struct {
	OSFS
	failWrite, failSync, failDirSync int
	shortBytes                       int

	writes, syncs, dirSyncs, creates int
	dirSyncedAt                      []string // the directory of every SyncDir
}

type faultFile struct {
	f  File
	fs *faultFS
}

func (fs *faultFS) Create(path string) (File, error) {
	fs.creates++
	f, err := fs.OSFS.Create(path)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: f, fs: fs}, nil
}

func (fs *faultFS) OpenAppend(path string) (File, error) {
	f, err := fs.OSFS.OpenAppend(path)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: f, fs: fs}, nil
}

func (fs *faultFS) SyncDir(dir string) error {
	fs.dirSyncs++
	fs.dirSyncedAt = append(fs.dirSyncedAt, dir)
	if fs.dirSyncs == fs.failDirSync {
		return errors.New("injected directory fsync error")
	}
	return fs.OSFS.SyncDir(dir)
}

func (f *faultFile) Write(p []byte) (int, error) {
	f.fs.writes++
	if f.fs.writes == f.fs.failWrite {
		n, _ := f.f.Write(p[:min(f.fs.shortBytes, len(p))])
		return n, errors.New("injected write error")
	}
	return f.f.Write(p)
}

func (f *faultFile) Sync() error {
	f.fs.syncs++
	if f.fs.syncs == f.fs.failSync {
		return errors.New("injected fsync error")
	}
	return f.f.Sync()
}

func (f *faultFile) Close() error { return f.f.Close() }

func openWAL(t *testing.T, dir string, opts WALOptions) *WAL {
	t.Helper()
	w, err := OpenWAL(dir, opts)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

func walSave(t *testing.T, w *WAL, h *raft.HardState, trunc uint64, es []raft.Entry) {
	t.Helper()
	if err := w.Save(h, trunc, es, nil); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func loadPairs(t *testing.T, w *WAL) (raft.HardState, [][2]uint64) {
	t.Helper()
	rs, err := w.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return summary(rs)
}

// onlySegment returns the path of the WAL's only segment.
func onlySegment(t *testing.T, dir string) string {
	t.Helper()
	names, err := OSFS{}.List(dir)
	if err != nil || len(names) != 1 {
		t.Fatalf("segments %v, %v; want exactly one", names, err)
	}
	return filepath.Join(dir, names[0])
}

// recordBounds returns the start offset of every record in data and the
// end of the last one.
func recordBounds(t *testing.T, data []byte) []int {
	t.Helper()
	var offs []int
	off := 0
	for off < len(data) {
		_, _, n, ok := decodeRecord(data[off:])
		if !ok {
			t.Fatalf("bad record at %d", off)
		}
		offs = append(offs, off)
		off += n
	}
	return append(offs, off)
}

// replayRecords applies the first k records of data to an empty state.
func replayRecords(t *testing.T, data []byte, bounds []int, k int) (raft.HardState, [][2]uint64) {
	t.Helper()
	var st memState
	for i := range k {
		typ, payload, _, _ := decodeRecord(data[bounds[i]:])
		r, err := parseRecord(typ, payload)
		if err != nil {
			t.Fatal(err)
		}
		st.apply(r)
	}
	var pairs [][2]uint64
	for _, e := range st.entries {
		pairs = append(pairs, [2]uint64{e.Index, e.Term})
	}
	return st.hs, pairs
}

// TestWAL_RecoversAcrossReopen: what Save returned for is there after the
// WAL is reopened, and the reopened WAL keeps appending after it.
func TestWAL_RecoversAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	w := openWAL(t, dir, WALOptions{})
	walSave(t, w, hs(1, 1), 0, ents(1, 1, 3))
	w.Close()
	w = openWAL(t, dir, WALOptions{})
	h, pairs := loadPairs(t, w)
	if h != *hs(1, 1) || !equalPairs(pairs, [][2]uint64{{1, 1}, {2, 1}, {3, 1}}) {
		t.Fatalf("after reopen: %+v %v", h, pairs)
	}
	walSave(t, w, hs(2, 2), 3, ents(2, 3, 4))
	if _, err := w.Load(); err == nil {
		t.Fatal("Load after Save succeeded; it must be called before the first Save")
	}
	w.Close()
	h, pairs = loadPairs(t, openWAL(t, dir, WALOptions{}))
	if h != *hs(2, 2) || !equalPairs(pairs, [][2]uint64{{1, 1}, {2, 1}, {3, 2}, {4, 2}}) {
		t.Fatalf("after the second reopen: %+v %v", h, pairs)
	}
}

// TestWAL_TruncatedAtEveryOffsetOfTheLastBatch: the file is cut at every
// byte offset inside the last Save's records (a torn write of the last
// batch, which ends with the last record). Recovery must return exactly
// the records that were fully written, truncate the torn bytes, and keep
// working (P19: a torn tail is not fatal).
func TestWAL_TruncatedAtEveryOffsetOfTheLastBatch(t *testing.T) {
	src := t.TempDir()
	w := openWAL(t, src, WALOptions{})
	walSave(t, w, hs(1, 1), 0, ents(1, 1, 2))
	walSave(t, w, hs(2, 2), 2, append(ents(2, 2, 3), raft.Entry{Index: 4, Term: 2, Type: raft.EntryNoop}))
	w.Close()
	full, err := os.ReadFile(onlySegment(t, src))
	if err != nil {
		t.Fatal(err)
	}
	bounds := recordBounds(t, full)
	// Records: HS, E1, E2 (first batch), HS, Trunc, E2', E3', E4' (second).
	if len(bounds) != 9 {
		t.Fatalf("%d records, want 8", len(bounds)-1)
	}
	lastBatchStart := bounds[3]
	for cut := lastBatchStart; cut < len(full); cut++ {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, segmentName(1, 1)), full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		whole := 0 // records fully inside full[:cut]
		for whole+1 < len(bounds) && bounds[whole+1] <= cut {
			whole++
		}
		wantHS, want := replayRecords(t, full, bounds, whole)
		// NoSync: durability is not what this test is about, and an
		// fsync per offset is slow (F_FULLFSYNC on macOS).
		w, err := OpenWAL(dir, WALOptions{NoSync: true})
		if err != nil {
			t.Fatalf("cut at %d: OpenWAL: %v", cut, err)
		}
		gotHS, got := loadPairs(t, w)
		if gotHS != wantHS || !equalPairs(got, want) {
			t.Fatalf("cut at %d: loaded %+v %v, want the %d fully written records: %+v %v", cut, gotHS, got, whole, wantHS, want)
		}
		if torn := w.Torn(); (torn != nil) != (cut != bounds[whole]) || (torn != nil && torn.Offset != int64(bounds[whole])) {
			t.Fatalf("cut at %d: torn = %+v, want a truncation to %d only if bytes were dropped", cut, torn, bounds[whole])
		}
		// The torn bytes are gone and the WAL appends after the prefix.
		next := uint64(len(want)) + 1
		walSave(t, w, nil, 0, ents(3, next, next))
		w.Close()
		w2 := openWAL(t, dir, WALOptions{NoSync: true})
		_, got2 := loadPairs(t, w2)
		if !equalPairs(got2, append(slices.Clone(want), [2]uint64{next, 3})) || w2.Torn() != nil {
			t.Fatalf("cut at %d: after appending: %v (torn %+v)", cut, got2, w2.Torn())
		}
		w2.Close()
	}
}

// TestWAL_BitFlipInAMiddleRecordIsCorruption: one bit flipped anywhere in
// a record that is followed by valid records (header or payload) makes
// OpenWAL refuse to start with ErrCorrupt, in the last segment and in an
// earlier one (P19: mid-log damage is never skipped silently).
func TestWAL_BitFlipInAMiddleRecordIsCorruption(t *testing.T) {
	for _, segBytes := range []int64{0, 1} { // one segment; one record batch per segment
		src := t.TempDir()
		w := openWAL(t, src, WALOptions{SegmentBytes: segBytes})
		walSave(t, w, hs(1, 1), 0, ents(1, 1, 1))
		walSave(t, w, nil, 0, []raft.Entry{{Index: 2, Term: 1, Data: []byte("middle record")}})
		walSave(t, w, nil, 0, ents(1, 3, 3))
		w.Close()
		names, err := OSFS{}.List(src)
		if err != nil {
			t.Fatal(err)
		}
		// The middle record: the second batch's only record.
		seg, start := names[0], -1
		if len(names) == 1 {
			data, _ := os.ReadFile(filepath.Join(src, seg))
			start = recordBounds(t, data)[2]
		} else {
			seg, start = names[1], 0
		}
		data, err := os.ReadFile(filepath.Join(src, seg))
		if err != nil {
			t.Fatal(err)
		}
		_, _, n, _ := decodeRecord(data[start:])
		for i := start; i < start+n; i++ {
			for bit := range 8 {
				dir := t.TempDir()
				for _, name := range names {
					b, _ := os.ReadFile(filepath.Join(src, name))
					if name == seg {
						b = slices.Clone(b)
						b[i] ^= 1 << bit
					}
					if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
						t.Fatal(err)
					}
				}
				if w, err := OpenWAL(dir, WALOptions{}); !errors.Is(err, ErrCorrupt) {
					if w != nil {
						w.Close()
					}
					t.Fatalf("%d segment(s): flipped bit %d of byte %d of %s: err = %v, want ErrCorrupt", len(names), bit, i, seg, err)
				}
			}
		}
	}
}

// TestWAL_TornRecordWithValidRecordAfterItIsCorruption: a bad record
// followed by a valid one is not a torn tail.
func TestWAL_TornRecordWithValidRecordAfterItIsCorruption(t *testing.T) {
	dir := t.TempDir()
	var b []byte
	b = append(b, encodeBatch(hs(1, 1), 0, ents(1, 1, 1))...)
	b = append(b, 0xff, 0xff, 0xff) // garbage, then a valid record
	b = append(b, encodeBatch(nil, 0, ents(1, 2, 2))...)
	if err := os.WriteFile(filepath.Join(dir, segmentName(1, 1)), b, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWAL(dir, WALOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

// encodeBatch encodes one Save's records (hard state, truncation,
// entries), for tests that build segments by hand.
func encodeBatch(h *raft.HardState, trunc uint64, es []raft.Entry) []byte {
	var recs []record
	if h != nil {
		recs = append(recs, record{kind: recHardState, hs: *h})
	}
	if trunc != 0 {
		recs = append(recs, record{kind: recTruncate, truncateFrom: trunc})
	}
	for _, e := range es {
		recs = append(recs, record{kind: recEntry, entry: e})
	}
	return encodeRecords(recs)
}

// TestWAL_ReservedAndInvalidRecords: a SnapshotMarker record at index 0 or
// naming a snapshot file that does not exist, and records with a valid CRC
// that do not continue the log, make OpenWAL refuse to start.
func TestWAL_ReservedAndInvalidRecords(t *testing.T) {
	marker := appendRecord(nil, recTypeSnapshotMarker, make([]byte, 16))
	tests := []struct {
		name string
		data []byte
	}{
		{"snapshot marker at index 0", append(encodeBatch(hs(1, 1), 0, ents(1, 1, 1)), marker...)},
		{"snapshot marker without its snapshot file", append(encodeBatch(hs(1, 1), 0, ents(1, 1, 1)),
			appendRecord(nil, recTypeSnapshotMarker, []byte{5, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0})...)},
		{"entry gap", append(encodeBatch(hs(1, 1), 0, ents(1, 1, 1)), encodeBatch(nil, 0, ents(1, 3, 3))...)},
		{"truncate beyond the log", append(encodeBatch(hs(1, 1), 0, ents(1, 1, 1)), appendRecord(nil, recTypeTruncate, []byte{5, 0, 0, 0, 0, 0, 0, 0})...)},
		{"bad hard state length", append(appendRecord(nil, recTypeHardState, []byte{1}), encodeBatch(hs(1, 1), 0, nil)...)},
		{"bad entry type", append(appendRecord(nil, recTypeEntry, append(make([]byte, 16), 9)), encodeBatch(hs(1, 1), 0, nil)...)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, segmentName(1, 1)), tt.data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenWAL(dir, WALOptions{}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

// TestWAL_RecordFormat: the record layout of docs/PLAN.md §4.6.
func TestWAL_RecordFormat(t *testing.T) {
	b := encodeBatch(nil, 0, []raft.Entry{{Index: 7, Term: 3, Type: raft.EntryNoop}})
	want := []byte{17, 0, 0, 0} // length of the payload
	if !slices.Equal(b[0:4], want) || b[8] != recTypeEntry || len(b) != recordHeaderSize+17 {
		t.Fatalf("record %x", b)
	}
	typ, payload, n, ok := decodeRecord(b)
	if !ok || typ != recTypeEntry || n != len(b) {
		t.Fatalf("decode: %v %v %v", typ, n, ok)
	}
	r, err := parseRecord(typ, payload)
	if err != nil || r.entry.Index != 7 || r.entry.Term != 3 || r.entry.Type != raft.EntryNoop || r.entry.Data != nil {
		t.Fatalf("parse: %+v %v", r, err)
	}
	b[recordHeaderSize] ^= 1
	if _, _, _, ok := decodeRecord(b); ok {
		t.Fatal("decode accepted a record with a bad CRC")
	}
}

// TestWAL_DirectoryIsSyncedWhenASegmentIsCreated: creating the WAL and
// every rotation fsync the directory, so the new segment file survives a
// power loss; segments rotate at SegmentBytes and replay in order.
func TestWAL_DirectoryIsSyncedWhenASegmentIsCreated(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	fs := &faultFS{}
	w := openWAL(t, dir, WALOptions{FS: fs, SegmentBytes: 100})
	if fs.creates != 1 || fs.dirSyncs != 2 || fs.dirSyncedAt[1] != dir || fs.dirSyncedAt[0] != filepath.Dir(dir) {
		t.Fatalf("new WAL: %d creates, directory syncs %v; want 1 create, the parent then the WAL directory", fs.creates, fs.dirSyncedAt)
	}
	for i := uint64(1); i <= 10; i++ {
		walSave(t, w, hs(1, 1), 0, ents(1, i, i))
	}
	segs, err := w.Segments()
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) < 3 || fs.creates != len(segs) || fs.dirSyncs != len(segs)+1 {
		t.Fatalf("%d segments %v, %d creates, %d directory syncs; want a directory sync per created segment", len(segs), segs, fs.creates, fs.dirSyncs)
	}
	if fs.syncs != 10 || fs.writes != 10 {
		t.Fatalf("%d writes and %d fsyncs for 10 Saves, want one each per Save (group commit)", fs.writes, fs.syncs)
	}
	w.Close()
	h, pairs := loadPairs(t, openWAL(t, dir, WALOptions{SegmentBytes: 100}))
	if h != *hs(1, 1) || !equalPairs(pairs, manyPairsTerm(10, 1)) {
		t.Fatalf("after reopen: %+v %v", h, pairs)
	}
}

func manyPairsTerm(n, term uint64) [][2]uint64 {
	var out [][2]uint64
	for i := uint64(1); i <= n; i++ {
		out = append(out, [2]uint64{i, term})
	}
	return out
}

// TestWAL_WriteAndFsyncErrorsAreFatal: a write error, a short write, an
// fsync error and a directory fsync error each fail the Save with
// ErrFatal, and the WAL then refuses every later Save without touching the
// disk again: no retry, no continuing (the fsyncgate lesson, see Save).
// Recovery afterwards returns at most what was fully written.
func TestWAL_WriteAndFsyncErrorsAreFatal(t *testing.T) {
	tests := []struct {
		name string
		fs   faultFS
	}{
		{"write error", faultFS{failWrite: 2}},
		{"short write", faultFS{failWrite: 2, shortBytes: 20}},
		{"fsync error", faultFS{failSync: 2}},
		{"directory fsync error on rotation", faultFS{failDirSync: 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			fs := tt.fs
			w := openWAL(t, dir, WALOptions{FS: &fs, SegmentBytes: 40})
			walSave(t, w, hs(1, 1), 0, ents(1, 1, 1))
			err := w.Save(nil, 0, ents(1, 2, 2), nil)
			if !errors.Is(err, ErrFatal) {
				t.Fatalf("second Save: err = %v, want ErrFatal", err)
			}
			writes, syncs, dirSyncs := fs.writes, fs.syncs, fs.dirSyncs
			for range 3 {
				if err := w.Save(nil, 0, ents(1, 2, 2), nil); !errors.Is(err, ErrFatal) {
					t.Fatalf("Save after the failure: err = %v, want ErrFatal", err)
				}
			}
			if fs.writes != writes || fs.syncs != syncs || fs.dirSyncs != dirSyncs {
				t.Fatal("the WAL touched the disk again after a fatal error")
			}
			if !errors.Is(w.Err(), ErrFatal) {
				t.Fatalf("Err = %v", w.Err())
			}
			w.Close()
			// Restart: the first Save is there, and the failed one is there
			// only if it was fully written (a short write is a torn tail).
			_, pairs := loadPairs(t, openWAL(t, dir, WALOptions{}))
			if !equalPairs(pairs, [][2]uint64{{1, 1}}) && !equalPairs(pairs, [][2]uint64{{1, 1}, {2, 1}}) {
				t.Fatalf("after restart: %v", pairs)
			}
			if tt.name == "write error" || tt.name == "short write" {
				if !equalPairs(pairs, [][2]uint64{{1, 1}}) {
					t.Fatalf("after a failed write: %v, want only the first Save", pairs)
				}
			}
		})
	}
}

// TestWAL_NoSyncSkipsEveryFsync: -fsync=false (UNSAFE) writes without
// fsync.
func TestWAL_NoSyncSkipsEveryFsync(t *testing.T) {
	fs := &faultFS{}
	w := openWAL(t, t.TempDir(), WALOptions{FS: fs, NoSync: true})
	walSave(t, w, hs(1, 1), 0, ents(1, 1, 3))
	if fs.syncs != 0 || fs.dirSyncs != 0 || fs.writes != 1 {
		t.Fatalf("%d fsyncs, %d directory fsyncs, %d writes; want 0, 0, 1", fs.syncs, fs.dirSyncs, fs.writes)
	}
}

// TestWAL_RejectsUnexpectedSegmentNames: an unknown wal-* file or a gap in
// the segment sequence is corruption.
func TestWAL_RejectsUnexpectedSegmentNames(t *testing.T) {
	for _, names := range [][]string{{"wal-x.log"}, {segmentName(1, 1), segmentName(3, 5)}} {
		dir := t.TempDir()
		for _, n := range names {
			if err := os.WriteFile(filepath.Join(dir, n), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := OpenWAL(dir, WALOptions{}); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "segment") && !strings.Contains(err.Error(), "name") {
			t.Fatalf("%v: err = %v, want ErrCorrupt", names, err)
		}
	}
}
