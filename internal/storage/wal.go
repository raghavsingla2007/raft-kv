package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"slices"
	"strings"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// File WAL (docs/PLAN.md §4.6): the real nodes' Storage.
//
// The log is a sequence of segment files wal-<seq:016x>-<firstIndex:016x>.log
// in one directory, rotated when a segment reaches SegmentBytes. Each
// segment is a sequence of records:
//
//	uint32 length | uint32 crc32c(type ‖ payload) | uint8 type | payload
//
// little-endian, where length is len(payload). Save encodes all records of
// one Ready into one buffer, issues one write and then one fsync (group
// commit), and returns only once the data is durable.
//
// Recovery reads every record in order. A short or bad record (CRC
// mismatch, or a length that runs past the end of the file) in the last
// segment, with no valid record anywhere after it, is a torn write: the
// file is truncated there and the WAL continues with the records before
// it (an unsynced Ready may survive in part, exactly like MemStorage's
// CrashKeepPrefix). A bad record anywhere else, or one followed by a valid
// record, is corruption: Open refuses to start, because silently dropping
// acknowledged data would break safety (P19).
//
// Snapshots (task 7.4, docs/PLAN.md §4.6, §6). A snapshot lives in its own
// file snap-<index:016x>-<term:016x>.snap next to the segments:
//
//	"RKVSNAP1" | index u64 | term u64 | len u64 | data | crc32c u32
//
// written to snap.tmp, fsynced, renamed and made durable with a directory
// fsync. A snapshot marker record (SnapshotMarker(index, term)) resets
// the log to an empty log after that snapshot. Taking a snapshot
// (Compact) or installing one from the leader (Save with a snapshot)
// rewrites the log into a new segment: [marker, hard state, every entry
// after the snapshot], written to wal.tmp, fsynced and renamed into place
// as the next segment, so it is either complete or absent (a torn rewrite
// would otherwise shadow the old log with a partial one). That rename is
// the commit point; only afterwards are the older segments deleted, oldest
// first (the sequence stays contiguous), then the older snapshot files.
// Recovery replays every segment (a marker resets the log), loads the
// snapshot file the last marker names (missing or damaged: corruption),
// and finishes an interrupted compaction: it deletes the segments before
// the last marker's, every other snapshot file and the tmp files.

// Record types. TypeSnapshotMarker resets the log after a snapshot.
const (
	recTypeEntry          byte = 1
	recTypeHardState      byte = 2
	recTypeTruncate       byte = 3
	recTypeSnapshotMarker byte = 4
)

// recordHeaderSize is the size of length + crc + type.
const recordHeaderSize = 9

// maxRecordPayload bounds a record's payload; a larger length can only be
// a damaged header.
const maxRecordPayload = 256 << 20

// DefaultSegmentBytes is the size at which the WAL starts a new segment.
const DefaultSegmentBytes = 64 << 20

// Temporary files of a snapshot and of a rewritten segment, renamed into
// place once complete and durable.
const (
	snapTmpName    = "snap.tmp"
	segmentTmpName = "wal.tmp"
)

var snapFileMagic = [8]byte{'R', 'K', 'V', 'S', 'N', 'A', 'P', '1'}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is wrapped by the error Open returns for a damaged WAL that
// is not a torn tail. The node must not start.
var ErrCorrupt = errors.New("storage: WAL corrupt")

// ErrFatal is wrapped by every error a write or fsync failure leaves
// behind. After it the WAL refuses all further writes: the process must
// stop and recover from what is on disk.
var ErrFatal = errors.New("storage: WAL failed")

// WALOptions configures a WAL.
type WALOptions struct {
	// FS is the file system; nil means OSFS.
	FS FS
	// SegmentBytes is the rotation size; 0 means DefaultSegmentBytes.
	SegmentBytes int64
	// NoSync skips every fsync. UNSAFE: an acknowledged write can be lost
	// in a power failure. For benchmarks only (docs/PLAN.md §4.6).
	NoSync bool
	// Logf, if non-nil, receives warnings (a torn tail was truncated).
	Logf func(format string, args ...any)
}

// WAL is the file-backed Storage. It is not safe for concurrent use: the
// server driver's single goroutine owns it.
type WAL struct {
	dir  string
	opts WALOptions
	fs   FS

	// state is the durable state: recovered by Open and kept up to date
	// by Save and Compact (a compaction rewrites the entries after the
	// snapshot into a new segment). Load returns a copy; it is called
	// once, before the first Save.
	state memState
	saved bool

	seq     uint64 // sequence number of the current segment
	seg     File   // current segment, open for appending
	segName string
	segSize int64
	err     error // sticky fatal error
	closed  bool
	torn    *TornTail
}

var _ Storage = (*WAL)(nil)

// TornTail describes a torn write that Open truncated.
type TornTail struct {
	Segment string
	Offset  int64 // the file was truncated to this size
	Dropped int64 // bytes dropped
}

// OpenWAL opens (or creates) the WAL in dir, recovers its state and
// truncates a torn tail. It returns an error wrapping ErrCorrupt if the WAL
// is damaged anywhere but at its tail.
func OpenWAL(dir string, opts WALOptions) (*WAL, error) {
	w := &WAL{dir: dir, opts: opts, fs: opts.FS}
	if w.fs == nil {
		w.fs = OSFS{}
	}
	if w.opts.SegmentBytes <= 0 {
		w.opts.SegmentBytes = DefaultSegmentBytes
	}
	if err := w.fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	segs, err := w.segments()
	if err != nil {
		return nil, err
	}
	// A segment that starts with a snapshot marker was written whole by a
	// compaction (renamed into place) and holds the entire state: replay
	// starts at the last such segment. The ones before it are obsolete
	// (an interrupted compaction may have deleted some of them already,
	// so they may not even replay on their own) and are deleted below.
	datas := make([][]byte, len(segs))
	start := 0
	for i, sg := range segs {
		if datas[i], err = w.fs.ReadFile(filepath.Join(dir, sg.name)); err != nil {
			return nil, err
		}
		if startsWithMarker(datas[i]) {
			start = i
		}
	}
	var resetSeq uint64 // the segment replay starts at, if it has a marker
	if len(segs) > 0 {
		if first := segs[start]; startsWithMarker(datas[start]) {
			resetSeq = first.seq
		} else if first.seq != 1 {
			return nil, fmt.Errorf("%w: the first segment %s is not segment 1 and does not start with a snapshot marker (segments are missing)", ErrCorrupt, first.name)
		}
	}
	for i := start; i < len(segs); i++ {
		sg, data := segs[i], datas[i]
		last := i == len(segs)-1
		good, err := w.replay(sg.name, data, last)
		if err != nil {
			return nil, err
		}
		if good < int64(len(data)) {
			// A torn tail of the last segment: cut it off and make the
			// cut durable before anything is appended after it.
			path := filepath.Join(dir, sg.name)
			if err := w.fs.Truncate(path, good); err != nil {
				return nil, err
			}
			w.torn = &TornTail{Segment: sg.name, Offset: good, Dropped: int64(len(data)) - good}
			if w.opts.Logf != nil {
				w.opts.Logf("storage: WAL %s: torn write at offset %d, dropped %d bytes", sg.name, good, w.torn.Dropped)
			}
			data = data[:good]
		}
		if last {
			w.seq, w.segName, w.segSize = sg.seq, sg.name, int64(len(data))
		}
	}
	if w.state.snap.Index > 0 {
		data, err := w.readSnapshot(w.state.snap.Index, w.state.snap.Term)
		if err != nil {
			return nil, err
		}
		w.state.snap.Data = data
	}
	if err := w.cleanup(resetSeq, segs); err != nil {
		return nil, err
	}
	if len(segs) == 0 {
		// A new WAL: make the directory's own entry durable too.
		if !w.opts.NoSync {
			if err := w.fs.SyncDir(filepath.Dir(filepath.Clean(dir))); err != nil {
				return nil, fmt.Errorf("%w: fsync directory: %v", ErrFatal, err)
			}
		}
		if err := w.newSegment(1); err != nil {
			return nil, err
		}
		return w, nil
	}
	f, err := w.fs.OpenAppend(filepath.Join(dir, w.segName))
	if err != nil {
		return nil, err
	}
	w.seg = f
	if !w.opts.NoSync {
		if err := f.Sync(); err != nil { // makes a truncation durable
			f.Close()
			return nil, fmt.Errorf("%w: fsync %s: %v", ErrFatal, w.segName, err)
		}
	}
	return w, nil
}

type segment struct {
	name  string
	seq   uint64
	first uint64
}

// segments lists the segment files in sequence order.
func (w *WAL) segments() ([]segment, error) {
	names, err := w.fs.List(w.dir)
	if err != nil {
		return nil, err
	}
	var segs []segment
	for _, n := range names {
		if !strings.HasPrefix(n, "wal-") || !strings.HasSuffix(n, ".log") {
			continue
		}
		var sg segment
		if _, err := fmt.Sscanf(n, "wal-%016x-%016x.log", &sg.seq, &sg.first); err != nil || segmentName(sg.seq, sg.first) != n {
			return nil, fmt.Errorf("%w: unexpected file name %s", ErrCorrupt, n)
		}
		sg.name = n
		segs = append(segs, sg)
	}
	// Segments before the last compaction's are deleted oldest first, so
	// the sequence may start above 1 but never has a gap.
	slices.SortFunc(segs, func(a, b segment) int {
		switch {
		case a.seq < b.seq:
			return -1
		case a.seq > b.seq:
			return 1
		}
		return 0
	})
	for i, sg := range segs {
		if i > 0 && sg.seq != segs[i-1].seq+1 {
			return nil, fmt.Errorf("%w: segment sequence has a gap before %s", ErrCorrupt, sg.name)
		}
	}
	return segs, nil
}

func snapshotName(index, term uint64) string {
	return fmt.Sprintf("snap-%016x-%016x.snap", index, term)
}

// startsWithMarker reports whether a segment's first record is a valid
// snapshot marker (the segment a compaction wrote).
func startsWithMarker(data []byte) bool {
	typ, _, _, ok := decodeRecord(data)
	return ok && typ == recTypeSnapshotMarker
}

// encodeSnapshot encodes a snapshot file.
func encodeSnapshot(index, term uint64, data []byte) []byte {
	b := append([]byte(nil), snapFileMagic[:]...)
	b = binary.LittleEndian.AppendUint64(b, index)
	b = binary.LittleEndian.AppendUint64(b, term)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(data)))
	b = append(b, data...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

// readSnapshot reads and checks the snapshot file of (index, term). The
// last snapshot marker names it, so it must exist and be intact: it was
// durable before the marker was written.
func (w *WAL) readSnapshot(index, term uint64) ([]byte, error) {
	name := snapshotName(index, term)
	b, err := w.fs.ReadFile(filepath.Join(w.dir, name))
	if err != nil {
		return nil, fmt.Errorf("%w: the WAL's snapshot marker names %s: %v", ErrCorrupt, name, err)
	}
	const head = 8 + 8 + 8 + 8
	if len(b) < head+4 || [8]byte(b[:8]) != snapFileMagic {
		return nil, fmt.Errorf("%w: %s: not a snapshot file", ErrCorrupt, name)
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	n := binary.LittleEndian.Uint64(b[24:32])
	switch {
	case crc32.Checksum(body, crcTable) != sum:
		return nil, fmt.Errorf("%w: %s: CRC mismatch", ErrCorrupt, name)
	case binary.LittleEndian.Uint64(b[8:16]) != index || binary.LittleEndian.Uint64(b[16:24]) != term:
		return nil, fmt.Errorf("%w: %s: header names another snapshot", ErrCorrupt, name)
	case n != uint64(len(body)-head):
		return nil, fmt.Errorf("%w: %s: length mismatch", ErrCorrupt, name)
	}
	return slices.Clone(body[head:]), nil
}

// cleanup finishes an interrupted compaction and removes leftovers: the
// segments before resetSeq (the last segment written by a compaction,
// which holds everything after its snapshot), every snapshot file but
// the current one, and the tmp files of an unfinished snapshot or
// rewrite. Nothing it removes is part of the recovered state.
func (w *WAL) cleanup(resetSeq uint64, segs []segment) error {
	names, err := w.fs.List(w.dir)
	if err != nil {
		return err
	}
	keep := ""
	if w.state.snap.Index > 0 {
		keep = snapshotName(w.state.snap.Index, w.state.snap.Term)
	}
	var remove []string
	for _, sg := range segs {
		if sg.seq < resetSeq {
			remove = append(remove, sg.name)
		}
	}
	for _, n := range names {
		switch {
		case n == snapTmpName || n == segmentTmpName:
			remove = append(remove, n)
		case strings.HasPrefix(n, "snap-") && strings.HasSuffix(n, ".snap") && n != keep:
			remove = append(remove, n)
		}
	}
	if len(remove) == 0 {
		return nil
	}
	for _, n := range remove {
		if err := w.fs.Remove(filepath.Join(w.dir, n)); err != nil {
			return err
		}
		if w.opts.Logf != nil {
			w.opts.Logf("storage: WAL %s: removed %s, left by an interrupted compaction", w.dir, n)
		}
	}
	if !w.opts.NoSync {
		if err := w.fs.SyncDir(w.dir); err != nil {
			return fmt.Errorf("%w: fsync directory %s: %v", ErrFatal, w.dir, err)
		}
	}
	return nil
}

func segmentName(seq, first uint64) string {
	return fmt.Sprintf("wal-%016x-%016x.log", seq, first)
}

// replay applies the records of one segment to w.state and returns the
// length of the valid prefix. Only the last segment may end in a torn
// record (then good < len(data)); anything else is corruption.
func (w *WAL) replay(name string, data []byte, last bool) (good int64, err error) {
	off := 0
	for off < len(data) {
		typ, payload, n, ok := decodeRecord(data[off:])
		if !ok {
			if !last {
				return 0, fmt.Errorf("%w: %s: bad record at offset %d in a segment that is not the last", ErrCorrupt, name, off)
			}
			if p, found := nextValidRecord(data, off+1); found {
				return 0, fmt.Errorf("%w: %s: bad record at offset %d followed by a valid record at offset %d", ErrCorrupt, name, off, p)
			}
			return int64(off), nil // torn tail
		}
		r, err := parseRecord(typ, payload)
		if err != nil {
			return 0, fmt.Errorf("%w: %s: record at offset %d: %v", ErrCorrupt, name, off, err)
		}
		if err := checkApply(&w.state, r); err != nil {
			return 0, fmt.Errorf("%w: %s: record at offset %d: %v", ErrCorrupt, name, off, err)
		}
		w.state.apply(r)
		off += n
	}
	return int64(off), nil
}

// decodeRecord decodes the record at the start of b. ok is false if the
// header is incomplete, the length is implausible or runs past b, the type
// is unknown, or the CRC does not match.
func decodeRecord(b []byte) (typ byte, payload []byte, n int, ok bool) {
	if len(b) < recordHeaderSize {
		return 0, nil, 0, false
	}
	l := binary.LittleEndian.Uint32(b[0:4])
	if l > maxRecordPayload || int(l) > len(b)-recordHeaderSize {
		return 0, nil, 0, false
	}
	sum := binary.LittleEndian.Uint32(b[4:8])
	typ = b[8]
	if typ < recTypeEntry || typ > recTypeSnapshotMarker {
		return 0, nil, 0, false
	}
	n = recordHeaderSize + int(l)
	if crc32.Checksum(b[8:n], crcTable) != sum {
		return 0, nil, 0, false
	}
	return typ, b[recordHeaderSize:n], n, true
}

// nextValidRecord reports whether a valid record starts at any offset
// >= from.
func nextValidRecord(data []byte, from int) (int, bool) {
	for p := from; p+recordHeaderSize <= len(data); p++ {
		if _, _, _, ok := decodeRecord(data[p:]); ok {
			return p, true
		}
	}
	return 0, false
}

// parseRecord decodes a record's payload strictly.
func parseRecord(typ byte, p []byte) (record, error) {
	switch typ {
	case recTypeEntry:
		if len(p) < 17 {
			return record{}, errors.New("short entry record")
		}
		et := raft.EntryType(p[16])
		if et != raft.EntryNormal && et != raft.EntryNoop {
			return record{}, fmt.Errorf("unknown entry type %d", p[16])
		}
		e := raft.Entry{
			Index: binary.LittleEndian.Uint64(p[0:8]),
			Term:  binary.LittleEndian.Uint64(p[8:16]),
			Type:  et,
		}
		if len(p) > 17 {
			e.Data = slices.Clone(p[17:])
		}
		return record{kind: recEntry, entry: e}, nil
	case recTypeHardState:
		if len(p) != 16 {
			return record{}, errors.New("bad hard state record length")
		}
		return record{kind: recHardState, hs: raft.HardState{
			Term: binary.LittleEndian.Uint64(p[0:8]),
			Vote: raft.ID(binary.LittleEndian.Uint64(p[8:16])),
		}}, nil
	case recTypeTruncate:
		if len(p) != 8 {
			return record{}, errors.New("bad truncate record length")
		}
		return record{kind: recTruncate, truncateFrom: binary.LittleEndian.Uint64(p)}, nil
	case recTypeSnapshotMarker:
		if len(p) != 16 {
			return record{}, errors.New("bad snapshot marker record length")
		}
		snap := raft.Snapshot{Index: binary.LittleEndian.Uint64(p[0:8]), Term: binary.LittleEndian.Uint64(p[8:16])}
		if snap.Index == 0 || snap.Term == 0 {
			return record{}, fmt.Errorf("snapshot marker at (%d, t%d)", snap.Index, snap.Term)
		}
		return record{kind: recReset, snap: snap}, nil
	}
	return record{}, fmt.Errorf("unknown record type %d", typ)
}

// checkApply checks that r continues st: entries follow the last index
// and a truncation stays inside the log.
func checkApply(st *memState, r record) error {
	switch r.kind {
	case recEntry:
		if r.entry.Index != st.lastIndex()+1 {
			return fmt.Errorf("entry index %d does not follow index %d", r.entry.Index, st.lastIndex())
		}
	case recTruncate:
		if r.truncateFrom <= st.snap.Index || r.truncateFrom > st.lastIndex() {
			return fmt.Errorf("truncate from %d outside log [%d,%d]", r.truncateFrom, st.snap.Index+1, st.lastIndex())
		}
	}
	return nil
}

// appendRecord appends one encoded record to b.
func appendRecord(b []byte, typ byte, payload []byte) []byte {
	var h [recordHeaderSize]byte
	binary.LittleEndian.PutUint32(h[0:4], uint32(len(payload)))
	h[8] = typ
	crc := crc32.Update(0, crcTable, h[8:9])
	crc = crc32.Update(crc, crcTable, payload)
	binary.LittleEndian.PutUint32(h[4:8], crc)
	b = append(b, h[:]...)
	return append(b, payload...)
}

// encodeRecords encodes records (a snapshot record is written as a
// marker; its data lives in the snapshot file).
func encodeRecords(recs []record) []byte {
	var b, p []byte
	for _, r := range recs {
		switch r.kind {
		case recHardState:
			p = binary.LittleEndian.AppendUint64(p[:0], r.hs.Term)
			p = binary.LittleEndian.AppendUint64(p, uint64(r.hs.Vote))
			b = appendRecord(b, recTypeHardState, p)
		case recTruncate:
			p = binary.LittleEndian.AppendUint64(p[:0], r.truncateFrom)
			b = appendRecord(b, recTypeTruncate, p)
		case recEntry:
			e := r.entry
			p = binary.LittleEndian.AppendUint64(p[:0], e.Index)
			p = binary.LittleEndian.AppendUint64(p, e.Term)
			p = append(p, byte(e.Type))
			p = append(p, e.Data...)
			b = appendRecord(b, recTypeEntry, p)
		case recSnapshot, recReset:
			p = binary.LittleEndian.AppendUint64(p[:0], r.snap.Index)
			p = binary.LittleEndian.AppendUint64(p, r.snap.Term)
			b = appendRecord(b, recTypeSnapshotMarker, p)
		}
	}
	return b
}

// Load returns the state recovered by OpenWAL. It must be called before
// the first Save.
func (w *WAL) Load() (raft.RestoredState, error) {
	if w.err != nil {
		return raft.RestoredState{}, w.err
	}
	if w.saved {
		return raft.RestoredState{}, errors.New("storage: WAL Load after Save (reopen the WAL to read it back)")
	}
	ents := make([]raft.Entry, len(w.state.entries))
	for i, e := range w.state.entries {
		e.Data = slices.Clone(e.Data)
		ents[i] = e
	}
	rs := raft.RestoredState{HardState: w.state.hs, Entries: ents}
	if w.state.snap.Index > 0 {
		snap := w.state.snap
		snap.Data = slices.Clone(snap.Data)
		rs.Snapshot = &snap
	}
	return rs, nil
}

// Save appends one Ready's records with one write and one fsync, and
// returns once they are durable (unless NoSync). The arguments are
// validated before anything is written; an invalid Save returns an error
// and changes nothing.
//
// A failed write or fsync is fatal: the WAL returns an error wrapping
// ErrFatal from now on, and the caller must stop the node. It never
// retries. After a failed fsync the kernel may have dropped the dirty
// pages and marked them clean, so a retried fsync can report success for
// data that never reached the disk ("fsyncgate", PostgreSQL 2018); the
// only safe way on is to crash and recover from what the disk holds.
func (w *WAL) Save(hs *raft.HardState, truncateFrom uint64, ents []raft.Entry, snap *raft.Snapshot) error {
	if w.err != nil {
		return w.err
	}
	if w.closed {
		return errors.New("storage: WAL closed")
	}
	batch, err := validateSave(&w.state, hs, truncateFrom, ents, snap)
	if err != nil {
		return err
	}
	w.saved = true
	if snap != nil {
		// An installed snapshot: the log after it is rewritten, so the
		// Save is one atomic rename.
		next := w.state.clone()
		for _, r := range batch {
			next.apply(r)
		}
		return w.rewrite(next)
	}
	if w.segSize >= w.opts.SegmentBytes {
		first := w.state.lastIndex() + 1
		if truncateFrom != 0 {
			first = truncateFrom
		}
		if err := w.rotate(first); err != nil {
			return err
		}
	}
	buf := encodeRecords(batch)
	n, err := w.seg.Write(buf)
	w.segSize += int64(n)
	if err != nil {
		return w.fail(fmt.Errorf("write %s: %v", w.segName, err))
	}
	if n != len(buf) {
		return w.fail(fmt.Errorf("write %s: short write (%d of %d bytes)", w.segName, n, len(buf)))
	}
	if !w.opts.NoSync {
		if err := w.seg.Sync(); err != nil {
			return w.fail(fmt.Errorf("fsync %s: %v", w.segName, err))
		}
	}
	for _, r := range batch {
		w.state.apply(r)
	}
	return nil
}

// Compact persists a snapshot the node took and drops the log it covers
// (Storage.Compact): the snapshot file, then the log rewritten as a new
// segment holding the entries after the snapshot, then the deletion of
// the older segments and snapshot files.
func (w *WAL) Compact(snap raft.Snapshot) error {
	if w.err != nil {
		return w.err
	}
	if w.closed {
		return errors.New("storage: WAL closed")
	}
	if snap.Index <= w.state.snap.Index {
		return fmt.Errorf("storage: compact at %d: already compacted to %d", snap.Index, w.state.snap.Index)
	}
	if t, ok := w.state.term(snap.Index); !ok || t != snap.Term {
		return fmt.Errorf("storage: compact at (%d, t%d): the log does not hold that entry", snap.Index, snap.Term)
	}
	w.saved = true
	next := w.state.clone()
	snap.Data = slices.Clone(snap.Data)
	next.apply(record{kind: recSnapshot, snap: snap})
	return w.rewrite(next)
}

// rewrite makes next the durable state: it writes next's snapshot file
// (if it is new), then the log as a new segment [marker, hard state,
// entries] renamed into place (the commit point), then deletes the older
// segments and snapshot files. Every failure is fatal.
func (w *WAL) rewrite(next memState) error {
	if next.snap.Index != w.state.snap.Index || next.snap.Term != w.state.snap.Term {
		if err := w.writeFileAtomically(snapTmpName, snapshotName(next.snap.Index, next.snap.Term),
			encodeSnapshot(next.snap.Index, next.snap.Term, next.snap.Data)); err != nil {
			return err
		}
	}
	recs := make([]record, 0, 2+len(next.entries))
	recs = append(recs, record{kind: recReset, snap: next.snap}, record{kind: recHardState, hs: next.hs})
	for _, e := range next.entries {
		recs = append(recs, record{kind: recEntry, entry: e})
	}
	buf := encodeRecords(recs)
	seq := w.seq + 1
	name := segmentName(seq, next.snap.Index+1)
	if err := w.seg.Close(); err != nil {
		return w.fail(fmt.Errorf("close %s: %v", w.segName, err))
	}
	w.seg = nil
	if err := w.writeFileAtomically(segmentTmpName, name, buf); err != nil {
		return err
	}
	f, err := w.fs.OpenAppend(filepath.Join(w.dir, name))
	if err != nil {
		return w.fail(fmt.Errorf("open %s: %v", name, err))
	}
	w.seq, w.seg, w.segName, w.segSize = seq, f, name, int64(len(buf))
	w.state = next
	// The new segment holds everything: the older ones and the older
	// snapshots can go, oldest first.
	segs, err := w.segments()
	if err != nil {
		return w.fail(err)
	}
	if err := w.cleanup(seq, segs); err != nil {
		return w.fail(err)
	}
	return nil
}

// writeFileAtomically writes data to tmp, fsyncs it, renames it to name
// and fsyncs the directory, so that name appears complete and durable, or
// not at all.
func (w *WAL) writeFileAtomically(tmp, name string, data []byte) error {
	tmpPath := filepath.Join(w.dir, tmp)
	f, err := w.fs.Create(tmpPath)
	if err != nil {
		return w.fail(fmt.Errorf("create %s: %v", tmp, err))
	}
	n, err := f.Write(data)
	if err == nil && n != len(data) {
		err = fmt.Errorf("short write (%d of %d bytes)", n, len(data))
	}
	if err != nil {
		f.Close()
		return w.fail(fmt.Errorf("write %s: %v", tmp, err))
	}
	if !w.opts.NoSync {
		if err := f.Sync(); err != nil {
			f.Close()
			return w.fail(fmt.Errorf("fsync %s: %v", tmp, err))
		}
	}
	if err := f.Close(); err != nil {
		return w.fail(fmt.Errorf("close %s: %v", tmp, err))
	}
	if err := w.fs.Rename(tmpPath, filepath.Join(w.dir, name)); err != nil {
		return w.fail(fmt.Errorf("rename %s to %s: %v", tmp, name, err))
	}
	if !w.opts.NoSync {
		if err := w.fs.SyncDir(w.dir); err != nil {
			return w.fail(fmt.Errorf("fsync directory %s: %v", w.dir, err))
		}
	}
	return nil
}

// fail records a fatal error; every later call returns it.
func (w *WAL) fail(err error) error {
	w.err = fmt.Errorf("%w: %v", ErrFatal, err)
	return w.err
}

// rotate closes the current segment and starts the next one.
func (w *WAL) rotate(first uint64) error {
	if err := w.seg.Close(); err != nil {
		return w.fail(fmt.Errorf("close %s: %v", w.segName, err))
	}
	w.seg = nil
	return w.newSegment(first)
}

// newSegment creates segment w.seq+1 and fsyncs the directory, so the new
// file survives a power loss (docs/PLAN.md §4.6).
func (w *WAL) newSegment(first uint64) error {
	seq := w.seq + 1
	name := segmentName(seq, first)
	f, err := w.fs.Create(filepath.Join(w.dir, name))
	if err != nil {
		return w.fail(fmt.Errorf("create %s: %v", name, err))
	}
	if !w.opts.NoSync {
		if err := w.fs.SyncDir(w.dir); err != nil {
			f.Close()
			return w.fail(fmt.Errorf("fsync directory %s: %v", w.dir, err))
		}
	}
	w.seq, w.seg, w.segName, w.segSize = seq, f, name, 0
	return nil
}

// Segments returns the names of the WAL's segment files, in order (for
// tests and diagnostics).
func (w *WAL) Segments() ([]string, error) {
	segs, err := w.segments()
	if err != nil {
		return nil, err
	}
	names := make([]string, len(segs))
	for i, sg := range segs {
		names[i] = sg.name
	}
	return names, nil
}

// Torn returns the torn tail OpenWAL truncated, or nil.
func (w *WAL) Torn() *TornTail { return w.torn }

// Err returns the WAL's fatal error, or nil.
func (w *WAL) Err() error { return w.err }

// Close closes the current segment. Everything Save returned for is
// already durable.
func (w *WAL) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if w.seg == nil {
		return nil
	}
	return w.seg.Close()
}
