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

// Record types. TypeSnapshotMarker is reserved for snapshots (chunk 7);
// until then a WAL that contains one refuses to open.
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

	// state is the durable state recovered by Open; Load returns a copy.
	// It is not kept up to date by Save (the raft log holds the entries
	// in memory already); Load is called once, before the first Save.
	state memState
	saved bool

	seq       uint64 // sequence number of the current segment
	seg       File   // current segment, open for appending
	segName   string
	segSize   int64
	lastIndex uint64 // last log index once everything written is applied
	err       error  // sticky fatal error
	closed    bool
	torn      *TornTail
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
	for i, sg := range segs {
		last := i == len(segs)-1
		data, err := w.fs.ReadFile(filepath.Join(dir, sg.name))
		if err != nil {
			return nil, err
		}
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
	w.lastIndex = w.state.lastIndex()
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
		if sg.seq != uint64(i)+1 {
			return nil, fmt.Errorf("%w: segment sequence has a gap before %s", ErrCorrupt, sg.name)
		}
	}
	return segs, nil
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
		return record{}, errors.New("snapshot marker records are reserved for snapshots (chunk 7)")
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
		if r.truncateFrom == 0 || r.truncateFrom > st.lastIndex() {
			return fmt.Errorf("truncate from %d outside log [1,%d]", r.truncateFrom, st.lastIndex())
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

// encodeBatch encodes the records of one Save.
func encodeBatch(hs *raft.HardState, truncateFrom uint64, ents []raft.Entry) []byte {
	var b []byte
	var p []byte
	if hs != nil {
		p = binary.LittleEndian.AppendUint64(p[:0], hs.Term)
		p = binary.LittleEndian.AppendUint64(p, uint64(hs.Vote))
		b = appendRecord(b, recTypeHardState, p)
	}
	if truncateFrom != 0 {
		p = binary.LittleEndian.AppendUint64(p[:0], truncateFrom)
		b = appendRecord(b, recTypeTruncate, p)
	}
	for _, e := range ents {
		p = binary.LittleEndian.AppendUint64(p[:0], e.Index)
		p = binary.LittleEndian.AppendUint64(p, e.Term)
		p = append(p, byte(e.Type))
		p = append(p, e.Data...)
		b = appendRecord(b, recTypeEntry, p)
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
	return raft.RestoredState{HardState: w.state.hs, Entries: ents}, nil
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
	if snap != nil {
		return errors.New("storage: snapshots are not supported yet (chunk 7)")
	}
	if hs == nil && truncateFrom == 0 && len(ents) == 0 {
		return errors.New("storage: empty Save (drivers must skip Readys with nothing to persist)")
	}
	last := w.lastIndex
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
	if w.segSize >= w.opts.SegmentBytes {
		first := w.lastIndex + 1
		if truncateFrom != 0 {
			first = truncateFrom
		}
		if err := w.rotate(first); err != nil {
			return err
		}
	}
	buf := encodeBatch(hs, truncateFrom, ents)
	w.saved = true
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
	w.lastIndex = last
	return nil
}

// Compact is not supported by the WAL yet (task 7.4): the real server
// does not take snapshots until then.
func (w *WAL) Compact(snap raft.Snapshot) error {
	return errors.New("storage: WAL snapshots are not supported yet (task 7.4)")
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
