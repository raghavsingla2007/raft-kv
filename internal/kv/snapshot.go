package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
)

// Snapshot codec (docs/PLAN.md §6): the whole replicated state, the
// key-value pairs and the session table, in a deterministic binary form:
//
//	magic "RKVS" | version u8 |
//	n u32 | n × (len(key) u32 | key | len(value) u32 | value)        keys strictly increasing
//	m u32 | m × (client u64 | lastSeq u64 | found u8 | len(v) u32 | v)  clients strictly increasing
//	crc32c u32 of everything before it
//
// little-endian. Sorting makes the bytes a function of the state alone,
// so replicas with the same state produce identical snapshots, whatever
// order their maps iterate in. The session table is part of the snapshot:
// without it, a retried write applied before the snapshot would run again
// on a node restored from it (pitfall P14).
//
// Decoding is strict and canonical: it rejects a wrong magic, version or
// CRC, lengths that do not match the data, unsorted or duplicate keys or
// clients, a client ID or sequence number of 0, a found byte other than 0
// or 1, and trailing bytes, so every accepted snapshot re-encodes to
// exactly the same bytes.

// ErrBadSnapshot is wrapped by the error Restore returns for bytes that are
// not a valid snapshot. The state machine is then unchanged.
var ErrBadSnapshot = errors.New("kv: bad snapshot")

var snapMagic = [4]byte{'R', 'K', 'V', 'S'}

const snapVersion = 1

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Snapshot returns the deterministic encoding of the whole replicated
// state: the key-value pairs in sorted key order, then the sessions in
// sorted client order, then a CRC32C.
func (m *StateMachine) Snapshot() []byte {
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	clients := make([]uint64, 0, len(m.sessions))
	if !m.knobs.snapshotWithoutSessions() {
		for c := range m.sessions {
			clients = append(clients, c)
		}
		slices.Sort(clients)
	}
	b := append([]byte(nil), snapMagic[:]...)
	b = append(b, snapVersion)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(keys)))
	for _, k := range keys {
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, m.data[k])
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(clients)))
	for _, c := range clients {
		s := m.sessions[c]
		b = binary.LittleEndian.AppendUint64(b, c)
		b = binary.LittleEndian.AppendUint64(b, s.lastSeq)
		found := byte(0)
		if s.last.Found {
			found = 1
		}
		b = append(b, found)
		b = appendBytes(b, s.last.Value)
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func appendBytes(b, v []byte) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

// Restore replaces the state machine's state with the snapshot's. Invalid
// bytes return an error wrapping ErrBadSnapshot and change nothing.
func (m *StateMachine) Restore(snap []byte) error {
	data, sessions, err := decodeSnapshot(snap)
	if err != nil {
		return err
	}
	m.data, m.sessions = data, sessions
	m.hashValid = false
	return nil
}

// snapReader reads a snapshot's fields, remembering the first error.
type snapReader struct {
	b   []byte
	err error
}

func (r *snapReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: "+format, append([]any{ErrBadSnapshot}, args...)...)
	}
}

func (r *snapReader) u32() uint32 {
	if r.err != nil || len(r.b) < 4 {
		r.fail("truncated")
		return 0
	}
	v := binary.LittleEndian.Uint32(r.b)
	r.b = r.b[4:]
	return v
}

func (r *snapReader) u64() uint64 {
	if r.err != nil || len(r.b) < 8 {
		r.fail("truncated")
		return 0
	}
	v := binary.LittleEndian.Uint64(r.b)
	r.b = r.b[8:]
	return v
}

func (r *snapReader) byte1() byte {
	if r.err != nil || len(r.b) < 1 {
		r.fail("truncated")
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *snapReader) bytes() []byte {
	n := r.u32()
	if r.err != nil || uint64(len(r.b)) < uint64(n) {
		r.fail("truncated")
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

// count reads an element count, bounded by what the remaining bytes can
// hold (each element takes at least min bytes), so a damaged count cannot
// make the decoder allocate much.
func (r *snapReader) count(min int) int {
	n := r.u32()
	if r.err == nil && uint64(n)*uint64(min) > uint64(len(r.b)) {
		r.fail("count %d exceeds the data", n)
		return 0
	}
	return int(n)
}

func decodeSnapshot(snap []byte) (map[string][]byte, map[uint64]session, error) {
	const minLen = len(snapMagic) + 1 + 4 + 4 + 4
	if len(snap) < minLen {
		return nil, nil, fmt.Errorf("%w: %d bytes, shorter than an empty snapshot", ErrBadSnapshot, len(snap))
	}
	body, sum := snap[:len(snap)-4], binary.LittleEndian.Uint32(snap[len(snap)-4:])
	if crc32.Checksum(body, crcTable) != sum {
		return nil, nil, fmt.Errorf("%w: CRC mismatch", ErrBadSnapshot)
	}
	if !bytes.Equal(body[:4], snapMagic[:]) {
		return nil, nil, fmt.Errorf("%w: bad magic", ErrBadSnapshot)
	}
	if body[4] != snapVersion {
		return nil, nil, fmt.Errorf("%w: unknown version %d", ErrBadSnapshot, body[4])
	}
	r := &snapReader{b: body[5:]}
	n := r.count(8)
	data := make(map[string][]byte, n)
	var prev []byte
	for i := range n {
		k, v := r.bytes(), r.bytes()
		if r.err != nil {
			break
		}
		if len(k) == 0 {
			r.fail("empty key")
		}
		if i > 0 && bytes.Compare(prev, k) >= 0 {
			r.fail("keys not strictly increasing at %q", k)
		}
		prev = k
		data[string(k)] = slices.Clone(v)
	}
	m := r.count(8 + 8 + 1 + 4)
	sessions := make(map[uint64]session, m)
	var prevClient uint64
	for i := range m {
		c, seq, found, v := r.u64(), r.u64(), r.byte1(), r.bytes()
		if r.err != nil {
			break
		}
		switch {
		case c == 0 || seq == 0:
			r.fail("client %d with sequence number %d", c, seq)
		case i > 0 && c <= prevClient:
			r.fail("clients not strictly increasing at %d", c)
		case found > 1:
			r.fail("found byte %d", found)
		}
		prevClient = c
		sessions[c] = session{lastSeq: seq, last: Result{Value: slices.Clone(v), Found: found == 1}}
	}
	if r.err == nil && len(r.b) != 0 {
		r.fail("%d trailing bytes", len(r.b))
	}
	if r.err != nil {
		return nil, nil, r.err
	}
	return data, sessions, nil
}
