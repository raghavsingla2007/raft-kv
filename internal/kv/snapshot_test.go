package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"testing"
)

// randomCommands returns n commands of a few clients on a few keys, with
// retries (the same Seq again) and stale requests (a lower Seq) mixed in.
func randomCommands(seed uint64, n int) []Command {
	r := rand.New(rand.NewPCG(seed, seed))
	seqs := map[uint64]uint64{}
	var out []Command
	for range n {
		client := uint64(1 + r.IntN(4))
		seq := seqs[client] + 1
		switch k := r.IntN(10); {
		case k == 0 && seqs[client] > 0:
			seq = seqs[client] // a retry of the last command
		case k == 1 && seqs[client] > 1:
			seq = seqs[client] - 1 // a stale request
		}
		seqs[client] = max(seqs[client], seq)
		key := fmt.Sprintf("k%d", r.IntN(6))
		switch r.IntN(3) {
		case 0:
			out = append(out, get(client, seq, key))
		case 1:
			out = append(out, put(client, seq, key, fmt.Sprintf("v%d", r.IntN(1000))))
		default:
			out = append(out, del(client, seq, key))
		}
	}
	return out
}

func applyAll(m *StateMachine, cs []Command) {
	for _, c := range cs {
		m.Apply(c.Encode())
	}
}

// TestSnapshot_RoundTripKeepsStateAndSessions: a state machine restored
// from a snapshot has the same state hash, produces the same snapshot,
// and keeps the session table: a retry of a command applied before the
// snapshot returns the recorded result without running again, and a
// stale request is still stale (P14).
func TestSnapshot_RoundTripKeepsStateAndSessions(t *testing.T) {
	for seed := range uint64(20) {
		m := New()
		applyAll(m, randomCommands(seed, 300))
		snap := m.Snapshot()
		r := New()
		if err := r.Restore(snap); err != nil {
			t.Fatalf("seed %d: Restore: %v", seed, err)
		}
		if r.StateHash() != m.StateHash() {
			t.Fatalf("seed %d: state hash %x after restore, want %x", seed, r.StateHash(), m.StateHash())
		}
		if !bytes.Equal(r.Snapshot(), snap) {
			t.Fatalf("seed %d: the restored state machine's snapshot differs", seed)
		}
	}
	m := New()
	runSteps(t, m, []step{
		{c: put(7, 1, "a", "x")},
		{c: put(7, 2, "a", "y")},
		{c: del(8, 1, "a"), found: true},
	})
	r := New()
	if err := r.Restore(m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	runSteps(t, r, []step{
		{c: put(7, 2, "a", "y")},                     // retry: cached, not run again
		{c: get(9, 1, "a")},                          // the delete above stays applied
		{c: del(8, 1, "a"), found: true},             // retry: the recorded result
		{c: put(7, 1, "a", "x"), err: ErrStale},      // stale
		{c: put(7, 3, "a", "z")},                     // a new command runs
		{c: get(9, 2, "a"), value: "z", found: true}, // and took effect
	})
}

// TestSnapshot_ByteIdenticalAcrossReplicas: replicas that applied the same
// commands produce byte-identical snapshots, however their maps were
// built (one applied the commands, one restored from an earlier snapshot
// and applied the rest), and a snapshot taken twice is the same.
func TestSnapshot_ByteIdenticalAcrossReplicas(t *testing.T) {
	cs := randomCommands(42, 500)
	a := New()
	applyAll(a, cs)
	b := New()
	applyAll(b, cs[:200])
	c := New()
	if err := c.Restore(b.Snapshot()); err != nil {
		t.Fatal(err)
	}
	applyAll(c, cs[200:])
	applyAll(b, cs[200:])
	sa, sb, sc := a.Snapshot(), b.Snapshot(), c.Snapshot()
	if !bytes.Equal(sa, sb) || !bytes.Equal(sa, sc) || !bytes.Equal(sa, a.Snapshot()) {
		t.Fatal("replicas with the same state produced different snapshot bytes")
	}
	if len(New().Snapshot()) == 0 {
		t.Fatal("empty state machine: empty snapshot")
	}
}

// TestSnapshot_RejectsDamage: every truncation and every flipped bit is
// rejected (CRC32C) with ErrBadSnapshot, and a failed Restore leaves the
// state machine unchanged.
func TestSnapshot_RejectsDamage(t *testing.T) {
	m := New()
	applyAll(m, randomCommands(3, 40))
	snap := m.Snapshot()
	target := New()
	runSteps(t, target, []step{{c: put(1, 1, "keep", "me")}})
	before := target.StateHash()
	check := func(what string, b []byte) {
		t.Helper()
		if err := target.Restore(b); !errors.Is(err, ErrBadSnapshot) {
			t.Fatalf("%s: Restore = %v, want ErrBadSnapshot", what, err)
		}
		if target.StateHash() != before {
			t.Fatalf("%s: a failed Restore changed the state", what)
		}
	}
	for n := range len(snap) {
		check(fmt.Sprintf("truncated to %d bytes", n), snap[:n])
	}
	for i := range len(snap) * 8 {
		b := bytes.Clone(snap)
		b[i/8] ^= 1 << (i % 8)
		check(fmt.Sprintf("bit %d flipped", i), b)
	}
	check("trailing byte", append(bytes.Clone(snap), 0))
}

// resum replaces a snapshot body's CRC, so the structural checks behind
// it can be tested.
func resum(body []byte) []byte {
	return binary.LittleEndian.AppendUint32(bytes.Clone(body), crc32.Checksum(body, crcTable))
}

// TestSnapshot_DecodingIsCanonical: bodies with a valid CRC are still
// rejected unless they are exactly what Snapshot would produce: unsorted
// or duplicate keys or clients, an empty key, client or sequence number
// 0, a found byte other than 0 or 1, a count larger than the data,
// trailing bytes, a wrong magic or version.
func TestSnapshot_DecodingIsCanonical(t *testing.T) {
	head := func(nkeys uint32) []byte {
		b := append([]byte("RKVS"), snapVersion)
		return binary.LittleEndian.AppendUint32(b, nkeys)
	}
	kv := func(b []byte, k, v string) []byte {
		return appendBytes(appendBytes(b, []byte(k)), []byte(v))
	}
	sess := func(b []byte, client, seq uint64, found byte) []byte {
		b = binary.LittleEndian.AppendUint64(b, client)
		b = binary.LittleEndian.AppendUint64(b, seq)
		return appendBytes(append(b, found), nil)
	}
	u32 := binary.LittleEndian.AppendUint32
	good := u32(kv(kv(head(2), "a", "1"), "b", "2"), 1)
	good = sess(good, 5, 1, 0)
	if err := New().Restore(resum(good)); err != nil {
		t.Fatalf("a canonical body was rejected: %v", err)
	}
	bad := map[string][]byte{
		"unsorted keys":     u32(kv(kv(head(2), "b", "1"), "a", "2"), 0),
		"duplicate keys":    u32(kv(kv(head(2), "a", "1"), "a", "2"), 0),
		"empty key":         u32(kv(head(1), "", "1"), 0),
		"unsorted clients":  sess(sess(u32(head(0), 2), 6, 1, 0), 5, 1, 0),
		"duplicate clients": sess(sess(u32(head(0), 2), 5, 1, 0), 5, 2, 0),
		"client 0":          sess(u32(head(0), 1), 0, 1, 0),
		"seq 0":             sess(u32(head(0), 1), 5, 0, 0),
		"found byte 2":      sess(u32(head(0), 1), 5, 1, 2),
		"key count too big": u32(head(1000), 0),
		"trailing bytes":    append(u32(head(0), 0), 9),
		"bad magic":         append([]byte("RKVX"), good[4:]...),
		"bad version":       append(append([]byte("RKVS"), 9), good[5:]...),
	}
	for what, body := range bad {
		if err := New().Restore(resum(body)); !errors.Is(err, ErrBadSnapshot) {
			t.Errorf("%s: Restore = %v, want ErrBadSnapshot", what, err)
		}
	}
}

// FuzzSnapshotDecode: Restore never panics, and whatever it accepts
// snapshots to exactly the input bytes again (the codec is canonical).
// Only the seed corpus runs in make check; `go test -fuzz=FuzzSnapshotDecode
// ./internal/kv` explores further.
func FuzzSnapshotDecode(f *testing.F) {
	for _, seed := range []uint64{1, 2, 3} {
		m := New()
		applyAll(m, randomCommands(seed, 30))
		f.Add(m.Snapshot())
	}
	f.Add(New().Snapshot())
	f.Add([]byte{})
	f.Add([]byte("RKVS"))
	f.Fuzz(func(t *testing.T, b []byte) {
		m := New()
		if err := m.Restore(b); err != nil {
			if !errors.Is(err, ErrBadSnapshot) {
				t.Fatalf("error %v does not wrap ErrBadSnapshot", err)
			}
			return
		}
		if got := m.Snapshot(); !bytes.Equal(got, b) {
			t.Fatalf("accepted %x but snapshots it as %x", b, got)
		}
	})
}
