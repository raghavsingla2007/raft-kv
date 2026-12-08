// Package kv is the replicated key-value state machine (docs/PLAN.md §5):
// Get/Put/Delete over a map, plus the session table that makes retried
// commands execute exactly once ([Thesis] §6.3).
//
// The state machine is deterministic: every replica that applies the same
// commands in the same order reaches the same state and the same StateHash.
// It does not depend on the raft package; drivers hand it the command bytes
// of each committed log entry in log order.
package kv

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"slices"
)

// ErrStale is the result of a command whose Seq is below its client's last
// applied Seq. The command is not executed (pitfall P21): it is a delayed
// duplicate or a stale in-flight retry that committed after the client moved
// on, and no client waits for its result.
var ErrStale = errors.New("kv: stale request (seq below the session's last seq)")

// Result is the outcome of applying one command.
type Result struct {
	// Value is a Get's value (nil if the key is absent).
	Value []byte
	// Found reports whether the key existed (Get: holds a value; Delete:
	// existed before the delete). Always false for Put.
	Found bool
	// Err is nil, ErrStale or an error wrapping ErrBadCommand.
	Err error
}

// clone returns a copy of r that shares no memory with it.
func (r Result) clone() Result {
	r.Value = slices.Clone(r.Value)
	return r
}

// session is the per-client dedup record, part of the replicated state.
type session struct {
	lastSeq uint64
	// last is the result of the command with Seq == lastSeq.
	last Result
}

// StateMachine is the KV store. It is not safe for concurrent use.
type StateMachine struct {
	data     map[string][]byte
	sessions map[uint64]session
	knobs    knobs

	// hash caches StateHash until the next state change.
	hash      uint64
	hashValid bool
}

// New returns an empty state machine.
func New() *StateMachine {
	return &StateMachine{data: make(map[string][]byte), sessions: make(map[uint64]session)}
}

// Apply decodes and applies one committed command (docs/PLAN.md §5.2):
//
//   - Seq > LastSeq of its client (or a new client): execute it and record
//     {LastSeq = Seq, LastResult}. Gaps are fine: an op whose outcome was
//     unknown to its client may never have been committed.
//   - Seq == LastSeq: a retry of the latest op; return the recorded result
//     without executing again.
//   - Seq < LastSeq: not executed; the result is ErrStale (P21).
//
// Bytes that do not decode give an ErrBadCommand result and change nothing.
// The returned Result shares no memory with the state machine.
func (m *StateMachine) Apply(cmd []byte) Result {
	c, err := DecodeCommand(cmd)
	if err != nil {
		return Result{Err: err}
	}
	s, known := m.sessions[c.ClientID]
	if known && !m.knobs.dedupDisabled() {
		switch {
		case c.Seq < s.lastSeq:
			return Result{Err: ErrStale}
		case c.Seq == s.lastSeq:
			return s.last.clone()
		}
	}
	r := m.execute(c)
	m.sessions[c.ClientID] = session{lastSeq: max(c.Seq, s.lastSeq), last: r.clone()}
	m.hashValid = false
	return r
}

// execute runs a command against the map.
func (m *StateMachine) execute(c Command) Result {
	switch c.Op {
	case OpGet:
		v, ok := m.data[c.Key]
		return Result{Value: slices.Clone(v), Found: ok}
	case OpPut:
		m.data[c.Key] = slices.Clone(c.Value)
		return Result{}
	case OpDelete:
		_, ok := m.data[c.Key]
		delete(m.data, c.Key)
		return Result{Found: ok}
	default:
		panic("kv: invariant violated: executing a command that passed Validate with an unknown op")
	}
}

// Read returns the value of key in the local state, without going through
// the log or the session table. It is not linearizable on its own; tests
// and invariant checks use it.
func (m *StateMachine) Read(key string) (value []byte, found bool) {
	v, ok := m.data[key]
	return slices.Clone(v), ok
}

// Len returns the number of keys.
func (m *StateMachine) Len() int { return len(m.data) }

// StateHash returns a 64-bit FNV-1a hash of the whole replicated state: the
// key-value pairs in sorted key order, then the sessions in sorted client
// order (client, last seq, last result). Iteration order of the maps never
// matters, so replicas with the same state have the same hash.
func (m *StateMachine) StateHash() uint64 {
	if m.hashValid {
		return m.hash
	}
	h := fnv.New64a()
	var buf [8]byte
	u64 := func(v uint64) {
		binary.LittleEndian.PutUint64(buf[:], v)
		h.Write(buf[:])
	}
	bytes := func(b []byte) {
		u64(uint64(len(b)))
		h.Write(b)
	}
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	u64(uint64(len(keys)))
	for _, k := range keys {
		bytes([]byte(k))
		bytes(m.data[k])
	}
	clients := make([]uint64, 0, len(m.sessions))
	for c := range m.sessions {
		clients = append(clients, c)
	}
	slices.Sort(clients)
	u64(uint64(len(clients)))
	for _, c := range clients {
		s := m.sessions[c]
		u64(c)
		u64(s.lastSeq)
		found := uint64(0)
		if s.last.Found {
			found = 1
		}
		u64(found)
		bytes(s.last.Value)
	}
	m.hash, m.hashValid = h.Sum64(), true
	return m.hash
}
