package raft

import (
	"fmt"
	"sort"
)

// raftLog is the in-memory log: entries after the snapshot, plus bookkeeping
// for what has been made durable by the driver.
//
// Invariant: entries[i].Index == snapIndex+1+i, and terms never decrease.
type raftLog struct {
	snapIndex uint64 // lastIncludedIndex of the newest snapshot (0: none)
	snapTerm  uint64 // lastIncludedTerm
	// snapshot is the newest snapshot (nil until the first one): taken by
	// this node (compact), installed from a leader (restore) or restored
	// at start. A leader sends it to followers that need entries it no
	// longer holds (§7).
	snapshot *Snapshot
	entries  []Entry

	// handedTo is the last index handed to the driver for persistence (in a
	// Ready, durable or still pending). Entries after it go into the next
	// Ready.
	handedTo uint64
	// stableTo is the last index the driver has confirmed durable (through
	// Advance) and that the log still holds with the same term.
	stableTo uint64
	// pendingTruncate, if non-zero, is the smallest index from which the
	// driver's log must be truncated; it goes into the next Ready.
	pendingTruncate uint64
}

// newRaftLog restores a log from durable state.
func newRaftLog(snap *Snapshot, ents []Entry) (*raftLog, error) {
	l := &raftLog{}
	if snap != nil {
		if snap.Index == 0 || snap.Term == 0 {
			return nil, fmt.Errorf("raft: restored snapshot at (%d, t%d): index and term must be positive", snap.Index, snap.Term)
		}
		l.snapIndex, l.snapTerm = snap.Index, snap.Term
		s := *snap
		l.snapshot = &s
	}
	prevTerm := l.snapTerm
	for i, e := range ents {
		if want := l.snapIndex + 1 + uint64(i); e.Index != want {
			return nil, fmt.Errorf("raft: restored entry %d has index %d, want %d", i, e.Index, want)
		}
		if e.Term < prevTerm {
			return nil, fmt.Errorf("raft: restored entry %d has term %d below previous term %d", e.Index, e.Term, prevTerm)
		}
		prevTerm = e.Term
	}
	l.entries = append([]Entry(nil), ents...)
	l.handedTo = l.lastIndex()
	l.stableTo = l.lastIndex()
	return l, nil
}

// firstIndex is the index of the first entry held (snapIndex+1).
func (l *raftLog) firstIndex() uint64 { return l.snapIndex + 1 }

// lastIndex is the index of the last entry, or snapIndex if there are none.
func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

// lastTerm is the term of the last entry, or snapTerm if there are none.
func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.snapTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index i. ok is false if i is beyond
// the log or inside the compacted prefix (other than snapIndex itself).
func (l *raftLog) term(i uint64) (t uint64, ok bool) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, true
	case i < l.snapIndex || i > l.lastIndex():
		return 0, false
	default:
		return l.entries[i-l.firstIndex()].Term, true
	}
}

// firstIndexOfTerm returns the first index holding an entry of term t,
// given that the entry at index i has term t. Terms never decrease along
// the log, so a binary search finds it.
func (l *raftLog) firstIndexOfTerm(t, i uint64) uint64 {
	k := sort.Search(int(i-l.snapIndex), func(j int) bool { return l.entries[j].Term >= t })
	return l.firstIndex() + uint64(k)
}

// lastIndexOfTerm returns the last index holding an entry of term t. ok is
// false if the log holds no entry of that term.
func (l *raftLog) lastIndexOfTerm(t uint64) (i uint64, ok bool) {
	k := sort.Search(len(l.entries), func(j int) bool { return l.entries[j].Term > t })
	if k == 0 || l.entries[k-1].Term != t {
		return 0, false
	}
	return l.firstIndex() + uint64(k-1), true
}

// slice returns the entries with indices in [lo, hi). The result aliases the
// log; callers must not modify it.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo < l.firstIndex() || hi > l.lastIndex()+1 || lo > hi {
		panic(fmt.Sprintf("raft: invariant violated: slice [%d,%d) outside log [%d,%d]", lo, hi, l.firstIndex(), l.lastIndex()))
	}
	return l.entries[lo-l.firstIndex() : hi-l.firstIndex()]
}

// append adds entries that directly follow the last entry.
func (l *raftLog) append(ents ...Entry) {
	for _, e := range ents {
		if e.Index != l.lastIndex()+1 {
			panic(fmt.Sprintf("raft: invariant violated: append index %d after last index %d", e.Index, l.lastIndex()))
		}
		if e.Term < l.lastTerm() {
			panic(fmt.Sprintf("raft: invariant violated: append term %d below last term %d", e.Term, l.lastTerm()))
		}
		l.entries = append(l.entries, e)
	}
}

// truncateFrom deletes the entries with index >= i. If any of them were
// already handed to the driver, the driver's log must be truncated too.
func (l *raftLog) truncateFrom(i uint64) {
	if i <= l.snapIndex || i > l.lastIndex() {
		panic(fmt.Sprintf("raft: invariant violated: truncate from %d outside log [%d,%d]", i, l.firstIndex(), l.lastIndex()))
	}
	l.entries = l.entries[:i-l.firstIndex()]
	if i <= l.handedTo {
		l.handedTo = i - 1
		if l.pendingTruncate == 0 || i < l.pendingTruncate {
			l.pendingTruncate = i
		}
	}
	l.stableTo = min(l.stableTo, i-1)
}

// unstableEntries returns the entries not yet handed to the driver.
func (l *raftLog) unstableEntries() []Entry {
	if l.handedTo >= l.lastIndex() {
		return nil
	}
	return l.slice(l.handedTo+1, l.lastIndex()+1)
}

// takeUnstable returns a copy of the entries not yet handed to the driver and
// marks them as handed over.
func (l *raftLog) takeUnstable() []Entry {
	ents := append([]Entry(nil), l.unstableEntries()...)
	l.handedTo = l.lastIndex()
	return ents
}

// stableAfter marks persisted entries as durable. Only a contiguous prefix
// that still matches the log (same index and term) counts: entries that were
// truncated while the Ready was outstanding do not. Entries a snapshot
// installed meanwhile covers count as stable (they are durable, and the
// snapshot holds them), so the scan goes on to the entries after the
// snapshot that the log kept (Fig. 13 rule 6); stopping at them left a
// kept, durable entry unstable forever, and nothing after the snapshot was
// ever applied (TestRegression_EntriesPersistedAcrossASnapshotInstallBecomeStable).
func (l *raftLog) stableAfter(persisted []Entry) {
	for _, e := range persisted {
		if e.Index <= l.stableTo {
			continue
		}
		if e.Index != l.stableTo+1 {
			return
		}
		if e.Index <= l.snapIndex {
			l.stableTo = e.Index
			continue
		}
		if t, ok := l.term(e.Index); !ok || t != e.Term {
			return
		}
		l.stableTo = e.Index
	}
}

// compact discards the entries up to index, which the snapshot (index,
// term, data) now covers (§7). The caller checks that index is applied.
func (l *raftLog) compact(index, term uint64, data []byte) {
	if index <= l.snapIndex || index > l.lastIndex() {
		panic(fmt.Sprintf("raft: invariant violated: compact at %d outside log [%d,%d]", index, l.firstIndex(), l.lastIndex()))
	}
	// A copy, so the compacted entries' memory is released.
	l.entries = append([]Entry(nil), l.entries[index-l.snapIndex:]...)
	l.snapIndex, l.snapTerm = index, term
	l.snapshot = &Snapshot{Index: index, Term: term, Data: data}
}

// restore installs a snapshot received from the leader (Fig. 13, rules
// 6 and 7): if the log holds an entry at the snapshot's index with its
// term, the entries after it are kept; otherwise the whole log is
// discarded. It reports whether the suffix was kept.
//
// The driver's log follows through the Ready that carries the snapshot:
// its storage drops the entries the snapshot covers (and the whole log
// unless the entry at the snapshot's index matches), and TruncateFrom,
// if set, is above the snapshot's index and removes entries handed over
// earlier that the snapshot replaces.
func (l *raftLog) restore(s Snapshot) (kept bool) {
	t, ok := l.term(s.Index)
	kept = ok && t == s.Term && s.Index >= l.snapIndex
	if kept {
		l.entries = append([]Entry(nil), l.entries[s.Index-l.snapIndex:]...)
	} else {
		if l.handedTo > s.Index || l.pendingTruncate != 0 {
			// Entries after the snapshot that the driver may hold are
			// not part of the new log.
			l.pendingTruncate = s.Index + 1
		}
		l.entries = nil
		l.stableTo = min(l.stableTo, s.Index)
	}
	if l.pendingTruncate != 0 && l.pendingTruncate <= s.Index {
		// The snapshot drops everything up to its index; a truncation
		// below it only has to remove what follows.
		l.pendingTruncate = s.Index + 1
	}
	if l.handedTo < s.Index || !kept {
		l.handedTo = s.Index
	}
	l.snapIndex, l.snapTerm = s.Index, s.Term
	l.snapshot = &s
	return kept
}

// isUpToDate reports whether a log ending at (lastIndex, lastTerm) is at
// least as up-to-date as this one (§5.4.1): the later last term wins; with
// equal last terms, the longer log wins. Log length alone is not the rule
// (pitfall P4).
func (l *raftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
	if lastTerm != l.lastTerm() {
		return lastTerm > l.lastTerm()
	}
	return lastIndex >= l.lastIndex()
}
