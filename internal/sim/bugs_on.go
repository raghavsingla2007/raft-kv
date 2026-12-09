//go:build raftbugs

package sim

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// knobs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6), set only by the harness self-test.
type knobs struct {
	// raft holds the core's knobs (raft.Bugs).
	raft raft.Bugs
	// localGets answers a Get at a node that believes it leads from its
	// local state, without going through the log (pitfall P16). With
	// ReadIndex reads it becomes raft.Bugs.ReadIndexSkipQuorum instead
	// (forReadMode).
	localGets bool
	// noDedup builds every node's state machine with the session table
	// ignored (kv.UnsafeDisableDedup; pitfalls P14, P21).
	noDedup bool
	// snapNoSessions builds every node's state machine with snapshots
	// that leave out the session table
	// (kv.UnsafeSnapshotWithoutSessions; P14).
	snapNoSessions bool
	// fsyncOff releases a Ready's messages at Save, before its sync
	// completes: the sim's fsync=off mode (P20).
	fsyncOff bool
}

// knobTable maps each knob name to the bug it switches on, in the order
// the self-test reports them.
var knobTable = []struct {
	name string
	set  func(*knobs)
}{
	{"SkipVotePersist", func(k *knobs) { k.raft.SkipVotePersist = true }},
	{"SkipTermPersist", func(k *knobs) { k.raft.SkipTermPersist = true }},
	{"CommitOldTerm", func(k *knobs) { k.raft.CommitOldTerm = true }},
	{"NaiveUpToDate", func(k *knobs) { k.raft.NaiveUpToDate = true }},
	{"AcceptStaleReplies", func(k *knobs) { k.raft.AcceptStaleReplies = true }},
	{"AlwaysTruncate", func(k *knobs) { k.raft.AlwaysTruncate = true }},
	{"StaleLocalRead", func(k *knobs) { k.localGets = true }},
	{"NoDedup", func(k *knobs) { k.noDedup = true }},
	{"FsyncOff", func(k *knobs) { k.fsyncOff = true }},
	{"ReadIndexBeforeNoop", func(k *knobs) { k.raft.ReadIndexBeforeNoop = true }},
	{"SnapshotWithoutSessions", func(k *knobs) { k.snapNoSessions = true }},
	{"InstallOlderSnapshot", func(k *knobs) { k.raft.InstallOlderSnapshot = true }},
}

// KnobNames lists the injectable bugs of this build, in report order.
func KnobNames() []string {
	names := make([]string, len(knobTable))
	for i, k := range knobTable {
		names[i] = k.name
	}
	return names
}

// parseKnob returns the knobs for a knob name ("" for none).
func parseKnob(name string) (knobs, error) {
	var k knobs
	if name == "" {
		return k, nil
	}
	for _, e := range knobTable {
		if e.name == name {
			e.set(&k)
			return k, nil
		}
	}
	return k, fmt.Errorf("sim: unknown knob %q (have %v)", name, KnobNames())
}

// forReadMode adapts the knobs to the profile's read mode: with ReadIndex,
// StaleLocalRead (P16) skips the core's heartbeat confirmation instead of
// bypassing it, so the same bug is injected on the ReadIndex path.
func (k knobs) forReadMode(m ReadMode) knobs {
	if m == ReadIndex && k.localGets {
		k.localGets = false
		k.raft.ReadIndexSkipQuorum = true
	}
	return k
}

func (k knobs) raftBugs() raft.Bugs  { return k.raft }
func (k knobs) serveLocalGets() bool { return k.localGets }
func (k knobs) releaseAtSave() bool  { return k.fsyncOff }

func (k knobs) newKV() *kv.StateMachine {
	m := kv.New()
	if k.noDedup {
		kv.UnsafeDisableDedup(m)
	}
	if k.snapNoSessions {
		kv.UnsafeSnapshotWithoutSessions(m)
	}
	return m
}
