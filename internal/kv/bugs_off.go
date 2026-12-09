//go:build !raftbugs

package kv

// knobs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6). Without the tag there are none, and every check
// below is a constant the compiler removes.
type knobs struct{}

func (knobs) dedupDisabled() bool           { return false }
func (knobs) snapshotWithoutSessions() bool { return false }
