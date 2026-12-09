//go:build !raftbugs

package raft

// Bugs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6), set only by the harness self-test. Without the tag
// it is empty and every check below is a constant the compiler removes.
type Bugs struct{}

func (Bugs) persisted(hs HardState) HardState { return hs }
func (Bugs) commitOldTerm() bool              { return false }
func (Bugs) naiveUpToDate() bool              { return false }
func (Bugs) acceptStaleReplies() bool         { return false }
func (Bugs) alwaysTruncate() bool             { return false }
func (Bugs) readIndexBeforeNoop() bool        { return false }
func (Bugs) readIndexSkipQuorum() bool        { return false }
func (Bugs) installOlderSnapshot() bool       { return false }
