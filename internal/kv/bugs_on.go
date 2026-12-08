//go:build raftbugs

package kv

// knobs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6), used only by the harness self-test.
type knobs struct {
	noDedup bool
}

func (k knobs) dedupDisabled() bool { return k.noDedup }

// UnsafeDisableDedup makes m execute every command, ignoring the session
// table: a retry or a delayed duplicate runs again (pitfalls P14, P21).
// Only the raftbugs build has it, for the harness self-test.
func UnsafeDisableDedup(m *StateMachine) { m.knobs.noDedup = true }
