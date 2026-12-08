//go:build raftbugs

package sim

import "github.com/raghavsingla2007/raft-kv/internal/kv"

// knobs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6), set only by the harness self-test.
type knobs struct {
	// localGets answers a Get at a node that believes it leads from its
	// local state, without going through the log (pitfall P16).
	localGets bool
	// noDedup builds every node's state machine with the session table
	// ignored (kv.UnsafeDisableDedup; pitfalls P14, P21).
	noDedup bool
}

func (k knobs) serveLocalGets() bool { return k.localGets }

func (k knobs) newKV() *kv.StateMachine {
	m := kv.New()
	if k.noDedup {
		kv.UnsafeDisableDedup(m)
	}
	return m
}
