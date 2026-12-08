//go:build !raftbugs

package sim

import "github.com/raghavsingla2007/raft-kv/internal/kv"

// knobs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6). Without the tag there are none.
type knobs struct{}

func (knobs) serveLocalGets() bool { return false }

func (knobs) newKV() *kv.StateMachine { return kv.New() }
