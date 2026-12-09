//go:build !raftbugs

package sim

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// knobs holds the deliberately injected bugs of the raftbugs build
// (docs/PLAN.md §7.6). Without the tag there are none.
type knobs struct{}

// KnobNames lists the injectable bugs of this build: none without the
// raftbugs tag.
func KnobNames() []string { return nil }

// parseKnob accepts only "" (no knob) without the raftbugs tag.
func parseKnob(name string) (knobs, error) {
	if name != "" {
		return knobs{}, fmt.Errorf("sim: knob %q needs the raftbugs build (go run -tags raftbugs)", name)
	}
	return knobs{}, nil
}

func (k knobs) forReadMode(ReadMode) knobs { return k }
func (knobs) raftBugs() raft.Bugs          { return raft.Bugs{} }
func (knobs) serveLocalGets() bool         { return false }
func (knobs) releaseAtSave() bool          { return false }
func (knobs) newKV() *kv.StateMachine      { return kv.New() }
