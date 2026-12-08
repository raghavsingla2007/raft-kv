// Package lincheck checks client histories for linearizability with
// Porcupine (docs/PLAN.md §7.4), using a per-key register model.
//
// Each key is an independent register, so the history is partitioned by key
// and every key is checked on its own: linearizability is local
// (compositional) per object. A write whose outcome is unknown is recorded
// with Return = math.MaxInt64 and accepts any output, so it may take effect
// at any point after its call or never. A check that times out is
// OutcomeUnknown, which never counts as a pass.
package lincheck

import (
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
)

// Kind is the kind of an operation.
type Kind uint8

const (
	// Get reads a key.
	Get Kind = iota + 1
	// Put sets a key.
	Put
	// Delete removes a key.
	Delete
)

// String returns the kind's name.
func (k Kind) String() string {
	switch k {
	case Get:
		return "Get"
	case Put:
		return "Put"
	case Delete:
		return "Delete"
	default:
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}
}

// Infinity is the Return of an operation whose outcome is unknown.
const Infinity = int64(math.MaxInt64)

// Op is one operation of a history.
type Op struct {
	// Client is the client's position (0-based); it only labels the
	// visualization.
	Client int
	Kind   Kind
	Key    string
	// Value is a Put's value.
	Value string
	// Call and Return bound the operation in time; Return is Infinity for
	// an unknown write.
	Call, Return int64
	// Unknown marks a write whose outcome was never learned; it accepts
	// any output. Unknown Gets must be dropped from the history instead.
	Unknown bool
	// Out is a Get's value; Found is a Get's "key present", or a Delete's
	// "key existed".
	Out   string
	Found bool
}

// Outcome is the verdict of a check.
type Outcome uint8

const (
	// OutcomeOK: the history is linearizable.
	OutcomeOK Outcome = iota + 1
	// OutcomeViolation: the history is not linearizable.
	OutcomeViolation
	// OutcomeUnknown: the check timed out. Never a pass (decision D5).
	OutcomeUnknown
)

// String returns the outcome's result-category name (docs/PLAN.md §7.3).
func (o Outcome) String() string {
	switch o {
	case OutcomeOK:
		return "PASS"
	case OutcomeViolation:
		return "LINEARIZABILITY_VIOLATION"
	case OutcomeUnknown:
		return "LINEARIZABILITY_UNKNOWN"
	default:
		return fmt.Sprintf("Outcome(%d)", uint8(o))
	}
}

// Result is the outcome of a check plus what it cost.
type Result struct {
	Outcome Outcome
	// Ops is the number of operations checked; Keys the number of keys.
	Ops, Keys int
	// MaxOpsPerKey is the size of the largest per-key history.
	MaxOpsPerKey int
	// OpsPerKey lists the per-key history sizes in key order.
	OpsPerKey []int
	// Elapsed is the wall-clock time Porcupine took.
	Elapsed time.Duration

	info porcupine.LinearizationInfo
}

// Pass reports whether the history was found linearizable. A timeout
// (OutcomeUnknown) is not a pass.
func (r Result) Pass() bool { return r.Outcome == OutcomeOK }

// Visualize writes Porcupine's HTML visualization of the check, for
// failing and unknown runs (docs/PLAN.md §7.4).
func (r Result) Visualize(w io.Writer) error { return porcupine.Visualize(Model, r.info, w) }

// Check checks ops for linearizability with the per-key register model.
// timeout must be positive: Porcupine without a timeout can run for an
// unbounded time.
func Check(ops []Op, timeout time.Duration) (Result, error) {
	if timeout <= 0 {
		return Result{}, fmt.Errorf("lincheck: timeout must be positive")
	}
	hist := make([]porcupine.Operation, 0, len(ops))
	for i, o := range ops {
		if err := o.validate(); err != nil {
			return Result{}, fmt.Errorf("lincheck: op %d %+v: %w", i, o, err)
		}
		hist = append(hist, porcupine.Operation{
			ClientId: o.Client,
			Input:    input{kind: o.Kind, key: o.Key, value: o.Value},
			Call:     o.Call,
			Output:   output{unknown: o.Unknown, value: o.Out, found: o.Found},
			Return:   o.Return,
		})
	}
	r := Result{Ops: len(ops)}
	for _, p := range partition(hist) {
		r.Keys++
		r.OpsPerKey = append(r.OpsPerKey, len(p))
		r.MaxOpsPerKey = max(r.MaxOpsPerKey, len(p))
	}
	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(Model, hist, timeout)
	r.Elapsed = time.Since(start)
	r.info = info
	switch res {
	case porcupine.Ok:
		r.Outcome = OutcomeOK
	case porcupine.Illegal:
		r.Outcome = OutcomeViolation
	default:
		r.Outcome = OutcomeUnknown
	}
	return r, nil
}

func (o Op) validate() error {
	switch {
	case o.Kind != Get && o.Kind != Put && o.Kind != Delete:
		return fmt.Errorf("unknown kind %d", uint8(o.Kind))
	case o.Unknown && o.Kind == Get:
		return fmt.Errorf("an unknown Get must be dropped, not recorded")
	case o.Unknown && o.Return != Infinity:
		return fmt.Errorf("an unknown write must return at Infinity")
	case !o.Unknown && (o.Return < o.Call || o.Return == Infinity):
		return fmt.Errorf("a completed op must return after its call and before Infinity")
	case o.Client < 0:
		return fmt.Errorf("negative client")
	}
	return nil
}

type input struct {
	kind  Kind
	key   string
	value string
}

type output struct {
	unknown bool
	value   string
	found   bool
}

// register is the state of one key.
type register struct {
	present bool
	value   string
}

// partition splits a history by key, in sorted key order.
func partition(history []porcupine.Operation) [][]porcupine.Operation {
	byKey := make(map[string][]porcupine.Operation)
	var keys []string
	for _, op := range history {
		k := op.Input.(input).key
		if _, ok := byKey[k]; !ok {
			keys = append(keys, k)
		}
		byKey[k] = append(byKey[k], op)
	}
	slices.Sort(keys)
	out := make([][]porcupine.Operation, len(keys))
	for i, k := range keys {
		out[i] = byKey[k]
	}
	return out
}

// Model is the Porcupine model: one register per key, partitioned by key.
// A Get must observe the register; a Delete reports whether the key
// existed; an unknown write applies its effect and accepts any output.
var Model = porcupine.Model{
	Partition: partition,
	Init:      func() any { return register{} },
	Step: func(state, in, out any) (bool, any) {
		st, i, o := state.(register), in.(input), out.(output)
		switch i.kind {
		case Put:
			return true, register{present: true, value: i.value}
		case Delete:
			return o.unknown || o.found == st.present, register{}
		default: // Get
			if o.unknown {
				return true, st
			}
			return o.found == st.present && o.value == st.value, st
		}
	},
	Equal: func(a, b any) bool { return a.(register) == b.(register) },
	Hash: func(state any) uint64 {
		st := state.(register)
		h := fnv.New64a()
		if st.present {
			h.Write([]byte{1})
		}
		h.Write([]byte(st.value))
		return h.Sum64()
	},
	DescribeOperation: func(in, out any) string {
		i, o := in.(input), out.(output)
		var res string
		switch {
		case o.unknown:
			res = "unknown"
		case i.kind == Get && !o.found:
			res = "absent"
		case i.kind == Get:
			res = fmt.Sprintf("%q", o.value)
		case i.kind == Delete:
			res = fmt.Sprintf("existed=%v", o.found)
		default:
			res = "ok"
		}
		if i.kind == Put {
			return fmt.Sprintf("Put(%q, %q) -> %s", i.key, i.value, res)
		}
		return fmt.Sprintf("%v(%q) -> %s", i.kind, i.key, res)
	},
	DescribeState: func(state any) string {
		st := state.(register)
		if !st.present {
			return "absent"
		}
		return fmt.Sprintf("%q", st.value)
	},
}
