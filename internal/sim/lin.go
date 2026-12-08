package sim

import (
	"fmt"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/lincheck"
)

// LinearizabilityTimeout is the Porcupine time budget per run in CI
// (docs/PLAN.md §7.4); the nightly job uses 30 s.
const LinearizabilityTimeout = 5 * time.Second

// LincheckOps converts a recorded client history to lincheck operations.
func LincheckOps(h []HistoryOp) []lincheck.Op {
	ops := make([]lincheck.Op, len(h))
	for i, op := range h {
		ops[i] = lincheck.Op{
			Client: op.Client, Kind: lincheckKind(op.Kind), Key: op.Key, Value: string(op.Value),
			Call: op.Call, Return: op.Return, Unknown: op.Unknown, Out: string(op.Out), Found: op.Found,
		}
	}
	return ops
}

func lincheckKind(k clientsm.Kind) lincheck.Kind {
	switch k {
	case clientsm.Get:
		return lincheck.Get
	case clientsm.Put:
		return lincheck.Put
	case clientsm.Delete:
		return lincheck.Delete
	default:
		panic(fmt.Sprintf("sim: invariant violated: client op kind %v", k))
	}
}

// CheckLinearizability checks the client history recorded so far with
// Porcupine (docs/PLAN.md §7.4). Only Outcome OK is a pass; a timeout is
// LINEARIZABILITY_UNKNOWN.
func (s *Sim) CheckLinearizability(timeout time.Duration) (lincheck.Result, error) {
	return lincheck.Check(LincheckOps(s.History()), timeout)
}
