// Package raft is the pure, deterministic Raft core (docs/PLAN.md §4).
//
// A Node is a state machine driven entirely by its caller: time advances only
// through Tick, peer messages arrive through Step, and client commands through
// Propose. The Node performs no I/O, starts no goroutines, reads no clock and
// uses no global randomness. Everything it wants done (persist state, send
// messages, apply committed entries) is returned in a Ready, which the driver
// carries out and acknowledges with Advance (§4.2 of the plan):
//
//  1. persist HardState, TruncateFrom+Entries and Snapshot durably (skipped
//     when the Ready has nothing to persist);
//  2. only then send Messages;
//  3. apply CommittedEntries in order;
//  4. call Advance.
//
// At most one Ready is outstanding at a time: after Ready returns, HasReady
// is false until Advance is called. Tick, Step and Propose may still be called
// in between; their effects appear in the next Ready.
//
// Section references such as §5.2 point to Ongaro & Ousterhout, "In Search of
// an Understandable Consensus Algorithm (Extended Version)", 2014.
package raft
