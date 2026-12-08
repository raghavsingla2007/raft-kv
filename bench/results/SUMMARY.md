# Results summary

Generated from the JSON files in this directory; every number below is copied from them. Each file records `source.source_tree`, and `make verify-results FILE=<file>` prints the commit(s) whose tree (with `bench/results/` left out) equals it (docs/PLAN.md §15).

## Chaos (docs/PLAN.md §7.3)

### `chaos` (profile version 1), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=chaos` -> `2026-12-08-chaos-chaos.json`
- Source tree `f2b71e63dbb978d2befd60a43af17984e92f285a` (commit `2700b35`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-08T20:26:27+05:30; wall 239.8 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 283, p10 602, median 858, p99 1446, max 2016; unknown per run: median 0, max 9
- Operations per key history: p99 127, max 185; Porcupine per run: p99 50.7 ms, max 210.9 ms; peak pending events per run: max 843 (budget 100000)
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

### `dup-heavy` (profile version 1), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=dup-heavy` -> `2026-12-08-chaos-dup-heavy.json`
- Source tree `f2b71e63dbb978d2befd60a43af17984e92f285a` (commit `2700b35`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-08T20:30:54+05:30; wall 266.2 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 271, p10 487, median 645, p99 1033, max 1401; unknown per run: median 0, max 8
- Operations per key history: p99 92, max 134; Porcupine per run: p99 59.8 ms, max 241.1 ms; peak pending events per run: max 919 (budget 100000)
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

## Harness self-test (docs/PLAN.md §7.6)

- Command: `make harness-selftest` -> `2026-12-08-selftest.json`; seeds 1-50 on chaos, dup-heavy
- Source tree `f2b71e63dbb978d2befd60a43af17984e92f285a` (commit `2700b35`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; date 2026-12-08T20:30:56+05:30; wall 38.0 s
- Control (no knob) `chaos`: 50 of 50 PASS
- Control (no knob) `dup-heavy`: 50 of 50 PASS
- (a) all checks: 7 of 9 injected bugs caught by the generic chaos profile (seeds 1-50)
- (b) end-to-end only: 6 of 9 injected bugs caught by the generic chaos profile end-to-end only, without the driver-level checks (seeds 1-50)

| Knob | Pitfall | (a) chaos | (a) dup-heavy | (b) chaos | (b) dup-heavy |
|---|---|---|---|---|---|
| SkipVotePersist | P1 | 50/50 (100%): SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%): SAFETY_VIOLATION(PersistenceOrdering) 50 | 0/50 (0%) | 0/50 (0%) |
| SkipTermPersist | P2 | 50/50 (100%): SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%): SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%): SAFETY_VIOLATION(TermMonotonicity) 50 | 50/50 (100%): SAFETY_VIOLATION(TermMonotonicity) 50 |
| CommitOldTerm | P3 | 0/50 (0%) | 0/50 (0%) | 0/50 (0%) | 0/50 (0%) |
| NaiveUpToDate | P4 | 40/50 (80%): SAFETY_VIOLATION(VoteUpToDate) 40 | 44/50 (88%): SAFETY_VIOLATION(VoteUpToDate) 44 | 12/50 (24%): SAFETY_VIOLATION(LeaderCompleteness) 12 | 17/50 (34%): SAFETY_VIOLATION(LeaderCompleteness) 16, SAFETY_VIOLATION(StateMachineSafety) 1 |
| AcceptStaleReplies | P7 | 0/50 (0%) | 1/50 (2%): SAFETY_VIOLATION(ElectionSafety) 1 | 0/50 (0%) | 1/50 (2%): SAFETY_VIOLATION(ElectionSafety) 1 |
| AlwaysTruncate | P8 | 50/50 (100%): PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%): PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%): PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%): PANIC(raft: invariant violated: node N would truncate committed entry N) 50 |
| StaleLocalRead | P16 | 36/50 (72%): LINEARIZABILITY_VIOLATION 36 | 37/50 (74%): LINEARIZABILITY_VIOLATION 37 | 36/50 (72%): LINEARIZABILITY_VIOLATION 36 | 37/50 (74%): LINEARIZABILITY_VIOLATION 37 |
| NoDedup | P21 | 50/50 (100%): LINEARIZABILITY_VIOLATION 50 | 50/50 (100%): LINEARIZABILITY_VIOLATION 50 | 50/50 (100%): LINEARIZABILITY_VIOLATION 50 | 50/50 (100%): LINEARIZABILITY_VIOLATION 50 |
| FsyncOff | P20 | 50/50 (100%): SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%): SAFETY_VIOLATION(PersistenceOrdering) 50 | 22/50 (44%): SAFETY_VIOLATION(TermMonotonicity) 22 | 30/50 (60%): LIVENESS_FAILURE(event budget exceeded (message storm)) 13, SAFETY_VIOLATION(TermMonotonicity) 17 |

Knobs below the 20% floor on every generic profile with all checks on: CommitOldTerm (tailored test: internal/raft TestHarnessCatches_TailoredFigure8_CommitOldTerm), AcceptStaleReplies (tailored test: internal/raft TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies).
