# Results summary

Generated from the JSON files in this directory; every number below is copied from them. Each file records `source.source_tree`, and `make verify-results FILE=<file>` prints the commit(s) whose tree (with `bench/results/` left out) equals it (docs/PLAN.md §15). Benchmark and failover files carry a `noisy` flag (docs/PLAN.md §8, CLAUDE.md): **a noisy result may not be used for README headline numbers.**

## Chaos (docs/PLAN.md §7.3)

### `chaos` (profile version 1, reads: log), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=chaos` -> `2026-12-09-chaos-chaos.json`
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-09T12:54:37+05:30; wall 245.4 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 291, p10 604, median 856, p99 1442, max 2016; unknown per run: median 0, max 9
- Operations per key history: p99 127, max 185; Porcupine per run: p99 65.1 ms, max 262.5 ms; peak pending events per run: max 843 (budget 100000)
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

### `dup-heavy` (profile version 1, reads: log), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=dup-heavy` -> `2026-12-09-chaos-dup-heavy.json`
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-09T12:59:15+05:30; wall 276.5 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 275, p10 487, median 647, p99 1029, max 1278; unknown per run: median 0, max 8
- Operations per key history: p99 92, max 131; Porcupine per run: p99 46.0 ms, max 270.0 ms; peak pending events per run: max 897 (budget 100000)
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

### `chaos-readindex` (profile version 1, reads: readindex), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=chaos-readindex` -> `2026-12-09-chaos-chaos-readindex.json`
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-09T13:03:30+05:30; wall 254.5 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 405, p10 781, median 1103, p99 1878, max 2576; unknown per run: median 0, max 9
- Operations per key history: p99 162, max 243; Porcupine per run: p99 71.1 ms, max 377.9 ms; peak pending events per run: max 1143 (budget 100000)
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

### `dup-heavy-readindex` (profile version 1, reads: readindex), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=dup-heavy-readindex` -> `2026-12-09-chaos-dup-heavy-readindex.json`
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-09T13:08:22+05:30; wall 291.3 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 370, p10 668, median 849, p99 1301, max 1749; unknown per run: median 0, max 5
- Operations per key history: p99 116, max 179; Porcupine per run: p99 52.9 ms, max 258.5 ms; peak pending events per run: max 1746 (budget 100000)
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

### `snapshot` (profile version 1, reads: log, snapshots every 20-50 applied entries), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=snapshot` -> `2026-12-09-chaos-snapshot.json`
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-09T13:12:00+05:30; wall 217.2 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 288, p10 607, median 857, p99 1487, max 1992; unknown per run: median 0, max 10
- Operations per key history: p99 129, max 191; Porcupine per run: p99 51.8 ms, max 263.8 ms; peak pending events per run: max 890 (budget 100000)
- Snapshots: taken per run median 109, max 325; **InstallSnapshots per run: median 20, p10 13, min 4, max 50**; 10000 of 10000 runs installed at least one
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

### `snapshot-readindex` (profile version 1, reads: readindex, snapshots every 20-50 applied entries), seeds 1-10000

- Command: `make chaos SEEDS=10000 PROFILE=snapshot-readindex` -> `2026-12-09-chaos-snapshot-readindex.json`
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; 8 worker processes; date 2026-12-09T13:15:54+05:30; wall 233.5 s
- Runs: 10000. PASS 10000, SAFETY_VIOLATION 0, LINEARIZABILITY_VIOLATION 0, LINEARIZABILITY_UNKNOWN 0, LIVENESS_FAILURE 0, PANIC 0. LOW_COVERAGE (< 10 completed operations): 0.
- Completed operations per run: min 397, p10 773, median 1101, p99 1864, max 2417; unknown per run: median 0, max 8
- Operations per key history: p99 162, max 226; Porcupine per run: p99 65.7 ms, max 241.7 ms; peak pending events per run: max 1233 (budget 100000)
- Snapshots: taken per run median 64, max 217; **InstallSnapshots per run: median 13, p10 8, min 1, max 42**; 10000 of 10000 runs installed at least one
- Failures: none
- Caveats: single machine; wall times depend on the host's load; virtual time: a run's outcome depends only on seed, profile, commit and Go version

## Harness self-test (docs/PLAN.md §7.6)

- Command: `make harness-selftest` -> `2026-12-09-selftest.json`; seeds 1-50 on chaos, dup-heavy, chaos-readindex, dup-heavy-readindex, snapshot, snapshot-readindex
- source tree `f10a195a382a1c5c6cd64c9b26adf607772ff350` (commit `20fef97`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; date 2026-12-09T13:15:56+05:30; wall 135.2 s
- Control (no knob) `chaos`: 50 of 50 PASS
- Control (no knob) `dup-heavy`: 50 of 50 PASS
- Control (no knob) `chaos-readindex`: 50 of 50 PASS
- Control (no knob) `dup-heavy-readindex`: 50 of 50 PASS
- Control (no knob) `snapshot`: 50 of 50 PASS
- Control (no knob) `snapshot-readindex`: 50 of 50 PASS
- (a) all checks: 10 of 12 injected bugs caught by the generic chaos profile (seeds 1-50)
- (b) end-to-end only: 9 of 12 injected bugs caught by the generic chaos profile end-to-end only, without the driver-level checks (seeds 1-50)
- "The generic chaos profile" is `chaos`, `chaos-readindex`, `snapshot` or `snapshot-readindex` (the same generic profile in either read mode, without or with snapshots; a ReadIndex knob can only be caught with ReadIndex reads, a snapshot knob only with snapshots). A run stopped by the event budget is counted as **storm**, never as a catch.

### (a) all checks

| Knob | Pitfall | chaos | dup-heavy | chaos-readindex | dup-heavy-readindex | snapshot | snapshot-readindex |
|---|---|---|---|---|---|---|---|
| SkipVotePersist | P1 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 |
| SkipTermPersist | P2 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 |
| CommitOldTerm | P3 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 |
| NaiveUpToDate | P4 | 40/50 (80%), storm 0: SAFETY_VIOLATION(VoteUpToDate) 40 | 44/50 (88%), storm 0: SAFETY_VIOLATION(VoteUpToDate) 44 | 31/50 (62%), storm 0: SAFETY_VIOLATION(VoteUpToDate) 31 | 34/50 (68%), storm 0: SAFETY_VIOLATION(VoteUpToDate) 34 | 35/50 (70%), storm 0: SAFETY_VIOLATION(VoteUpToDate) 35 | 26/50 (52%), storm 0: SAFETY_VIOLATION(VoteUpToDate) 26 |
| AcceptStaleReplies | P7 | 0/50 (0%), storm 0 | 1/50 (2%), storm 0: SAFETY_VIOLATION(ElectionSafety) 1 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 |
| AlwaysTruncate | P8 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 49, SAFETY_VIOLATION(LeaderCompleteness) 1 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 49, SAFETY_VIOLATION(LeaderCompleteness) 1 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 |
| StaleLocalRead | P16 | 37/50 (74%), storm 0: LINEARIZABILITY_VIOLATION 37 | 38/50 (76%), storm 0: LINEARIZABILITY_VIOLATION 38 | 38/50 (76%), storm 0: LINEARIZABILITY_VIOLATION 38 | 35/50 (70%), storm 0: LINEARIZABILITY_VIOLATION 35 | 32/50 (64%), storm 0: LINEARIZABILITY_VIOLATION 32 | 37/50 (74%), storm 0: LINEARIZABILITY_VIOLATION 37 |
| NoDedup | P21 | 49/50 (98%), storm 0: LINEARIZABILITY_VIOLATION 49 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 | 48/50 (96%), storm 0: LINEARIZABILITY_VIOLATION 48 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 |
| FsyncOff | P20 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(PersistenceOrdering) 50 |
| ReadIndexBeforeNoop | P17 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 2/50 (4%), storm 0: LINEARIZABILITY_VIOLATION 2 | 1/50 (2%), storm 0: LINEARIZABILITY_VIOLATION 1 | 0/50 (0%), storm 0 | 3/50 (6%), storm 0: LINEARIZABILITY_VIOLATION 3 |
| SnapshotWithoutSessions | P14 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 36/50 (72%), storm 0: LINEARIZABILITY_VIOLATION 1, SAFETY_VIOLATION(ReplicaConvergence) 1, SAFETY_VIOLATION(StateMachineSafety) 34 | 20/50 (40%), storm 0: LINEARIZABILITY_VIOLATION 2, SAFETY_VIOLATION(ReplicaConvergence) 7, SAFETY_VIOLATION(StateMachineSafety) 11 |
| InstallOlderSnapshot | P18 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 50/50 (100%), storm 0: SAFETY_VIOLATION(ApplyOrder) 42, SAFETY_VIOLATION(CommitMonotonicity) 8 | 50/50 (100%), storm 0: SAFETY_VIOLATION(ApplyOrder) 41, SAFETY_VIOLATION(CommitMonotonicity) 9 |

### (b) end-to-end only

| Knob | Pitfall | chaos | dup-heavy | chaos-readindex | dup-heavy-readindex | snapshot | snapshot-readindex |
|---|---|---|---|---|---|---|---|
| SkipVotePersist | P1 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 |
| SkipTermPersist | P2 | 50/50 (100%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 50 | 50/50 (100%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 50 |
| CommitOldTerm | P3 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 |
| NaiveUpToDate | P4 | 12/50 (24%), storm 0: SAFETY_VIOLATION(LeaderCompleteness) 12 | 16/50 (32%), storm 0: SAFETY_VIOLATION(LeaderCompleteness) 16 | 14/50 (28%), storm 0: SAFETY_VIOLATION(LeaderCompleteness) 14 | 15/50 (30%), storm 0: SAFETY_VIOLATION(LeaderCompleteness) 15 | 17/50 (34%), storm 0: SAFETY_VIOLATION(LeaderCompleteness) 17 | 14/50 (28%), storm 0: SAFETY_VIOLATION(LeaderCompleteness) 14 |
| AcceptStaleReplies | P7 | 0/50 (0%), storm 0 | 1/50 (2%), storm 0: SAFETY_VIOLATION(ElectionSafety) 1 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 |
| AlwaysTruncate | P8 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 49, SAFETY_VIOLATION(LeaderCompleteness) 1 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 49, SAFETY_VIOLATION(LeaderCompleteness) 1 | 50/50 (100%), storm 0: PANIC(raft: invariant violated: node N would truncate committed entry N) 50 |
| StaleLocalRead | P16 | 37/50 (74%), storm 0: LINEARIZABILITY_VIOLATION 37 | 38/50 (76%), storm 0: LINEARIZABILITY_VIOLATION 38 | 38/50 (76%), storm 0: LINEARIZABILITY_VIOLATION 38 | 35/50 (70%), storm 0: LINEARIZABILITY_VIOLATION 35 | 32/50 (64%), storm 0: LINEARIZABILITY_VIOLATION 32 | 37/50 (74%), storm 0: LINEARIZABILITY_VIOLATION 37 |
| NoDedup | P21 | 49/50 (98%), storm 0: LINEARIZABILITY_VIOLATION 49 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 | 48/50 (96%), storm 0: LINEARIZABILITY_VIOLATION 48 | 50/50 (100%), storm 0: LINEARIZABILITY_VIOLATION 50 |
| FsyncOff | P20 | 14/50 (28%), storm 0: SAFETY_VIOLATION(TermMonotonicity) 14 | 19/50 (38%), storm 0: LIVENESS_FAILURE(cluster did not catch up or clients did not finish) 1, SAFETY_VIOLATION(TermMonotonicity) 18 | 14/50 (28%), storm 0: LIVENESS_FAILURE(cluster did not catch up or clients did not finish) 4, SAFETY_VIOLATION(TermMonotonicity) 10 | 20/50 (40%), storm 0: LIVENESS_FAILURE(cluster did not catch up or clients did not finish) 1, SAFETY_VIOLATION(LeaderCompleteness) 1, SAFETY_VIOLATION(TermMonotonicity) 18 | 18/50 (36%), storm 0: LIVENESS_FAILURE(cluster did not catch up or clients did not finish) 1, SAFETY_VIOLATION(TermMonotonicity) 17 | 18/50 (36%), storm 0: LIVENESS_FAILURE(cluster did not catch up or clients did not finish) 1, SAFETY_VIOLATION(TermMonotonicity) 17 |
| ReadIndexBeforeNoop | P17 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 2/50 (4%), storm 0: LINEARIZABILITY_VIOLATION 2 | 1/50 (2%), storm 0: LINEARIZABILITY_VIOLATION 1 | 0/50 (0%), storm 0 | 3/50 (6%), storm 0: LINEARIZABILITY_VIOLATION 3 |
| SnapshotWithoutSessions | P14 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 36/50 (72%), storm 0: LINEARIZABILITY_VIOLATION 1, SAFETY_VIOLATION(ReplicaConvergence) 1, SAFETY_VIOLATION(StateMachineSafety) 34 | 20/50 (40%), storm 0: LINEARIZABILITY_VIOLATION 2, SAFETY_VIOLATION(ReplicaConvergence) 7, SAFETY_VIOLATION(StateMachineSafety) 11 |
| InstallOlderSnapshot | P18 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 0/50 (0%), storm 0 | 50/50 (100%), storm 0: SAFETY_VIOLATION(ApplyOrder) 42, SAFETY_VIOLATION(CommitMonotonicity) 8 | 50/50 (100%), storm 0: SAFETY_VIOLATION(ApplyOrder) 41, SAFETY_VIOLATION(CommitMonotonicity) 9 |

Knobs below the 20% floor on every generic profile with all checks on: CommitOldTerm (tailored test: internal/raft TestHarnessCatches_TailoredFigure8_CommitOldTerm), AcceptStaleReplies (tailored test: internal/raft TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies), ReadIndexBeforeNoop (tailored test: internal/raft TestHarnessCatches_TailoredNewLeader_ReadIndexBeforeNoop).

> **Chunk 7:** the chaos and self-test files above were produced on the tree of the chunk-7 final commit (snapshots, transport fixes). The benchmark and failover files below are unchanged from chunk 6: they were measured on the chunk-6 tree, before snapshots and the chunk-7 transport fixes, and verify against chunk-6 commits; chunk 9 reruns them.

## Benchmarks (docs/PLAN.md §8)

Real 5-process localhost cluster, closed-loop clients, 10 s warmup + 30 s window, 3 repetitions; the median repetition (by throughput) is shown, all three are in each file. Latency in milliseconds, exact percentiles over every sample of the window. Caveats in every file: localhost (no real network), one machine for all servers and the load generator, macOS `F_FULLFSYNC`, laptop background load and thermal state; relative behaviour only, not production capacity.

| Workload | C | fsync | Throughput (ops/s), median rep [all reps] | p50 | p99 | p99.9 | max | Errors | Retries | Elections per rep | Noisy | File |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| write | 1 | on | 67 [62, 74, 67] | 12.35 | 55.61 | 265.34 | 1034.94 | 0 | 9 | [6, 0, 2] | yes | `2026-12-09-write-c1-fsyncon.json` |
| write | 8 | on | 261 [261, 193, 285] | 27.99 | 118.64 | 197.32 | 245.50 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-write-c8-fsyncon.json` |
| write | 32 | on | 787 [931, 655, 787] | 35.22 | 96.16 | 1626.27 | 1771.90 | 0 | 545 | [0, 0, 3] | yes | `2026-12-09-write-c32-fsyncon.json` |
| write | 64 | on | 1722 [1804, 1542, 1722] | 37.63 | 57.16 | 66.98 | 68.98 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-write-c64-fsyncon.json` |
| write | 32 | **OFF (UNSAFE)** | 9108 [10111, 9108, 7725] | 2.88 | 16.25 | 51.80 | 118.18 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-write-c32-fsyncoff.json` |
| read-log | 1 | on | 94 [94, 94, 95] | 10.35 | 16.88 | 22.15 | 24.43 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-log-c1-fsyncon.json` |
| read-log | 8 | on | 279 [279, 284, 278] | 27.53 | 65.98 | 102.91 | 146.58 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-log-c8-fsyncon.json` |
| read-log | 32 | on | 934 [934, 944, 933] | 32.11 | 52.29 | 56.03 | 57.50 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-log-c32-fsyncon.json` |
| read-log | 64 | on | 1717 [1586, 1782, 1717] | 37.53 | 61.33 | 229.52 | 268.00 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-log-c64-fsyncon.json` |
| read-index | 1 | on | 2003 [2011, 2003, 1991] | 0.47 | 0.88 | 1.19 | 1.91 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-index-c1-fsyncon.json` |
| read-index | 8 | on | 7343 [7343, 7018, 7371] | 0.95 | 3.35 | 8.30 | 48.55 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-index-c8-fsyncon.json` |
| read-index | 32 | on | 12119 [10710, 12119, 12456] | 2.27 | 9.91 | 22.59 | 91.42 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-read-index-c32-fsyncon.json` |
| read-index | 64 | on | 12015 [12015, 11033, 12161] | 4.24 | 25.26 | 66.22 | 207.78 | 0 | 180 | [1, 1, 0] | yes | `2026-12-09-read-index-c64-fsyncon.json` |
| mixed | 1 | on | 92 [92, 93, 91] | 10.80 | 18.28 | 22.94 | 24.00 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-mixed-c1-fsyncon.json` |
| mixed | 8 | on | 276 [276, 287, 274] | 27.90 | 47.88 | 114.21 | 170.67 | 0 | 0 | [0, 0, 6] | yes | `2026-12-09-mixed-c8-fsyncon.json` |
| mixed | 32 | on | 943 [888, 957, 943] | 31.50 | 54.51 | 70.15 | 71.43 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-mixed-c32-fsyncon.json` |
| mixed | 64 | on | 1791 [1680, 1791, 1845] | 35.32 | 52.53 | 59.96 | 62.09 | 0 | 0 | [0, 0, 0] | yes | `2026-12-09-mixed-c64-fsyncon.json` |

- source tree `f54821f7035fa45c1085cca2c25fc0b8ac024ae3` (commit `cd3a5d3`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; dates 2026-12-09T01:12:15+05:30 to 2026-12-09T02:09:43+05:30
- Command: `make bench` (scripts/bench.sh; each file's `command` field has the exact `raftkv-bench run` invocation)
- Preflight: **17 of 17 benchmark files are NOISY** (each file's `noisy_reasons` has its own readings). Reasons seen: 1-minute load average; Docker or a VM is running; swap used. Swap readings 3176, 3480 MB (min, max); 1-minute load 3.63-8.77 at the start of the runs.

### fsync share of the write latency (task 6.4, from these files)

write at C=32: p50 35.22 ms and 787 ops/s with fsync, p50 2.88 ms and 9108 ops/s with fsync OFF (UNSAFE): fsync accounts for 92% of the p50 write latency. Pipelining could hide only part of the rest (docs/PLAN.md §4.5).

### Reads through the log vs ReadIndex (task 6.6, from these files)

| C | read-log ops/s | read-index ops/s | read-log p50 ms | read-index p50 ms | read-log p99 ms | read-index p99 ms |
|---|---|---|---|---|---|---|
| 1 | 94 | 2003 | 10.35 | 0.47 | 16.88 | 0.88 |
| 8 | 279 | 7343 | 27.53 | 0.95 | 65.98 | 3.35 |
| 32 | 934 | 12119 | 32.11 | 2.27 | 52.29 | 9.91 |
| 64 | 1717 | 12015 | 37.53 | 4.24 | 61.33 | 25.26 |

## Failover, real cluster (docs/PLAN.md §8)

- Command: `make failover TRIALS=30` -> `2026-12-09-failover.json`; 30 trials, 30 observed a failover
- source tree `f54821f7035fa45c1085cca2c25fc0b8ac024ae3` (commit `cd3a5d3`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; date 2026-12-09T02:12:16+05:30; 5 nodes, fsync on, election ticks 15 × 10 ms
- election_ms: median 175.1, p90 256.8, max 573.8 (min 148.7)
- failover_ms (client-visible unavailability): median 191.0, p90 271.0, max 582.8 (min 164.0)
- Elections per trial: [3, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
- Preflight: **NOISY**: swap used 3995 MB > 1024 MB; 1-minute load average 4.65 > 4.0 (half of 8 cores); Docker or a VM is running: com.apple.Virtualization.VirtualMachine, limactl, ssh.sock [mux]
- Resolution: about 5 ms (status polling) and the writer's 5 ms interval plus backoff; every sample is in the file

## Failover, simulated (simulated; no fsync/CPU cost)

- Command: `make sim-failover SEEDS=10000` -> `2026-12-09-sim-failover.json`; seeds 1-10000, 10000 of 10000 runs observed a failover
- source tree `f54821f7035fa45c1085cca2c25fc0b8ac024ae3` (commit `cd3a5d3`, dirty true at run time); Apple M2, 8 cores, 8 GB RAM, macOS 26.5.2, go1.27.4; date 2026-12-09T01:12:10+05:30; profile failover/v1: election ticks 15 × 10 ms, 0.1-1 ms network, syncs complete at once, no other faults
- election_ms: median 165.0, p90 205.0, p99 255.0, max 450.0
- failover_ms: median 172.1, p90 226.2, p99 281.2, max 453.9
- Runs by number of elections: {'1': 9955, '2': 45}

## Notes

- **Every benchmark and failover file of this run is noisy**: swap ≈3.2–4.0 GB in use and a colima/lima VM running on the host for all of them, and in several a 1-minute load average above 4 at the start (up to 8.77, after the preflight's 3 min `-settle-load` limit). **None of these numbers may be used as README headline numbers** (CLAUDE.md); chunk 9 reruns them on a quiet host.
- **Extra load the preflight did not name:** 11 orphaned `raftkv-server` processes (three-node test clusters left behind on 2026-12-08 by `TestFailover_ShortRun` runs that panicked on the clientsm backoff overflow before the task-6.3a fix, so they never stopped their child processes) kept running, with fsync on, during this whole run; they were found and killed after it. They count toward the load averages recorded in `environment`, but the preflight's process check looks only for Docker and VMs.
- **Runs with elections in the measurement window** (docs/PLAN.md §8: a non-zero count means the numbers include a leader change): `write` C=1 (6, 0 and 2 elections in its three repetitions; 9 retries, max latency 1.03 s), `write` C=32 (3 in its third repetition; 545 retries, p99.9 1.63 s), `mixed` C=8 (6 in its third repetition) and `read-index` C=64 (1, 1, 0; 180 retries). No fault was injected; the likely cause (not verified) is the host's CPU and memory pressure, the orphaned servers above included, delaying heartbeats past the 150–300 ms election timeout. Their medians and tails are weaker than their neighbours'.
- **`2026-12-09-write-c32-fsyncoff.json` (the UNSAFE comparison): all five server processes were gone when the run ended** (`server_rss_mb` is -1 for every node, and free memory at the end jumped to 1.6 GB). Every repetition recorded 0 errors, but its third repetition is slower (7725 vs 10111 ops/s). The cause is unknown: the disk of this machine was found full a few hours later, and without snapshots (chunk 7) each node holds its whole log in memory (≈1 M entries in this run; in the first, discarded run of this task the servers reached 74–623 MB each). A diagnostic rerun of the same benchmark into a scratch directory, after the orphans were killed, kept all five servers alive. The file is kept as measured.
- The real-cluster failover's first trial took 3 elections (574 ms to a new leader); the other 29 took one or two. Between trials the term also grows by a few terms although each measured failover is one election: restarting the killed node is followed by extra elections before the next trial (likely cause, not verified: the peers reconnect to the restarted node with a transport backoff of up to 1 s, longer than its election timeout, and there is no PreVote, docs/PLAN.md §17). The measured window starts only after the cluster is healthy again.
- These files replace those of a first complete run on the tree before the task-6.7 compose fix (docs/PLAN.md task 6.9); that run's files are not committed, since they do not match the final commit's tree.
