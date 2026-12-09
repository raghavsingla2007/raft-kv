# raft-kv: Project Plan

Status: **Chunk 7 (transport and process-cleanup fixes, snapshots and log compaction)**. This file is the source of truth for design and scope.
Any implementation change that deviates from it must update this file in the same task.

References used throughout:

- **[Raft]** Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014. Section numbers such as §5.4.2 point here. "Fig. 2" is the condensed algorithm summary, "Fig. 3" is the safety property list, "Fig. 8" is the old-term commit counterexample and "Fig. 13" is InstallSnapshot.
- **[Thesis]** Ongaro, *Consensus: Bridging Theory and Practice*, 2014. Cited only where the paper is silent: client sessions (§6.3), ReadIndex (§6.4), persistence ordering (§10.2.1).
- **[Porcupine]** github.com/anishathalye/porcupine, a linearizability checker for Go.

### Decisions (decided after the chunk-0 review)

| # | Question | Decision | Where it applies |
|---|---|---|---|
| D1 | Linter | **staticcheck**, installed with `go install` at a pinned version | §10, §12, `make check` |
| D2 | Transport | **gRPC**, with the generated `*.pb.go` files **committed** (no protoc in CI) | §10, §12, chunk 5 |
| D3 | Playground streaming | **SSE + POST** | §9.2 |
| D4 | Playground multi-visitor model | **one shared cluster** with rate limits and auto-heal | §9.5 |
| D5 | Porcupine timeout handling | a `LINEARIZABILITY_UNKNOWN` result **fails CI and the nightly job** | §7.4, §10 |
| D6 | Hosting | **Render, deployed via Docker** (`deploy/Dockerfile`) | §9.6, §10 |
| D7 | LaTeX toolchain | **tectonic** | §11, §12, chunk 9 |
| D8 | Client identity | **random 64-bit client IDs** (no RegisterClient round-trip) | §5.2 |
| D9 | Election timeouts | simulator `ElectionTicks = 10` (100–200 ms); real server default `ElectionTicks = 15` (150–300 ms, [Raft] §9.3); both configurable and recorded in every results file | §4.5, §8 |

All §12 dependencies are approved at pinned versions; the exact version is recorded in §12 when each one is added.

---

## 1. Summary and goals

A fault-tolerant, linearizable key-value store in Go. A 5-node cluster replicates state with Raft, and the core follows Fig. 2 line by line. The goal is a project that holds up in an interview. Every design decision has a written reason in this file. Every number on the resume comes from a single command that writes a results file.

Goals:

1. A Raft core with no I/O, goroutines, clocks or global randomness (§4 below), shared by three drivers: the deterministic simulator, the real-time playground and the real gRPC server.
2. Get/Put/Delete with linearizable semantics and exactly-once execution of retried writes.
3. Testing as the standout feature: a deterministic simulator, a seeded chaos harness, Fig. 3 invariants checked after every step, Porcupine over recorded histories, 1,000+ seeds on demand, and every failure reproducible from a one-line command.
4. Honest benchmarks on a real 5-process localhost cluster, plus failover measured in both the real cluster and the simulator.
5. Snapshots and log compaction (§7).
6. A public "Raft Playground" (one Go binary on Render's free tier) and a docker compose demo.
7. Interview material: README, a LaTeX interview guide, and resume bullets that link each number to its command.

Non-goals (with reasons):

| Non-goal | Why not |
|---|---|
| Cluster membership changes (§6, joint consensus or single-server changes) | Adds a second safety argument and a large bug surface. Its value shows up mostly in operations, not in an interview. Listed as future work. |
| Byzantine faults | Raft assumes crash-stop/crash-recover nodes with non-malicious messages. BFT is a different protocol family. |
| Multi-Raft sharding | Needs a placement layer and cross-shard transactions to be meaningful. Too big for 3–4 days. |
| Lease-based reads | Correctness depends on bounded clock drift, which we cannot honestly test in the simulator. ReadIndex gives the same benefit (no log write per read) without assuming anything about clocks. |
| Production auth/TLS | This is a demo. TLS would add configuration without adding learning. Mentioned in the README. |
| Chunked InstallSnapshot (Fig. 13 `offset`/`done`) | KV snapshots stay small (well under 1 MB in every scenario we run), so one message is enough. Chunking is listed as future work. |

---

## 2. Architecture

### 2.1 Component diagram

```mermaid
flowchart LR
    subgraph Core["internal/raft (pure, deterministic)"]
        RN["raft.Node<br/>Tick() / Step(msg) / Propose()<br/>Ready() / Advance()"]
    end

    subgraph SM["internal/kv"]
        KV["KV state machine<br/>map + session/dedup table"]
        SNAP["Snapshot codec<br/>(sorted, CRC)"]
    end

    subgraph ST["internal/storage"]
        IFACE["Storage interface"]
        MEM["MemStorage<br/>(crash model: unsynced lost)"]
        WAL["File WAL<br/>(CRC32C records, fsync,<br/>torn-tail recovery)"]
    end

    subgraph Drivers
        SIMD["Sim driver<br/>internal/sim<br/>event loop + virtual clock"]
        RTD["Real-time driver<br/>internal/playground<br/>sim stepped by wall clock"]
        SRV["Server driver<br/>internal/server<br/>goroutine + time.Ticker"]
    end

    subgraph Net["Networks"]
        SIMNET["SimNet<br/>delay/loss/dup/reorder/<br/>partitions (asymmetric)"]
        GRPC["gRPC transport<br/>proto/raftkv/v1"]
    end

    CLIENT["internal/client<br/>pure retry/redirect state machine<br/>+ real and sim drivers"]
    CLI["cmd/raftkv (CLI)"]
    UI["web/ (embedded UI)<br/>SSE + POST"]
    CHECK["internal/lincheck<br/>Porcupine model"]
    INV["internal/sim/invariants<br/>Fig. 3 checks"]

    SIMD --> RN
    RTD --> SIMD
    SRV --> RN
    SIMD --> SIMNET
    SRV --> GRPC
    RN -- Ready.Entries/HardState --> IFACE
    IFACE --- MEM
    IFACE --- WAL
    RN -- CommittedEntries --> KV
    KV --> SNAP
    CLI --> CLIENT --> GRPC
    UI --> RTD
    SIMD --> INV
    SIMD --> CHECK
    RTD --> CHECK
```

The idea in one sentence: **`raft.Node` is a pure function of (its state, the input event) → (new state, outputs).** All I/O, time, randomness and concurrency live in the drivers. The core never knows which driver is running it.

### 2.2 Put request lifecycle (real cluster)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (id=c, seq=s)
    participant L as Leader driver
    participant LN as Leader raft.Node
    participant LS as Leader WAL
    participant F as Follower drivers (x4)
    participant SM as KV state machine (every node)

    C->>L: Put(k,v,c,s) over gRPC
    alt not leader
        L-->>C: NotLeader{hint}
        C->>L: retry same (c,s) at hint
    end
    L->>LN: Propose(cmd)
    LN-->>L: (index i, term t); Ready{Entries[i], Messages: AppendEntries}
    L->>LS: append + fsync (group commit with other proposals)
    L->>F: AppendEntries(prevIdx, prevTerm, entries, leaderCommit)
    Note over L,F: Messages leave only after the Ready's persistence finished (§10.2.1 ordering, see 4.5)
    F->>F: append + fsync, then reply
    F-->>L: AppendEntriesResp{success, matchIndex}
    L->>LN: Step(resp) x majority
    LN-->>L: commitIndex = i (entry i has term == currentTerm, §5.4.2)
    L->>SM: apply entries up to i in order
    SM->>SM: dedup check: sessions[c].lastSeq < s ? apply : return cached
    SM-->>L: result for index i (term t)
    L-->>C: OK
    Note over L,C: If the entry applied at i has term != t, leadership was lost; reply Retry and the client resends (c,s)
```

---

## 3. Folder structure

```
raft-kv/
├── cmd/
│   ├── raftkv-server/       # real node: gRPC + WAL + server driver
│   ├── raftkv/              # CLI client: put/get/delete/status
│   ├── raftkv-sim/          # deterministic sim + chaos runner (-seed, -seeds, -profile)
│   ├── raftkv-bench/        # throughput/latency/failover benchmark client
│   └── raftkv-playground/   # one binary: real-time sim cluster + HTTP/SSE + embedded UI
├── internal/
│   ├── raft/                # pure core: Node, messages, log, Ready (stdlib allow-list only)
│   ├── storage/             # Storage interface; memstorage (crash model); wal (file-backed)
│   ├── kv/                  # state machine, command codec, sessions, snapshot codec
│   ├── server/              # real driver: Ready loop, request waiters, gRPC service impl
│   ├── transport/           # gRPC peer transport, proto <-> raft message conversion
│   ├── client/              # client library: real driver (goroutines + timers) around clientsm
│   │   └── clientsm/        # pure client state machine: (clientID, seq), retry, redirect, backoff
│   ├── sim/                 # event queue, virtual clock, SimNet, nemesis, sim clients, histories
│   │   └── invariants/      # Fig. 3 safety checks + apply-order + term monotonicity
│   ├── lincheck/            # Porcupine KV model, partition by key, result classification
│   ├── playground/          # real-time stepping of sim, HTTP API, SSE, rate limits, windows
│   └── bench/               # shared bench helpers: latency recorder, results writer, sysinfo
├── proto/raftkv/v1/         # raftkv.proto + generated *.pb.go (committed)
├── web/                     # index.html, app.js, style.css, embed.go (go:embed)
├── bench/
│   └── results/             # committed JSON + Markdown results, one file per run
├── deploy/
│   ├── Dockerfile           # multi-stage, used by compose and Render
│   ├── docker-compose.yml   # 5-node real cluster
│   ├── kill-leader.sh       # compose failover demo
│   ├── partition-leader.sh  # compose partition demo (task 6.8)
│   └── lib.sh               # shared helpers of the demos
├── scripts/                 # check.sh, bench.sh, failover.sh, chaos.sh
│   ├── purity/              # purity checker (go/parser + go/ast), run via `go run ./scripts/purity`
│   └── testcount/           # counts top-level tests and subtests from `go test -json` (`make test-count`)
├── testdata/seeds/          # regression seeds (one file per fixed bug)
├── docs/
│   ├── PLAN.md
│   └── interview-guide.tex
├── .github/workflows/       # ci.yml, nightly.yml, deploy.yml
├── render.yaml              # Render blueprint (must live at repo root)
├── Makefile
├── go.mod                   # module github.com/raghavsingla2007/raft-kv
├── LICENSE                  # MIT
├── README.md
└── CLAUDE.md
```

Conventions: everything lives in `internal/`, because we make no API-stability promise to outside importers. Packages stay small, and the import graph is acyclic and enforced by Go: `raft` imports nothing from this repo, `kv` imports nothing from `raft`, and drivers import both.

---

## 4. Raft core design (`internal/raft`)

### 4.1 Purity contract (design requirement)

`raft.Node` is a deterministic state machine:

- **No goroutines, no channels, no mutexes.** The driver owns the Node and calls it from one goroutine.
- **No time.** Time advances only through `Tick()`. One tick is an abstract unit. Drivers map it to 10 ms of virtual or wall time.
- **No global randomness.** Election jitter comes from an injected `Rand interface{ IntN(n int) int }`.
- **No I/O.** The Node returns what to persist and what to send, and the driver does it.
- **Deterministic iteration.** Peers are a sorted `[]ID`. Per-peer progress is a slice indexed by peer position, never a map that gets ranged over.

Enforced by the purity checker `scripts/purity/main.go` (run as `go run ./scripts/purity`, part of `make check`). It is a small Go program that uses only the standard library's `go/parser` and `go/ast`, so it sees real syntax instead of grepping text (no false hits in comments or strings, no misses from odd formatting). It parses every non-test `.go` file of the checked packages and fails on:

- any import outside the allow-list (`errors`, `fmt`, `math`, `math/bits`, `slices`, `sort`, `strings`, `encoding/binary`, `hash/crc32`, `hash/fnv`) or the other checked packages;
- any `go` statement;
- any `select` statement;
- any channel type, send or receive;
- any import of `time`, `math/rand` or `math/rand/v2` (reported with a specific message even though the allow-list already excludes them).

Checked packages: `internal/raft` and the client state machine `internal/client/clientsm` (§5.5). `_test.go` files are not checked (tests may import `testing`), but they must stay deterministic by the same rules. The checker has its own unit tests with small fixture sources for every rule.

**Why this makes chaos testing reproducible:** with no hidden inputs, a run is a pure function of (initial config, seed). The simulator owns every source of nondeterminism: message delivery order, delays, drops, crash points, client arrival times and election jitter. It draws all of them from one seeded RNG in a single-threaded loop. Replaying a seed therefore replays the exact same sequence of `Tick`/`Step` calls, and the same bug appears at the same step. Without this design, a failure seen once in a thousand runs could not be debugged.

### 4.2 API (modeled on etcd/raft, simplified)

```go
type Node struct { /* unexported */ }

func NewNode(cfg Config, s RestoredState) (*Node, error) // from Storage.Load()
func (n *Node) Tick()                                   // advance logical clock by 1
func (n *Node) Step(m Message) error                    // deliver a message from a peer
func (n *Node) Propose(cmd []byte) (index, term uint64, err error) // *NotLeaderError{LeaderHint}
func (n *Node) ReadIndex(reqID uint64) error            // linearizable reads without log writes (chunk 6, task 6.5, §5.3)
func (n *Node) Compact(index uint64, snapData []byte) error // driver took a snapshot at index
func (n *Node) HasReady() bool
func (n *Node) Ready() Ready
func (n *Node) Advance(rd Ready)                        // driver finished persisting/sending/applying rd
func (n *Node) Status() Status                          // role, term, leader, commit, applied, lastIndex, log tail
func (n *Node) Entries(lo, hi uint64) ([]Entry, error)  // read-only copy of log[lo:hi), for drivers and invariant checks
func (n *Node) Snapshot() *Snapshot                      // newest snapshot (task 7.2): taken, installed or restored
func (n *Node) LogTerm(i uint64) (uint64, bool)         // term at i, including the snapshot's index (task 7.2)

type Ready struct {
    HardState        *HardState  // {CurrentTerm, VotedFor} if changed (Fig. 2 "persistent state")
    TruncateFrom     uint64      // 0 = none; else delete log[TruncateFrom:] before appending
    Entries          []Entry     // to append durably
    Snapshot         *Snapshot   // received via InstallSnapshot, to persist then restore
    Messages         []Message   // send ONLY after the above are durable
    CommittedEntries []Entry     // apply in index order, after persistence
    ReadStates       []ReadState // confirmed ReadIndex reads {RequestID, Index}: serve once applied >= Index (task 6.5)
}

func (rd Ready) MustPersist() bool // HardState, TruncateFrom, Entries or Snapshot present
```

Driver contract, the same ordering in all three drivers:

1. Persist `HardState`, `TruncateFrom`+`Entries` and `Snapshot` atomically and durably (fsync when enabled). **If the Ready has nothing to persist, skip the write and the fsync** (a pure-message Ready, e.g. heartbeats, costs no disk I/O).
2. Only once that persistence is durable: send `Messages`.
3. Apply `CommittedEntries` in order (or restore `Snapshot` into the state machine).
4. Call `Advance(rd)`.

**One Ready at a time.** After `Ready()` returns, `HasReady()` is false and the node emits no new Ready until `Advance` is called for it. `Tick`, `Step` and `Propose` may still be called in the meantime; their effects accumulate and appear in the next Ready.

**How "durable" is reached differs per driver:**

- *Real server:* `Save` blocks until `fsync` returns, then steps 2–4 run immediately.
- *Simulator (and playground):* fsync takes simulated time. The driver hands the Ready's persistence to `MemStorage.Save`, which records it as **pending**, and schedules a **sync-complete event** after a latency drawn from the profile (e.g. 0.1–5 ms with occasional spikes, §7.3). Steps 2–4 (release `Messages`, apply `CommittedEntries`, `Advance`) run **only when that event fires**. A crash can land between `Save` and sync completion; the pending writes are then lost or partly kept depending on the crash mode (§4.6), and the Ready's messages are never sent. This exercises both crash modes with fsync ON (pitfall P20). A Ready with nothing to persist still waits for its own (zero-latency) completion event, so ordering stays uniform. The sim driver also **checks every message at the moment it leaves** against the sender's durable `MemStorage` state (`internal/sim/persist.go`, reported as `SAFETY_VIOLATION(PersistenceOrdering)`), and checks every granted vote against §5.4.1 (reported as `SAFETY_VIOLATION(VoteUpToDate)`; *split out of PersistenceOrdering in task 5.0a*, so that the durability check is only about durability). These two are the **driver-level checks**; both only read state and can be turned off (`sim.Config.EndToEndOnly`, `raftkv-sim -end-to-end-only`) to measure what the invariants and Porcupine catch on their own (§7.6). Log state is compared by **(index, term), never by length alone**: a follower that truncates at i and writes a new entry at i keeps its length, so a count would accept an acknowledgment while the durable log still holds the old entry at i. The rules: the durable term must be ≥ the message's term (P2); a `MsgVote` needs its self-vote durable (P1) and the durable entry at `LastLogIndex` to have term `LastLogTerm`; a granted `MsgVoteResp` needs the vote durable (P1); separately, **VoteUpToDate** requires the candidate's announced `(LastLogIndex, LastLogTerm)` (recorded when its `MsgVote` left) to be at least as up-to-date as the voter's log **at the moment it granted** (recorded by the driver right after it steps the `MsgVote`; *changed in chunk 4*: it used to be the voter's durable log when the reply leaves, but the leader of the vote's term may append entries of any term to the voter between the grant and the Ready that carries it, which made the check report a correct grant, regression seed `vote-grant-vs-later-appends`, `kind=oracle`); a `MsgApp` needs the durable entries at `PrevLogIndex` and at every carried index to have the carried terms; a successful `MsgAppResp` needs the durable entry at `MatchIndex` to have the term the sender's log held there when the driver took the Ready (in the reply's own term that entry can no longer change). A higher durable term covers all of these; for a `MsgVote`, so does a durable entry of the request's own term (a leader of that term exists, so the request can win nothing). Finally, no sync may be pending. Two unexported test-only knobs break the contract on purpose: `unsafeReleaseAtSave` (the seed of the §7.6 `fsync=off` mode) releases every message at `Save`, and `unsafeReleaseAckOnReplace` releases only the successful `MsgAppResp`s of a Ready that truncates and appends whose `MatchIndex` reaches into the replaced range. `TestSim_AckOfReplacedEntryBeforeSyncIsCaught` scripts the truncate-and-replace case (same length, new term) and shows that the (index, term) check catches it while the earlier count-based check would not.

### 4.3 State (exactly Fig. 2)

| Fig. 2 field | Where | Persisted? |
|---|---|---|
| `currentTerm`, `votedFor` | `HardState` | yes, fsync before any message that depends on it |
| `log[]` (term, command) | `raftLog` (entries after the snapshot) | yes |
| `commitIndex`, `lastApplied` | Node / driver | volatile (as in Fig. 2; rebuilt from snapshot + re-commit after restart) |
| `nextIndex[]`, `matchIndex[]` | leader progress slice | volatile, reinitialized on election (Fig. 2) |
| snapshot `lastIncludedIndex/Term` | `raftLog.snap*` | yes (snapshot file) |

Extra volatile state: `role`, `leaderID`, `electionElapsed`, `randomizedElectionTimeout`, `heartbeatElapsed` and `votesGranted` (a slice indexed by peer).

### 4.4 Messages

| Type | Fields | Paper |
|---|---|---|
| `MsgVote` | term, candidateID, lastLogIndex, lastLogTerm | Fig. 2 RequestVote, §5.2, §5.4.1 |
| `MsgVoteResp` | term, voteGranted | Fig. 2 |
| `MsgApp` | term, leaderID, prevLogIndex, prevLogTerm, entries, leaderCommit | Fig. 2 AppendEntries, §5.3 |
| `MsgAppResp` | term, success, **matchIndex** (prevLogIndex+len(entries) echoed from the request), **conflictIndex, conflictTerm**, **rejectIndex** (a reject's echo of the request's prevLogIndex; added in chunk 4), **context** (echo of the `MsgApp`'s ReadIndex context; task 6.5) | Fig. 2 + fast backup (end of §5.3) |
| `MsgSnap` | term, leaderID, lastIncludedIndex, lastIncludedTerm, data | Fig. 13, §7 |
| `MsgSnapResp` | term, matchIndex | Fig. 13 |

Heartbeats are ordinary `MsgApp` with zero entries. They go through the same consistency check and commit-index update. There is no special heartbeat path, because separate paths are a classic source of bugs (pitfall P12).

### 4.5 Rules, each mapped to the paper

**Terms (§5.1):** any message with `term > currentTerm` makes the node set `currentTerm = term`, `votedFor = none` and become follower *before* processing the message. Messages with a lower term get rejected with our term (requests) or dropped (responses).

**Election (§5.2), timers counted in ticks:**
- `HeartbeatTicks = 1` (10 ms). The randomized timeout is drawn uniformly from `[ElectionTicks, 2*ElectionTicks)` (decision D9):
  - **simulator:** `ElectionTicks = 10`, i.e. 100–200 ms at 10 ms/tick, for faster sim runs;
  - **real server:** default `ElectionTicks = 15`, i.e. 150–300 ms, the range the paper suggests (§9.3). The real server's fsync and gRPC costs make the extra headroom worthwhile.
  
  Both are configurable (sim profile field, server flag) and every results file records the values used. Keeping broadcastTime ≪ electionTimeout ≪ MTBF (§5.6) holds on localhost.
- The election timer is reset **only** when (a) a vote is granted, (b) a valid `MsgApp`/`MsgSnap` arrives from the current-term leader, or (c) the node starts an election (Fig. 2, Followers rule 2). It is not reset on rejected votes or stale messages.
- Candidate: increments term, votes for itself, persists `HardState`, then sends `MsgVote`. Votes are counted only from responses whose term equals `currentTerm`.
- Vote granted iff `term >= currentTerm`, `votedFor ∈ {none, candidate}` and the candidate's log is at least as up-to-date, i.e. `(lastLogTerm, lastLogIndex)` compared lexicographically (§5.4.1).
- New leader: reinitializes `nextIndex = lastIndex+1` and `matchIndex = 0`, then immediately appends a **no-op entry** in its term (§8). The no-op lets the leader commit earlier-term entries promptly (needed because of the §5.4.2 rule below), and ReadIndex requires it.

**Replication (§5.3):**
- Follower rejects if `prevLogIndex` isn't in its log or the term there differs. On success it walks the entries: when an existing entry conflicts (same index, different term), it truncates from there and appends the rest. **It never truncates when the entries already match** (Fig. 2, AppendEntries rule 3, "if an existing entry conflicts"). This makes stale or reordered `MsgApp`s harmless.
- Follower `commitIndex = max(commitIndex, min(leaderCommit, index of last new entry))` (Fig. 2 rule 5).
- **Fast backup** on reject: if the follower's log is too short, reply `conflictIndex = lastIndex+1, conflictTerm = 0`. Otherwise reply `conflictTerm = term at prevLogIndex` and `conflictIndex =` the first index of that term in the follower log. Leader: if it has entries with `conflictTerm`, it sets `nextIndex = (last index of that term in its log) + 1`, otherwise `nextIndex = conflictIndex`. This takes one RPC per conflicting term instead of one per entry.
- **Stale replies:** a reply is ignored unless `resp.term == currentTerm` and the node is still leader. `matchIndex = max(matchIndex, resp.matchIndex)`, using the index echoed from the request, never the current log length. `nextIndex` never drops below `matchIndex+1`. **A reject is acted on only if it answers the current probe**: its `rejectIndex` (the rejected `prevLogIndex`) equals `nextIndex-1` and it carries a conflict position (`conflictIndex ≥ 1`). A reordered or duplicated reject of an earlier probe is ignored, and so is a follower's reply to an append of an earlier term, which carries only the follower's term (so that its sender steps down) and no conflict position. *(Fix found by chaos in chunk 4, regression seed `stale-reject-resets-next`, `kind=impl`: the new leader of term 73 received such a reply to an append it had sent as leader of an earlier term, took it for a reject of its own probe, and fast backup with `conflictIndex = 0` moved that follower's `nextIndex` to `matchIndex+1 = 1`; the follower was re-sent the whole log in batches of 4 and the run failed to settle. Duplicated rejects also each moved `nextIndex` back again. The fix changed the crash/restart runs too, so `lost-proposal-older-term` was re-pinned from 33 to 32, the first lossy seed that again produces its case.)* **At most one resend per probe** *(task 6.0)*: a reject that moves `nextIndex` back makes its duplicates stale by the rule above, but a reject that **cannot** move it back (the probe is already at `matchIndex`, so `nextIndex = matchIndex+1`, the floor) stays current, and before task 6.0 every copy of it sent another append. That reject means the follower lacks an entry it acknowledged, which a correct follower never does, but a disk that loses fsynced data (and the sim's `FsyncOff` knob) produces it; with duplication, each copy of the reject sent an append whose copies were rejected again, so the messages in flight grew by about (1+d)² per round trip (the chunk-5 end-to-end `FsyncOff` storm, traced in task 6.0: node 2, leader of term 7 with `matchIndex[1] = 158`, kept probing at 158 while node 1, restarted with its log cut back to 154, rejected with `ConflictIndex = 155`; traffic on that link grew about 3× per 100 ms of virtual time until the event budget stopped the run). The leader now records, per follower, the `rejectIndex` whose reject already triggered a resend (`progress.rejectResent`, cleared when `matchIndex` advances), and further rejects of that probe trigger none; the resend timer retries. `TestLeader_DuplicatedRejectsResendOnce` (N copies → exactly one append, for a reject that backs up and one that cannot), `TestLeader_RejectOfAnOlderProbeSendsNothing` and `TestDuplicates_NoMessageAmplification` (for every message type, N copies produce at most one message per copy for a request and at most what the first copy produces for a reply) cover it; votes, vote replies, appends and successful append replies already had no amplification.
- **One batch at a time, no pipelining (core path):** per follower, the leader has at most one append carrying entries in flight. It sends entries `[nextIndex, nextIndex+MaxEntriesPerMsg)`, then waits. On a success reply that covers the batch (`matchIndex ≥` the batch's last index) it advances `matchIndex`/`nextIndex` and immediately sends the next batch if there is more. **While a batch is unacknowledged, heartbeats to that follower carry zero entries** (an empty `MsgApp` at `nextIndex-1`, which still carries `leaderCommit` and still takes the consistency check); a heartbeat's reply advances `matchIndex` but does not end the wait. The batch is resent from `nextIndex` (with up to `MaxEntriesPerMsg` entries, so it includes anything appended since) only after **`ResendTicks`** ticks without its reply (`raft.Config.ResendTicks`, default 5 = 50 ms at 10 ms/tick, configurable), or **immediately after a reject**, which moves `nextIndex` back with fast backup. A follower with no batch in flight gets the entries it lacks with the next heartbeat. This keeps a large batch from being resent on every heartbeat (each resend costs the follower a consistency check over up to 256 entries, although entries it already holds cause no disk write: its Ready then has nothing to persist), and keeps the leader's progress state simple to argue about. *(Task 3.0b changed this from "every heartbeat resends from `nextIndex`". The 2.6 crash/restart scenarios still pass 200 seeds × (calm, lossy), and a one-off 3,000-seed sweep per profile passed 3,000/3,000 for each. The changed timing also changed every seeded run, so the regression seed `lost-proposal-older-term` was re-pinned from 239 to 33 (the first lossy seed that again produces the case), and its test now fails if the seed stops producing it.)*
- **Pipelining is decided by measurement (chunk 6, task 6.4):** letting up to `MaxInflightMsgs` appends be in flight per follower (optimistically advancing `nextIndex`) is safe thanks to the no-truncate-on-match rule, but it is done only if benchmarks show a benefit, and only followed by a full 10,000-seed chaos rerun per profile.
  **Decision (task 6.4): not implemented; `max_inflight_msgs` stays 1.** Pipelining can only hide the follower round trip between one batch's acknowledgment and the next batch's send; it cannot make a follower's disk faster, and a follower's Ready loop already folds everything that arrived during its fsync into the next Ready (group commit). Measured on the tree of task 6.3 (uncommitted, the scratch runs below are not results files; Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 2026-12-08; **noisy host**: ≈5 GB of swap in use and a colima/lima VM running, so only the proportions matter):
  - *fsync alone:* `storage.WAL.Save` of 1, 32 and 256 entries of 160 bytes with fsync (darwin `F_FULLFSYNC`) on this SSD, 300 Saves each in one process: p50 2.9 / 3.1 / 3.0 ms, p90 3.2–4.0 ms. The cost is the flush, not the bytes.
  - *write latency, fsync on vs off* (`raftkv-bench run -cluster-bin bin/raftkv-server -workload write -clients C -fsync=… -warmup 5s -duration 15s -reps 1`, 5 nodes): C=1: p50 9.4 ms (103 ops/s) with fsync, 0.57 ms (1,610 ops/s) without; C=32: p50 28.3 ms (1,061 ops/s) with fsync, 3.07 ms (8,641 ops/s) without. Everything that is not fsync — both localhost round trips, gRPC, the Ready loops, applying and answering — costs at most 0.57 ms of a write at C=1, i.e. **fsync is about 94% of the write latency at C=1 and about 89% at C=32**. The 9.4 ms at C=1 is about three isolated fsyncs: the leader's own fsync before it sends (§4.5 persistence ordering) and then the followers', which contend for the same drive (five processes `F_FULLFSYNC` one SSD; an inference from the numbers, not measured separately).
  - *What pipelining could gain:* at C=1 nothing (there is never a second batch to send); at C=32 at most the round-trip part of the non-fsync 3.07 ms per write, which also contains CPU queueing on a machine running five servers and the load generator, against ≈25 ms of fsync. It cannot plausibly help, so the 10,000-seed chaos rerun and the self-test that the implementation would require are not spent on it.
  - *The real lever* is the leader's fsync on the critical path: sending appends in parallel with the leader's own fsync ([Thesis] §10.2.1) removes one of the ≈three fsyncs a write waits for. It stays future work (§17) because it changes the persistence-ordering argument (the leader may then count itself only after its fsync, but followers may acknowledge first). The committed results of task 6.9 (`write` at C=32 with fsync on and, as the labelled UNSAFE comparison, off) repeat the C=32 comparison on the final tree; `bench/results/SUMMARY.md` states it from those files.
- **Batching:** at most `MaxEntriesPerMsg` (default 256) entries per append.

**Commit rule (§5.4.2, Fig. 8):** the leader sets `commitIndex = N` for the largest N with `N > commitIndex`, a majority of `matchIndex ≥ N` (leader included) and **`log[N].term == currentTerm`**. Earlier-term entries commit only indirectly. The leader counts *itself* toward the majority only for entries it has **durably persisted**: the driver reports this by calling `Advance`, which sets the leader's own matchIndex to the last persisted index.

**Persistence ordering (§5 Fig. 2 "updated on stable storage before responding"; [Thesis] §10.2.1):**
1. `currentTerm`/`votedFor` are durable before sending any `MsgVote` or `MsgVoteResp{granted}`, and before any message carrying the new term.
2. Appended or truncated entries are durable before `MsgAppResp{success}`.
3. A received snapshot is durable before `MsgSnapResp`.
4. Entries are applied only after they are committed *and* the local copy is durable.

The `Ready` bundle enforces all four: messages in a Ready are produced by the same step that produced its persistence obligations, and the driver sends them only after the persistence is durable (after `fsync` returns in the real server, at the sync-complete event in the simulator, §4.2). (The thesis allows the leader to send appends in parallel with its own fsync. We skip that optimization to keep the argument simple and note it as future work.)

**Apply path:** the core emits `CommittedEntries` in strictly increasing, gap-free index order, starting at `lastApplied+1`. The driver applies them to `kv.StateMachine.Apply(entry) Result` and resolves waiters by `(index, term)`. After a restart, `lastApplied = snapshot.lastIncludedIndex`, and entries after it are re-applied once they are committed again. Re-applying is safe because the state machine is deterministic and rebuilt from the snapshot.

### 4.6 Storage interface (`internal/storage`)

```go
type Storage interface {
    Load() (raft.RestoredState, error)              // HardState, snapshot meta+data, entries after snapshot
    Save(hs *raft.HardState, truncateFrom uint64, ents []raft.Entry, snap *raft.Snapshot) error // atomic; durable once synced
    Compact(snapIndex uint64, snap raft.Snapshot) error   // persist snapshot, then drop covered log
}
```

Drivers call `Save` only when the Ready has something to persist (§4.2). *As built (task 7.2):* `Compact(snap raft.Snapshot) error` (the snapshot carries its index). `Save` applies, in order: the hard state; the **snapshot** (installed from a leader), which drops the entries it covers and keeps the entries after its index **only if the entry there has its term**, otherwise the whole log (Fig. 13 rules 6 and 7, decided by the storage itself, so that a batch cut short by a crash never leaves a log inconsistent with its snapshot); the truncation (which, after a snapshot in the same `Save`, may lie beyond the log and then removes nothing); the entries. The core sets `TruncateFrom` above the snapshot's index whenever entries it handed over earlier are replaced. The WAL implements snapshots in task 7.4 and refuses them until then. MemStorage adds simulator-only methods: `CompleteSync()`, `HasPending()`, `Crash(mode, rand)` and read-only accessors for invariant checks.

**MemStorage (simulator):** *(snapshots, task 7.2: the durable state is a snapshot plus the entries after it; a snapshot is one record, so `CrashKeepPrefix` keeps it whole or not at all; `Compact` is durable at once and refuses to run with writes pending, which models the real server's synchronous snapshot file; `TestMemStorage_CrashWithAPendingSnapshot` checks every kept prefix of a snapshot-installing batch and restarts a node from each)* keeps two layers, `durable` and `pending`. `Save` appends one batch (the Ready's records) to `pending`. The simulator later calls `CompleteSync()` from the sync-complete event (§4.2), which folds the oldest pending batch into `durable`. Syncs complete in FIFO order, like a single disk queue (with one Ready outstanding per node there is at most one pending batch anyway). `Crash()` models a power loss at any moment, including **between `Save` and sync completion**:
- `CrashLoseUnsynced` (default): discard everything pending.
- `CrashKeepPrefix` (adversarial): keep a random, seed-chosen prefix of pending records, and corrupt the last kept record with probability p. This models a real disk persisting some of the unsynced writes, and recovery must treat a torn last record as absent.

Because messages, applies and `Advance` wait for sync completion, both modes are exercised **with fsync ON**: a crash before completion may lose the pending writes, but nothing that depended on them has left the node, so no acknowledged data can be lost. With the sim's `fsync=off` mode (messages released at `Save`, before the sync completes) the harness *should* find violations, and we keep a test showing that it does (§7.6).

The real server keeps a blocking fsync (§4.2): its `Save` returns only once the data is durable.

**File WAL (real nodes):**
- Segment files `wal-<firstIndex:016x>.log`, rotated at 64 MiB.
- Record: `uint32 length | uint32 crc32c(type‖payload) | uint8 type | payload`, little-endian. Types: `Entry`, `HardState`, `Truncate(fromIndex)`, `SnapshotMarker(index, term)`.
- `Save` encodes all records of one Ready into one buffer, issues one `write`, then one `fsync` (group commit). On a new segment it also fsyncs the parent directory.
- Snapshot file: written to `snap.tmp`, fsync, `rename` to `snap-<index>-<term>.snap`, then fsync the directory. Only after that are old segments deleted.
- **Recovery:** read records in order. A short read or CRC mismatch **in the last record of the last segment** is a torn write: truncate the file at that offset, log a warning and continue. A bad record anywhere else, or a bad record followed by a valid one, is **corruption**: refuse to start with a clear error, because silently dropping acknowledged data would break safety. Entries covered by a newer snapshot are skipped.
- **macOS note:** Go's `File.Sync` on darwin issues `F_FULLFSYNC`, which really flushes the drive cache and is much slower than Linux `fsync`. Benchmarks record the OS for this reason.
- `-fsync=false` exists for benchmarks only. It is labelled UNSAFE in the flag help and in every results file.
- *As built (task 5.1),* `internal/storage/wal.go` (`OpenWAL`, `WALOptions`), refining the rules above:
  - **Segment names are `wal-<seq:016x>-<firstIndex:016x>.log`** (a deviation from `wal-<firstIndex>.log`): a truncation can move the log back across a rotation, so a later segment may start at a lower index than an earlier one, and ordering by first index alone would replay them in the wrong order. Segments replay in sequence order, a gap in the sequence or an unexpected `wal-*` name is corruption, and the first index is informational. A new WAL fsyncs the parent directory (so the data directory itself survives) and the WAL directory after creating each segment.
  - **Record types** `Entry` (index, term, entry type, data), `HardState` (term, vote), `Truncate(fromIndex)` and `SnapshotMarker(index, term)`; the marker is **reserved** for chunk 7, and a WAL containing one refuses to open until snapshots exist. A record with a valid CRC must also continue the log (an entry follows the last index, a truncation stays inside the log), otherwise it is corruption.
  - **Torn tail:** a bad record (short header, a length past the end of the file, an unknown type or a CRC mismatch) in the last segment is a torn write only if **no valid record starts at any later offset** of that segment (checked by scanning every offset); then the file is truncated there and the truncation is fsynced before anything is appended. A torn write can leave part of an unsynced Ready (the records before the torn one), exactly like `MemStorage`'s `CrashKeepPrefix`; that is safe because the Ready's messages were never sent. A bad record anywhere else, or one followed by a valid record, makes `OpenWAL` return `ErrCorrupt`. *Limitation:* if a disk persisted the sectors of an unsynced batch out of order (a later record intact, an earlier one torn), the node refuses to start rather than guess; that is safe but needs an operator.
  - **Fatal errors (the "fsyncgate" lesson):** a failed write, a short write, a failed fsync or a failed directory fsync makes `Save` return an error wrapping `ErrFatal`, and the WAL refuses every later `Save` without touching the disk again; the server stops the node. It never retries: after a failed `fsync`, Linux may have dropped the dirty pages and marked them clean, so a retried `fsync` can report success for data that never reached the disk (PostgreSQL's 2018 "fsyncgate"); the only safe way on is to crash and recover from what the disk holds.
  - `Load` returns the state recovered by `OpenWAL` and is called once, before the first `Save` (the raft log keeps the entries in memory; `Load` after `Save` is an error, reopen the WAL to read it back). All file access goes through a small `FS` interface (`OSFS` in production), so tests inject faults.
  - Tests (`internal/storage`): one **Storage conformance suite** (`TestStorageConformance*`) runs the same scripts against `MemStorage` and the WAL (round trips, truncate-and-replace, many segments, invalid Saves rejected without changing anything); `TestWAL_TruncatedAtEveryOffsetOfTheLastBatch` cuts the file at every byte offset of the last Save's records (which end with the last record) and requires exactly the fully written records back; `TestWAL_BitFlipInAMiddleRecordIsCorruption` flips every bit of a middle record, in the last segment and in an earlier one, and requires `ErrCorrupt`; a fault-injecting `FS` covers write errors, short writes, fsync and directory-fsync errors (each fatal, no further disk access), the directory fsync per created segment and one write plus one fsync per `Save` (group commit).

---

## 5. KV layer design (`internal/kv`, `internal/client`, `internal/server`)

### 5.1 Commands

`Command{ClientID uint64, Seq uint64, Op ∈ {Get, Put, Delete}, Key string, Value []byte}`, encoded with a hand-written deterministic binary codec: `version u8 | op u8 | clientID u64 | seq u64 | len(key) u32 | key | len(value) u32 | value`, little-endian, no maps, no optional fields. Decoding is **strict and canonical**: it rejects unknown versions or ops, lengths that do not match the data, trailing bytes, `ClientID = 0`, `Seq = 0`, an empty key and a value on Get/Delete, so every accepted input re-encodes to exactly the same bytes. Go native fuzz tests check this (`FuzzCommandDecode`: never panics, accepted input round-trips; `FuzzCommandRoundTrip`: every valid command survives encode/decode); `make check` runs only their seed corpus. Applying bytes that do not decode returns `ErrBadCommand` and changes nothing. `Result{Value []byte, Found bool, Err error}` (`Err` is nil, `ErrStale` or `ErrBadCommand`). *(As built in 3.1: there is no KV-level `Noop` op; the leader's no-op is a raft `EntryNoop` entry, which drivers never hand to the state machine.)*

### 5.2 Sessions and exactly-once ([Thesis] §6.3)

- The client picks a random 64-bit `ClientID` at startup (`crypto/rand` in real clients, the sim RNG in the simulator; decision D8). Collision risk is about n²/2⁶⁵, negligible at our scale. This avoids a `RegisterClient` log round-trip; a registered client ID is listed as an alternative in the interview guide.
- The client has **one outstanding request at a time** and increments `Seq` for every new operation. A retry reuses the same `Seq`.
- The state machine keeps `sessions[ClientID] = {LastSeq, LastResult}` **as part of the replicated state**, so it is applied deterministically on every replica and included in snapshots. `StateHash()` (FNV-1a 64) covers the key-value pairs in sorted key order and then the sessions in sorted client order, so replicas with the same state have the same hash regardless of map iteration order; replica convergence compares it (§7.5).
- Apply of a command with sequence number `Seq`:
  - `Seq > LastSeq`: execute, then record `{LastSeq = Seq, LastResult}`. (Gaps are fine: an op whose outcome was unknown may never have been committed.)
  - `Seq == LastSeq`: a retry of the latest op; return `LastResult` without re-executing.
  - `Seq < LastSeq`: **do not execute**; the result is `ErrStale`, and no client waits for it. This is legal, not a bug: a delayed duplicate or a stale in-flight request (e.g. an attempt whose outcome the client already gave up on as unknown before moving to `Seq+1`) can be committed after the client moved on. Panicking or flagging it as a violation would crash correct replicas; re-executing it would apply an old write twice (pitfall P21).
- Gets also go through the session table (cached result), which keeps one code path. Memory use is O(clients).
- Session expiry is **not** implemented in v1. Our client count is bounded: sim clients are fixed, and in the playground only internal synthetic clients write. Deterministic, log-driven expiry is future work.

### 5.3 Linearizable reads, decision

**v1: reads go through the log.** A Get is proposed like a write and answered when applied. It is linearizable by the same argument as writes, with no extra mechanism. The cost is a replicated, fsynced entry per read.

**Required since chunk 6 (task 6.5): ReadIndex ([Thesis] §6.4, [Raft] §8).** The leader (1) has committed its term's no-op, (2) records `readIndex = commitIndex`, (3) confirms it is still leader by getting heartbeat acks from a majority *for that read request* (tracked by a request ID in the `MsgApp` context), (4) waits for `lastApplied ≥ readIndex` and then (5) reads locally. Benchmarks report both read paths separately. We do not use leases (see non-goals).

*As built (task 6.5).*
- **Core** (`internal/raft/readindex.go`): `Node.ReadIndex(reqID)` returns `*NotLeaderError` on a non-leader and **`ErrNoCommitInTerm`** on a leader whose commit index is not yet an entry of its own term (P17: before its no-op commits, a new leader's commit index can be behind entries the previous leader committed and acknowledged). Otherwise it records `readIndex = commitIndex` and gives the request a **context number**, strictly increasing over the node's lifetime (the driver's request IDs need not be unique over time, so they are never put on the wire). Every `MsgApp` the leader sends carries the context of its **newest** pending read (`Message.Context`, 0 if none; proto field 18) and the follower echoes it in its `MsgAppResp`, success or reject. A reply of the **current term** with context c proves that the follower still accepted this leader after every read up to c arrived, so it acknowledges all of them (a reply of an earlier term is dropped by the term rule before it can count, P7). Reads are confirmed in order once the leader plus enough acknowledgments form a majority, and leave as `Ready.ReadStates{RequestID, Index}`. Reads that arrive between two Readies share **one** immediate heartbeat round (empty `MsgApp`s sent when the next Ready is taken); the periodic heartbeats carry the newest context too, so a lost round is retried every tick. A node that stops being the leader (higher term) drops its pending reads; reads already confirmed stay valid. A one-node cluster confirms at once.
- **Drivers** (server `internal/server/reads.go`, simulator `internal/sim/reads.go`): a confirmed read waits until the state machine has applied `readIndex`, then reads it (`kv.StateMachine.Read`; no session-table entry, since a read has no effect and a retried read is simply read again). A confirmed read is served even if the node has since lost leadership: it led, with `readIndex` committed, at a moment after the read arrived. An unconfirmed read gets `RETRY` once the node is no longer the leader of the read's term.
- **Followers redirect, they do not forward.** A follower answers `NOT_LEADER` with its leader hint and the client (`clientsm`) follows the hint, as for writes. Forwarding would cost the same extra hop (follower → leader) plus a new RPC, a new failure path (the follower waiting on the leader's answer, its own timeout, a leader change in between) and, to serve the read locally afterwards, a follower-side wait for `applied ≥ readIndex`; its benefit, spreading read load over followers, does not exist on a single-machine benchmark and the clients already cache the leader. Redirect keeps every read path inside one node's driver loop.
- **Interfaces:** `raftkv-server -read-mode log|readindex` (default `log`) sets how Gets are served; a client can also ask per request (`KVRequest.read_index`, proto field 6), which `internal/client` does with `Config.ReadIndex` and the CLI with `raftkv -read-mode readindex`. `raftkv-bench` has a `read-index` workload (100% Gets with `read_index`).
- **Simulator:** each chaos profile has a **read mode** (`sim.Profile.ReadMode`): `chaos-readindex` and `dup-heavy-readindex` are `chaos` and `dup-heavy` with Gets served by ReadIndex, everything else identical. Log-mode runs are unchanged (the trace hash includes `Context` only when it is non-zero; seeds 1, 7, 42 and 999 of `chaos`, `dup-heavy` and `smoke` have the same trace hashes as before the task).
- **Tests:** `internal/raft/readindex_test.go` (not leader → hint; P17 refusal until the no-op commits; confirmation only after a quorum acknowledged the request's context, with `readIndex` the commit index at arrival; a reject of the current term confirms too; an older context confirms only older reads; reads share one round and the periodic heartbeat retries it; a reply of an earlier term confirms nothing; leadership loss drops pending reads; one-node cluster; followers echo the context; a 5-node network where a connected leader confirms and an isolated one does not); `internal/server` (`TestServer_ReadIndexServesWithoutLogWrites`: 20 reads leave the log unchanged, followers redirect; `TestServer_IsolatedLeaderServesNoReadIndexRead`, P16); `TestRealCluster_Linearizable` now runs twice, Gets through the log and by ReadIndex, each with Porcupine; the simulator's `TestChaos_ReadIndexServesGetsWithoutLogWrites` (no Get reaches the log in the readindex profiles, yet every final read completes) and `TestReads_ServedOnlyAfterConfirmationAndApply`; the readindex profiles also run in `TestChaos_ProfilesPassAndInjectEveryFault` and `TestDeterminism_Chaos`.

### 5.4 Server-side waiters

`Propose` returns `(index, term)`. The driver keeps `waiters[index] = {term, chan Result}`. When the entry at `index` is applied: if its term matches, the waiter gets the result; if not, the waiter gets `ErrRetry` (the entry was overwritten by a new leader's log). When the node loses leadership or its term changes, all waiters fail with `ErrRetry`. Every request has a server-side deadline (default 2 s) and returns `ErrTimeout` when it expires. The outcome of a timed-out write is **unknown**, and the client must retry with the same Seq.

*As built (task 5.4),* `internal/server`: `Server.Run` is the only goroutine that touches the `raft.Node`, the storage and the KV state machine. A `time.Ticker` (default 10 ms) calls `Tick`; received peer messages (`Step`, an inbox of 4,096), proposals (`Do`) and status requests arrive over channels. After each event the loop takes up to 256 more queued messages and proposals without waiting, so one Ready and one fsync cover them (group commit), then carries out every Ready in the contract order: `Storage.Save` (blocking; **skipped when `MustPersist` is false**) → `Send` (the transport's non-blocking queue) → apply `CommittedEntries` to the KV state machine → `Advance`. Waiters are kept in proposal order and keyed by the `(index, term)` `Propose` returned: the entry applied at that index answers with its result only if its term matches, otherwise (another leader's entry, or a no-op) `RETRY`, and indices passed over also `RETRY` (P15). After every step, if the node is no longer the leader of the waiters' term, every waiter gets `RETRY`. `Do` applies the server-side deadline (`RequestTimeout`, default 2 s) and answers `TIMEOUT` when it expires (outcome unknown). **Gets go through the log** like writes (§5.3). A failed `Save` is fatal: `Run` returns the error (wrapping the WAL's `ErrFatal`), every waiter and queued proposal gets `RETRY`, and later requests are refused; the binary exits (§4.6, fsyncgate). The gRPC `KV` service (`Do`, `Status`) is a thin conversion layer. Tests (run with `-race` by `make check`): an in-process network of three servers on WALs checks **every sent message against the sender's durable state** (term, vote, appended and acknowledged entries) and that no `Save` is empty; requests through the log; `NOT_LEADER` with the leader as hint; a request waiting at a leader that is cut off gets `RETRY` once it hears of the new term (`TestServer_LeadershipLossFailsWaiters`); `TIMEOUT` without a quorum; a failing `Save` stops the node; a whole-cluster restart keeps the data; the waiter rules (`TestWaiters_AnsweredByIndexAndTerm`).

### 5.5 Client retry and redirect

The client knows the server list and caches the `leaderHint`.
- `NotLeader{hint}`: retry at the hint immediately, or at the next server if there is no hint.
- `ErrRetry`, a transport error or a per-attempt timeout (default 500 ms): back off with exponential delay plus jitter (10 ms → 320 ms) and try the next server.
- The overall operation deadline is configurable. When it expires, the client reports `Unknown` for writes, and that is exactly how the history records it (§7.4).

**The client is a pure state machine** (`internal/client/clientsm`), built like `raft.Node`, so the real client and the simulated clients share exactly the same retry/redirect/backoff logic:

- **Inputs:** `Start(op)`, `OnResponse(attemptID, result)`, `OnTimer(timerID)`, each with the current time given by the caller (an integer count of microseconds). Jitter comes from an injected `Rand`, as in the core.
- **Outputs:** a list of actions: `Send{attemptID, server, request}`, `SetTimer{timerID, at}` (per-attempt timeout, backoff, overall deadline), `Complete{result}` (OK, a value, or `Unknown`).
- **No goroutines, no `time`, no global randomness, no I/O inside it.** It is covered by the purity checker (§4.1).
- **Drivers:** `internal/client` wraps it with goroutines, `time.Timer`s and gRPC calls for the real CLI and benchmark clients (task 5.6); `internal/sim` drives it from the event loop (sends become SimNet messages, timers become events). The `Send`/`SetTimer`/`Complete` actions are the whole transport interface: the state machine never knows which driver carries them.
- *As built (task 3.2), refining the rules above:* (1) a reply to an **old attempt** is ignored, **except a success**: every attempt of the current operation carries the same `(ClientID, Seq)`, so they all share the one result the state machine recorded, and a late success completes the operation; replies and timers of earlier operations are always ignored. (2) `NotLeader` **without a usable hint** (no hint, an unknown server, or the server just asked) backs off and then tries the next server, like `ErrRetry`, instead of trying the next server immediately; during an election every server answers without a hint, and an immediate retry would spin through them. (3) Immediate redirects are bounded: after `len(servers)` redirects in a row without a backoff (stale hints pointing at each other), the client backs off. (4) Backoff is "equal jitter": the n-th consecutive failure waits a delay drawn from `[d/2, d]` with `d = min(320 ms, 10 ms · 2^(n-1))`. *(Fixed in task 6.3a, found by the real-cluster failover test: the code shifted `BackoffMin << failures` before taking the minimum, which overflows int64 after about 50 failures in a row, made the delay negative and panicked in `Rand.IntN`. With the default 10–320 ms backoff that takes about 16 s of failures, longer than every operation deadline, so the simulator never reached it; the failover writer's 5 ms backoff reaches it within one election, answered `NotLeader` without a hint every few milliseconds. The shift now happens only while the result stays at or below `BackoffMax`; `TestRegression_BackoffShiftOverflow` drives 200 failures with small and default bounds.)* (5) Timers are never cancelled; the state machine ignores those that no longer matter. Defaults: per-attempt timeout 500 ms, operation deadline 10 s (the simulator sets its own).
- *Real driver (task 5.5),* `internal/client`: `Client.Do` (and `Put`/`Get`/`Delete`) runs one operation at a time on the caller's goroutine: it starts `clientsm`, carries out its actions — each `Send` is a gRPC `KV.Do` call in its own goroutine with the attempt timeout as its context deadline, each `SetTimer` a `time.AfterFunc` — and feeds replies and timers back through one channel until `Complete`. The clock is microseconds since the client was created, read from Go's monotonic clock. Transport errors, `RETRY` and `TIMEOUT` all reach `clientsm` as `StatusRetry`. A deadline that expires (or a cancelled `ctx`, which fires the deadline timer early) ends the operation as `*UnknownError`, which counts the attempts, how many were unreachable or answered `NOT_LEADER` and the last transport error, so the CLI can say that no leader was reachable. The client ID is a random 64-bit value from `crypto/rand` (D8), and the backoff jitter source is seeded from it too. Tests against scripted gRPC servers: redirect to the hinted leader with the same `(ClientID, Seq)`, retries with the same `Seq` and `Seq+1` for the next operation, `UnknownError` at the deadline with every server down, a cancelled context, distinct non-zero IDs.

### 5.6 Peer transport (`internal/transport`, task 5.3)

`internal/transport` converts `raft.Message` to and from `proto/raftkv/v1` (`ToProto`/`FromProto`, one round-trip test per message type with every field set; unknown message or entry types are errors), so the core never sees protobuf types.

**Unary RPC per batch vs one stream per peer (decided: a client stream per peer).** With a unary `Send(MessageBatch) returns (Ack)` per Ready and peer, every batch is its own HTTP/2 stream with its own headers, deadline and status, which is simple and isolates failures; but each call costs a stream setup, a handler goroutine and a response on the receiver, and at a heartbeat every 10 ms to each follower plus every append that is thousands of RPCs per second; calls issued one after another add a round trip per batch, and calls issued concurrently arrive out of order. A **client-streaming `Stream(stream MessageBatch) returns (StreamAck)`** opened once per (sender, receiver) pair sends each batch as one message on a long-lived stream: no per-batch call overhead, FIFO order per peer, and the sender never waits for an answer (Raft's replies are messages of their own, travelling on the reverse stream). Its costs are that a broken stream shows up only at the next `Send`, so the sender must detect it and reconnect, and that HTTP/2 flow control can block `Send` when the receiver stops reading; both stay inside the per-peer sender goroutine, behind the bounded queue, so they never reach the Ready loop. Raft tolerates loss, duplication and reordering either way, so the choice is about overhead and simplicity of the sending path, and the stream wins on overhead with failure handling we need anyway.

*As built:* `Transport.Send` puts each message on its peer's bounded queue (default 1,024) and **drops it when the queue is full**; it never blocks. One goroutine per peer opens the stream when the first message arrives, sends batches of whatever is queued (in order, at most 4 MiB per batch; a larger single message goes alone), and when the stream fails counts the failure, backs off (exponential from 10 ms to 50 ms with equal jitter; up to 1 s before task 7.0b) and **drops what queued up meanwhile** (stale by the time the peer is reachable) before reconnecting. gRPC messages are limited to 64 MiB. The receiving side (`transport.Server.Stream`) converts each message and hands it to the node's inbox in order; if the node cannot take it (shutting down), the stream ends with an error and the sender reconnects later. Tests: order across batches, `Send` never blocks with the peer down (10,000 sends, almost all dropped), reconnect after the peer's server restarts on the same address, and a receiver error ending the stream.
*Keepalive (task 7.0a, `fix(transport): align gRPC keepalive client and server policies`).* Each sender pings its peer after `ClientKeepaliveTime` (10 s, gRPC's minimum) without traffic on a connection with an open stream. Until this task the server kept gRPC's default enforcement policy (at most one ping per **5 minutes**, none without a stream): a client-streaming RPC never writes back to the client, so the server's ping strikes were never reset, and its third early ping, about 40 s into an idle stream, made it close the connection with a `too_many_pings` GoAway (`ENHANCE_YOUR_CALM`). Streams between two followers carry traffic only during elections, so the next message on them, typically a `MsgVote`, was dropped and the stream reconnected with backoff. `transport.ServerOptions` now sets `keepalive.EnforcementPolicy{MinTime: ClientKeepaliveTime/2, PermitWithoutStream: true}`. `TestRegression_IdleStreamSurvivesKeepalivePings` keeps two transports' streams idle for 45 s and then requires a vote and an append to arrive on the same streams, no failure or drop in the transport's stats and no `too_many_pings` in the transport's or gRPC's logs (captured with `grpclog.SetLoggerV2` in `TestMain`); it failed before the fix (the messages after the idle period were lost). It adds about 45 s to the transport package's tests (in parallel with the other packages of each `go test` step).
*Reconnect backoff (task 7.0b, `fix(transport): cap reconnect backoff below the election timeout`).* Two backoffs decide how soon a sender reaches a restarted peer: the transport's own after a failed stream (10 ms → 1 s) and gRPC's **connect backoff** of the channel, which was left at gRPC's default (1 s base, factor 1.6, jitter 0.2, up to 120 s; a connection attempt gets at least 20 s). After a peer had been down for 3 s, the leader's channel was in a backoff that left the restarted follower without a heartbeat for 1.4–3 s; the follower timed out (150–300 ms), campaigned with a higher term and deposed the leader (term inflation, the "extra elections after restarting the killed node" of the chunk-6 failover run). Both are now capped: gRPC's connect backoff is 10 ms base, factor 1.6, jitter 0.2, at most `Config.BackoffMax`, with a 1 s minimum connect timeout (`connectParams`), and `Config.BackoffMax` defaults to 50 ms; `server.StartNode` sets it to a third of the minimum election timeout, at most 50 ms (`reconnectBackoffMax`). Measured with `TestRegression_RestartedFollowerIsReachableAtOnce` (3-node real cluster in one process, fsync on, a follower killed for 3 s and restarted; the term rise over the following 5 s; Apple M2, 2026-12-09, scratch runs of `go test -count=10 -run TestRegression_RestartedFollower -v ./internal/server` with the default 150–300 ms election timeout, not a results file): **before** the fix the term rose by 1 in 10 of 10 runs (and by 2, 1 and 5 in three earlier runs), **after** it by 0 in 10 of 10. The committed test runs the nodes with a 0.5–1 s timeout (50 ticks), so that it fails without the fix (rise 1 in 3 of 3 runs with the old backoffs restored) and does not depend on scheduling with it; it requires a rise of 0. `TestConnectBackoff_CappedBelowTheElectionTimeout` checks the parameters. The failover harness records the same effect per trial (`restart_terms`, §8).
*Liveness metrics and the cause of the benchmark elections (task 7.0c, `feat(server): report heartbeat gaps, fsync latency, drops and campaigns`).* The chunk-6 benchmarks saw elections with no fault injected (`write` C=1 and C=32, `mixed` C=8, `read-index` C=64). To find out why, every node now measures, over a window (since it started, or since a `StatusRequest{reset_metrics: true}`), and reports in the `Status` RPC (`NodeMetrics`, `internal/server/metrics.go`): the transport's **dropped messages per peer and message type**, split into *queue full* and *stream failed* (`transport.PeerStats.DroppedByType`); the **largest interval between two appends of the same leader and term arriving** at the transport (the heartbeat gap a follower observes), with the number of gaps at least as long as the minimum election timeout; the **latency of every `Storage.Save`** (write + fsync; exact p50/p99/max) and the longest time spent on one Ready; and the **campaigns** this node started (its election timer expired), with their terms. `raftkv-bench run` resets the metrics at the start of each measurement window and records every server's metrics of the window in the results file (`reps[].server_metrics`); `raftkv-bench failover` records them at the end of the run (`server_metrics`). **What the evidence showed** (a scratch run, not committed: `raftkv-bench run -cluster-bin … -nodes 5 -workload write -clients 64 -warmup 5s -duration 30s -reps 3` on the tree of this task, Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 2026-12-09, preflight **not noisy**: no swap, no VM, load 3.3): 1,812 ops/s median, **0 elections in all three windows, 0 dropped messages of any type**, and the largest heartbeat gap per follower was 88, 46 and 113 ms in the three repetitions, the same on all four followers, while the leader's longest Ready (its fsync) was 81, 39 and 98 ms: heartbeats wait behind the leader's own fsync (§4.2 step 1), and nothing waits behind a full queue. So the send queues are not the cause, and no priority lane was added. An election happens when a leader's fsync stalls longer than the 150 ms minimum election timeout; on the chunk-6 host (≈3–4 GB of swap in use, a VM running, eleven orphaned server processes fsyncing the same drive, §8 results notes) such stalls are the likely cause (an inference: those runs had no metrics). The metrics make this visible in every future results file. Sending heartbeats and appends during the leader's fsync ([Thesis] §10.2.1, task 7.6) would also take the leader's fsync off the heartbeat path. Tests: `TestMetrics_HeartbeatGapsCampaignsAndFsync`, `TestServer_StatusReportsMetrics`, `TestTransport_CountsDropsByType`.

### 5.7 Server binary and CLI

*`cmd/raftkv-server` (task 5.6).* Flags: `-id`, `-peers ID=host:port,...` (every node, this one included), `-data-dir` (the WAL), `-listen` (default: this node's address in `-peers`), `-tick-ms` (default 10), `-election-ticks` (default 15, D9), `-heartbeat-ticks` (default 1), `-fsync` (default true; the help text says false is **UNSAFE**: acknowledged writes can be lost in a power failure, benchmarks only; the node also logs a warning), `-request-timeout` (default 2 s) and *(task 6.5)* `-read-mode log|readindex` (default `log`, §5.3). `internal/server.StartNode` assembles a node — WAL, transport, driver, and one gRPC server carrying the `Raft` and `KV` services (the latter with the `Status` RPC: role, term, leader, commit, applied and last index) — and is shared with the integration tests. **SIGTERM/SIGINT** shut down gracefully: the driver stops (waiting requests get `RETRY`), in-flight RPCs get up to 5 s, then the transport and the WAL close; exit status 0. If the driver stops on its own (a fatal storage error) the binary exits 1. `TestServer_SingleNodeServesAndShutsDownOnSIGTERM` runs the binary as a one-node cluster: a write, `Status`, SIGTERM → exit 0, restart on the same data directory → the data is there.

*`cmd/raftkv` (task 5.7).* `raftkv [-servers ID=host:port,...] [-timeout 10s] [-read-mode log|readindex] put KEY VALUE | get KEY | delete KEY | status [ID]`; the servers can come from `RAFTKV_SERVERS`. Operations go through `internal/client` (so through `clientsm`). `get` prints the value or `(not found)`, `delete` prints `deleted` or `(not found)`. `status` prints a table with every server's role, term, leader, commit, applied and last index (or `unreachable: <reason>`) and exits 1 if no server answers or none is the leader. When no leader answers before the deadline, the CLI says **"no leader reachable"** with the number of attempts, how many servers were unreachable or answered not-leader and the last transport error; for a write it adds that the outcome is unknown (it may or may not have been applied, and may still be); exit status 1. Bad usage exits 2.

---

## 6. Snapshot design (§7)

- **Trigger:** when `lastApplied - snapshotIndex ≥ SnapshotThreshold` (default 10,000 entries in real nodes; the sim uses 20–50 to exercise snapshots constantly). The driver asks the state machine for `Snapshot()` at `lastApplied` and calls `Node.Compact(lastApplied, data)`.
- **Contents:** `{lastIncludedIndex, lastIncludedTerm, kv: sorted [(key, value)], sessions: sorted [(clientID, lastSeq, lastResult)]}` plus a CRC32C. Sorting makes the bytes deterministic, so snapshot hashes compare across replicas in the simulator, which gives a cheap extra invariant. **The dedup table is in the snapshot**; without it, a retried write applied before the snapshot would run twice on a node restored from it (pitfall P14).
- *As built (task 7.1, `internal/kv/snapshot.go`):* `StateMachine.Snapshot() []byte` and `StateMachine.Restore([]byte) error`. Layout (little-endian): `"RKVS" | version u8 | n u32 | n × (len u32 | key | len u32 | value) | m u32 | m × (clientID u64 | lastSeq u64 | found u8 | len u32 | value) | crc32c u32`, keys and clients strictly increasing. **Deviation:** `lastIncludedIndex/Term` are not inside these bytes; they travel in `raft.Snapshot{Index, Term, Data}` and in the snapshot file's header (task 7.4), so the state machine stays unaware of the log (§3: `kv` imports nothing from `raft`). Decoding is strict and canonical (a CRC mismatch, wrong magic or version, unsorted or duplicate keys or clients, an empty key, client or sequence number 0, a found byte other than 0/1, a count larger than the data or trailing bytes return `ErrBadSnapshot` and change nothing), so every accepted snapshot re-encodes to the same bytes. Tests: round trip with the session table (a retry after the restore is answered from it, a stale request stays stale: P14), byte-identical snapshots across replicas built differently, every truncation and every flipped bit rejected, canonical-form rejections, `FuzzSnapshotDecode` (seed corpus in `make check`; 20 s of `-fuzz` on 2026-12-09, about 3.1 million inputs, found nothing). Raftbugs knob `kv.UnsafeSnapshotWithoutSessions` (P14) leaves the session table out (`TestKnob_SnapshotWithoutSessions`).
- **Leader → slow follower:** if `nextIndex[f] ≤ snapshotIndex`, the leader sends `MsgSnap` with the whole snapshot in one message (non-goal: chunking).
- **Follower on MsgSnap (Fig. 13):** reject if the term is stale. If `lastIncludedIndex ≤ commitIndex`, ignore it (it is old) and reply with the current match. If the follower has an entry at `lastIncludedIndex` with term `lastIncludedTerm`, keep the log suffix after it (rule 6); otherwise discard the whole log. Persist the snapshot, then restore the state machine from it, and set `commitIndex = lastApplied = lastIncludedIndex`.
- **Crash consistency:** the snapshot file is durable (tmp + fsync + rename + dir fsync) before log segments are deleted. Recovery loads the newest valid snapshot and skips WAL entries it covers.
- *As built (task 7.2, the core):* `Node.Compact(index, data)` (index ≤ applied, above the current snapshot) keeps the snapshot and drops the covered entries; the driver persists it (`Storage.Compact`) before its next Ready. A leader whose `nextIndex[f] ≤ snapIndex` sends `MsgSnap` with the snapshot (and the newest ReadIndex context, which the reply echoes); it counts as the batch in flight, resent after `ResendTicks` without a reply. Heartbeats to that follower probe at `snapIndex` (the oldest index the leader still has a term for), so their rejects never answer the current probe and cause nothing, and their success means the follower caught up. A follower answers a snapshot at or below its commit index with `MsgSnapResp{MatchIndex: commitIndex}` and changes nothing (P18; the entries it has committed match the leader's). Otherwise it applies rules 6/7, sets `commitIndex` to the snapshot's index and hands the snapshot to the driver in its next Ready (`Ready.Snapshot`), which persists it, restores the state machine from it and only then applies anything after it; `MsgSnapResp{MatchIndex: snapshot index}` leaves in that Ready, after the snapshot is durable (persistence rule 3). An append whose `PrevLogIndex` is inside a follower's snapshot is checked from the snapshot on: the covered part of it is committed and matches, so it is skipped (a carried entry at the snapshot's index with another term is an invariant violation). Fast backup works across the compacted prefix unchanged: a follower's conflict index is never inside its own snapshot, and a leader that backs `nextIndex` into its snapshot sends the snapshot. Every log lookup (`term`, `firstIndexOfTerm`, `lastIndexOfTerm`, `slice`, `isUpToDate`) works relative to the snapshot. `Status` reports `SnapIndex`/`SnapTerm`. Tests (`internal/raft/snapshot_test.go`): compaction and lookups; a lagging follower catching up by snapshot then entries, applying nothing at or below the snapshot; the Fig. 13 receiver rules (rule 6 suffix kept, rule 7 log discarded with the driver's copy truncated, old snapshots ignored with the commit index as answer, P18), each followed by a restart from the durable model; appends and heartbeats below a follower's snapshot; fast backup into a compacted prefix sending the snapshot, heartbeats during it, and its acknowledgment; restarting from a snapshot plus entries; invalid `MsgSnap`s rejected. The raft test network's durable model is snapshot-aware, so every message of these tests is checked against durable state too.
- *Bug found by chaos (task 7.2a, `kind=impl`):* the first 300-seed sweep of the new `snapshot` profile (task 7.3; `raftkv-sim -seeds 1-300 -profile snapshot`, scratch run on the uncommitted tree) ended seed 180 in `LIVENESS_FAILURE`: the leader of term 71 had commit 1,000 but applied only 826. As a follower it had handed entries 802–827 to the driver in a Ready whose sync was still pending, then installed a snapshot at 826 and kept entry 827 (rule 6); when the driver finished that Ready, `stableAfter` stopped at entry 802, now inside the compacted prefix, and the snapshot's own Ready raised `stableTo` only to 826. Entry 827 was durable but never marked stable, every later entry needs `stableTo + 1`, so the node never applied anything again (and, as leader, never counted itself). **Root cause:** `stableAfter` did not count persisted entries an installed snapshot covers. Fix: they count as stable (they are durable, and the snapshot holds them), and the scan goes on to the kept entries. Regression tests: `TestRegression_EntriesPersistedAcrossASnapshotInstallBecomeStable` (internal/raft, the interleaving scripted; it failed before the fix) and, from task 7.3, the seed file `stable-index-across-snapshot-install` with `TestRegression_StableIndexAcrossSnapshotInstall`.

---

## 7. Testing strategy

Layers: **unit → deterministic sim scenarios → chaos → linearizability → invariants (always on)**.

### 7.1 Unit tests (table-driven)

- `raft`: each Fig. 2 rule in isolation, using a tiny `network` helper that delivers messages synchronously between in-memory Nodes. It covers term handling, vote granting, up-to-date checks, AppendEntries consistency/truncation, fast backup, the commit rule (including a scripted **Fig. 8** scenario), stale replies and snapshots.
- `storage/wal`: round trip; **truncate the file at every byte offset** of the last record and assert that recovery returns exactly the fully written prefix; flip a byte in a middle record and assert a corruption error; crash between snapshot rename and segment deletion.
- `kv`: apply semantics, dedup (`Seq == LastSeq` → cached result; `Seq < LastSeq` → `ErrStale`, not executed, P21), snapshot round trip (with the session table), deterministic snapshot bytes.
- `client/clientsm`: redirect, backoff, same-seq retry and deadline → `Unknown`, driven by scripted inputs with explicit times (no real clock).
- `storage`: MemStorage pending/durable layers, both crash modes, including "crash between Save and sync completion loses the pending writes".
- `scripts/purity`: one fixture per rule (forbidden import, `go`, `select`, channels, `time`, `math/rand`).

### 7.2 Deterministic simulator (`internal/sim`)

- **One process, one goroutine.** The event queue is a min-heap ordered by `(virtualTime, seq)`, where `seq` is an insertion counter, so ties break deterministically.
- **Virtual clock:** an `int64` count of microseconds. Each node gets a `Tick` event every 10 ms of virtual time. An optional per-node clock-skew factor (±5%) models clock drift (so timers fire at slightly different rates), drawn from the seed.
- **SimNet:** every message becomes a delivery event after a delay drawn from the profile's distribution. Reordering follows from random delays. Loss and duplication are probabilistic. Partitions are a **directed** link matrix `up[from][to]`, so asymmetric partitions are a single matrix edit.
- **Simulated disk:** each node's `Save` schedules a **sync-complete event** after a latency drawn from the profile (e.g. uniform 0.1–5 ms, with a small probability of a 20–50 ms spike). Only that event releases the Ready's messages, applies its committed entries and calls `Advance` (§4.2). Crashes can therefore land between `Save` and sync completion.
- **One seeded RNG:** `math/rand/v2` with a `PCG` source seeded from `-seed`. Per-node `Rand` instances get their seeds from the master RNG in node-ID order at construction.
- **Determinism scope:** a run is reproducible for the **same commit and the same Go version**. PCG's algorithm is specified, but the `math/rand/v2` methods built on it (`IntN`, `Float64`, shuffles) may change between Go releases, so the repro line includes the Go version (§7.3).
- **Crash and restart:** `Sim.Crash(id, mode)` drops the node's volatile state, its outstanding Ready (whose messages were never sent) and its state machine, and resolves pending writes with `MemStorage.Crash`; `Sim.Restart(id)` runs the across-restart checks (`OnRestart`: durable term ≥ every term the node sent; the durable log still satisfies Log Matching) and starts a fresh `raft.Node` from `Storage.Load()`.
- **State machine:** each node applies committed `EntryNormal` entries to its own `kv.StateMachine` (no-ops are skipped); it is volatile and rebuilt by re-applying after a restart. Replica convergence compares `(lastApplied, kv.StateHash())` across nodes, and the trace records both after every event. *(Until task 3.3 a stand-in FNV-1a hash chain over applied entries played this role.)*
- **Sim clients** (`Sim.AddClients(Workload)`): the pure client state machine `internal/client/clientsm` (§5.5) driven from the event loop: its `Send` actions become SimNet messages and its `SetTimer` actions become events; `Complete` goes into the history (§7.4). Each client gets a random 64-bit ID and its own jitter source from the master RNG (D8), keeps one operation outstanding, picks Get/Put/Delete (or only Gets, for the workload's `ReadOnlyClients`) and a key from the workload's keyspace with unique Put values, and thinks for a random pause between operations. **Client requests and replies travel through SimNet**, so delay, loss, duplication and reordering apply to them (duplicated and delayed requests exercise stale sessions, P21); the link matrix (partitions) applies only between servers, so a client keeps reaching a deposed leader that a partition isolated from its peers, as a client on the same side of a real partition would. The real client runs the same state machine with goroutines and timers.
- **Sim server side (§5.4):** a request reaching a non-leader gets `NotLeader{hint}`; the leader proposes the encoded command and keeps a **waiter keyed by the `(index, term)` `Propose` returned**. When the entry at that index is applied, the waiter gets its result only if the entry's term matches, and `Retry` otherwise (P15, `TestWaiters_AnsweredByIndexAndTerm`); when the node stops being leader of that term, all its waiters get `Retry`; a crash loses them (the clients time out). A request reaching a crashed node is lost.
- **Trace:** every processed event appends `(time, node, kind, from, to, term, index)` to a SHA-256 hasher, and optionally to a text trace with `-trace`.

**Determinism hazards in Go, and how each is removed in sim mode:**

| Hazard | Elimination | Detected by |
|---|---|---|
| Map iteration order (randomized per range) | No ranging over maps in the core or sim when the order can affect output: sorted slices for peers, sorted keys in snapshots and histories | `TestDeterminism` (a randomized iteration shows up as a trace-hash mismatch) |
| Goroutine scheduling | Sim mode is single-threaded; the core and the client state machine have no goroutines (purity check); sim clients are event-driven | purity checker + `TestDeterminism` |
| Wall-clock time | Only the virtual clock exists in sim; the core and the client state machine have no `time` import | purity checker |
| Unseeded/global randomness | Only the master PCG RNG; the core and the client state machine receive `Rand` by injection and cannot import `math/rand`; `internal/sim` uses only the master RNG | purity checker + `TestDeterminism` |
| `select` with several ready channels | No channels in the core, the client state machine or the sim | purity checker (core, clientsm) + review (sim) |
| Go version changes to `math/rand/v2` methods | Reproducibility is promised only for the same commit and Go version; the repro line records both | repro line + nightly cross-process check |
| Unstable sort (`sort.Slice`) on equal keys | Always sort by a total order (with ID or seq tie-break), or use `slices.SortStableFunc` | `TestDeterminism` |
| Pointer addresses / `%p` in traces | Traces contain only IDs and integers | review |

**`TestDeterminism`:** for 20 seeds × 2 profiles, run the same seed twice in the same process and assert that the trace hashes are identical. The nightly job also runs one seed in two separate processes and compares the printed hashes.

### 7.3 Chaos harness (nemesis)

At random intervals drawn from the seed, the nemesis picks one fault:

| Fault | Details |
|---|---|
| Crash node / crash leader | Drop all volatile state; `MemStorage.Crash()` (mode from profile), which may land between a `Save` and its sync completion (pending writes lost or partly kept, with fsync ON); pending client requests at that node are lost |
| Restart | New `raft.Node` from `Storage.Load()`, new state machine from snapshot + re-apply |
| Pause *(added in task 4.3)* | A node's process stops, like `SIGSTOP`: no ticks, and the messages, sync completions and client requests that reach it wait in order; on resume it handles the backlog late (stale replies, a deposed leader that still believes it leads) |
| Partition | random split; **isolate leader**; minority/majority; **asymmetric** (A→B up, B→A down); "bridge" (one node sees both halves) |
| Heal | restore all links |
| Network weather | delay (uniform 1–50 ms, with spikes up to 500 ms), loss 0–20%, duplication 0–10% (a duplicate-heavy profile raises duplication and client retries to exercise stale sessions, P21) |
| Disk weather | sync latency from the profile (0.1–5 ms with occasional 20–50 ms spikes); slower disks widen the crash-before-sync window |

A run has three phases. During **chaos** (e.g. 30 s virtual) clients run continuously while faults are injected. During **heal** all faults are removed and every node is restarted. During **settle** (10 s virtual) every client must complete its outstanding op, and a final read must succeed on every key used. Failing to settle is a **liveness failure**, reported as its own category.

**End-to-end scenarios in `make check` (as built, chunk 3):** two scenarios run with simulated clients (5 clients, 10 keys, 40% Get / 10% Delete / 50% Put, operation deadline 5 s), checked by every invariant after every step and by Porcupine at the end, over 200 seeds × (calm, lossy) each: the **crash/restart scenario** of task 2.6 (its raw proposals are now real KV commands) and the **isolate-leader scenario** (`runIsolateLeader`): from 1 s to 6 s a nemesis isolates the current leader from its peers for 0.5–2 s, heals, and waits 0.3–0.8 s before the next isolation; clients still reach the deposed leader (§7.2), and one of the five clients is read-only, so a deposed leader serving reads locally (P16) is exposed: writers move to the new leader once their attempts time out, while the reader keeps reading wherever it is answered. Then the run heals and must settle (leader committed its log, every node applied it, every client finished its last operation). *(The first version isolated for 0.3–0.8 s with no read-only client; the P16 knob was then caught in 0 of 50 seeds, because every client cached on the deposed leader got stuck on a Put there and moved on before any newer write completed elsewhere. The read-only client and the longer isolations fixed that, see §7.6.)*

**Result categories, all reported separately:** `PASS`, `SAFETY_VIOLATION` (invariant), `LINEARIZABILITY_VIOLATION`, `LINEARIZABILITY_UNKNOWN` (checker timeout), `LIVENESS_FAILURE`, `PANIC`. Only `PASS` counts as a pass.

**Repro line:** every run prints exactly one line, e.g.
`go run ./cmd/raftkv-sim -seed 8231 -profile chaos   # commit a1b2c3d, go1.27.4, result=SAFETY_VIOLATION(LeaderCompleteness) at t=12.345s`
Profiles are named, versioned config structs in code, so the seed plus the profile name fully determine a run for a given commit and Go version (§7.2). *(As built in 4.1: the run length is part of the profile, so the line has no `-duration` flag; the commit carries `+dirty` when the tree had uncommitted changes.)*

**As built (task 4.1):** `internal/sim/nemesis.go` and `internal/sim/chaos.go`, run by `cmd/raftkv-sim`.
- *Chaos profiles* (`sim.ChaosProfile`: cluster, workload, phases, nemesis, Porcupine budget). All three use 5 nodes, `ElectionTicks = 10`, ±5% clock skew, the default disk (0.1–5 ms, 1% spikes of 20–50 ms) and 5 clients, one of them read-only (40% Get, 10% Delete, 50% Put, operation deadline 5 s); clients start at 0.5 s, the nemesis at 1 s. *(Task 4.3)* Each run also draws its `MaxEntriesPerMsg` from {4, 16, 256} (`Profile.BatchSizes`), so multi-batch catch-up and batch boundaries are exercised; 256 is the production default. Batch size 1 was tried and dropped: a follower that fell a few hundred entries behind could not catch up one entry per round trip within the 10 s settle budget on the `dup-heavy` network (a liveness failure of the profile, not of the code: one batch in flight is the design, §4.5).
  - **`chaos`** (the generic profile): 30 s of chaos, then heal and 10 s to settle; base network 1–10 ms with no loss or duplication (the nemesis adds weather); 12 keys; Porcupine budget 30 s.
  - **`smoke`**: the same with 10 s of chaos, 6 keys and the CI Porcupine budget of 5 s; `make check` runs 50 seeds.
  - **`chaos-readindex`, `dup-heavy-readindex`** *(task 6.5)*: `chaos` and `dup-heavy` with Gets served by ReadIndex (§5.3).
  - **`snapshot`, `snapshot-readindex`** *(task 7.3)*: the `chaos` profile (in either read mode) with snapshots: each run draws a threshold of 20–50 entries (`Profile.SnapshotMin/Max`), and every node takes a snapshot of its state machine and compacts its log whenever it has applied that many entries since its last one. The leader compacts up to its applied index, so every follower the nemesis crashes, pauses or partitions for more than a few hundred milliseconds of writes falls behind the leader's snapshot and **must catch up by InstallSnapshot**; no extra fault was needed. The report has the snapshot coverage per run: the threshold drawn, snapshots taken, InstallSnapshots (median, p10, max) and the runs with at least one install. Measured on the tree of task 7.3 (`raftkv-sim -seeds 1-300 -profile <p>`, scratch runs, Apple M2, 2026-12-09): `snapshot` 300/300 PASS, snapshots taken per run median 109, InstallSnapshots per run median 20 (p10 12, max 38), **300 of 300 runs installed at least one**; `snapshot-readindex` 300/300 PASS, InstallSnapshots median 12 (p10 8, max 29), 300 of 300. The 10,000-seed results are in the task-7.5 files. Profiles without snapshots draw no threshold, so their runs are unchanged.
  - **`dup-heavy`**: the `chaos` profile on a network that duplicates 30% of messages with 1–30 ms delays and 10% spikes of 100–400 ms, clients that give up on an attempt after 100 ms (so retries and late duplicate requests are common, P21), and nemesis weather with up to 50% duplication. Every fault kind of `chaos` stays on; it is not tuned to one knob.
  - Keys are sized per §7.4 (≈150 operations at most per key history). Measured with `go run ./cmd/raftkv-sim -seeds 1-300 -profile <p>` (Apple M2, uncommitted tree on top of chunk 3): in task 4.1, with 20 keys `chaos` peaked at 88 operations per key and `smoke` with 4 keys at 210, so the keyspace became 12 and 6; with the task-4.3 nemesis the largest key history had 149 operations in `chaos` (p99 125), 101 in `dup-heavy` (p99 88) and 138 in `smoke` (p99 117).
- *Nemesis:* every 0.2–1 s it picks one action, weighted crash 3 : pause 2 : partition 3 : network weather 2 : disk weather 1 (pauses added in task 4.3). **Crash:** the leader half the time, otherwise a random live node; a random crash mode (`CrashLoseUnsynced` or `CrashKeepPrefix`); half of the crashes wait (polling every 0.5 ms, at most 100 ms) for the first moment the node has a sync in progress, so they land between `Save` and sync completion; at most 2 nodes down at once; restart after 50 ms–2 s. **Pause** (`Sim.Pause`/`Resume`): the leader half the time, otherwise a random live node, resumed after 0.1–2 s; at most 2 nodes are crashed or paused at once. **Partition** (if one is in place, the action heals it instead): one of random split, isolate leader, leader in a minority of two, asymmetric (the leader's or a random node's outbound or inbound links only), bridge (two halves that cannot talk, one node talking to both); healed after 0.5–3 s. **Network weather** for 1–5 s: delay 1 ms to 5–50 ms, spikes of 100 ms to 0.1–0.5 s with probability 0–5%, loss 0–20%, duplication 0–10% (0–50% in `dup-heavy`), applied to client messages too. **Disk weather** for 1–5 s: syncs take 1–20 ms with 5% spikes of 50–200 ms, which widens the crash-before-sync window.
- *Phases:* at the end of chaos the nemesis heals everything (links, network and disk weather back to the profile's, every paused node resumed, every crashed node restarted) and injects nothing more. The run settles when a quorum-acknowledged leader has committed its whole log, every node holds and applied it, and every client finished its operation; then each client reads its share of the keyspace (a final read of **every** key, through the normal client path, so the reads go into the history), and the cluster must catch up again. Everything must happen within the 10 s settle budget, otherwise the run is a `LIVENESS_FAILURE` with the state of every node in the detail. Replica convergence is checked after settling, Porcupine at the end.
- *Classification:* a broken invariant (including the driver-level `PersistenceOrdering` and `VoteUpToDate` and `ReplicaConvergence`) is `SAFETY_VIOLATION(<property>)`; a run whose event queue reaches the **event budget** (`sim.MaxPendingEvents` = 100,000 pending events, *added in task 5.0a*) stops as `LIVENESS_FAILURE(event budget exceeded (message storm))`: a correct run stays far below it (the chaos reports record each run's peak; in `raftkv-sim -seeds 1-300` per generic profile the largest peak was 750 for `chaos` and 761 for `dup-heavy`, Apple M2, uncommitted tree on top of chunk 4), and only a broken system reaches it — the end-to-end self-test of `FsyncOff` on `dup-heavy` (§7.6) did until task 6.0, where a follower forgets acknowledged entries, every copy of its reject triggered an immediate resend and duplication made the messages in flight grow exponentially while virtual time stalled; before the budget, such a run grew its worker process to about 1.5 GB and stalled the self-test (`TestSim_EventBudgetStopsTheRun`). Task 6.0 removed the amplification in the core (one resend per probe, §4.5); `TestRegression_EndToEndMessageStorm` now requires that run to end without a storm while still producing its trigger (a follower rejecting a probe at an index it had acknowledged). The self-test reports an event-budget stop in its own **storm** column, never as a catch (§7.6); a panic, or any other error the run cannot continue from (for example `raft.Node.Step` rejecting a message), is `PANIC`; otherwise a non-linearizable history is `LINEARIZABILITY_VIOLATION` (even if the run also failed to settle), then a failure to settle is `LIVENESS_FAILURE`, then a Porcupine timeout is `LINEARIZABILITY_UNKNOWN`; only the rest is `PASS`. A run with fewer than 10 completed operations is also counted as **`LOW_COVERAGE`**, a separate count that never fails a run but keeps weak runs visible.
- *Results (task 6.9), 10,000 seeds per profile, both read modes:* `make chaos SEEDS=10000 PROFILE=<p>` for `chaos`, `dup-heavy`, `chaos-readindex` and `dup-heavy-readindex`, run from scratch on the tree of the chunk-6 final commit, write `bench/results/<date>-chaos-<p>.json`, summarized in `bench/results/SUMMARY.md` and each passing `make verify-results` against that commit; they replace the task-5.9 files. As in chunk 5, the numbers live in those files, not here.
- *Results (task 5.9, historical; replaced in task 6.9), 10,000 seeds per profile:* `make chaos SEEDS=10000 PROFILE=chaos` and `make chaos SEEDS=10000 PROFILE=dup-heavy`, run from scratch on the tree of the chunk-5 final commit, write `bench/results/2026-12-08-chaos-chaos.json` and `bench/results/2026-12-08-chaos-dup-heavy.json` (replacing the chunk-4 files of the same names), summarized in `bench/results/SUMMARY.md`. **The numbers live in those files, not in this document:** a results file records the source tree it ran on (§15), and that tree is the tree of the commit that adds the file only if nothing outside `bench/results/` changes after the run, this document included. Each file passes `make verify-results` against that commit.
- *Results (task 4.5, historical; the files were replaced in task 5.9 and remain in commit `2700b35`)*, `make chaos SEEDS=1000 PROFILE=<p>` on an uncommitted tree on top of chunk 3 (`git_dirty: true`), Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 8 worker processes, 2026-12-08, after both chunk-4 fixes:
  - **`chaos`** (`bench/results/2026-12-08-chaos-chaos.json`): **1,000 / 1,000 PASS**; SAFETY_VIOLATION, LINEARIZABILITY_VIOLATION, LINEARIZABILITY_UNKNOWN, LIVENESS_FAILURE, PANIC 0 each; LOW_COVERAGE 0. Completed operations per run min 309, p10 608, median 848, max 1,677; unknown operations per run median 1, max 9. Operations per key history p99 127, max 163 (slightly above the ≈150 target of §7.4). Porcupine per run p99 39 ms, max 161 ms. Wall 23.6 s.
  - **`dup-heavy`** (`bench/results/2026-12-08-chaos-dup-heavy.json`): **1,000 / 1,000 PASS**, every other category 0, LOW_COVERAGE 0. Completed operations per run min 318, p10 497, median 653, max 1,218; unknown median 0, max 5. Operations per key history p99 92, max 124. Porcupine p99 43 ms, max 130 ms. Wall 26.9 s.
  - *Bugs found by chaos in chunk 4:* one `kind=impl`, `stale-reject-resets-next` (§4.5; found in task 4.3 by `raftkv-sim -seeds 1-300 -profile dup-heavy` with the new nemesis: seed 267, LIVENESS_FAILURE), and one `kind=oracle`, `vote-grant-vs-later-appends` (§4.2). Before the final runs, a one-off sweep of seeds 1001–10000 per profile (`raftkv-sim -seeds 1001-10000 -profile <p>`, results not committed) passed 9,000 / 9,000 for `chaos` (248 s wall) and found the oracle bug in `dup-heavy` seeds 2665 and 7752 (8,998 / 9,000 PASS, 253 s); both seeds pass after the fix, which changes only the check, so no other run changes. The first 1,000-seed runs of both profiles, before that fix, had already passed 1,000 / 1,000.
- *`cmd/raftkv-sim`:* `-seed N -profile P` runs one seed in process (`-trace FILE` writes the text trace); `-seeds A-B` runs a **pool of worker processes** (`-j`, default one per core; each worker is the same binary with `-worker`, fed one seed at a time; a worker that dies turns its seed into `PANIC` and is replaced). It prints a repro line per run, a summary, and with `-out FILE` writes the results JSON: counts per category (all six, plus `LOW_COVERAGE` and safety violations by property), completed and unknown operations per run (min, p10, median, p99, max), operations per key history (max, p99), Porcupine time per run (max, p99), run wall time, total wall time, total faults injected, every failure with its repro line, the full profile, the host (CPU, cores, RAM, OS, Go version) and the source (`internal/bench`): **`source_tree`**, the git tree hash of the working tree with `bench/results/` left out, which is the verifiable reference (*task 5.0b*, see §15), plus the commit with its dirty flag as extra information. Failing runs save, under `-failures` (default `chaos-failures/`, git-ignored), the gzipped full text trace of a replay (whose trace hash must match the run's, otherwise the file says `NONDETERMINISTIC`), Porcupine's HTML visualization and a text file with the repro line, the error and the last 200 trace lines. The exit status is 1 if any run did not pass. `make chaos SEEDS=1000 PROFILE=chaos` writes `bench/results/<date>-chaos-<profile>.json`.

**Regression seeds:** each fixed bug adds `testdata/seeds/<bug-name>.txt` (seed + profile + kind) and a named test `TestRegression_<BugName>` that replays it. File format: `key=value` lines `seed=<n>`, `profile=<name>` and `kind=impl|oracle`; lines starting with `#` are comments describing the bug. **`kind=impl`** marks a bug in raft, kv, client or storage code (the system was wrong); **`kind=oracle`** marks a bug in test or checker logic (the system was right, the check was wrong). The seed loader rejects a file without a valid kind (`TestSeeds_EveryFileIsValid`), so every seed is classified. Only `kind=impl` seeds count as "bugs found by chaos and fixed" (§15); oracle bugs are reported separately.

### 7.4 Linearizability (Porcupine)

- History: each sim client records `{clientID, input(op,key,value), call time, return time, output}` in virtual time. Ops whose outcome is unknown (timeout, crash, retries exhausted) are handled by kind:
  - **unknown Get: dropped** from the history. A read with no result has no effect on state, so removing it cannot hide a violation.
  - **unknown Put/Delete:** recorded with **return time = +∞** and an "unknown" output, so they may or may not have taken effect; this is the standard Porcupine treatment for indeterminate ops. The **model accepts any output** for an op marked unknown (it only applies the state change). Treating them as failed would produce false violations, and dropping them would hide real bugs.
- Model: a per-key register with Put/Delete/Get. `Partition` splits the history **by key**, so each key is checked independently. This is valid because linearizability is local (compositional) per object.
- **Keeping it fast and bounded:**
  1. Partition by key, with a keyspace sized so that each key sees roughly ≤ 150 ops per run (e.g. 5 clients × 30 s → about 20 keys).
  2. Bounded run length (30 s virtual by default).
  3. A bounded number of concurrent clients (5), since concurrency drives the search space.
  4. A bounded number of unknown ops per key: the client deadline is long enough that most retries complete.
  5. `CheckOperationsVerbose(model, history, timeout)` with a per-run timeout (CI 5 s, nightly 30 s).
- **A timeout is `LINEARIZABILITY_UNKNOWN`, never a pass.** In CI **and in the nightly job**, any UNKNOWN fails the job with a distinct message (decision D5; sizes are tuned so this does not happen). The nightly summary prints counts per category. Failing and unknown runs save Porcupine's HTML visualization as an artifact.
- *As built (task 3.4):* `internal/lincheck` (`Check(ops, timeout) (Result, error)`) wraps Porcupine v1.3.1 (`CheckOperationsVerbose`). The model's state is one register `{present, value}` per key; `Partition` splits by key in sorted key order. Put sets the register; a Get must observe it (found and value); a **Delete must report whether the key existed** (the KV result's `Found`), which the model checks too; an unknown write applies its effect and accepts any output. `Check` rejects malformed input (an unknown Get, an unknown write with a finite return, a completed op returning at +∞) and a non-positive timeout. `Result` carries the outcome (`PASS` / `LINEARIZABILITY_VIOLATION` / `LINEARIZABILITY_UNKNOWN`; only `PASS` satisfies `Pass()`), the per-key history sizes and Porcupine's wall-clock time; failing tests write the HTML visualization to the OS temp dir and print its path. The sim converts its history with `LincheckOps` and checks it with `Sim.CheckLinearizability` (CI budget `LinearizabilityTimeout` = 5 s). Unit tests: known-good histories → PASS, known-bad ones → violation, and a 1 ms budget on a history Porcupine can only refute exhaustively (24 concurrent unknown Puts, then a Get of a value none wrote) → UNKNOWN, which is not a pass.
- *Measured (task 3.4, Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, `go test -count=1 -v -run 'TestCrashRestart_Scenarios|TestIsolateLeader_Scenarios' ./internal/sim`, no `-race`, 2026-12-08, other macOS background load present):* 200 seeds × (calm, lossy) of both end-to-end scenarios, 0 UNKNOWN. Per-key history size, max / p99 over all key histories: crash/restart calm 50 / 44, lossy 11 / 9; isolate-leader calm 77 / 66, lossy 18 / 14. Porcupine time per run, max / p99: crash/restart calm 625 µs / 510 µs, lossy 249 µs / 214 µs; isolate-leader calm 760 µs / 714 µs, lossy 400 µs / 337 µs. These are small, single-laptop numbers for short (≈6 s virtual) runs with 5 clients and 10 keys; the 30 s nightly runs will have larger histories.

### 7.5 Invariants checked after every simulator step (Fig. 3 and more)

An `invariants.Checker` observes every node's state after every event. Each check runs incrementally, only on what changed in that step, so the cost stays roughly O(changed entries).

| Property | Check |
|---|---|
| **Election Safety** (§5.2) | global `leaderOf[term]`; becoming leader in a term that already has a different leader → violation (checked across the whole run, not just at one instant) |
| **Leader Append-Only** (§5.3) | while a node stays leader in term T, lastIndex never decreases and the entry `(index, term, dataHash)` at its previous lastIndex is unchanged (checked every step, O(1)); a rewrite of an earlier entry is caught by Log Matching |
| **Log Matching** (§5.3) | global registry `(index, term) → (dataHash, prevTerm)`; any node holding an entry at (i, t) must match it. Matching `prevTerm` makes the prefix property hold by induction. Checked on the log changes each Ready hands to storage (`TruncateFrom` + `Entries`), and on the durable log at every restart |
| **Leader Completeness** (§5.4) | global `committed[index] = (term, hash, atTerm)` from every node's commitIndex, where `atTerm` is the lowest term of a node seen committing it (an upper bound on the term in which it was committed). A leader of term T must hold every committed entry with `atTerm < T`, checked incrementally from its election on, so entries registered after the election are covered too. Entries that may have been committed only in T or later are not required of a stale leader of T (Fig. 3: "committed in a given term") |
| **State Machine Safety** (§5.4.3) | global `applied[index] = (term, hash)`; every node applying index i applies the same entry. Two nodes committing different entries at one index is reported under the same name |
| Apply order (P10) | each node applies gap-free, strictly increasing indices, starting again at the snapshot index after a restart (`ApplyOrder`) |
| Term monotonicity | within a node's lifetime, `currentTerm` never decreases. **Across crash/restart** the check uses externally visible state: the simulator records, per node, the highest term the node ever put in a message that was actually **sent** (released after sync). After a restart, the node's durable `currentTerm` must be ≥ that value. A term that existed only in memory and was lost in a crash is legal, because nobody saw it. Catches an unpersisted term (P2). |
| Vote uniqueness | based on `MsgVoteResp{granted}` messages actually **sent**: for each `(voter, term)` the simulator records the candidate of the first granted vote; a second sent grant for a different candidate in the same term, in the same or a later lifetime, is a violation. Catches an unpersisted votedFor (P1). |
| Commit monotonicity | `commitIndex` never decreases within a node's lifetime (`CommitMonotonicity`) |
| Replica convergence | at the end of settle, all live replicas have applied the same index and have identical state-machine hashes (`ReplicaConvergence`) |
| Persistence ordering (P20) | driver-level: checked by the sim driver on every sent message against the sender's durable state (§4.2), reported as `PersistenceOrdering`. Only durability before send: everything a message announces or acknowledges (`MsgVote`'s last log position, `MsgApp`'s prevLog and entries, a successful `MsgAppResp`'s `MatchIndex`) is compared with the **durable (index, term)** at that position, not with the durable log length; a granted `MsgVoteResp` needs its vote durable; no sync may be pending |
| Vote up-to-date (P4) | driver-level, *split out of PersistenceOrdering in task 5.0a*: a granted `MsgVoteResp` is checked when it leaves; the candidate's announced last position (recorded when its `MsgVote` left) must be at least as up-to-date (§5.4.1) as the voter's log at the moment it granted (§4.2), reported as `VoteUpToDate` |

**Compacted prefixes (as built in task 7.2):** a node's log may start after a snapshot. Every check compares only the indices a node still holds; the compacted prefix counts as present when the snapshot's `(index, term)` is the committed entry at that index (by Log Matching, the prefix then matches too). In detail: **commit registration and State Machine Safety** accept a commit index covered by the node's snapshot only if the snapshot is the committed entry there; **Leader Completeness** treats committed entries up to a leader's snapshot as present under the same condition; **Leader Append-Only** compares the leader's previous last entry by term only when it is now the snapshot's index (its content is compacted) and not at all below it; **Log Matching**'s per-node mirror of what was handed to storage moves onto an installed snapshot with the storage's rule (matching suffix kept, else nothing), and entries after it must follow its index with its term as their previous term; **apply order** continues after a restored snapshot, which must be above everything the node applied (`OnRestore`: an older snapshot rolls the state machine back, P18) and match what other nodes applied at its index, and after a restart from a snapshot applying resumes after it; a node may only compact what it applied (`OnCompact`). **New:** snapshots taken or installed at the same index must be **byte-identical** on every node (the codec is deterministic; reported as `StateMachineSafety`). The driver-level `PersistenceOrdering` check treats an index inside the sender's durable snapshot as covered, and also checks `MsgSnap` (its snapshot is durable) and `MsgSnapResp` (the acknowledged position is durable). Tests: `internal/sim/invariants/snapshot_test.go` (a hand-built violating state per rule) and `TestSnapshots_ChaosRunsCompactAndInstall` (chaos runs of `smoke` and `dup-heavy` with snapshot thresholds of 20–50, 20 seeds each, pass with every check live, compact in every run and install snapshots in 19 and 20 of the 20 seeds). Profiles without snapshots draw no threshold and send no `MsgSnap`, so their runs and trace hashes are unchanged (the regression seeds still produce their cases).

A violation stops the run, prints the property, the step and the repro line, and dumps the last 200 trace events.

### 7.6 Harness self-test (mutation testing)

Behind the build tag `raftbugs` there are knobs that deliberately reintroduce classic bugs (default off, compiled out otherwise). *Mechanism (chosen in task 3.4):* library and driver bug knobs use the **`raftbugs` build tag**, because a knob inside `internal/kv` cannot be reached through an unexported sim field: `internal/kv/bugs_on.go` and `internal/sim/bugs_on.go` (`//go:build raftbugs`) define a `knobs` struct with the fields; `bugs_off.go` defines an empty one whose checks are constants the compiler removes. The sim's `fsync=off` family (`unsafeReleaseAtSave`, `unsafeReleaseAckOnReplace`) stays as unexported `Sim` fields: those model a different driver mode (§7.6, below), not a bug in library code, and need no tag. `make check` vets and lints the `raftbugs` build and runs `TestHarnessCatches_*` with the tag. Chunk 3 knobs (each test also checks that the first catching seed passes without its knob): **stale local reads** (a node that believes it leads answers Gets from local state, P16) with the isolate-leader scenario, calm: first caught at seed 1, caught in 50 of 50 seeds; **dedup disabled** (`kv.UnsafeDisableDedup`, the state machine ignores the session table, P21/P14) with heavy duplication (40%) and 1–30 ms delays with 10% spikes of 100–400 ms: first caught at seed 1, caught in 46 of 50 seeds (`go test -tags raftbugs -count=1 -v -run TestHarnessCatches ./internal/sim`). `TestHarnessCatches_<Bug>` enables one knob and asserts that chaos finds a non-PASS result within N seeds. If the harness cannot catch a known bug, a green chaos run proves little, so this test is what gives the chaos results meaning. Besides the core knobs named in §7.7, the simulator's `fsync=off` mode (a Ready's messages are released at `Save`, before its sync completes) is part of the self-test and must produce a non-PASS result.

**As built (task 4.3).** Nine knobs, all behind the `raftbugs` tag and selected by name (`sim.Config.Knob`, `-knob NAME` on `cmd/raftkv-sim`; the default build rejects a knob): the core's six through `raft.Config.Bugs` (`internal/raft/bugs_on.go`; an empty struct with constant-false methods otherwise) — **SkipVotePersist** (P1: the Ready carries `Vote = None`), **SkipTermPersist** (P2: the Ready carries `Term = 0`), **CommitOldTerm** (P3: the §5.4.2 term check is skipped), **NaiveUpToDate** (P4: a vote goes to any log at least as long), **AcceptStaleReplies** (P7: `MsgVoteResp`/`MsgAppResp` of earlier terms are processed as current, and a reply may move `matchIndex` back), **AlwaysTruncate** (P8: a follower drops its log after `PrevLogIndex` on every append with entries, even where they match) — plus **StaleLocalRead** (P16), **NoDedup** (P21) and **FsyncOff** (P20, the sim's `fsync=off` release at `Save`). `internal/raft/bugs_raftbugs_test.go` checks that each core knob changes behaviour exactly as described.
- *Full self-test* (`make harness-selftest` = `go run -tags raftbugs ./cmd/raftkv-sim -selftest -seeds 1-50 -out bench/results/<date>-selftest.json`): every knob against each **generic** profile (`chaos`, `dup-heavy`) over seeds 1–50, plus the same seeds **without** a knob as the control, all on the process pool. Per knob and profile it records the detection rate (non-PASS runs; `LINEARIZABILITY_UNKNOWN` is never a catch), every category it was caught under, the first catching seed with its repro line, and every catching seed, each of which must pass in the control. The resume metric is **"N of M injected bugs caught by the generic chaos profile"** (caught = at least one of the 50 seeds, every catching seed passing without the knob). The exit status is 1 if a control run fails, if a knob misses the 20% floor on every generic profile without being listed as below it (`belowFloor` in `cmd/raftkv-sim/selftest.go`), or if a listed knob now reaches the floor (so the list stays true). The nightly job runs it.
- *Fast subset in `make check`* (`TestHarnessCatches_*`): each knob that reaches the floor must be caught by the generic `chaos` profile within 10 seeds, and the catching seed must pass without it. The two chunk-3 tests ran tailored set-ups (the isolate-leader scenario, a duplicate-heavy test profile); they were replaced by the generic profile.
- *Generic improvements made for the floor (never tailored to one knob):* the first full self-test (seeds 1–50) caught CommitOldTerm in 0 of 50 seeds on both profiles and AcceptStaleReplies in 1 of 50 (2%) on each. Process pauses and per-run batch sizes were added to the nemesis (above). Over 200 seeds, three generic variants were then compared on these two knobs: heavier weather tails (spikes in up to 25% of messages) with more pauses and partitions up to 5 s; faults twice as often (which halved throughput and cut StaleLocalRead detection from about 70% to 36%, so it was reverted); and the chosen configuration. None lifted either knob above 3% on any profile, so both are reported as **below the floor on every generic profile**, with the reason:
  - *CommitOldTerm (P3):* the leader's no-op (§8) travels in the same batch as the old-term entries it replicates, so those entries commit with it; Fig. 8's overwrite needs a batch boundary between them and a precise crash and election sequence.
  - *AcceptStaleReplies (P7):* a stale reply does harm only when it crosses a term change: a vote granted in an earlier term reaching a candidate that campaigns again, plus a competing election in the same term.
  - Each has a **tailored** scripted test, named as such: `TestHarnessCatches_TailoredFigure8_CommitOldTerm` (the Fig. 8 script of `TestFigure8` with the knob: S1 commits and applies X, S5 wins without it, a follower stops at "would truncate committed entry 2") and `TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies` (a delayed term-1 grant makes S1 leader of term 2 while S2 also wins term 2), both in `internal/raft`, run by `make check`.
- *Measured in task 4.3* (`make harness-selftest`, uncommitted tree on top of chunk 3, Apple M2, Go 1.27.4; 9.1 s wall): controls 50/50 PASS on both profiles; detection on `chaos` / `dup-heavy`: SkipVotePersist 100% / 100%, SkipTermPersist 100% / 100%, FsyncOff 100% / 100% (all first caught at seed 1 as `SAFETY_VIOLATION(PersistenceOrdering)`); NaiveUpToDate 68% / 72% (`PersistenceOrdering`: the grant check compares the candidate's announced position with the voter's durable log); AlwaysTruncate 100% / 100% (`PANIC`: "would truncate committed entry"); StaleLocalRead 76% / 84% and NoDedup 96% / 100% (`LINEARIZABILITY_VIOLATION`); CommitOldTerm 0% / 0%; AcceptStaleReplies 0% / 2% (`ElectionSafety`). **7 of 9 injected bugs caught by the generic chaos profile.**
- *Recorded in task 6.9:* `make harness-selftest` (ten knobs, four profiles, both columns, the storm column) → `bench/results/<date>-selftest.json`, run from scratch on the tree of the chunk-6 final commit, summarized in `bench/results/SUMMARY.md`; it replaces the task-5.9 file.
- *Recorded in task 5.9 (historical; replaced in task 6.9):* `make harness-selftest` → `bench/results/2026-12-08-selftest.json` (both columns of task 5.0a; it replaces the chunk-4 file of the same name), run from scratch on the tree of the chunk-5 final commit, summarized in `bench/results/SUMMARY.md`; as for the chaos runs, the numbers live in the file and the summary, which pass `make verify-results` against that commit.
- *Recorded in task 4.5 (historical; the file was replaced in task 5.9 and remains in commit `2700b35`)* (`make harness-selftest` → `bench/results/2026-12-08-selftest.json`, after both chunk-4 fixes; uncommitted tree on top of chunk 3, `git_dirty: true`; Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4; 13.3 s wall): controls 50/50 PASS on both profiles; detection on `chaos` / `dup-heavy`: SkipVotePersist, SkipTermPersist, FsyncOff 100% / 100% (`PersistenceOrdering`), NaiveUpToDate 80% / 88% (`PersistenceOrdering`), AlwaysTruncate 100% / 100% (`PANIC`, "would truncate committed entry"), StaleLocalRead 72% / 74% and NoDedup 100% / 100% (`LINEARIZABILITY_VIOLATION`), CommitOldTerm 0% / 0%, AcceptStaleReplies 0% / 2% (`ElectionSafety`, seed 5). Every catching seed passes without its knob. **7 of 9 injected bugs caught by the generic chaos profile (seeds 1–50).**
- *ReadIndex knobs (task 6.5).* A tenth knob, **ReadIndexBeforeNoop** (P17: `raft.Bugs.ReadIndexBeforeNoop`, ReadIndex proceeds before the no-op commits), and **StaleLocalRead on the ReadIndex path** (P16): on a readindex profile the knob sets `raft.Bugs.ReadIndexSkipQuorum` (a read is confirmed at once, without the heartbeat round) instead of answering Gets from local state, so the same bug is injected into the ReadIndex code (`knobs.forReadMode`). The self-test's default profiles are now `chaos`, `dup-heavy`, `chaos-readindex` and `dup-heavy-readindex`, and **"caught by the generic chaos profile" means caught by `chaos` or `chaos-readindex`** (the same profile in either read mode; a ReadIndex knob can only be caught with ReadIndex reads). `TestHarnessCatches_StaleLocalRead_ReadIndex` runs the fast subset on `chaos-readindex`. A first measurement (seeds 1–50, uncommitted tree of this task) caught StaleLocalRead on the ReadIndex path in 76% of `chaos-readindex` seeds, and ReadIndexBeforeNoop in only 4% / 2% of the two readindex profiles: a read must reach a new leader in the few milliseconds between its election and the commit of its no-op, while that leader's commit index is still behind a write the old leader acknowledged, on the key being read. It is therefore listed **below the floor** (`belowFloor`), with the tailored scripted test `TestHarnessCatches_TailoredNewLeader_ReadIndexBeforeNoop` (internal/raft): leader 1 commits entry 2 with node 2's acknowledgment and dies before node 2 learns the new commit index; node 2 wins and, before its no-op commits, a read there is refused by correct code and confirmed at index 1 (missing entry 2) with the knob. The final numbers are in the task-6.9 results file.
- *Snapshot knobs (task 7.2; profiles task 7.3).* The self-test's default profiles are now `chaos`, `dup-heavy`, `chaos-readindex`, `dup-heavy-readindex`, `snapshot` and `snapshot-readindex`, and **"caught by the generic chaos profile" means caught by `chaos`, `chaos-readindex`, `snapshot` or `snapshot-readindex`**: the same generic profile in either read mode, without or with snapshots (a snapshot knob can only be caught with snapshots, as a ReadIndex knob only with ReadIndex reads; `chaosFamily` in `cmd/raftkv-sim/selftest.go`). A first measurement (seeds 1–50, scratch, tree of task 7.3) caught **InstallOlderSnapshot** in 100% of `snapshot` and `snapshot-readindex` seeds (`ApplyOrder`: a restore at or below the applied index) and **SnapshotWithoutSessions** in 72% / 40% (`StateMachineSafety`: a node restored from a snapshot without the session table runs a retried command again, and its later snapshot differs from the other replicas'), both columns alike, 0% on `chaos` (no snapshots); every catching seed passes without its knob. Both reach the floor and have fast-subset tests on `snapshot` (`TestHarnessCatches_SnapshotWithoutSessions`, `TestHarnessCatches_InstallOlderSnapshot`). The final numbers are in the task-7.5 file. An eleventh and twelfth knob, **SnapshotWithoutSessions** (P14: snapshots leave out the session table, so a node restored from one runs a retried command again) and **InstallOlderSnapshot** (P18: `raft.Bugs.InstallOlderSnapshot`, a follower installs a snapshot at or below its commit index and rolls back); `TestKnob_SnapshotWithoutSessions` (internal/kv) and `TestBugs_InstallOlderSnapshot` (internal/raft) show what each changes. They can only be caught with snapshots on (the snapshot profiles of task 7.3).
- *Two columns (task 5.0a).* The self-test runs every knob twice on the same seeds: **(a) all checks** (the driver-level `PersistenceOrdering` and `VoteUpToDate`, the invariants of §7.5, Porcupine) and **(b) end-to-end only** (`EndToEndOnly`: the invariants of §7.5 — the Fig. 3 properties plus apply order, term and commit monotonicity, vote uniqueness and replica convergence — and Porcupine; the two driver-level checks off). The control runs once, with all checks (they only read state, so a run that passes with them is the same run without them, `TestSim_EndToEndOnlyTurnsOffTheDriverChecks`), and every catching seed of either column must pass in it. The results file has both columns (`profiles`, `end_to_end`), both metrics (`metric`, `metric_end_to_end`) and the catching categories per column. The floor and `belowFloor` apply to column (a) only; column (b) is reported as measured. Measured in task 5.0a (`go run -tags raftbugs ./cmd/raftkv-sim -selftest -seeds 1-50`, results file in the scratchpad, not committed; uncommitted tree on top of chunk 4; Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4; 63.5 s wall with heavy swapping on the host), controls 50/50 PASS on both profiles, detection on `chaos` / `dup-heavy`:

  | Knob | (a) all checks | caught as | (b) end-to-end only | caught as |
  |---|---|---|---|---|
  | SkipVotePersist (P1) | 100% / 100% | `PersistenceOrdering` | **0% / 0%** | – |
  | SkipTermPersist (P2) | 100% / 100% | `PersistenceOrdering` | 100% / 100% | `TermMonotonicity` |
  | CommitOldTerm (P3) | 0% / 0% | – | 0% / 0% | – |
  | NaiveUpToDate (P4) | 80% / 88% | `VoteUpToDate` | 24% / 34% | `LeaderCompleteness` (one `StateMachineSafety` on `dup-heavy`) |
  | AcceptStaleReplies (P7) | 0% / 2% | `ElectionSafety` | 0% / 2% | `ElectionSafety` |
  | AlwaysTruncate (P8) | 100% / 100% | `PANIC` (would truncate committed entry) | 100% / 100% | same |
  | StaleLocalRead (P16) | 72% / 74% | `LINEARIZABILITY_VIOLATION` | 72% / 74% | same |
  | NoDedup (P21) | 100% / 100% | `LINEARIZABILITY_VIOLATION` | 100% / 100% | same |
  | FsyncOff (P20) | 100% / 100% | `PersistenceOrdering` | 44% / 60% | `TermMonotonicity`; on `dup-heavy` 13 of the 30 as `LIVENESS_FAILURE` (event budget, §7.3) |

  **(a) 7 of 9 injected bugs caught by the generic chaos profile; (b) 6 of 9 end-to-end only.** *(Task 6.0)* A run stopped by the event budget (a message storm, §7.3) is counted in its own **storm** column (`storm`, `storm_seeds` per knob, profile and column of the results file; `TestEvalKnob_StormIsNotACatch`), **never as a catch**: the budget stops a run that no longer makes progress, which says nothing about whether a check found the bug. The 13 `dup-heavy` end-to-end catches of `FsyncOff` above were such storms; after the task-6.0 fix the core no longer amplifies them. Without the driver-level checks, SkipVotePersist (P1) is never caught in 50 seeds of either profile: the vote-uniqueness invariant needs a node to grant a vote, crash before its vote is durable, restart in the same term and then grant a second candidate of that term, which the generic nemesis does not produce within 50 seeds. P1 is therefore caught only by the driver-level durability check, and by the unit tests of the raft package (whose test network checks every message against a durable model, §7.7).

### 7.7 Classic pitfalls and which test catches them

| # | Pitfall | Caught by |
|---|---|---|
| P1 | `votedFor` not persisted before granting a vote → two votes in one term after a crash | vote-uniqueness invariant + Election Safety under crash chaos; knob `SkipVotePersist`: caught by the driver's `PersistenceOrdering` check in 100% of seeds, **never end-to-end** (0 of 50 seeds per profile without the driver-level checks, §7.6) |
| P2 | `currentTerm` not persisted | term-monotonicity invariant; knob `SkipTermPersist` (caught first by `PersistenceOrdering`; end-to-end by `TermMonotonicity` in 100% of seeds, §7.6) |
| P3 | **Fig. 8**: committing a previous-term entry by counting replicas | scripted `TestFigure8` unit test; Leader Completeness / SM Safety under chaos; knob `CommitOldTerm`, caught by the generic profiles below the 20% floor (masked by the leader's no-op, §7.6) and by the tailored `TestHarnessCatches_TailoredFigure8_CommitOldTerm` |
| P4 | Up-to-date check uses log length instead of (lastTerm, lastIndex) | unit table test; Leader Completeness; knob `NaiveUpToDate`: caught by the driver-level `VoteUpToDate` check (80% / 88% of seeds), end-to-end by Leader Completeness (24% / 34%, §7.6) |
| P5 | Resetting the election timer on *every* RequestVote (even rejected) or on stale AppendEntries | unit test on timer state; liveness failure under partition-heal chaos (disruptive livelock) |
| P6 | Not resetting the timer when granting a vote | unit test; election-count bound in `TestElectionStability` |
| P7 | Accepting stale replies (old term or old request) → matchIndex regresses or overshoots, or nextIndex is reset | unit test with reordered/duplicated replies; `TestLeader_StaleRejectsAreIgnored` and `TestRegression_StaleRejectResetsNextIndex` (a bug chaos found in chunk 4, §4.5); chaos with dup+reorder; knob `AcceptStaleReplies`, caught by the generic profiles below the 20% floor (§7.6) and by the tailored `TestHarnessCatches_TailoredStaleVote_AcceptStaleReplies` |
| P8 | Truncating the log on an AppendEntries whose entries already match (reordered old RPC) → loses committed entries | unit test "deliver AE(1..5) then AE(1..3)"; SM Safety under reorder chaos; knob `AlwaysTruncate` (caught by the core's "would truncate committed entry" assertion, `PANIC`) |
| P9 | Follower sets `commitIndex = leaderCommit` without `min(…, last new entry)` | unit test; SM Safety |
| P10 | Applying out of order, skipping, or applying twice | apply-order invariant (every step) |
| P11 | Counting votes from a previous term's election | unit test; Election Safety |
| P12 | A separate heartbeat path that skips the prevLog check but advances commitIndex | design (no separate path) + unit test |
| P13 | Not stepping down on a higher term in a *response* | unit test |
| P14 | Dedup table missing from snapshots → duplicate apply after InstallSnapshot | `kv` snapshot round-trip test; Porcupine under dup + snapshot-heavy chaos; knob `SnapshotWithoutSessions` (task 7.2, `kv.UnsafeSnapshotWithoutSessions`) |
| P15 | Replying OK for index i when a different entry (another term) was applied at i | waiter unit test (`TestWaiters_AnsweredByIndexAndTerm`: waiters keyed by `(index, term)`); Porcupine under leader-isolation chaos |
| P16 | Reads served by a deposed leader from local state | Porcupine with the isolate-leader partition and a read-only client; `raftbugs` knob "stale local reads" (`TestHarnessCatches_StaleLocalRead`), and on the ReadIndex path the same knob skipping the heartbeat confirmation (`TestHarnessCatches_StaleLocalRead_ReadIndex`, task 6.5); `TestServer_IsolatedLeaderServesNoReadIndexRead` |
| P17 | ReadIndex before the leader committed an entry in its term | `TestReadIndex_RequiresCommitInCurrentTerm`; knob `ReadIndexBeforeNoop`, below the floor on the generic profiles (§7.6) and caught by the tailored `TestHarnessCatches_TailoredNewLeader_ReadIndexBeforeNoop`; Porcupine on the readindex profiles |
| P18 | Installing an older snapshot over newer state | unit test (`lastIncludedIndex ≤ commitIndex` ignored, `TestInstallSnapshot_FigureThirteen`); the `ApplyOrder` invariant on every restore (`OnRestore`); knob `InstallOlderSnapshot` (task 7.2: the follower installs it and its commit index and state machine go back) |
| P19 | Torn WAL tail treated as fatal (node can't restart) or mid-log corruption silently skipped | WAL byte-offset truncation + bit-flip tests |
| P20 | Sending messages before the fsync of the state they depend on (knob `FsyncOff`) | simulated disk latency (§4.2, §7.2): the sim driver releases a Ready's messages only at its sync-complete event, and checks every sent message against the sender's durable state by (index, term), not by length (`PersistenceOrdering`, always on); tests show the check catches a driver that releases at `Save` and one that releases only the ack of a truncate-and-replace (same length, new term), which a count-based check misses; the raft unit-test network persists every Ready into a durable model and checks every message against it by (index, term) as well; chaos with crashes landing between `Save` and sync completion (`CrashLoseUnsynced` and `CrashKeepPrefix`, fsync ON); term/vote invariants based on sent messages (§7.5); sim `fsync=off` mode must be caught (§7.6): knob `FsyncOff` is caught by `PersistenceOrdering` in 100% of seeds, end-to-end in 44% / 60% (`TermMonotonicity`, and message storms stopped by the event budget, §7.3) |
| P21 | Treating a stale session request (`Seq < LastSeq`) as impossible (panic/violation) or re-executing it, when a delayed duplicate or a stale in-flight request commits after the client moved on | `kv` unit test (`Seq < LastSeq` → `ErrStale`, not executed; `Seq == LastSeq` → cached result); sim clients under heavy duplication apply stale duplicates as `ErrStale` (`TestClients_StaleDuplicatesAreNotExecuted`); `raftbugs` knob "dedup disabled" caught by Porcupine (`TestHarnessCatches_NoDedup`); Porcupine under duplicate-heavy chaos |

### 7.8 What runs where

| Where | What | Expected runtime (estimate; measured numbers replace these once chunk 4 lands) |
|---|---|---|
| `make check` (local, after every task) | `gofmt -l` empty; `go vet` and staticcheck, each on the default and the `raftbugs` build; purity checker (`go run ./scripts/purity`); **`go test -race -short -count=1 ./...`** (the end-to-end scenarios at 20 seeds per profile, `TestDeterminism` at 5 seeds); **`go test -count=1 ./...` without `-race` at full counts** (200 seeds per profile per scenario, `TestDeterminism` 20 seeds × 2 profiles × 4 scenarios); harness self-test `go test -tags raftbugs -run '^TestHarnessCatches_' ./...`; chaos smoke: `go run ./cmd/raftkv-sim -seeds 1-50 -profile smoke` (50 seeds × 10 s virtual chaos + settle, no `-race`, process pool, from task 4.1) | target ≤ 3 min on M2. **Measured in task 6.8** (`make check` on the working tree of task 6.8; `scripts/check.sh`'s own per-step times and total; Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 2026-12-08, noisy host: ≈5 GB of swap in use and a colima/lima VM running): 197 s wall, slightly **above** the 3 min target: `go test -race -short` ≈120 s and full-count `go test` ≈57 s are the long steps; chunk 6 added the two ReadIndex chaos profiles to the per-profile chaos tests, the real-cluster linearizability test in a second read mode (≈11 s per `go test` step) and the benchmark and failover tests with real server processes. Not split yet: the chunk-5 baseline on the same noisy host was 134 s; to be re-measured on a quiet host (open question in the chunk-6 summary). **Measured in task 5.9** (the `make check` run of task 5.8, whose code is identical to the chunk-5 final commit; `/usr/bin/time -p make check` on a copy of the tree, Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 2026-12-08, with heavy memory pressure on the host: about 10 GB of swap in use and a virtual machine running): 134 s wall: gofmt, vet, staticcheck and purity 5 s together, `go test -race -short` 85 s, full-count `go test` 32 s, harness self-test 11 s, chaos smoke 1 s. The chunk-5 tests (WAL fsync tests, the gRPC transport, server and client tests, and the real-cluster integration tests, whose linearizability test runs about 10 s in each of the two `go test` steps) fit within the target; no split was needed. **Measured in task 4.2:** 110 s wall for the whole `make check` (`/usr/bin/time -p make check`; `scripts/check.sh` now prints each step's wall time): gofmt, vet, staticcheck and purity 1 s together, `go test -race -short` 77 s, full-count `go test` 27 s, harness self-test 4 s, chaos smoke under 1 s (its own summary: 0.2 s wall for 50 runs on 8 workers, median run 27 ms). Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 2026-12-08, load average ≈ 4 from macOS background services, uncommitted tree on top of chunk 3. No split was needed. The chunk-4 chaos tests made `internal/sim` under `-race -short` the longest package: 76 s in `go test`'s per-package time, up from 51 s in the chunk-3 baseline run of `make check` (76 s total, same machine and day). **Measured in task 3.4:** 80 s wall for the whole `make check` (`/usr/bin/time -p make check`; Apple M2, 8 cores, 8 GB, macOS 26.5.2, Go 1.27.4, 2026-12-08, load average ≈ 4 from macOS background services). The split was needed because the single full-count `go test -race` took 154 s for `internal/sim` alone (`/usr/bin/time -p go test -race -count=1 ./...`, 154 s wall, same machine and day), which put `make check` above 3 min. |
| CI on every push/PR | same as `make check`, plus `-tags raftbugs` harness self-test, quick subset; any `LINEARIZABILITY_UNKNOWN` fails | target ≤ 8 min |
| Nightly (cron) + manual `workflow_dispatch` | 1,000 seeds × 30 s virtual across 4 matrix shards, all profiles, cross-process determinism check, full harness self-test; failing seeds + traces + Porcupine HTML uploaded as artifacts; any non-PASS (including UNKNOWN) fails. As built: 1,000 seeds each of `chaos` and `dup-heavy` (4 × 250 per profile), Porcupine budget 30 s per run (the profiles' own) | target ≤ 45 min wall; not yet measured on GitHub's runners (first measured when the workflow runs after the push) |
| On demand locally | `make chaos SEEDS=10000 PROFILE=chaos` (chunk 5; 1,000 in chunk 4) (uses all cores via a process pool of independent runs; each run is still single-threaded and deterministic) | measured, recorded in results |

Real-transport integration tests (3 nodes over gRPC on localhost, in one test process) assert eventual outcomes with generous deadlines (for example "a leader exists within 5 s", "a write succeeds within 5 s after the leader is killed"). They never assert exact timings, which keeps them free of flakiness.

*As built (task 5.8),* `internal/server/integration_test.go`: three nodes in the test process, each a full `StartNode` (WAL with **fsync on**, gRPC transport, driver, gRPC server) on an ephemeral `127.0.0.1` port, killed in process with `Node.Kill` (the driver stops, open RPCs are cut, the WAL closes; with fsync on everything acknowledged is durable, so this models a process crash, not a power loss, which the WAL tests cover) and restarted on the same port and data directory. Deadlines are generous (10–20 s) and only eventual outcomes are asserted: (a) `TestRealCluster_WriteThenRead`; (b, c) `TestRealCluster_KillLeaderRestartAndCatchUp`: the leader is killed and a write succeeds; it restarts with its log intact (last index ≥ before the kill), catches up to the leader's commit index, and another node is then killed so that the restarted node is needed for every quorum, and every key reads back; (d) `TestRealCluster_WholeClusterRestartKeepsAcknowledgedWrites`: 30 acknowledged Puts and a Delete survive killing and restarting all three nodes; (e) **`TestRealCluster_Linearizable`**: 5 real clients (`internal/client`, 1 s operation deadline) run Get 40% / Delete 10% / Put 50% with unique values on 20 keys for about 10 s while a nemesis kills a node every 0.5–1.5 s (the leader half the time; a second node in the third round and in a quarter of the others, so the quorum is lost for a while) and restarts it 0.3–1.5 s later. The history uses monotonic wall-clock times (`time.Since(start)`), drops unknown Gets and records unknown writes with return = +∞ (§7.4); Porcupine (60 s budget) must say OK, and UNKNOWN fails with its own message. The test also requires at least one kill, one round without a quorum and 100 completed operations, so it cannot pass vacuously. The nemesis seed is logged, but a real-time run is not reproducible from it. Each run logs its kills, completed and unknown operation counts, the largest key history and Porcupine's time (`go test -v -run TestRealCluster_Linearizable ./internal/server`).

---

## 8. Benchmark plan

All benchmarks run against a **real 5-process localhost cluster** (`raftkv-server` × 5, WAL in a temp dir) through `scripts/bench.sh`, which builds the binaries, starts the cluster, runs `raftkv-bench`, writes the results and tears everything down.

**Methodology:**
- Closed-loop clients; concurrency C ∈ {1, 8, 32, 64}. Each client is one session with one outstanding request.
- Workloads: `write` (100% Put), `read-log` (100% Get via the log), `read-index` (100% Get via ReadIndex, task 6.5), `mixed` (50/50). Uniform keys over 10,000 keys, 128-byte values, keyspace preloaded.
- **Warmup 10 s** (discarded), **measurement 30 s**, **3 repetitions**. We report the median rep, and show all three values in the results file.
- Latency: client-side wall-clock from send to response, every sample kept, exact p50/p99/p99.9/max computed by sorting. Throughput = successful ops ÷ measurement window. Errors and retries are counted and reported.
- **Elections during the run** (the number of term changes observed on the cluster during the measurement window) are reported for every benchmark and failover run. A non-zero count in a throughput run means the numbers include a leader change and are labelled as such.
- The cluster runs with the real-server default `ElectionTicks = 15` (decision D9) unless a run says otherwise; the value is recorded in the results file.
- **fsync ON is the default and the headline.** fsync OFF is run only as a labelled comparison (`"fsync": false, "UNSAFE": true`).
- **Caveats printed in every results file:** localhost has no real network latency, all 5 nodes share one machine's CPU and disk, macOS `F_FULLFSYNC`, and the laptop's background load and thermal state. These numbers show relative behavior and are not production capacity.

**Failover (real cluster), exact definition:** a writer client issues a Put every 5 ms with a 50 ms per-attempt timeout. The harness finds the leader via `status`, records **t0 immediately before sending SIGKILL** to it, polls `status` on the survivors every 5 ms to find **t1 = first observation of a leader with a higher term**, and records **t2 = the response time of the first write acknowledged after t0**. Reported: `election_ms = t1 − t0` and **`failover_ms = t2 − t0` (the client-visible unavailability window)**, over N = 30 trials (kill → measure → restart the killed node → wait until healthy → repeat), as median/p90/max with all samples kept, together with the number of elections (term changes) per trial; more than one election in a trial means a split vote and is visible in the data. Resolution is about 5 ms because of polling. Failover depends mostly on the configured election timeout, which is recorded alongside it.

**Failover (simulation):** the same definition in virtual time over 10,000 seeds with no other faults. Reported as a distribution and labelled "simulated; no fsync/CPU cost".

*As built (task 6.3).*
- **Real cluster** (`make failover TRIALS=30` → `bench/results/<date>-failover.json`; `raftkv-bench failover -cluster-bin bin/raftkv-server -nodes 5`): a fresh 5-process cluster (fsync on, `ElectionTicks` 15 × 10 ms) after the preflight of task 6.1. The writer is one `internal/client.Client` session issuing Puts with a **5 ms pause after each acknowledgment**, a 50 ms per-attempt timeout and a 5 ms backoff (drawn from [2.5, 5] ms; the default 10–320 ms backoff would add up to 320 ms to the measured window). Per trial: the leader is found with `Status`; **t0** is taken immediately before `SIGKILL`; every survivor is polled every 5 ms (each poll with a 50 ms timeout) and **t1** is the first response from a node reporting itself leader with a higher term; **t2** is the first write acknowledged after t0 **by a node other than the killed leader** (a refinement of the definition above: an acknowledgment the old leader sent just before it died can arrive after t0 and would measure nothing; `client.Result.Server` says which server answered). The trial records `election_ms`, `failover_ms`, the terms before and after and `elections = term after − term before` (more than one: a split vote), restarts the killed node, waits until every node reports the same term and leader and has applied the leader's commit index (`recover_ms`, not part of the failover), waits 0.5 s and goes on. *(Task 7.0b)* It also records the **term inflation after the restart**, `restart_terms`: the highest term any node reports at the end of the trial (those 0.5 s after the cluster is healthy again) minus the highest term just before the killed node was restarted (0: the restarted node rejoined without an election), and the file lists it per trial (`restart_terms_per_trial`). The file has every sample, median/p90/max (plus min, mean, p99) of both times over the observed trials, `elections_per_trial`, the failed trials, the environment and the `noisy` flag (§8 above). A trial that sees no new leader or no acknowledged write within 10 s is failed and makes the command exit 1.
- **Simulation** (`make sim-failover SEEDS=10000` → `bench/results/<date>-sim-failover.json`; `raftkv-sim -failover`, `sim.RunFailover`, `sim.DefaultFailover`): the same definition in virtual time, labelled **"simulated; no fsync/CPU cost"**. Profile `failover/v1`: 5 nodes, `ElectionTicks` 15 at 10 ms (the real server's default, so the distributions compare; not the simulator's usual 10, D9), ±5% clock skew, a localhost-like network of 0.1–1 ms with no loss or duplication, **syncs that complete at once** (no fsync cost) and no other faults. One sim client with the same writer settings (5 ms pause, 50 ms attempt timeout, 5 ms backoff). The quorum-acknowledged leader is crashed (`CrashLoseUnsynced`) at a time drawn from [2 s, 3 s] and stays down; survivors are polled every 5 ms of virtual time; t2 is the first operation completed by a reply from another node (the sim's client replies now carry their sending node, which is not hashed into the trace, so chaos runs are unchanged). Every invariant is checked throughout. Seeds run on a goroutine pool (each run single-threaded and deterministic). The file has every sample, both distributions (median, p90, p99, max), the runs by number of elections and the failed runs. Tests: `TestFailover_MeasuresElectionAndUnavailability` (every run fails over, a single election stays within the timeout bound, runs are deterministic), `TestFailover_IgnoresAcksOfTheKilledLeader` (with 40–50 ms network delay, acknowledgments of the dead leader are in flight at the kill and must not count), `TestFailover_ShortRun` (two real trials on a 3-process cluster).

**Output:**
- `bench/results/<YYYY-MM-DD>-<workload>-c<C>-fsync<on|off>.json`:
  ```json
  {"schema":1,"date":"…","source":{"source_tree":"…","git_commit":"…","git_dirty":false},
   "host":{"cpu":"Apple M2","cores":8,"ram_gb":8,"os":"macOS 26.5.2","go":"go1.27.4"},
   "config":{"nodes":5,"tick_ms":10,"election_ticks":15,"heartbeat_ticks":1,"fsync":true,
             "max_entries_per_msg":256,"max_inflight_msgs":1,"snapshot_threshold":10000},
   "workload":{"name":"write","clients":32,"value_bytes":128,"keys":10000,"warmup_s":10,"duration_s":30,"reps":3},
   "results":{"throughput_ops_s":[…],"latency_us":{"p50":…,"p99":…,"p999":…,"max":…},"errors":…,
              "elections_during_run":[…]},
   "caveats":["localhost", "single machine", "macOS F_FULLFSYNC"]}
  ```
- A Markdown summary table is appended to `bench/results/SUMMARY.md`. The README copies numbers only from these files.

*As built (task 6.1),* `cmd/raftkv-bench run` and `internal/bench` (`latency.go`, `noise.go`, `results.go`):
- **Clients:** `-clients C` closed-loop clients, each its own `internal/client.Client` (one session, one request outstanding, no think time; retries, redirects and backoff come from `clientsm`, attempt timeout 500 ms, operation deadline 10 s). Keys `key000000…` uniform over `-keys` (10,000), values of `-value-bytes` (128). Workloads `write` (0% Get), `read-log` (100% Get through the log), `mixed` (50% Get). With `-preload` (default) every key is written once before the first repetition, by 64 preload sessions of its own (so C=1 does not preload 10,000 keys one at a time). Each repetition runs `-warmup` (10 s, discarded) and then the `-duration` window (30 s); clients stop starting operations at the window's end, and only operations that **complete inside the window** are counted.
- **Latency:** every sample of the window is kept in memory (`bench.Recorder`: no sampling, no buckets) and the percentiles are exact nearest-rank values over the sorted samples (p50, p90, p99, p99.9, min, mean, max), overall and per operation kind; the file records these statistics per repetition, not the raw samples (a 30 s window at C=64 holds hundreds of thousands of them). Throughput = successful operations in the window ÷ window length. **Errors** are operations that ended without a result (deadline: outcome unknown) inside the window; **retries** are the extra attempts of the window's successful operations (`client.Result.Attempts − 1`, added in this task together with `Result.Server`, the server whose answer completed the operation).
- **Elections during the run:** the highest term any server reports (`Status` RPC) at the window's end minus the highest at its start, per repetition (`elections_during_run`), with the terms and leaders at both ends.
- **Repetitions:** `-reps` (3); `results` reports the **median repetition by throughput** (`median_rep`; the lower middle one for an even count) and keeps every repetition in `results.reps`.
- **Host noise (`environment`):** before the run (`start`) and after it (`end`): load averages, swap used, free and available memory, and the Docker or VM processes found in the process list (Docker Desktop, colima/lima, QEMU, Apple's Virtualization framework, VirtualBox, VMware, Parallels, UTM; Docker Desktop's install helper `com.docker.vmnetd`, which runs while Docker is stopped, is ignored), plus every server process's RSS at the end (`server_rss_mb`, by node ID, from `-server-pids`).
- **Preflight and `noisy`:** the run first waits up to `-settle-load` (3 min) for the 1-minute load average to fall below half the core count (a previous run's load decays with a one-minute time constant; the wait is recorded as `load_settle_s`), then reads the start noise. If swap used is over 1 GB, the 1-minute load average is over half the cores, or Docker or a VM is running, the result is written with `"noisy": true` and `noisy_reasons`; an unreadable value is a reason too. Only the start reading decides: the end reading includes the benchmark's own load. **A noisy result may not be used for README headline numbers** (CLAUDE.md).
- **File:** `-out FILE`, or `<out-dir>/<date>-<workload>-c<C>-fsync<on|off>.json`; schema 1 with `kind: "benchmark"`, `command`, `source` (with `source_tree`), `host`, `config` (including `fsync`, `UNSAFE` when off, `read_mode`, `max_inflight_msgs`, `request_timeout_ms`), `workload`, `results`, `environment`, `noisy`, `noisy_reasons`, `caveats` and `wall_s`. Tests: exact percentiles and the nearest-rank rule, the noise parsers (macOS `sysctl`/`vm_stat`, Linux `/proc`), the noise rule, the median repetition, and a short run of every workload against an in-process 3-node cluster that checks the file (`cmd/raftkv-bench`).

*As built (task 6.2),* `scripts/bench.sh` (`make bench`) and `internal/bench/cluster.go`. **Deviation:** the cluster processes are started by `raftkv-bench run -cluster-bin bin/raftkv-server -nodes 5` (`bench.Cluster`: a free localhost port per node, one `raftkv-server` process per node with its WAL in `n<ID>/` and its log in `n<ID>.log` under a temporary directory, removed afterwards; `Kill` = SIGKILL, `Stop` = SIGTERM with a 10 s grace), not by the shell script, so the server flags recorded in `config` are exactly the ones the processes ran with, the server PIDs for `server_rss_mb` are known, and the failover harness (task 6.3) can kill and restart nodes with exact timestamps. `bench.sh` builds `bin/raftkv-server` and `bin/raftkv-bench` and loops: without `WORKLOAD` and `CLIENTS` it runs every workload at C ∈ {1, 8, 32, 64} with fsync on, then the write workload at C=32 with **fsync OFF** (the labelled UNSAFE comparison: `"fsync": false, "UNSAFE": true` and an UNSAFE caveat); `make bench WORKLOAD=write CLIENTS=32` runs one pair (`FSYNC=off`, `WARMUP`, `DURATION`, `REPS`, `NODES`, `OUT_DIR` override). Every pair gets a **fresh cluster** (preflight → start → preload → 3 × (10 s warmup + 30 s window) → stop), so one run's log growth does not leak into the next. A 5-node cluster with 64 clients plus the load generator on one 8-core laptop means the load generator competes with the servers for CPU; that is one of the printed caveats. Tests: `TestRun_ManagedCluster` (a 3-process cluster with the recorded flags, RSS of every process, graceful stop) and `TestCluster_KillAndRestart`.

*Child processes never outlive their parent (task 7.0d, `test: kill child server processes when tests or benchmarks exit`).* The chunk-6 benchmarks ran next to eleven orphaned `raftkv-server` processes: `TestFailover_ShortRun` runs that panicked (on the task-6.3a overflow) never stopped their clusters. Now (`internal/bench/cluster.go`): every server runs in its **own process group** (`Setpgid`), and `Stop` and `Kill` signal the whole group; every server gets the read end of a **parent-death pipe** whose write end only the starting process holds (`raftkv-server -parent-fd 3`, a flag for harnesses): when that process dies for any reason, SIGKILL or a panic in another goroutine included, the pipe reaches EOF and the server stops gracefully by itself and exits 1 (`TestServer_ExitsWhenItsParentDies`); tests stop clusters with `t.Cleanup`, which also runs when the test goroutine panics. `raftkv-bench` handles **SIGINT and SIGTERM**: they cancel the run's context, the measurement loops stop, the deferred cleanup stops the servers and removes the temporary data directory, and the command exits 1 with "interrupted" and writes no results file (`TestRun_InterruptStopsServersAndRemovesTheTempDir`); since the servers run in their own process groups, a terminal's ^C reaches only `raftkv-bench`, which stops them in order. `StartCluster` creates a missing `-data-dir` (a user-given directory is kept; only a temporary one is removed). Regression test `TestRegression_PanickingTestLeavesNoServers` runs a helper test in a subprocess that starts a 3-process cluster and then panics, once in the test goroutine and once in another goroutine (the process dies without any cleanup), and requires that no server with a data directory under the helper's remains within 15 s; without the parent-death pipe the second case left all three servers running.

*As built (task 6.6):* the matrix of `make bench` has four workloads, `write`, `read-log`, **`read-index`** and `mixed`, at C ∈ {1, 8, 32, 64} (16 results files with fsync on) plus the UNSAFE `write` at C=32. `read-index` is 100% Gets with `read_index` set by the client (§5.3), on the same fresh 5-process cluster, preload and methodology as `read-log`, so the two read paths differ only in how the leader answers a Get: a log entry with two fsyncs on the critical path (§4.5, task 6.4) versus a heartbeat round and a local read. The comparison is stated in `bench/results/SUMMARY.md` from the committed files of both workloads (task 6.9); `config.read_mode` says which path a file measured.

---

## 9. Raft Playground design

### 9.1 Architecture

One binary, `raftkv-playground`:
- `internal/playground` owns **one simulated 5-node cluster** (same `raft.Node`, `kv`, `MemStorage`, `SimNet` as the simulator).
- A single **stepper goroutine** owns the cluster. Every 10 ms of wall time it advances virtual time by 10 ms and processes all events due. HTTP handlers never touch the cluster directly: they send commands over a channel to the stepper, and the stepper publishes an immutable state frame (copied) for the SSE broadcaster. So there are no locks around Raft state.
- Commands are stamped with the virtual time they took effect. The log `(vtime, command)` plus the seed makes a playground session **replayable in the simulator** (an "export repro" button; extra).
- Synthetic writers: 3 internal sim clients write about 30 ops/s in total. Visitors control faults only, not data, which keeps the dedup table bounded and the content safe.
- **Memory depends on snapshots.** At ≈30 writes/s the Raft log grows by ≈2.6 M entries per day (30 × 86,400), which a 512 MB instance cannot hold for long. The playground therefore takes snapshots and compacts the log (chunk 7, small threshold). If snapshots are cut (§16), the playground falls back to an **automatic periodic reset** (fresh cluster when the log passes a fixed entry count or after a fixed interval, announced in the UI), which bounds memory without snapshots.

### 9.2 API

| Method | Path | Body | Effect |
|---|---|---|---|
| GET | `/` | – | embedded UI (`go:embed web/*`) |
| GET | `/api/events` | – | **SSE** stream of state frames at 10 Hz |
| POST | `/api/kill` | `{"node": 3}` or `{"node":"leader"}` | crash a node |
| POST | `/api/restart` | `{"node": 3}` | restart from its MemStorage |
| POST | `/api/partition` | `{"preset":"isolate-leader"\|"split-2-3"\|"asymmetric"\|"bridge"}` or `{"links":[[from,to,up]…]}` | set links |
| POST | `/api/heal` | – | all links up |
| POST | `/api/net` | `{"delay_ms":0..500,"loss_pct":0..30}` | network weather (clamped) |
| POST | `/api/reset` | – | rate-limited global reset |
| GET | `/healthz` | – | 200 |

State frame: `{vtime, nodes:[{id, alive, role, term, leader, commit, applied, lastIndex, logTail:[{i,t,op}]×8}], links:[[bool]], net:{delay_ms, loss_pct}, writes:{committed, per_sec}, failover:{killed_at, leader_at, first_write_at, ms}, lin:{windows_checked, violations, unknown, skipped, last_ms}, visitors:n, events:[last 20 actions]}`.

**Why SSE instead of WebSocket (decision D3):** the stream is one-way (server → browser), and actions are ordinary POSTs. SSE works with the standard library alone (no dependency), reconnects automatically in the browser, and passes through Render's proxy as plain HTTP.

### 9.3 UI layout (plain HTML/JS/CSS, no build step)

```
┌──────────────────────────────────────────────────────────────────────┐
│ Raft Playground  · writes: 12,345 (31/s) · failover: 182 ms          │
│ linearizability: ✔ 0 violations in 412 windows (2 inconclusive)     │
├──────────────────────────────────────────────────────────────────────┤
│        (N1)──────(N2)          Node cards (5):                       │
│       /    \    /    \         N1 LEADER  term 7  commit 1032        │
│    (N5)    (N3)──(N4)          log: …|1030 t7 put|1031 t7 put|1032…  │
│  SVG ring; links red if cut,   [kill] [restart]                      │
│  arrows show messages          …                                     │
├──────────────────────────────────────────────────────────────────────┤
│ [Kill leader] [Isolate leader] [Split 2|3] [Asymmetric] [Heal]       │
│ Delay [====---] 120ms  Loss [=------] 5%   [Reset]                    │
│ Recent actions: 12:01:03 visitor killed N1 · 12:01:03 N4 elected t8  │
└──────────────────────────────────────────────────────────────────────┘
```

### 9.4 Honest live linearizability badge

- History is cut into **windows of 10 s**. Each window uses a **fresh key namespace** (`w<k>/key<0..4>`), so every window starts from a known initial state (all keys absent), with no need to know the state at the cut point. Clients switch namespace only between operations, so no op straddles two windows.
- When a window closes, plus a grace period for in-flight ops (ops still unresolved are recorded with return = +∞), a checker goroutine runs Porcupine on it with a 2 s timeout. **At most one check runs at a time.** If the checker falls behind, windows are **skipped and counted as skipped**, never counted as passed.
- The badge shows `violations / checked / inconclusive / skipped`. A violating window's Porcupine HTML is kept (last 5) and linked from the UI.
- Old namespaces are deleted by the synthetic clients after their window is checked, which keeps the KV map bounded.

### 9.5 Multi-visitor safety (decided: one shared cluster, decision D4)

| Option | Pros | Cons |
|---|---|---|
| **One global cluster (chosen)** | constant CPU/RAM regardless of visitors; visitors see each other's chaos, which is a fun demo of fault tolerance | one visitor can keep the cluster broken → needs rate limits + auto-heal |
| One cluster per visitor, capped (e.g. 3) | private sandbox | 0.1 CPU can't run several clusters; visitors beyond the cap get nothing |

Controls for the global cluster:
- Per-IP token bucket: 1 action/s, burst 5 (IP from `X-Forwarded-For`, rightmost hop added by Render's proxy). Global bucket: 5 actions/s.
- **Auto-heal:** 60 s after the last action, heal partitions, restart dead nodes and clear network weather, so new visitors see a healthy cluster.
- Visitors *can* kill a majority on purpose: writes stop and the UI shows "no quorum", which is instructive. Auto-heal guarantees recovery.
- SSE connection cap: 200 total, 3 per IP. Frames are encoded once per tick and fanned out (no per-client encoding).
- Request bodies are limited to 4 KiB, and all inputs are validated and clamped.

### 9.6 Free hosting (Render)

- Render Web Service, free instance type, deployed via Docker (decision D6) from `deploy/Dockerfile` (multi-stage: `golang:<pinned>` build → small runtime image). Listens on `$PORT`.
- Known limits ([Render free docs](https://render.com/docs/free)): spins down after **15 min without inbound traffic** and takes **up to about a minute** to spin back up; **750 free instance-hours per workspace per month**; may be restarted at any time; **ephemeral filesystem, no persistent disk**. Render's pricing page lists 512 MB RAM and 0.1 CPU for the free type; we verify this at signup (manual step).
- Design consequences: (1) no disk dependence, since the playground uses MemStorage, and counters say "since server start"; (2) a 0.1 CPU budget, so frames go out at 10 Hz, at most one Porcupine check at a time, ≈30 ops/s; (3) the README warns about the cold start; (4) **no keep-alive pinger**: we accept cold starts rather than gaming the free tier; (5) the stepper keeps working if it falls behind (it processes events in catch-up mode and shows "lagging" in the UI).
- Memory target: < 150 MB RSS, measured with a 1-hour soak test locally (`make soak`). This target assumes snapshots (§9.1); without them the periodic auto-reset is what bounds memory.
- Fallback if Render requires a card or misbehaves: Hugging Face Spaces (Docker SDK, free CPU tier, no card at the time of writing; verify). The same Dockerfile works.

---

## 10. CI/CD (GitHub Actions; free for public repos)

Official actions only: `actions/checkout` (`@v7`), `actions/setup-go` (`@v7`, with `go-version-file: go.mod` and the built-in module cache), `actions/upload-artifact`. `ci.yml` runs `make check` itself, so CI and the local gate cannot drift apart. Tools are installed with `go install <tool>@<pinned version>` (staticcheck: the version pinned in §12).

| Workflow | Trigger | Steps |
|---|---|---|
| `ci.yml` | push, pull_request | the same steps as `make check` (gofmt check → `go vet` → staticcheck → purity checker → `go test -race -count=1 ./...` → chaos smoke (50 seeds)), then, once they exist, harness self-test (quick) → `go build ./cmd/...` → docker build (no push); any `LINEARIZABILITY_UNKNOWN` fails the job (D5) |
| `nightly.yml` | cron `30 20 * * *` (02:00 IST) + `workflow_dispatch` (inputs: seeds, profile) | matrix of 4 shards × 250 seeds; cross-process determinism; full harness self-test; upload `chaos-failures/` (seeds, traces, Porcupine HTML) as artifacts; job fails on any non-PASS, including `LINEARIZABILITY_UNKNOWN` (D5). *As built (task 4.4):* job `chaos`, a matrix of 4 shards (`fail-fast: false`), each running its quarter of seeds 1–1000 of `chaos` and then of `dup-heavy` (`workflow_dispatch`: `seeds` total per profile, `profile` of the first run; `dup-heavy` is skipped when it is the chosen profile), writing a results JSON per shard and profile (uploaded always) and the job summary; failing seeds' gzipped traces, Porcupine HTML and repro files (`chaos-failures/`) are uploaded when the job fails; `raftkv-sim` exits 1 on any non-PASS and prints a separate line for `LINEARIZABILITY_UNKNOWN`. Job `determinism`: `scripts/determinism.sh` runs seeds 1–20 of `chaos` and of `dup-heavy` twice each, in separate processes, and fails on any differing trace hash. Job `selftest`: `make harness-selftest`, results file uploaded. Steps run under `bash -eo pipefail`; only `actions/checkout@v7`, `actions/setup-go@v7` and `actions/upload-artifact@v7` (each the latest major release, checked on 2026-12-08). |
| `deploy.yml` | `workflow_run` of `ci.yml` succeeded on `main` | `curl -fsS -X POST "$RENDER_DEPLOY_HOOK_URL"` (repo secret). Render auto-deploy is **disabled**, so only green commits deploy |

Protoc is **not** needed in CI: generated `*.pb.go` files are committed (decision D2), and `make proto` regenerates them locally. A CI step checks that the generated files' header version comment matches `proto/VERSION`, which catches stale codegen without installing protoc in CI. *As built (task 5.2):* `proto/raftkv/v1/raftkv.proto` (services `Raft` with one client-streaming `Stream` RPC, and `KV` with `Do` and `Status`; the messages mirror `raft.Message` field by field), generated `raftkv.pb.go` and `raftkv_grpc.pb.go`; `make proto` (`scripts/proto.sh`) refuses to run unless the installed generators match `proto/VERSION`, regenerates, and checks the headers; `make proto-check` (`scripts/check-proto.sh`) checks every generated header's `protoc-gen-go`/`protoc-gen-go-grpc` and `protoc` versions against `proto/VERSION`, and `ci.yml` runs it after `make check`. Verified in task 5.2: `make proto` on the committed files leaves them byte-identical (`shasum` before and after), and a changed version in `proto/VERSION` makes the check fail.

---

## 11. ₹0 cost table

| Service / tool | Use | Free tier limits | Card required? |
|---|---|---|---|
| GitHub (public repo) | code, issues | unlimited public repos | no |
| GitHub Actions (public repo) | CI, nightly chaos | standard runners free for public repos; 6 h max per job; artifacts kept 90 days by default | no |
| Render (free web service) | playground hosting | sleeps after 15 min idle, ~1 min cold start, 750 instance-h/month, ephemeral FS, 512 MB / 0.1 CPU (verify) | no (verify at signup; fallback below) |
| Hugging Face Spaces (fallback only) | playground hosting | free CPU tier; sleeps when idle | no (verify) |
| Docker Desktop | compose demo | free for personal/education/small business | no |
| Homebrew, Go toolchain | build | free | no |
| tectonic (chosen for LaTeX, decision D7) | local LaTeX compile | free, OSS | no |
| Porcupine, gRPC, protobuf, staticcheck | libraries/tools | OSS (MIT / Apache-2.0 / BSD-3 / MIT) | no |

---

## 12. Dependencies (all approved at pinned versions; anything not listed here still needs approval)

| Dependency | Kind | Reason | Alternative considered |
|---|---|---|---|
| `github.com/anishathalye/porcupine` (MIT), **pinned `v1.3.1`, added in task 3.4** (no transitive dependencies) | Go module, test + playground | proven linearizability checker with partitioning, timeouts and HTML visualization | writing our own WGL checker: days of work and itself a source of bugs |
| `google.golang.org/grpc` (Apache-2.0), **pinned `v1.85.0`, added in task 5.2** (latest release on 2026-12-08; transitive: `golang.org/x/net`, `golang.org/x/sys`, `golang.org/x/text`, `google.golang.org/genproto/googleapis/rpc`, at the versions in `go.sum`) | Go module | transport, see comparison below | `net/rpc` (stdlib) |
| `google.golang.org/protobuf` (BSD-3), **pinned `v1.36.12`, added in task 5.2** | Go module | message encoding for gRPC | gRPC with a custom codec (hacky, hard to defend) |
| `protoc` (`brew install protobuf`, installed by Raghav before chunk 5; **libprotoc 36.2**, which the plugins report as `v7.36.2`) + `protoc-gen-go` **`v1.36.12`** (`google.golang.org/protobuf/cmd/protoc-gen-go`) and `protoc-gen-go-grpc` **`v1.6.2`** (`google.golang.org/grpc/cmd/protoc-gen-go-grpc`), installed with `go install …@<pin>` in task 5.2 and recorded in `proto/VERSION` | dev tools, local only | codegen | `buf` (another tool to learn); hand-written descriptors (no) |
| `honnef.co/go/tools/cmd/staticcheck` (MIT), **pinned `v0.8.2` (staticcheck 2026.2.2), added in task 1.1**; verified on Go 1.27.4 | dev tool | high-signal linter, fast, few false positives | `golangci-lint`: aggregates many linters, heavier config, more noise; overkill here |
| `tectonic` (brew; decision D7) | dev tool, installed by Raghav | compile `interview-guide.tex` | Overleaf (manual upload, compile limits); MacTeX (≈5 GB) |
| Docker images `golang:<pinned>` and `gcr.io/distroless/static` (or `alpine`), **pinned by digest in task 6.7**: `golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34` (build stage) and `gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab` (runtime), the multi-arch index digests the registries served on 2026-12-08 | base images | Dockerfile | building on Render's native Go runtime (less control over the Go version) |

Everything else is the standard library: `flag` (CLI), `log/slog`, `net/http` (SSE), `hash/crc32` (Castagnoli), `crypto/rand`, `math/rand/v2`, `encoding/binary`, `encoding/json`, `embed`.

**gRPC vs net/rpc (decided: gRPC, D2).** `net/rpc` is in the standard library and needs no codegen, but it is frozen (the Go team accepts no new features). Its gob encoding is Go-only and not schema-checked, it has no per-call deadlines or `context` cancellation, no interceptors, no streaming, and no health/status conventions. gRPC gives us a `.proto` schema as a versioned wire contract, `context` deadlines on every RPC (which our retry and timeout logic needs), HTTP/2 connection multiplexing, interceptors for metrics, and the tool interviewers expect from industry. The cost is two dependencies and a codegen step, which committing the generated code keeps out of CI. The Raft core never sees protobuf types: `internal/transport` converts them, so the core stays dependency-free.

---

## 13. Risks and mitigations

| Risk | Likelihood / impact | Mitigation |
|---|---|---|
| Timebox overrun (≈45 h of work vs a 3–4 day budget) | high / high | strict chunk order (core first), cut list (§16), per-chunk elapsed-vs-estimate reported in every chunk summary, and a formal checkpoint after chunk 4 (§14) |
| Porcupine blow-up on long or highly concurrent histories | medium / medium | key partitioning, bounded runs and clients, per-check timeouts, UNKNOWN reported separately and treated as failure |
| Determinism leaks (map order, unstable sort, hidden goroutine) | medium / high (irreproducible seeds) | purity checker, `TestDeterminism` on every push, cross-process check nightly |
| Flaky real-transport tests (timing on CI runners) | medium / medium | assert eventual outcomes with generous deadlines; keep timing-sensitive logic in sim tests only |
| Render free-tier limits (sleep, 0.1 CPU, restarts, possible card requirement) | medium / medium | design within budget (§9.6), README cold-start note, HF Spaces fallback with the same Dockerfile |
| Harness finds a deep bug late (e.g. in snapshots) | medium / high | snapshot chaos profile with tiny thresholds as soon as snapshots land; mutation tests confirm the harness works |
| Playground memory growth without snapshots | medium / medium | snapshots (chunk 7); periodic auto-reset fallback if they are cut (§9.1, §16) |
| macOS fsync makes write numbers look poor | high / low | report honestly with the caveat; also show the fsync-off comparison clearly labelled; group commit is the real lever |
| Benchmark noise on a laptop (thermal, background apps) | high / medium | 3 reps, median, all reps recorded; manual step: plugged in, apps closed |
| Generated proto drift | low / low | committed code + version-header check |
| Interview risk: can't explain a component | medium / high | every decision cited in PLAN.md; interview guide written from the code at the end |
| 8 GB RAM machine running 5 nodes + Docker | low / medium | WAL segments 64 MB, small snapshots; Docker demo uses small resource limits |

---

## 14. Roadmap

Every task lists its commit message, acceptance criteria and checks. "check" = `make check` (defined in CLAUDE.md) and must be green after each task. Estimates are for implementation work, not calendar time.

### Chunk 0: Planning (≈1 h, done)
- **0.1** `docs: add project plan and contributor guide`. Accept: `docs/PLAN.md` and `CLAUDE.md` exist. Checks: files present; no AI-authorship text.
- *Manual steps for Raghav:* create the public GitHub repo `raghavsingla2007/raft-kv` (no README/license/gitignore, to avoid a conflicting first commit); `git remote add origin …`; run `bash /tmp/commit-chunk-0.sh`; push; answer the decisions listed in the chunk-0 summary.

### Chunk 1: Planning fixes, scaffolding, simulator skeleton, leader election (≈7 h)
- **1.0** `docs: refine plan after review`. Decisions D1–D9 recorded; simulated disk latency (§4.2, §4.6, §7.2, §7.3, P20); invariants on externally visible state (§7.5); stale sessions (§5.2, P21); pure client state machine (§5.5, §7.2); no pipelining in the core path (§4.5); real-server timing (§4.5, §8); Go-based purity checker (§4.1); determinism scope (§7.2); Porcupine unknown ops (§7.4); playground memory (§9.1, §16); this re-chunked roadmap; CLAUDE.md summary format. Accept: PLAN.md and CLAUDE.md consistent; no AI-authorship text. Checks: files present.
- **1.1** `build: initialize go module, Makefile and check script`. go.mod (`go 1.27`), LICENSE (MIT), `.gitignore`, `Makefile` (`check`, `test`, `chaos-smoke`, `chaos`, `lint`, `purity`, `test-count`), `scripts/check.sh` (explicit `SKIP` lines for steps that don't apply yet; checks the pinned staticcheck version), purity checker `scripts/purity` with its own tests (§4.1), `scripts/testcount`. Accept: `make check` green on the empty module. Checks: check.
- **1.2** `ci: add workflow running the check suite`. Accept: `ci.yml` valid; same steps as `make check`; only official `actions/*`; staticcheck installed with `go install` at the §12 pin. Checks: check (+ green on GitHub after push).
- **1.3** `feat(raft): add core types, Node skeleton and Ready/Advance contract`. Accept: `Tick/Step/Propose/Ready/Advance/Status` compile; one Ready outstanding at a time (§4.2); purity checker passes. Checks: check.
- **1.4** `feat(storage): add Storage interface and MemStorage with crash model`. Accept: pending/durable layers with sync completion as a separate call (§4.6); unit tests for both crash modes, including "crash between Save and sync completion loses the pending writes". Checks: check.
- **1.5** `feat(sim): add event loop, virtual clock, SimNet and seeded RNG`. Accept: single goroutine; heap ordered by (time, seq); sync-complete events; directed link matrix; delay/loss/dup; one PCG master RNG; trace hasher. Checks: check.
- **1.6** `feat(raft): implement leader election with randomized timeouts`. Accept: §5.2 / §5.4.1 rules; unit tests for vote granting, up-to-date check, step-down on higher term, timer reset rules (P4, P5, P6, P11, P13). Checks: check.
- **1.7** `test(sim): add election scenarios, election-safety invariant and determinism test`. Accept: a leader is elected in all of 200 seeds (per profile); isolate leader → new leader; Election Safety checked after every step; `TestDeterminism` passes for 20 seeds × 2 profiles. Also lands the §7.5 vote-uniqueness check (on sent `MsgVoteResp{granted}`, live in every run) and term monotonicity (within a lifetime live; the across-restart check is implemented and unit-tested, and runs live once 2.6 adds restarts). Checks: check.
- *Manual:* push and confirm Actions runs.

### Chunk 2: Log replication, commit, apply, persistence, invariants, crash/restart in sim (≈5 h)
- **2.1** `feat(raft): replicate log entries with AppendEntries consistency check`. Accept: §5.3 rules; one batch in flight per follower, next batch on success or heartbeat (§4.5, no pipelining); no truncation on match (P8); heartbeats share the path (P12). Checks: check.
- **2.2** `feat(raft): add conflict term/index fast backup`. Accept: unit tests for too-short logs, conflicting terms, leader with/without conflictTerm. Checks: check.
- **2.3** `feat(raft): commit only current-term entries and emit committed entries in order`. Accept: §5.4.2; leader no-op; self-counting only after persistence; `TestFigure8` (P3); follower min rule (P9). Checks: check.
- **2.4** `feat(raft): enforce persistence ordering through Ready`. Accept: the sim driver releases messages only at sync completion and a contract test asserts no message leaves while its Ready is pending (P20); P1/P2 unit tests. Checks: check.
- **2.5** `test(sim): check Figure 3 safety invariants after every step`. Accept: the remaining §7.5 invariants implemented (Election Safety, vote uniqueness and term monotonicity landed in 1.7), with a unit test per invariant using a hand-built violating state. Checks: check.
- **2.6** `feat(sim): add crash and restart with durable state`. Accept: the sim calls the term-monotonicity restart check (`OnRestart`); crash/restart scenarios, including crashes between `Save` and sync completion in both crash modes, pass all invariants over 200 seeds; stale-reply tests (P7). Checks: check.
  - *As built:* `TestCrashRestart_Scenarios` runs 200 seeds × (calm, lossy). A test driver proposes a raw command to the current leader every 10 ms from 0.5 s to 6 s; from 1 s to 6 s a nemesis acts every 150–400 ms: it picks the leader (half the time) or a random live node, a random crash mode, and crashes it either at once or at the first moment it has a sync in progress (polling every 0.5 ms, at most 100 ms); the node restarts after 20–500 ms; at most two nodes are down at once. Then every node is restarted and the run must settle within 20 s: a leader has committed its whole log and every node applied it (otherwise `LIVENESS_FAILURE`), replicas converge, and every accepted proposal is either applied at the `(index, term)` its leader returned or reported lost with a later-term leader in place. A lost proposal's index may end up holding an entry of an *older* term (a later leader can commit an uncommitted earlier-term entry with its no-op); `TestCommit_DeposedLeadersProposalMayBeReplacedByAnOlderTermEntry` scripts it, and seed `lost-proposal-older-term` replays such a run (re-pinned in 3.0b, see §4.5). `TestDeterminism` covers this scenario too (20 seeds × 2 profiles).

### Chunk 3: KV, sessions, client state machine, sim clients, Porcupine (≈3.5 h)
- **3.1** `feat(kv): add state machine with Get/Put/Delete and session dedup`. Accept: deterministic codec; dedup tests (`Seq == LastSeq` → cached result; `Seq < LastSeq` → `ErrStale`, not executed, P21). Checks: check.
- **3.2** `feat(client): add retry and leader-redirect logic over a transport interface`. Accept: the logic lives in the pure state machine `internal/client/clientsm` (§5.5), covered by the purity checker; scripted-input tests for redirect, backoff, same-seq retry and deadline → `Unknown`. Checks: check.
- **3.3** `feat(sim): add simulated clients and history recording`. Accept: sim clients drive `clientsm` from the event loop; unknown Gets dropped, unknown Put/Delete recorded with return = +∞ (§7.4). Checks: check.
- **3.4** `build(deps): add porcupine`, then `feat(lincheck): add partitioned KV model with timeout classification`. Accept: a known-bad history → violation; a known-good one → OK; unknown writes accept any output; tiny timeout → UNKNOWN (not pass). Checks: check. *(May be split into two commits.)*

### Chunk 4: Fault injection, chaos smoke, mutation self-test, nightly, 1,000 seeds (≈4 h)
- **4.1** `feat(sim): add nemesis with crashes, partitions and network faults`. Accept: all faults in §7.3 (including disk weather and a duplicate-heavy profile); heal/settle phases; result categories; one-line repro with commit and Go version; `cmd/raftkv-sim`. Checks: check.
- **4.2** `test(sim): add chaos smoke run to the check suite`. Accept: 50 seeds pass, runtime measured and written into §7.8. Checks: check.
- **4.3** `test(sim): add raftbugs mutation knobs and harness self-test`. Accept: every knob in §7.6, plus sim `fsync=off`, is caught within the configured seeds. Checks: check + `go test -tags raftbugs ./internal/sim/...`.
- **4.4** `ci: add nightly 1000-seed chaos workflow with failure artifacts`. Accept: fails on any non-PASS including UNKNOWN (D5). Checks: check.
- **4.5** run `make chaos SEEDS=1000` locally; every bug found → `fix(raft|kv|sim): <root cause>` + `TestRegression_<Name>`. Accept: 1,000/1,000 PASS, 0 UNKNOWN; result file saved. Checks: check.
  - *As built:* fix commits `fix(raft): ignore append rejects that do not answer the current probe` (`kind=impl`, after 4.3, where it was found) and `fix(sim): compare a vote grant with the voter's log when it granted` (`kind=oracle`); both regression tests fail with "seed stale: re-pin" if their seed stops producing its case, and so does `lost-proposal-older-term` now. Results committed as `test(sim): record 1000-seed chaos and harness self-test results` (§7.3, §7.6).
- **Checkpoint after chunk 4:** compare the time actually spent on chunks 1–4 with their estimates (≈19.5 h). If behind, apply the cut list (§16) from the top until the remaining estimate fits the remaining budget, and record the cuts here.

### Chunk 5: Review fixes, file WAL, gRPC transport, server, client, CLI, real-cluster tests, 10,000 seeds (≈7 h)
*Re-numbered at the start of chunk 5 (old 4.1 + old 5.1–5.6 plus review fixes); the ≈7 h estimate is the plan-time one, made before tasks 5.0a, 5.0b, 5.5, 5.8(e) and 5.9 were added.*
- **5.0a** `test(sim): split vote up-to-date check and report end-to-end detection`. Accept: `VoteUpToDate` is its own check, `PersistenceOrdering` keeps only durability before send; the self-test runs every knob with all checks and end-to-end only and reports both columns (§7.6). Checks: check.
- **5.0b** `build: record source tree hash in results files`. Accept: every results file records `source_tree` (the git tree of the working tree with `bench/results/` left out, built in a temporary index); `make verify-results FILE=…` finds the commit(s) with that tree and fails if none; CLAUDE.md honesty rule. Checks: check.
- **5.1** `feat(storage): add file-backed WAL with CRC32C records and torn-write recovery`. Accept: one Storage conformance suite run against MemStorage and the WAL; every-offset truncation of the last record returns exactly the fully written prefix; mid-log bit-flip → corruption error, refuse to start (P19); dir fsync on segment create; fault-injecting file layer (short writes, write errors, fsync errors); an fsync error is fatal (fsyncgate); `SnapshotMarker` reserved. Checks: check.
- **5.2** `build(deps): add grpc and protobuf with generated raftkv service`. Accept: pinned generators; generated code committed; `make proto` regenerates byte-identical files; CI checks the generated headers against `proto/VERSION`. Checks: check.
- **5.3** `feat(transport): add gRPC peer transport with raft message conversion`. Accept: round-trip conversion tests for every message type; the core never sees proto types; sending never blocks the Ready loop (one sender goroutine per peer, bounded queue that drops when full, reconnect with backoff); unary vs stream compared in §5.6. Checks: check.
- **5.4** `feat(server): add server driver with Ready loop, WAL and request waiters`. Accept: one goroutine owns `raft.Node`, a `time.Ticker` drives `Tick`; persist (skipped when nothing to persist) → send → apply → `Advance`; proposals and messages over channels; waiters keyed by (index, term) (P15), failed on leadership loss or term change; server-side deadlines; Gets through the log; tests under `-race`. Checks: check.
- **5.5** `feat(client): add gRPC client library around the client state machine`. Accept: goroutine/gRPC driver of `clientsm`; client ID from `crypto/rand`. Checks: check.
- **5.6** `feat(cmd): add raftkv-server binary`. Accept: flags for id, peers, data dir, listen address, tick, election ticks (default 15, D9), heartbeat ticks, fsync (help says UNSAFE when false); graceful shutdown on SIGTERM; a Status RPC. Checks: check.
- **5.7** `feat(cmd): add raftkv CLI with put, get, delete and status`. Accept: status shows role, term, leader, commit and applied index; clear errors when no leader is reachable. Checks: check.
- **5.8** `test(server): add 3-node localhost integration tests with linearizability check`. Accept: 3 nodes over real gRPC on ephemeral localhost ports, eventual outcomes with generous deadlines only: write then read; kill the leader → a write succeeds; restart from the same data dir → data intact and caught up; whole-cluster restart keeps every acknowledged write; `TestRealCluster_Linearizable` (concurrent clients for about 10 s while nodes are killed and restarted; history with monotonic wall-clock times and §7.4 unknowns; Porcupine OK, never UNKNOWN). Checks: check.
- **5.9** `test(sim): record chaos and self-test results`. Accept: `make chaos SEEDS=10000` for `chaos` and `dup-heavy` and `make harness-selftest` rerun from scratch; every non-PASS handled under the CLAUDE.md rules, then a full rerun; results files committed and passing `make verify-results` against the chunk's final commit. Checks: check.
- *Manual:* Raghav installs `protoc` (`brew install protobuf`) before this chunk.

### Chunk 6: Storm fix, benchmarks, failover, pipelining decision, ReadIndex, docker demo (≈7.5 h plan-time estimate)
*Re-numbered at the start of chunk 6 (task list given with the chunk): the storm investigation is added as 6.0, the benchmark client and results writer are one task, pipelining is decided from measurements, and ReadIndex is **required** (no longer optional).*
- **6.0** `fix(raft): resend at most once per rejected probe`. Trace the chunk-5 end-to-end `FsyncOff` storm; cap reject-triggered resends at one per probe (§4.5); unit tests (N duplicated rejects → one resend; a reject of an older probe → none; no amplification for any message type); the self-test reports event-budget stops in a separate storm column (§7.6). Checks: check.
- **6.1** `feat(bench): add closed-loop benchmark client and results writer`. Accept: `cmd/raftkv-bench`, one session per client, every latency sample kept, exact percentiles; results JSON of §8 with host noise data (load average at start and end, swap used, free memory, Docker/VM running, RSS of every server process at the end) and `elections_during_run`; a `noisy` flag with reasons (§8). Checks: check.
- **6.2** `perf: add bench script for a 5-process localhost cluster`. Accept: `scripts/bench.sh`, `make bench`; 10 s warmup, 30 s measurement, 3 reps, median rep reported, all reps kept; workloads write, read-log, mixed (read-index after 6.5); C ∈ {1, 8, 32, 64}; fsync OFF only for write at C=32, labelled UNSAFE. Checks: check.
- **6.3a** `fix(client): cap the backoff shift so long failure runs cannot overflow it` (found while building 6.3, committed before it; §5.5). Checks: check.
- **6.3** `perf: add failover measurement for real cluster and simulator`. Accept: `make failover TRIALS=30` (§8 definition: election_ms, failover_ms, median/p90/max, all samples, elections per trial) and `make sim-failover SEEDS=10000` (virtual time, labelled "simulated; no fsync/CPU cost"). Checks: check.
- **6.4** `docs: record the pipelining decision`. Measure how much of the write latency is follower round trips versus fsync; implement `MaxInflightMsgs` (with 10,000-seed chaos and a self-test under pipelining) only if it could plausibly help, otherwise record the measured reasoning (§4.5). *Done:* fsync is ≈94% of the write latency at C=1 and ≈89% at C=32, so pipelining was not implemented (§4.5). Checks: check.
- **6.5** `feat(raft): add ReadIndex for linearizable reads without log writes`. Accept: §5.3 rules (no-op committed in the current term, P17; heartbeat-quorum confirmation tied to the read request ID; wait for `lastApplied ≥ readIndex`); followers forward or redirect (choice justified in §5.3); raftbugs knobs `ReadIndexBeforeNoop` (P17) and `StaleLocalRead` on the ReadIndex path (P16); sim read mode per profile (log vs readindex), 10,000-seed chaos for both profiles in both read modes and a self-test with the new knobs; server and CLI flag; real-cluster linearizability test in both read modes. Checks: check.
- **6.6** `perf: benchmark ReadIndex reads against log reads`. Accept: `read-index` workload in `make bench`, same methodology. Checks: check.
- **6.7** `build: add Dockerfile and 5-node docker compose cluster`. Accept: multi-stage Dockerfile with base images pinned by digest; named volumes; healthchecks using the CLI `status`; Docker runs are demos, never benchmarks. Checks: check + `docker compose config`.
  - *As built:* `deploy/Dockerfile` (multi-stage: a static `CGO_ENABLED=0` build of `raftkv-server` and the `raftkv` CLI on the pinned `golang` image, copied onto the pinned distroless `static` image, no shell, user 65532, `/data` owned by it so a named volume starts with the right owner; `ENTRYPOINT raftkv-server`); `.dockerignore` (sources only); `deploy/docker-compose.yml` (project `raftkv`, services `n1`–`n5` on one network, the image built once by `n1` and used by the others with `pull_policy: never` (five services building one tag at once raced in the classic builder, "image already exists", found by running the demo), each with `-peers 1=n1:7000,…`, its WAL in the named volume `n<i>-data` with fsync on, the port published as `127.0.0.1:700<i>` for the host CLI, a healthcheck running `raftkv -servers <i>=127.0.0.1:7000 status <i>` inside the container every 2 s, and limits of 0.5 CPU and 256 MB per node, §13). `ci.yml` now also runs `docker compose … config --quiet` and `docker build -f deploy/Dockerfile .` (no push). Docker runs are **demos, never benchmarks**: no Docker timing goes into a results file.
- **6.8** `feat(deploy): add kill-leader demo script`. Accept: shows the leader, kills it, shows the new leader and term, a successful write, restarts the old node and shows it catching up; optionally a partition-leader demo. Checks: check.
  - *As built:* `deploy/kill-leader.sh` brings the cluster up (`docker compose up -d --build --wait`, i.e. until every healthcheck passes), writes a key, shows every node's status (the `raftkv` CLI built on the host, against the published ports), finds the leader and its term, `docker compose kill`s its container (SIGKILL), waits for a leader of a higher term and prints it with its term, writes and reads back both keys, then `docker compose start`s the old node and waits until it has applied the leader's commit index (from its volume plus catch-up). `deploy/partition-leader.sh` disconnects the leader's container from the network: inside it (`docker exec`, since its published port is gone) the old leader's own status still says leader, and a write sent only to it gets no acknowledgment within 3 s; the other four elect a leader of a higher term and accept a write; after `docker network connect` the old leader steps down to follower in the new term and catches up, and the write it was sent is not found. `deploy/lib.sh` holds the shared helpers. Timings these scripts print are demo output, never benchmarks.
- **6.9** `docs: record benchmark, failover, chaos and self-test results`. *As built:* on the tree of the chunk-6 final commit, in this order (simulator runs first, so their CPU load is gone before the benchmarks' preflight): `make chaos SEEDS=10000` for the four generic profiles, `make harness-selftest`, `make sim-failover SEEDS=10000`, `make bench` (16 files with fsync on plus the UNSAFE write at C=32), `make failover TRIALS=30`; Docker is used only afterwards, for the demos. *(What happened:* Docker Desktop is not installed on this machine (`open -a Docker` found no app), so the demos ran on the colima VM's Docker daemon, which had been running throughout, also during the benchmarks (one of the `noisy` reasons). The first complete results run was followed by the demos, which found the compose build race of task 6.7; after the fix, every results file was produced again from scratch on the corrected final tree, with no demo containers running.) Every new file is checked with `make verify-results` in the replay clone; `bench/results/SUMMARY.md` is regenerated from the files, states every `noisy` flag with its reasons, and repeats the task-6.4 fsync comparison and the read-log vs read-index comparison from the committed files. Accept: every results file of the chunk committed, each passing `make verify-results` against the chunk's final commit; `bench/results/SUMMARY.md` updated; noisy results flagged. Checks: check.
- *Manual:* for benchmarks, laptop plugged in, heavy apps closed, no VM running, swap low.

### Chunk 7: Transport and process fixes, snapshots and log compaction (≈3.5 h plan-time estimate for the snapshot tasks; the fixes 7.0a–7.0d and the reruns of 7.5 were added with the chunk)
*Re-numbered at the start of chunk 7 (task list given with the chunk): four fixes from the chunk-6 results come first (7.0a–7.0d), the old 7.1–7.4 become 7.1–7.4 with more specific acceptance criteria, every profile is rerun at 10,000 seeds (7.5), and leader fsync overlap (7.6) is optional, only if 7.0–7.5 finish with no open problems.*
- **7.0a** `fix(transport): align gRPC keepalive client and server policies`. Accept: a server `KeepaliveEnforcementPolicy` compatible with the client's ping interval (and `PermitWithoutStream`); regression test: two transports idle longer than the ping interval, then a vote and an append still go through, with no `too_many_pings` GoAway in the logs (§5.6). Checks: check.
- **7.0b** `fix(transport): cap reconnect backoff below the election timeout`. Accept: gRPC connect backoff (base, max, jitter) set so that a restarted peer is reachable within a fraction of the minimum election timeout; test: restart a follower in a 3-node real cluster and count the term rise over the following 5 s, before vs after; a "term inflation after restart" metric (terms gained per trial) in the failover results (§5.6, §8). Checks: check.
- **7.0c** `feat(server): report heartbeat gaps, fsync latency, drops and campaigns` (the evidence pointed at host pressure, not at drops; it would have been `fix(transport): never drop heartbeats behind a full send queue` otherwise, see §5.6). Accept: instrumentation in the results files and the server's status (per-peer queue drops by message type, the largest heartbeat gap each follower saw, fsync latency p50/p99/max, elections with the node that timed out); a short scratch write load at C=64 explains the elections; a priority lane (or coalesced appends) for liveness messages, unit-tested, if drops behind data are the cause (§5.6, §8). Checks: check.
- **7.0d** `test: kill child server processes when tests or benchmarks exit`. Accept: process groups, `t.Cleanup` and signal handling; children also exit when their parent dies (parent-death pipe); regression test: a test that panics mid-run leaves no raftkv process behind; benchmark and failover runs delete their temporary data directories on every exit path; `raftkv-bench -data-dir` creates a missing directory (§8). Checks: check.
- **7.1** `feat(kv): add deterministic snapshot codec including session table`. Accept: sorted KV plus the sorted session table with a CRC; round trip; byte-identical across replicas (P14); the decoder fuzzed (seed corpus in `make check`). Checks: check.
- **7.2** `feat(raft): add log compaction and InstallSnapshot`. Accept: Fig. 13 incl. rule 6 suffix retention; snapshots at or below commitIndex ignored (P18); snapshot index/term in every log lookup and in fast backup; every §7.5 invariant snapshot-aware (Leader Append-Only, Log Matching, Leader Completeness with a compacted prefix covered by the snapshot, apply order across a restore); MemStorage crash model with snapshots; raftbugs knobs `SnapshotWithoutSessions` (P14) and `InstallOlderSnapshot` (P18). Checks: check.
- **7.2a** `fix(raft): count persisted entries an installed snapshot covers as stable` *(found by chaos while building 7.3, committed before it; §6)*. Accept: a scripted regression test of the interleaving; the chaos seed (`testdata/seeds/stable-index-across-snapshot-install.txt`, `kind=impl`) and its `TestRegression_StableIndexAcrossSnapshotInstall` join task 7.3, which adds the `snapshot` profile the seed names. Checks: check.
- **7.3** `test(sim): add snapshot-heavy chaos profiles`. Accept: `snapshot` (threshold 20–50; lagging followers catch up via InstallSnapshot) and `snapshot-readindex`; InstallSnapshots per run reported (median/max). Checks: check.
- **7.4** `feat(storage): persist snapshots atomically and compact WAL segments`. Accept: snapshot files written tmp → fsync → rename → dir fsync; WAL segment compaction; recovery from snapshot plus WAL; crash tests at every step between rename and segment deletion; gRPC max message size explicit for `MsgSnap`, with a clear error above it; real-cluster tests (a lagging follower catches up via InstallSnapshot over gRPC; a whole-cluster restart from snapshot plus WAL; `TestRealCluster_Linearizable` with a tiny snapshot threshold); a memory-bound test (a sustained write load keeps the in-memory log length and the memory bounded). Checks: check.
- **7.5** `test(sim): record chaos and self-test results with snapshots`. Accept: 10,000 seeds on every profile (`chaos`, `dup-heavy`, both readindex variants, `snapshot`, `snapshot-readindex`) and the self-test with the new knobs (both columns); any non-PASS handled under the CLAUDE.md rules, then a full rerun; every file passes `make verify-results` against the chunk's final commit. Checks: check.
- **7.6** *(optional, only if 7.0–7.5 finished with no open problems)* `perf(raft): overlap leader fsync with replication`. Accept: [Thesis] §10.2.1: the leader sends `MsgApp` for new entries before its own fsync completes and counts itself only once its persistence is done; the PersistenceOrdering check and P20 allow exactly this case, and a knob proving that a leader counting itself before its own sync is caught; 10,000 seeds on every profile plus the self-test rerun; an A/B write benchmark at C=1 and C=32 (off vs on, interleaved reps, same session) committed as labelled A/B results; off by default behind a flag if it does not help. Checks: check.
- *Manual:* none beyond committing and pushing; no Docker (colima stays stopped) and no benchmark reruns apart from the 7.6 A/B runs (chunk 9 reruns them).

### Chunk 8: Playground (≈6 h)
- **8.1** `feat(playground): add real-time stepper over the simulated cluster`. Accept: snapshots enabled with a small threshold (§9.1); if chunk 7 was cut, the periodic auto-reset instead. Checks: check.
- **8.2** `feat(playground): add HTTP API, SSE stream and rate limits`. Accept: handler tests for clamping, limits, connection caps. Checks: check.
- **8.3** `feat(playground): add windowed linearizability checking`. Accept: fresh namespace per window; skipped/unknown counted; a bug knob produces a violation. Checks: check.
- **8.4** `feat(web): add embedded playground UI`. Checks: check + manual smoke via `make playground`.
- **8.5** `build: add Render blueprint and playground Docker target`. Checks: check.
- **8.6** `ci: deploy playground to Render via deploy hook after green CI`. Checks: check.
- **8.7** `test(playground): add soak test`. Accept: 1 h local soak; RSS recorded. Checks: check.
- *Manual:* Render account (GitHub sign-in), new Web Service from the repo (Docker, free type, auto-deploy **off**), copy the Deploy Hook URL into GitHub secret `RENDER_DEPLOY_HOOK_URL`, verify no card was requested, push.

### Chunk 9: Final benchmarks and deliverables (≈5 h)
- **9.1** `perf: rerun benchmarks on the final build`. Accept: every §15 number regenerated from the final commit; results files committed.
- **9.2** `docs: write README with architecture and measured results`.
- **9.3** `docs: add LaTeX interview guide`. Content: design decisions, invariants, safety arguments, likely questions with answers, failure modes found and fixed (from regression tests).
- **9.4** `docs: add resume bullets linked to reproducing commands`.
- *Manual:* install tectonic (`brew install tectonic`, D7); compile; copy bullets into the resume.

**Total (chunks 1–9): ≈48.5 h including the optional tasks 6.5–6.7 (≈45 h without them).** All figures are plan-time estimates. Against a 3–4 day budget that requires 11–12 focused hours a day, so the chunk-4 checkpoint and the cut list matter. Every chunk summary reports elapsed time against its estimate.

---

## 15. Numbers we will claim (values filled only from real runs)

**Verifiable results (task 5.0b).** Every results file records `source.source_tree`: the git tree hash of the working tree the result was produced from, as it would be committed (tracked and untracked files, `.gitignore` applied) with `bench/results/` left out. `internal/bench.SourceTree` builds it in a temporary index with a temporary object directory (the repository's objects as an alternate), so computing it changes nothing in the repository. Because results live in `bench/results/`, the commit that adds a results file has exactly the recorded tree once that directory is left out, even when the run was made on an uncommitted tree. `make verify-results FILE=<file>` (`scripts/verify-results`) prints every commit reachable from a ref or HEAD whose tree, with `bench/results/` left out the same way, equals `source_tree`, and fails if there is none. This replaces "commit + dirty flag" as the reference (a dirty commit pinned nothing); commit and dirty flag stay as extra information. **Every number in the README or on the resume must come from a results file that passes `make verify-results`** (CLAUDE.md). Results files written before chunk 5 have no `source_tree` and fail it; the chunk-5 rerun (task 5.9) replaces them.

| Metric | Command | Output file |
|---|---|---|
| Write throughput (ops/s), fsync on, C=32 | `make bench WORKLOAD=write CLIENTS=32` | `bench/results/<date>-write-c32-fsyncon.json` |
| Write p50 / p99 latency, elections during the run | same | same |
| Read (log) throughput, p50 / p99 | `make bench WORKLOAD=read-log CLIENTS=32` | `bench/results/<date>-read-log-c32-fsyncon.json` |
| Read (ReadIndex) throughput, p50 / p99 (task 6.5) | `make bench WORKLOAD=read-index CLIENTS=32` | `bench/results/<date>-read-index-c32-fsyncon.json` |
| Failover (real), median / p90 / max, elections per trial, N=30, `ElectionTicks` recorded | `make failover TRIALS=30` | `bench/results/<date>-failover.json` |
| Failover (sim), median / p99 over 10,000 seeds, labelled "simulated; no fsync/CPU cost" | `make sim-failover SEEDS=10000` | `bench/results/<date>-sim-failover.json` |
| Chaos seeds passed / run (by category), **10,000 seeds per profile** (chunk 5; chunk 4 ran 1,000) | `make chaos SEEDS=10000 PROFILE=chaos` | `bench/results/<date>-chaos-chaos.json` |
| Chaos seeds passed / run (by category) on the duplicate-heavy profile, 10,000 seeds | `make chaos SEEDS=10000 PROFILE=dup-heavy` | `bench/results/<date>-chaos-dup-heavy.json` |
| Chaos seeds passed / run (by category) with Gets by ReadIndex, 10,000 seeds per profile (task 6.5) | `make chaos SEEDS=10000 PROFILE=chaos-readindex`, `make chaos SEEDS=10000 PROFILE=dup-heavy-readindex` | `bench/results/<date>-chaos-chaos-readindex.json`, `bench/results/<date>-chaos-dup-heavy-readindex.json` |
| Snapshot chaos seeds passed (by category) and InstallSnapshots per run, 10,000 seeds per profile (task 7.5) | `make chaos SEEDS=10000 PROFILE=snapshot`, `make chaos SEEDS=10000 PROFILE=snapshot-readindex` | `bench/results/<date>-chaos-snapshot.json`, `bench/results/<date>-chaos-snapshot-readindex.json` |
| Mutation bugs caught / injected: "N of M injected bugs caught by the generic chaos profile" with all checks, and separately end-to-end only (invariants + Porcupine, without the driver-level `PersistenceOrdering`/`VoteUpToDate`) (seeds 1–50; detection rate and catching category per knob, profile and column, §7.6) | `make harness-selftest` | `bench/results/<date>-selftest.json` |
| Bugs found by chaos and fixed (**`kind=impl` only**: bugs in raft/kv/client/storage code) | `grep -l '^kind=impl$' testdata/seeds/*.txt \| wc -l` | `testdata/seeds/*.txt` |
| Test/checker (oracle) bugs found by chaos, reported separately and never added to the row above | `grep -l '^kind=oracle$' testdata/seeds/*.txt \| wc -l` | `testdata/seeds/*.txt` |
| Test count (top-level tests and subtests separately, from `go test -json`) | `make test-count` | `bench/results/<date>-testcount.txt` |

---

## 16. Cut list (drop in this order)

1. Pipelining (task 6.4, decided by measurement): the single-batch replication path stays.
2. *(Removed in chunk 6: ReadIndex, tasks 6.5–6.6, is required and no longer on the cut list.)*
3. Playground extras: "export repro" button, arrow animation and custom link editor (presets only).
4. Sim failover distribution (keep the real-cluster failover).
5. Benchmark concurrency sweep (keep C=32 only) and the mixed workload.
6. Docker compose demo (the local `scripts/cluster.sh` covers the demo).
7. WAL segment rotation (single file, rewritten on compaction).
8. Playground windowed Porcupine (show invariants only), **last**, since the honest badge is a headline feature.

**Snapshots (chunk 7) are not on the list by themselves.** They can be cut only together with switching the playground to the automatic periodic reset (§9.1), because without snapshots or the reset the playground's log grows by ≈2.6 M entries/day. Cutting them also drops the snapshot rows of §15 and P14/P18 coverage, which must be stated in the README.

Never cut: Fig. 2 correctness, persistence ordering, invariants, Porcupine in chaos, determinism test, honest result labelling.

---

## 17. Future work

- Membership changes (single-server changes, [Thesis] §4) with chaos coverage.
- Leader parallel fsync ([Thesis] §10.2.1) and batching tuned per load: the measured lever for write latency (task 6.4, §4.5).
- Append pipelining (`MaxInflightMsgs`): not done; task 6.4 measured fsync as about 90% of the write latency, which pipelining cannot hide (§4.5).
- Chunked InstallSnapshot and streaming snapshot transfer.
- PreVote and CheckQuorum ([Thesis] §9.6) to stop partitioned nodes from disrupting the cluster; the chaos harness can measure the effect (term inflation).
- Session expiry driven by the log.
- Multi-Raft sharding with a placement driver.
- Leases with explicit clock-drift bounds, tested with skew in the simulator.
- Jepsen-style tests against the real binaries (process pauses with SIGSTOP, iptables partitions in Linux containers).
