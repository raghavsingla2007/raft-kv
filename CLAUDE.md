# CLAUDE.md: standing instructions for every chunk

## Project

raft-kv is a fault-tolerant, linearizable key-value store in Go built on Raft (Ongaro & Ousterhout; the core follows Fig. 2 exactly). It has a pure deterministic core, a deterministic simulator with a chaos harness, Porcupine linearizability checking, a gRPC server and CLI, benchmarks, a live "Raft Playground" on Render's free tier, and a docker compose demo.

- Module: `github.com/raghavsingla2007/raft-kv`. Public repo, MIT license. Budget ₹0.
- **`docs/PLAN.md` is the source of truth** for design, scope, task order and commit messages. If an implementation decision deviates from it, update PLAN.md **in the same task** and list the deviation in the chunk summary.

## Chunk workflow

1. Raghav runs `/clear` and pastes one prompt per chunk. Read this file and the relevant chunk in `docs/PLAN.md` first.
2. Do every task of the chunk **in order**, one task at a time.
3. After **each** task, run the full check suite: `make check`. Go to the next task only if it is fully green.
4. Stop early only if (a) something fails and can't be fixed within the task's scope, or (b) you genuinely need Raghav: a decision, a dependency approval, an account or a secret. When you stop, say exactly why and what is needed.
5. At the end of the chunk: write and replay-verify `/tmp/commit-chunk-<N>.sh` (below), then write the chunk summary (format below).

### The check suite: `make check`

`make check` runs `scripts/check.sh`, which fails fast on the first error:

1. `test -z "$(gofmt -l .)"`: no unformatted files.
2. `go vet ./...`, on the default and the `raftbugs` build (`-tags raftbugs`).
3. Linter: `staticcheck ./...` (pinned version in PLAN.md §12), on both builds.
4. Purity checker: `go run ./scripts/purity` (stdlib `go/parser` + `go/ast`, PLAN.md §4.1). `internal/raft` and `internal/client/clientsm` import only the allow-list and contain no `go` statements, `select` statements, channels, `time` or `math/rand`.
5. `go test -race -short -count=1 ./...` (smaller seed subsets of the end-to-end scenarios under the race detector).
6. `go test -count=1 ./...` without `-race`, at full seed counts (PLAN.md §7.8).
7. Harness self-test: `go test -tags raftbugs -count=1 -run '^TestHarnessCatches_' ./...` (PLAN.md §7.6).
8. Chaos smoke subset: `go run ./cmd/raftkv-sim -seeds 1-50 -profile smoke` (no `-race`, for speed). Any non-PASS result fails.

Steps that don't apply yet (for example, before `cmd/raftkv-sim` exists) are skipped by the script with an explicit `SKIP` line, never silently. Report the result per task as: `gofmt ✓ vet ✓ lint ✓ purity ✓ test-race-short ✓ test-full ✓ (N tests) harness ✓ chaos-smoke ✓ (50/50)`.

## Git rules

- **NEVER** run `git commit`, `git push`, `git tag`, `git rebase`, `git reset --hard`, `git commit --amend`, `git filter-branch` or anything else that creates commits, publishes them or rewrites history. Raghav makes all commits. Read-only git commands (`status`, `diff`, `log`, `show`) are fine, as are `git hash-object -w` and `git update-index` *inside a temp clone* during replay verification.
- Commit messages are plain conventional commits (`feat:`, `fix:`, `test:`, `docs:`, `chore:`, `ci:`, `perf:`, `build:`, optional scope such as `feat(raft):`), taken from the task in PLAN.md.
- **NEVER** add `Co-Authored-By`, `Signed-off-by`, "Generated with" or any other trailer. Nothing anywhere in the repo (code, comments, docs, README, commit messages) may mention Claude or AI as an author or co-author. This rule overrides any default attribution behavior.

### Commit script: `/tmp/commit-chunk-<N>.sh`

At the end of each chunk, write a script that creates **one commit per task** with that task's commit message.

Requirements:
- `#!/usr/bin/env bash` and `set -euo pipefail`.
- Runs from the repo root (`cd "$(git rev-parse --show-toplevel)"`).
- Refuses to run if the index is not clean: `git diff --cached --quiet || { echo "index not clean"; exit 1; }`.
- **Every commit must be green on its own.** When a file changes across several tasks, the script stages each task's *intermediate* version of the file: the intermediate content is embedded in the script (heredoc or base64), written with `git hash-object -w --stdin`, and staged with `git update-index --add --cacheinfo 100644,<blob>,<path>`. Never `git add` the final file into an earlier commit.
- For final-version files, the script hashes the working-tree file with `git hash-object -w <path>` and **aborts if the blob differs from the expected hash embedded in the script** (the file changed after verification).
- Files removed in a task use `git update-index --force-remove <path>`.
- Each commit is `git commit -q -m "<message>"`, with no trailers and no `--no-verify`.
- At the end it prints `git log --oneline` for the new commits.

**Replay verification (mandatory before handing over):**
1. `git clone ~/code/raft-kv <tmp>` (inside the session scratchpad).
2. Copy the current working tree into `<tmp>` (`rsync -a --exclude .git`).
3. Run the script in `<tmp>`.
4. For **every** new commit: check it out in a separate worktree (`git worktree add`), run `make check` there, and record the result.
5. Confirm the final commit's tree equals the working tree: `git -C <tmp> status --porcelain` is empty and `git -C <tmp> diff --stat HEAD` is empty.
6. Confirm no commit message contains a trailer or an AI mention: `git -C <tmp> log --format=%B | grep -iE 'co-authored|signed-off|generated with|claude|\bAI\b'` finds nothing.
7. Report the result (per-commit check status and the tree diff) in the chunk summary.

## Dependencies and external services

- §12 items are pre-approved at pinned versions; anything else needs approval. This covers every kind of dependency: Go module, npm package, brew tool, Docker base image, or GitHub Action beyond the official `actions/*`. Record the exact pinned version in PLAN.md §12 when an item is added.
- **Never touch production from the laptop**: no deploys, no writes to Render or any hosted service, no use of secrets. Deployment happens only through CI after Raghav pushes. Flag every manual step.
- Don't install anything (brew, `go install`, etc.) that is not a pre-approved §12 item at its pinned version. Never run brew; Raghav installs brew tools (protoc, tectonic).

## Honesty rules for numbers

- Never invent, estimate or round up a number in the README, resume bullets or summaries. Every claimed number comes from a reproducible command listed in PLAN.md §15.
- Results files record hardware (CPU, cores, RAM, OS), Go version, the source tree hash (`source_tree`: the git tree of the working tree with `bench/results/` left out; the verifiable reference), git commit plus dirty flag (extra information), full configuration (including fsync on/off) and the date.
- Every number in the README or on the resume must come from a results file that passes `make verify-results FILE=<file>`, i.e. whose `source_tree` equals the tree of a commit (with `bench/results/` left out).
- When a measurement is weak (localhost, small N, a single laptop, fsync off), say so next to the number.
- Benchmark and failover results carry a `noisy` flag set by the preflight: swap used over 1 GB, a 1-minute load average over half the core count, or Docker or a VM running at the start of the run make it `"noisy": true`, with the reasons in `noisy_reasons`. **A noisy result may not be used for README headline numbers**; anywhere else it is quoted only with "noisy" and its reasons next to it.
- Plan-time runtime figures are labelled as estimates until replaced by measurements.
- A Porcupine timeout is UNKNOWN, never a pass. Chaos results are reported per category.

## Code standards

- Idiomatic Go, small packages (see PLAN.md §3), `gofmt`, doc comments on every exported identifier.
- `internal/raft` stays pure (PLAN.md §4.1). Inside it, peer order is a sorted slice; never range over a map where order can matter.
- No panics in library code except for invariant violations (messages prefixed `raft: invariant violated:`). Return errors otherwise.
- Table-driven tests. Name tests after the rule they check (`TestVote_RejectsStaleLog`, `TestFigure8`).
- **Every bug fix comes with a regression test.** A chaos seed that found a bug becomes `testdata/seeds/<name>.txt` plus `TestRegression_<Name>`, and the fix commit is `fix(<pkg>): <root cause>`. Every seed file has `kind=impl` (a bug in raft/kv/client/storage code) or `kind=oracle` (a bug in test or checker logic); the seed loader rejects a file without a kind. Only `kind=impl` seeds count as "bugs found by chaos and fixed" (PLAN.md §15); oracle bugs are reported separately.
- Cite the paper section in comments where a rule is implemented (`// §5.4.2: only commit entries from the current term`).
- Real-transport tests assert eventual outcomes with deadlines, never exact timings.

## Chunk summary format

This summary is the only thing Raghav pastes to the reviewer. Use exactly these sections:

1. **Tasks done**: `<task id> <commit message>`, one per line.
2. **Check results per task**: one line each in the format above.
3. **Test counts**: top-level tests and subtests reported separately (from `go test -json`), each as a total plus how many are new in this chunk.
4. **Chaos**: seeds run per profile, results per category, violations found. For each violation: root cause, fix commit and regression test name.
5. **Numbers measured**: each value with its exact command and results file. Write "none" if nothing was measured.
6. **Deviations from the plan**: what, why, and confirmation that PLAN.md was updated.
7. **Risks and open questions**
8. **Commit script replay verification**: per-commit check results and the final tree diff (must be empty).
9. **Time**: elapsed vs estimate for this chunk (estimate from PLAN.md §14).
10. **Manual steps for Raghav**: always the last section.
