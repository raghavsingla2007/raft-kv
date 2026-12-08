package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// crashStats summarizes crash/restart scenarios.
type crashStats struct {
	runs     int
	crashes  [2]int // by storage.CrashMode
	inWindow [2]int // crashes that landed between a Save and its sync completion
	restarts int
	accepted int // proposals a current leader accepted
	applied  int // ... and that every node applied
	lost     int // ... and that were overwritten after their leader was deposed
	// lostToOlder counts lost proposals whose index ended up holding an
	// entry of an older term.
	lostToOlder int
	// Client operations recorded in the history: completed OK, and
	// unknown (writes kept with Return = Infinity, Gets dropped).
	clientOK, clientUnknown int
}

func (a *crashStats) add(b crashStats) {
	a.runs += b.runs
	for m := range a.crashes {
		a.crashes[m] += b.crashes[m]
		a.inWindow[m] += b.inWindow[m]
	}
	a.restarts += b.restarts
	a.accepted += b.accepted
	a.applied += b.applied
	a.lost += b.lost
	a.lostToOlder += b.lostToOlder
	a.clientOK += b.clientOK
	a.clientUnknown += b.clientUnknown
}

// Phases of a crash/restart scenario, in virtual time.
const (
	crashChaosStart = 1 * second
	crashChaosEnd   = 6 * second
	crashSettle     = 20 * second
)

// rawClientID is the session of the crash scenario's raw proposals, which
// bypass the client state machine.
const rawClientID = 1

// rawCommand is the k-th raw proposal of the crash scenario: a valid KV
// command, so replicas build real KV state from them.
func rawCommand(k int) []byte {
	return kv.Command{ClientID: rawClientID, Seq: uint64(k) + 1, Op: kv.OpPut,
		Key: fmt.Sprintf("raw%d", k%8), Value: []byte(fmt.Sprintf("cmd-%d", k))}.Encode()
}

// crashWorkload is the simulated-client workload run alongside the crash
// scenario's raw proposals.
var crashWorkload = Workload{
	Clients: 5, Keys: 10,
	Start: second / 2, Stop: crashChaosEnd,
	ThinkMin: 0, ThinkMax: 10_000,
	GetPercent: 40, DeletePercent: 10,
	OpTimeout: 5 * second,
}

// runCrashRestart runs one crash/restart scenario (docs/PLAN.md §7.3, task
// 2.6). During the chaos phase a test driver proposes a raw command to the
// current leader every 10 ms, and a nemesis crashes a random node (the
// leader half the time) every 150-400 ms, in a random crash mode, either at
// once or at the first moment it has a sync in progress; each crashed node
// restarts after 20-500 ms. At most two nodes (a minority) are down at once.
// Then every node is restarted, and the run must settle: a leader commits
// everything, every node applies it, and every accepted proposal is either
// applied by all nodes at the (index, term) its leader returned or was
// overwritten after its leader was deposed. Every invariant is checked
// after every step throughout, and replica convergence at the end.
//
// With a non-nil workload, simulated clients run alongside the raw
// proposals (docs/PLAN.md §7.2), and settling also waits for every client
// to finish its last operation. Without one, the run draws exactly the
// random values it drew before clients existed, so regression seeds of the
// raw scenario keep replaying the same run.
func runCrashRestart(t *testing.T, s *Sim, w *Workload) crashStats {
	t.Helper()
	st := crashStats{runs: 1}
	if w != nil {
		if err := s.AddClients(*w); err != nil {
			t.Fatal(err)
		}
	}
	var accepted []proposal
	down := make(map[raft.ID]bool)
	nDown := 0 // down or about to be crashed

	for k := 0; ; k++ {
		at := second/2 + int64(k)*10_000
		if at >= crashChaosEnd {
			break
		}
		s.Schedule(at, "propose", func() {
			lead, ok := s.Leader()
			if !ok {
				return
			}
			data := string(rawCommand(k))
			if idx, term, err := s.Propose(lead, []byte(data)); err == nil {
				accepted = append(accepted, proposal{idx, term, data})
			}
		})
	}

	crash := func(id raft.ID, mode storage.CrashMode) {
		rep, err := s.Crash(id, mode)
		if err != nil {
			t.Fatalf("%s: crash %d: %v", s.ReproArgs(), id, err)
		}
		st.crashes[mode]++
		if rep.Pending > 0 {
			st.inWindow[mode]++
		}
		down[id] = true
		s.Schedule(s.Now()+uniform(s.rng, 20_000, 500_000), fmt.Sprintf("restart n%d", id), func() {
			if !down[id] {
				return
			}
			if err := s.Restart(id); err != nil {
				return // the run stops with the violation
			}
			down[id] = false
			nDown--
			st.restarts++
		})
	}
	// crashInWindow crashes id at the first moment it has a sync in
	// progress, polling every 0.5 ms, or at the deadline.
	var crashInWindow func(id raft.ID, mode storage.CrashMode, deadline int64)
	crashInWindow = func(id raft.ID, mode storage.CrashMode, deadline int64) {
		if s.Storage(id).HasPending() || s.Now() >= deadline {
			crash(id, mode)
			return
		}
		s.Schedule(s.Now()+500, "poll", func() { crashInWindow(id, mode, deadline) })
	}
	var nemesis func()
	nemesis = func() {
		if s.Now() >= crashChaosEnd {
			return
		}
		defer s.Schedule(s.Now()+uniform(s.rng, 150_000, 400_000), "nemesis", nemesis)
		if nDown >= 2 {
			return
		}
		var id raft.ID
		if lead, ok := s.Leader(); ok && s.rng.IntN(2) == 0 {
			id = lead
		} else {
			var live []raft.ID
			for _, x := range s.IDs() {
				if s.Alive(x) && !down[x] {
					live = append(live, x)
				}
			}
			id = live[s.rng.IntN(len(live))]
		}
		mode := storage.CrashMode(s.rng.IntN(2))
		nDown++
		if s.rng.IntN(2) == 0 {
			crash(id, mode)
		} else {
			crashInWindow(id, mode, s.Now()+100_000)
		}
	}
	s.Schedule(crashChaosStart, "nemesis", nemesis)

	if err := s.RunUntil(crashChaosEnd + 100_000); err != nil {
		t.Fatalf("%s: chaos phase: %v", s.ReproArgs(), err)
	}

	// Heal: restart every node that is down.
	for _, id := range s.IDs() {
		if !s.Alive(id) {
			if err := s.Restart(id); err != nil {
				t.Fatalf("%s: restart %d: %v", s.ReproArgs(), id, err)
			}
			down[id] = false
			st.restarts++
		}
	}

	// Settle: a leader has committed its whole log and every node applied it.
	var lead raft.ID
	ok, err := s.RunUntilCond(s.Now()+crashSettle, func() bool {
		var ok bool
		if lead, ok = s.Leader(); !ok {
			return false
		}
		ls := s.Status(lead)
		if ls.Commit != ls.LastIndex {
			return false
		}
		for _, id := range s.IDs() {
			if applied, _ := s.Applied(id); !s.Alive(id) || applied != ls.Commit || s.Status(id).LastIndex != ls.LastIndex {
				return false
			}
		}
		return s.ClientsIdle()
	})
	if err != nil {
		t.Fatalf("%s: settle phase: %v", s.ReproArgs(), err)
	}
	if !ok {
		var sts []string
		for _, id := range s.IDs() {
			applied, _ := s.Applied(id)
			sts = append(sts, fmt.Sprintf("%+v applied=%d", s.Status(id), applied))
		}
		t.Fatalf("%s: LIVENESS_FAILURE: no progress within %dus after healing: %v", s.ReproArgs(), crashSettle, sts)
	}
	if err := s.CheckConvergence(); err != nil {
		t.Fatalf("%s: %v", s.ReproArgs(), err)
	}

	// Every accepted proposal was applied where its leader put it, or was
	// overwritten after its leader was deposed.
	ls := s.Status(lead)
	log, err := s.nodes[s.pos(lead)].rn.Entries(1, ls.LastIndex+1)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range accepted {
		if p.index <= ls.LastIndex && log[p.index-1].Term == p.term {
			if string(log[p.index-1].Data) != p.data {
				t.Fatalf("%s: (%d, t%d) holds %q, its leader accepted %q", s.ReproArgs(), p.index, p.term, log[p.index-1].Data, p.data)
			}
			st.applied++
			continue
		}
		// Lost: its leader was deposed before the entry committed, and a
		// leader of a later term replaced it. The replacing entry may carry
		// an older term than the lost one: a later leader can hold an
		// uncommitted entry of an earlier term at that index and commit it
		// with its no-op (TestCommit_DeposedLeadersProposalMayBeReplacedByAnOlderTermEntry).
		// That no node applied the lost entry is checked by State Machine
		// Safety on every apply.
		if ls.Term <= p.term {
			t.Fatalf("%s: proposal (%d, t%d) is gone but the leader is still in term %d", s.ReproArgs(), p.index, p.term, ls.Term)
		}
		st.lost++
		if p.index <= ls.LastIndex && log[p.index-1].Term < p.term {
			st.lostToOlder++
		}
	}
	st.accepted = len(accepted)
	if st.applied == 0 {
		t.Fatalf("%s: no progress: none of %d accepted proposals was applied", s.ReproArgs(), len(accepted))
	}
	if w != nil {
		for _, op := range s.History() {
			if op.Unknown {
				st.clientUnknown++
			} else {
				st.clientOK++
			}
		}
		if st.clientOK == 0 {
			t.Fatalf("%s: no client operation completed", s.ReproArgs())
		}
	}
	return st
}

// TestCrashRestart_Scenarios runs the crash/restart scenario, with simulated
// clients, over 200 seeds for each of the calm and lossy profiles, and
// checks every client history with Porcupine.
func TestCrashRestart_Scenarios(t *testing.T) {
	for _, profile := range []string{"calm", "lossy"} {
		t.Run(profile, func(t *testing.T) {
			t.Parallel()
			var total crashStats
			var lin linStats
			for seed := uint64(1); seed <= scenarioSeeds(); seed++ {
				s := newSim(t, seed, profile)
				total.add(runCrashRestart(t, s, &crashWorkload))
				checkLin(t, s, &lin)
			}
			t.Logf("%s: linearizability: %v", profile, &lin)
			t.Logf("%s: %d runs; crashes LoseUnsynced %d (%d between Save and sync), KeepPrefix %d (%d between Save and sync); restarts %d; proposals accepted %d, applied %d, lost after deposition %d (%d replaced by an older-term entry); client ops OK %d, unknown writes %d",
				profile, total.runs, total.crashes[storage.CrashLoseUnsynced], total.inWindow[storage.CrashLoseUnsynced],
				total.crashes[storage.CrashKeepPrefix], total.inWindow[storage.CrashKeepPrefix], total.restarts,
				total.accepted, total.applied, total.lost, total.lostToOlder, total.clientOK, total.clientUnknown)
			// Coverage: both modes crash inside the Save-to-sync window.
			for m, n := range total.inWindow {
				if n < int(scenarioSeeds())/2 {
					t.Fatalf("only %d %v crashes landed between Save and sync completion", n, storage.CrashMode(m))
				}
			}
		})
	}
}

// TestRegression_LostProposalReplacedByOlderTermEntry replays the seed in
// testdata/seeds/lost-proposal-older-term.txt and checks that the run still
// contains the case it was saved for. A 3,000-seed sweep of an early
// version of this scenario found a proposal accepted by the
// leader of term 9 at index 95 that ended up replaced by an entry of term 6.
// That is legal Raft (the term-9 entry never reached a majority, and the
// leader of term 10 held the uncommitted term-6 entry and committed it with
// its no-op); the bug was in the scenario's oracle, which assumed a lost
// proposal can only be replaced by a newer-term entry, so the seed file is
// kind=oracle. No invariant fired.
func TestRegression_LostProposalReplacedByOlderTermEntry(t *testing.T) {
	f := loadSeed(t, "lost-proposal-older-term")
	if f.kind != seedKindOracle {
		t.Fatalf("kind = %s, want %s: the bug was in the scenario's oracle", f.kind, seedKindOracle)
	}
	st := runCrashRestart(t, newSim(t, f.seed, f.profile), nil)
	t.Logf("seed %d profile %s: %d lost proposals, %d replaced by an older-term entry", f.seed, f.profile, st.lost, st.lostToOlder)
	if st.lostToOlder == 0 {
		t.Fatalf("seed stale: re-pin: seed %d profile %s no longer produces a lost proposal replaced by an older-term entry (the run changed)", f.seed, f.profile)
	}
}

// Seed kinds (docs/PLAN.md §7.3, §15). Every regression seed file says
// which kind of bug its seed found.
const (
	// seedKindImpl: a bug in raft, kv, client or storage code.
	seedKindImpl = "impl"
	// seedKindOracle: a bug in test or checker logic (the system was right).
	seedKindOracle = "oracle"
)

// seedFile is a parsed regression seed file.
type seedFile struct {
	seed    uint64
	profile string
	kind    string
}

// parseSeed parses a regression seed file: "key=value" lines for seed,
// profile and kind (impl or oracle); lines starting with # are comments.
// Every key is required, and a file without a valid kind is rejected.
func parseSeed(name string, data []byte) (seedFile, error) {
	var f seedFile
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		switch {
		case !ok:
			return f, fmt.Errorf("%s: malformed line %q", name, line)
		case k == "seed":
			var err error
			if f.seed, err = strconv.ParseUint(v, 10, 64); err != nil {
				return f, fmt.Errorf("%s: %v", name, err)
			}
		case k == "profile":
			f.profile = v
		case k == "kind":
			if v != seedKindImpl && v != seedKindOracle {
				return f, fmt.Errorf("%s: kind %q, want %s or %s", name, v, seedKindImpl, seedKindOracle)
			}
			f.kind = v
		default:
			return f, fmt.Errorf("%s: unknown key %q", name, k)
		}
	}
	if f.seed == 0 || f.profile == "" {
		return f, fmt.Errorf("%s: needs seed and profile", name)
	}
	if f.kind == "" {
		return f, fmt.Errorf("%s: needs kind=%s or kind=%s", name, seedKindImpl, seedKindOracle)
	}
	return f, nil
}

const seedDir = "../../testdata/seeds"

// loadSeed reads and parses testdata/seeds/<name>.txt.
func loadSeed(t *testing.T, name string) seedFile {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(seedDir, name+".txt"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := parseSeed(name, data)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestSeeds_ParseRequiresKind(t *testing.T) {
	tests := []struct {
		name string
		data string
		want seedFile
		ok   bool
	}{
		{"impl", "# c\nseed=7\nprofile=calm\nkind=impl\n", seedFile{7, "calm", seedKindImpl}, true},
		{"oracle", "seed=8\nprofile=lossy\nkind=oracle", seedFile{8, "lossy", seedKindOracle}, true},
		{"no kind", "seed=7\nprofile=calm\n", seedFile{}, false},
		{"unknown kind", "seed=7\nprofile=calm\nkind=flaky\n", seedFile{}, false},
		{"no seed", "profile=calm\nkind=impl\n", seedFile{}, false},
		{"unknown key", "seed=7\nprofile=calm\nkind=impl\nwhy=x\n", seedFile{}, false},
		{"malformed", "seed 7\n", seedFile{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseSeed(tt.name, []byte(tt.data))
			if (err == nil) != tt.ok || (tt.ok && got != tt.want) {
				t.Fatalf("parseSeed = %+v, %v; want %+v, ok=%v", got, err, tt.want, tt.ok)
			}
		})
	}
}

// TestSeeds_EveryFileIsValid: every committed regression seed parses, so
// none lacks a kind.
func TestSeeds_EveryFileIsValid(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(seedDir, "*.txt"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no seed files (err %v)", err)
	}
	for _, path := range files {
		name := strings.TrimSuffix(filepath.Base(path), ".txt")
		loadSeed(t, name)
	}
}

// TestSim_CrashAndRestart checks the crash/restart API: a crashed node is
// down, sends nothing and ignores its scheduled events; it restarts from
// its durable state with an empty state machine that catches up again.
func TestSim_CrashAndRestart(t *testing.T) {
	var sentBy [6]int
	s, err := New(Config{Seed: 3, Profile: mustProfile(t, "calm"), OnSend: func(_ int64, m raft.Message) { sentBy[m.From]++ }})
	if err != nil {
		t.Fatal(err)
	}
	lead := waitLeader(t, s, 10*second, nil)
	for i := range 20 {
		if _, _, err := s.Propose(lead, rawCommand(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RunFor(second); err != nil {
		t.Fatal(err)
	}
	victim := s.IDs()[0]
	if victim == lead {
		victim = s.IDs()[1]
	}
	applied, hash := s.Applied(victim)
	if applied == 0 {
		t.Fatal("the victim applied nothing before the crash")
	}
	if _, err := s.Crash(victim, storage.CrashKeepPrefix); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Crash(victim, storage.CrashKeepPrefix); err != ErrNodeDown {
		t.Fatalf("second Crash = %v, want ErrNodeDown", err)
	}
	if _, _, err := s.Propose(victim, nil); err != ErrNodeDown {
		t.Fatalf("Propose on a crashed node = %v, want ErrNodeDown", err)
	}
	if err := s.Restart(lead); err == nil {
		t.Fatal("Restart of a running node succeeded")
	}
	before := sentBy[victim]
	if err := s.RunFor(second); err != nil {
		t.Fatal(err)
	}
	if s.Alive(victim) || sentBy[victim] != before {
		t.Fatalf("crashed node alive=%v sent %d messages while down", s.Alive(victim), sentBy[victim]-before)
	}
	if err := s.Restart(victim); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.Applied(victim); a != 0 || !s.Alive(victim) {
		t.Fatalf("after restart: alive=%v applied=%d, want a running node with an empty state machine", s.Alive(victim), a)
	}
	ok, err := s.RunUntilCond(s.Now()+5*second, func() bool { a, h := s.Applied(victim); return a == applied && h == hash })
	if err != nil || !ok {
		t.Fatalf("restarted node did not re-apply its entries to the same state (err %v)", err)
	}
	if err := s.RunFor(second); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckConvergence(); err != nil {
		t.Fatal(err)
	}
}
