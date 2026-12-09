package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/server"
)

// startCluster starts an in-process cluster of n real nodes (WAL with
// fsync, gRPC) on ephemeral localhost ports and returns its -servers flag.
func startCluster(t *testing.T, n int) string {
	t.Helper()
	peers := map[raft.ID]string{}
	lis := map[raft.ID]net.Listener{}
	for i := 1; i <= n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lis[raft.ID(i)] = l
		peers[raft.ID(i)] = l.Addr().String()
	}
	var parts []string
	for i := 1; i <= n; i++ {
		id := raft.ID(i)
		nd, err := server.StartNode(server.NodeConfig{ID: id, Peers: peers, Listener: lis[id], DataDir: t.TempDir(), Fsync: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { nd.Kill() })
		parts = append(parts, fmt.Sprintf("%d=%s", i, peers[id]))
	}
	return strings.Join(parts, ",")
}

// TestRun_WritesResultsFile runs a short benchmark of each workload
// against a 3-node cluster and checks the results file of docs/PLAN.md
// §8: every repetition kept, the median reported, latencies exact and
// ordered, elections and host noise recorded.
func TestRun_WritesResultsFile(t *testing.T) {
	if testing.Short() {
		t.Skip("real cluster; runs without -short")
	}
	servers := startCluster(t, 3)
	for _, w := range workloadNames() {
		t.Run(w, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "r.json")
			var stdout, stderr bytes.Buffer
			args := []string{"-servers", servers, "-workload", w, "-clients", "4", "-warmup", "200ms", "-duration", "500ms",
				"-reps", "3", "-keys", "50", "-value-bytes", "16", "-settle-load", "0", "-server-pids", fmt.Sprintf("1=%d", os.Getpid()), "-out", out}
			if code := run(append([]string{"run"}, args...), &stdout, &stderr); code != 0 {
				t.Fatalf("exit %d\n%s\n%s", code, &stdout, &stderr)
			}
			var r bench.BenchResult
			b, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(b, &r); err != nil {
				t.Fatal(err)
			}
			if r.Schema != bench.SchemaVersion || r.Kind != "benchmark" || r.Workload.Name != w || r.Workload.Clients != 4 || r.Config.Nodes != 3 {
				t.Fatalf("header: %+v", r)
			}
			if len(r.Results.Reps) != 3 || len(r.Results.ThroughputOpsS) != 3 || len(r.Results.ElectionsDuringRun) != 3 {
				t.Fatalf("reps: %+v", r.Results)
			}
			for _, rep := range r.Results.Reps {
				l := rep.LatencyUs
				if rep.Ops == 0 || l.Count != rep.Ops || !(l.Min <= l.P50 && l.P50 <= l.P90 && l.P90 <= l.P99 && l.P99 <= l.P999 && l.P999 <= l.Max) {
					t.Fatalf("rep %d: %+v", rep.Rep, rep)
				}
				if rep.TermStart == 0 || rep.TermEnd < rep.TermStart || rep.Elections != int(rep.TermEnd-rep.TermStart) {
					t.Fatalf("rep %d terms: %+v", rep.Rep, rep)
				}
			}
			if r.Results.MedianThroughput != r.Results.Reps[r.Results.MedianRep-1].ThroughputOpsS {
				t.Fatalf("median rep %d does not match its throughput", r.Results.MedianRep)
			}
			if r.Source.SourceTree == "" || r.Host.Cores == 0 || r.Env.Start.Load1 < 0 || r.Env.ServerRSSMB["1"] <= 0 {
				t.Fatalf("source/host/environment: %+v %+v %+v", r.Source, r.Host, r.Env)
			}
			if r.Noisy != (len(r.NoisyReasons) > 0) || len(r.Caveats) == 0 {
				t.Fatalf("noisy %v reasons %v caveats %v", r.Noisy, r.NoisyReasons, r.Caveats)
			}
			if !strings.Contains(stdout.String(), "median rep") {
				t.Fatalf("stdout:\n%s", &stdout)
			}
		})
	}
}

// TestRun_FlagErrors: bad flags exit 2 with a message.
func TestRun_FlagErrors(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"nope"},
		{"run"},
		{"run", "-servers", "1=a", "-workload", "nope"},
		{"run", "-servers", "x"},
		{"run", "-servers", "1=a", "-clients", "0"},
		{"run", "-servers", "1=a", "-server-pids", "1=x"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 2 || stderr.Len() == 0 {
			t.Fatalf("%v: exit %d, stderr %q", args, code, &stderr)
		}
	}
}

// TestPreflight_WaitsForTheLoadToFall: the preflight waits while the
// 1-minute load average is above half the cores, and gives up after the
// settle limit, returning the last reading either way.
func TestPreflight_WaitsForTheLoadToFall(t *testing.T) {
	loads := []float64{9, 2}
	readNoise := func() bench.Noise {
		l := loads[0]
		if len(loads) > 1 {
			loads = loads[1:]
		}
		return bench.Noise{Load1: l}
	}
	var log bytes.Buffer
	n, waited := preflight(context.Background(), time.Minute, 8, readNoise, &log)
	if n.Load1 != 2 || waited < 4 || !strings.Contains(log.String(), "waiting") {
		t.Fatalf("load %v after %.1fs; log %q", n.Load1, waited, &log)
	}
	n, waited = preflight(context.Background(), 0, 8, func() bench.Noise { return bench.Noise{Load1: 9} }, &log)
	if n.Load1 != 9 || waited > 1 {
		t.Fatalf("no settle time: load %v after %.1fs", n.Load1, waited)
	}
}

var (
	serverBinOnce sync.Once
	serverBin     string
	serverBinErr  error
)

// buildServer builds cmd/raftkv-server once per test binary.
func buildServer(t *testing.T) string {
	t.Helper()
	serverBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "raftkv-bench-test-")
		if err != nil {
			serverBinErr = err
			return
		}
		serverBin = filepath.Join(dir, "raftkv-server")
		out, err := exec.Command("go", "build", "-o", serverBin, "github.com/raghavsingla2007/raft-kv/cmd/raftkv-server").CombinedOutput()
		if err != nil {
			serverBinErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if serverBinErr != nil {
		t.Fatal(serverBinErr)
	}
	return serverBin
}

// TestRun_ManagedCluster: with -cluster-bin the run starts its own cluster
// of server processes with the recorded flags, records their memory, and
// stops them afterwards.
func TestRun_ManagedCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("server processes; runs without -short")
	}
	bin := buildServer(t)
	out := filepath.Join(t.TempDir(), "r.json")
	// A -data-dir that does not exist yet is created.
	dir := filepath.Join(t.TempDir(), "new", "cluster")
	var stdout, stderr bytes.Buffer
	args := []string{"run", "-cluster-bin", bin, "-nodes", "3", "-data-dir", dir, "-election-ticks", "12", "-workload", "write",
		"-clients", "2", "-warmup", "100ms", "-duration", "300ms", "-reps", "1", "-keys", "20", "-settle-load", "0", "-out", out}
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, &stdout, &stderr)
	}
	var r bench.BenchResult
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	if r.Config.Nodes != 3 || r.Config.ElectionTicks != 12 || len(r.Env.ServerRSSMB) != 3 || r.Results.Reps[0].Ops == 0 {
		t.Fatalf("config %+v, rss %v, reps %+v", r.Config, r.Env.ServerRSSMB, r.Results.Reps)
	}
	for id, rss := range r.Env.ServerRSSMB {
		if rss <= 0 {
			t.Fatalf("node %s RSS %v", id, rss)
		}
	}
	log, err := os.ReadFile(filepath.Join(dir, "n1.log"))
	if err != nil || !strings.Contains(string(log), "election_ticks=12") || !strings.Contains(string(log), "stopped") {
		t.Fatalf("node 1 log (want its flags and a graceful stop): %v\n%s", err, log)
	}
}

// TestCluster_KillAndRestart: a killed node's process is gone and the
// others elect a leader and serve; a restarted node rejoins from its WAL.
func TestCluster_KillAndRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("server processes; runs without -short")
	}
	cl, err := bench.StartCluster(bench.ClusterSpec{Bin: buildServer(t), Nodes: 3, Dir: t.TempDir(), Fsync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Stop)
	servers, err := parseServers(cl.Peers())
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(client.Config{Servers: servers, OpTimeout: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	if err := c.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	pid := cl.PID(1)
	if err := cl.Kill(1); err != nil {
		t.Fatal(err)
	}
	if cl.PID(1) != 0 || len(cl.PIDs()) != 2 || syscall.Kill(pid, 0) == nil {
		t.Fatalf("node 1 (pid %d) still running after Kill", pid)
	}
	if err := c.Put(ctx, "b", []byte("2")); err != nil {
		t.Fatalf("write with node 1 down: %v", err)
	}
	if err := cl.Start(1); err != nil {
		t.Fatal(err)
	}
	if err := cl.Kill(2); err != nil { // node 1 is now needed for every quorum
		t.Fatal(err)
	}
	if v, found, err := c.Get(ctx, "b"); err != nil || !found || string(v) != "2" {
		t.Fatalf("read after restart: %q %v %v", v, found, err)
	}
}

func TestMain(m *testing.M) {
	code := m.Run()
	if serverBin != "" {
		os.RemoveAll(filepath.Dir(serverBin))
	}
	os.Exit(code)
}

// TestFailover_ShortRun: two trials against a 3-process cluster; each
// kills the leader, sees a leader of a higher term and an acknowledged
// write from another node, and restarts the killed node.
func TestFailover_ShortRun(t *testing.T) {
	if testing.Short() {
		t.Skip("server processes; runs without -short")
	}
	out := filepath.Join(t.TempDir(), "f.json")
	var stdout, stderr bytes.Buffer
	args := []string{"failover", "-cluster-bin", buildServer(t), "-nodes", "3", "-trials", "2", "-settle-load", "0", "-out", out}
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, &stdout, &stderr)
	}
	var r failoverResult
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	if r.Kind != "failover" || r.Trials != 2 || r.OK != 2 || len(r.Samples) != 2 || len(r.ElectionsPerTrial) != 2 {
		t.Fatalf("result: %+v", r)
	}
	for _, s := range r.Samples {
		// The election timeout is at least 150 ms (15 ticks of 10 ms).
		if s.ElectionMs < 100 || s.FailoverMs < 100 || s.TermAfter <= s.TermBefore || s.Elections < 1 || s.RecoverMs < 0 || s.RestartTerms < 0 {
			t.Fatalf("trial %+v", s)
		}
	}
	if len(r.RestartTermsPerTrial) != 2 {
		t.Fatalf("restart terms per trial %v, want one per trial", r.RestartTermsPerTrial)
	}
	if r.ElectionMs.N != 2 || r.FailoverMs.Max < r.FailoverMs.Median || len(r.Env.ServerRSSMB) != 3 {
		t.Fatalf("distributions %+v %+v, rss %v", r.ElectionMs, r.FailoverMs, r.Env.ServerRSSMB)
	}
}

// serversUnder returns the PIDs of running raftkv-server processes whose
// command line mentions dir (their -data-dir is under it).
func serversUnder(t *testing.T, dir string) []string {
	t.Helper()
	out, err := exec.Command("pgrep", "-f", "raftkv-server.*-data-dir "+dir).Output()
	if err != nil {
		return nil // pgrep exits 1 when nothing matches
	}
	return strings.Fields(string(out))
}

// waitNoServers waits until no raftkv-server with a data directory under
// dir is running.
func waitNoServers(t *testing.T, dir string, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		left := serversUnder(t, dir)
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("raftkv-server processes %v under %s still running after %v", left, dir, d)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// panicHelperEnv makes TestHelper_PanicWithCluster run (in a subprocess
// started by TestRegression_PanickingTestLeavesNoServers): "test" panics
// in the test goroutine, "goroutine" in another goroutine, which kills the
// process without running any cleanup.
const panicHelperEnv = "RAFTKV_PANIC_HELPER"

// TestHelper_PanicWithCluster starts a 3-node cluster with the usual
// t.Cleanup, waits until it serves, and panics. It only runs as the
// subprocess of TestRegression_PanickingTestLeavesNoServers.
func TestHelper_PanicWithCluster(t *testing.T) {
	mode := os.Getenv(panicHelperEnv)
	if mode == "" {
		t.Skip("helper of TestRegression_PanickingTestLeavesNoServers")
	}
	cl, err := bench.StartCluster(bench.ClusterSpec{Bin: os.Getenv("RAFTKV_PANIC_BIN"), Nodes: 3, Dir: os.Getenv("RAFTKV_PANIC_DIR"), Fsync: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Stop)
	servers, err := parseServers(cl.Peers())
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(client.Config{Servers: servers, OpTimeout: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Put(context.Background(), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	fmt.Println("CLUSTER UP")
	if mode == "goroutine" {
		done := make(chan struct{})
		go func() { panic("helper: panic in another goroutine") }()
		<-done
	}
	panic("helper: panic in the test goroutine")
}

// TestRegression_PanickingTestLeavesNoServers: a test that panics while
// its cluster of server processes runs leaves no raftkv-server behind.
// When the test goroutine panics, its t.Cleanup stops the cluster; when
// another goroutine panics, the process dies at once without any cleanup,
// and the servers exit by themselves when their parent-death pipe closes
// (-parent-fd). Before this, a panicking test (TestFailover_ShortRun on
// the clientsm overflow of task 6.3a) left eleven servers fsyncing for
// hours, which skewed the chunk-6 benchmarks.
func TestRegression_PanickingTestLeavesNoServers(t *testing.T) {
	if testing.Short() {
		t.Skip("server processes; runs without -short")
	}
	bin := buildServer(t)
	for _, mode := range []string{"test", "goroutine"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run", "^TestHelper_PanicWithCluster$", "-test.count", "1")
			cmd.Env = append(os.Environ(), panicHelperEnv+"="+mode, "RAFTKV_PANIC_BIN="+bin, "RAFTKV_PANIC_DIR="+dir)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "CLUSTER UP") || !strings.Contains(string(out), "panic: helper") {
				t.Fatalf("helper did not start its cluster and panic: %v\n%s", err, out)
			}
			waitNoServers(t, dir, 15*time.Second)
		})
	}
}

// TestRun_InterruptStopsServersAndRemovesTheTempDir: a benchmark whose
// context is cancelled (SIGINT or SIGTERM in main) stops its servers,
// removes its temporary data directory and exits 1.
func TestRun_InterruptStopsServersAndRemovesTheTempDir(t *testing.T) {
	if testing.Short() {
		t.Skip("server processes; runs without -short")
	}
	bin := buildServer(t)
	out := filepath.Join(t.TempDir(), "r.json")
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		// Cancel once the servers run (during the warmup).
		deadline := time.Now().Add(20 * time.Second)
		for len(serversUnder(t, tmp)) < 3 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(500 * time.Millisecond)
		cancel()
	}()
	var stdout, stderr bytes.Buffer
	args := []string{"run", "-cluster-bin", bin, "-nodes", "3", "-workload", "write", "-clients", "2", "-warmup", "30s",
		"-duration", "30s", "-reps", "1", "-keys", "20", "-settle-load", "0", "-out", out}
	start := time.Now()
	if code := runCtx(ctx, args, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "interrupted") {
		t.Fatalf("exit %d, want 1 with \"interrupted\"\n%s\n%s", code, &stdout, &stderr)
	}
	if d := time.Since(start); d > 25*time.Second {
		t.Fatalf("took %v after the interrupt; want it to stop early", d)
	}
	waitNoServers(t, tmp, 15*time.Second)
	left, err := os.ReadDir(tmp)
	if err != nil || len(left) != 0 {
		t.Fatalf("temporary directory not removed: %v %v", left, err)
	}
}
