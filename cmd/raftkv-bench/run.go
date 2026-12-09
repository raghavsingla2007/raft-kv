package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
)

// workloads maps each workload to its share of Gets (the rest are Puts),
// docs/PLAN.md §8.
var workloads = map[string]int{
	"write":    0,
	"read-log": 100,
	"mixed":    50,
	// read-index: Gets served by ReadIndex (docs/PLAN.md §5.3), asked for
	// per request by the client; the others read through the log.
	"read-index": 100,
}

func workloadNames() []string {
	names := make([]string, 0, len(workloads))
	for n := range workloads {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// runOptions are the flags of the run command.
type runOptions struct {
	// clusterBin, if set, is the raftkv-server binary of a cluster of
	// nodes processes the run starts itself (WAL under dataDir, a
	// temporary directory if empty), with the server flags of cfg.
	clusterBin string
	nodes      int
	dataDir    string
	reqTimeout time.Duration
	servers    map[clientsm.ServerID]string
	pids       map[string]int
	workload   string
	clients    int
	warmup     time.Duration
	duration   time.Duration
	reps       int
	keys       int
	valueBytes int
	preload    bool
	out        string
	outDir     string
	settleLoad time.Duration
	// attemptTimeout and opTimeout configure every client.
	attemptTimeout, opTimeout time.Duration
	// cfg describes the cluster for the results file.
	cfg bench.ClusterConfig
}

func parseRunFlags(args []string, stderr io.Writer) (runOptions, error) {
	o := runOptions{cfg: bench.ClusterConfig{
		MaxEntriesPerMsg: 256, MaxInflightMsgs: 1, Snapshots: "on: a snapshot every snapshot_threshold applied entries, the log before it compacted",
		Transport: "gRPC client stream per peer", WAL: "file WAL, one write and one fsync per Ready",
	}}
	var servers, pids string
	fs := flag.NewFlagSet("raftkv-bench run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.clusterBin, "cluster-bin", "", "start a localhost cluster of this raftkv-server `binary` with the server flags below (instead of -servers)")
	fs.IntVar(&o.nodes, "nodes", 5, "nodes of the -cluster-bin cluster")
	fs.StringVar(&o.dataDir, "data-dir", "", "directory of the -cluster-bin cluster's WALs and logs (default: a temporary directory, removed afterwards)")
	fs.StringVar(&servers, "servers", "", "an already running cluster: `ID=host:port,...`")
	fs.StringVar(&pids, "server-pids", "", "server process IDs `ID=pid,...`, for their memory at the end")
	fs.StringVar(&o.workload, "workload", "write", "workload: "+strings.Join(workloadNames(), ", "))
	fs.IntVar(&o.clients, "clients", 32, "closed-loop clients (sessions), each with one request outstanding")
	fs.DurationVar(&o.warmup, "warmup", 10*time.Second, "warmup before each measurement window (discarded)")
	fs.DurationVar(&o.duration, "duration", 30*time.Second, "measurement window of each repetition")
	fs.IntVar(&o.reps, "reps", 3, "repetitions; the median one (by throughput) is reported, all are kept")
	fs.IntVar(&o.keys, "keys", 10000, "keyspace size (uniform keys)")
	fs.IntVar(&o.valueBytes, "value-bytes", 128, "Put value size")
	fs.BoolVar(&o.preload, "preload", true, "write every key once before the first repetition")
	fs.StringVar(&o.out, "out", "", "results file (default: <out-dir>/<date>-<workload>-c<C>-fsync<on|off>.json)")
	fs.StringVar(&o.outDir, "out-dir", bench.ResultsDir, "directory of the default results file")
	fs.DurationVar(&o.settleLoad, "settle-load", 3*time.Minute, "preflight: wait at most this long for the 1-minute load average to fall below half the cores")
	fs.DurationVar(&o.attemptTimeout, "attempt-timeout", 500*time.Millisecond, "client per-attempt timeout")
	fs.DurationVar(&o.opTimeout, "op-timeout", 10*time.Second, "client operation deadline (then the outcome is unknown, an error)")
	fs.BoolVar(&o.cfg.Fsync, "fsync", true, "the servers fsync the WAL (false: UNSAFE comparison only)")
	fs.IntVar(&o.cfg.TickMs, "tick-ms", 10, "the servers' tick interval")
	fs.IntVar(&o.cfg.ElectionTicks, "election-ticks", 15, "the servers' election ticks (D9)")
	fs.IntVar(&o.cfg.HeartbeatTicks, "heartbeat-ticks", 1, "the servers' heartbeat ticks")
	fs.DurationVar(&o.reqTimeout, "request-timeout", 2*time.Second, "the servers' request timeout")
	fs.StringVar(&o.cfg.ReadMode, "read-mode", "log", "the servers' read mode")
	fs.IntVar(&o.cfg.SnapshotThreshold, "snapshot-threshold", 10_000, "the servers' snapshot threshold in applied entries (docs/PLAN.md §6)")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %v", fs.Args())
	}
	o.cfg.Unsafe = !o.cfg.Fsync
	if o.workload == "read-index" {
		o.cfg.ReadMode = "readindex (asked for per Get by the client)"
	}
	o.cfg.RequestTimeoutMs = o.reqTimeout.Milliseconds()
	var err error
	switch {
	case o.clusterBin != "" && servers != "":
		return o, errors.New("give -cluster-bin or -servers, not both")
	case o.clusterBin != "":
		if o.nodes < 1 {
			return o, errors.New("-nodes must be at least 1")
		}
		o.cfg.Nodes = o.nodes
	default:
		if o.servers, err = parseServers(servers); err != nil {
			return o, err
		}
		o.cfg.Nodes = len(o.servers)
	}
	if o.pids, err = parsePIDs(pids); err != nil {
		return o, err
	}
	if _, ok := workloads[o.workload]; !ok {
		return o, fmt.Errorf("unknown -workload %q (have %s)", o.workload, strings.Join(workloadNames(), ", "))
	}
	switch {
	case o.clients < 1:
		return o, errors.New("-clients must be at least 1")
	case o.reps < 1:
		return o, errors.New("-reps must be at least 1")
	case o.duration <= 0 || o.warmup < 0:
		return o, errors.New("need -duration > 0 and -warmup >= 0")
	case o.keys < 1 || o.valueBytes < 1:
		return o, errors.New("need -keys >= 1 and -value-bytes >= 1")
	}
	return o, nil
}

// parseServers parses "1=host:port,2=host:port".
func parseServers(s string) (map[clientsm.ServerID]string, error) {
	if s == "" {
		return nil, errors.New("-servers is required")
	}
	out := map[clientsm.ServerID]string{}
	for _, part := range strings.Split(s, ",") {
		k, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad -servers entry %q: want ID=host:port with ID > 0", part)
		}
		out[clientsm.ServerID(id)] = addr
	}
	return out, nil
}

// parsePIDs parses "1=4242,2=4243".
func parsePIDs(s string) (map[string]int, error) {
	out := map[string]int{}
	if s == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		pid, err := strconv.Atoi(v)
		if !ok || err != nil || pid <= 0 || k == "" {
			return nil, fmt.Errorf("bad -server-pids entry %q: want ID=pid", part)
		}
		out[k] = pid
	}
	return out, nil
}

func cmdRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	o, err := parseRunFlags(args, stderr)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-bench run:", err)
		return 2
	}
	start := time.Now()
	res, err := runBenchmark(ctx, o, bench.ReadNoise, stdout)
	if ctx.Err() != nil {
		// Whatever failed, the run was cut short by SIGINT or SIGTERM.
		err = fmt.Errorf("interrupted (%v); results not written", errors.Join(ctx.Err(), err))
	}
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-bench run:", err)
		return 1
	}
	res.Command = "raftkv-bench run " + strings.Join(args, " ")
	res.WallS = time.Since(start).Seconds()
	path := o.out
	if path == "" {
		path = filepath.Join(o.outDir, bench.ResultName(start, o.workload, o.clients, o.cfg.Fsync))
	}
	if err := bench.WriteJSON(path, res); err != nil {
		fmt.Fprintln(stderr, "raftkv-bench run:", err)
		return 1
	}
	printResult(stdout, res)
	fmt.Fprintln(stdout, "results:", path)
	return 0
}

// runBenchmark measures the cluster and returns the results file's
// content (without Command and WallS). readNoise is bench.ReadNoise
// outside tests.
func runBenchmark(ctx context.Context, o runOptions, readNoise func() bench.Noise, log io.Writer) (*bench.BenchResult, error) {
	host := bench.HostInfo()
	res := &bench.BenchResult{
		Schema: bench.SchemaVersion, Kind: "benchmark", Date: time.Now().Format(time.RFC3339),
		Source: bench.SourceInfo(), Host: host, Config: o.cfg,
		Workload: bench.Workload{
			Name: o.workload, Clients: o.clients, ValueBytes: o.valueBytes, Keys: o.keys,
			GetPercent: workloads[o.workload], Preloaded: o.preload,
			WarmupS: int(o.warmup / time.Second), DurationS: int(o.duration / time.Second), Reps: o.reps,
			Loop: "closed", AttemptTimeoutMs: o.attemptTimeout.Milliseconds(), OpTimeoutMs: o.opTimeout.Milliseconds(),
		},
		Caveats: bench.Caveats(host, o.cfg.Fsync),
	}
	res.Env.Thresholds = bench.DefaultNoiseThresholds
	res.Env.Start, res.Env.LoadSettleS = preflight(ctx, o.settleLoad, host.Cores, readNoise, log)
	res.NoisyReasons = bench.DefaultNoiseThresholds.Reasons(res.Env.Start, host.Cores)
	res.Noisy = len(res.NoisyReasons) > 0
	if res.NoisyReasons == nil {
		res.NoisyReasons = []string{}
	}

	pids := func() map[string]int { return o.pids }
	if o.clusterBin != "" {
		dir := o.dataDir // created by StartCluster if missing
		if dir == "" {
			tmp, err := os.MkdirTemp("", "raftkv-bench-")
			if err != nil {
				return nil, err
			}
			defer os.RemoveAll(tmp)
			dir = tmp
		}
		cl, err := bench.StartCluster(bench.ClusterSpec{
			Bin: o.clusterBin, Nodes: o.nodes, Dir: dir, Fsync: o.cfg.Fsync, TickMs: o.cfg.TickMs,
			ElectionTicks: o.cfg.ElectionTicks, HeartbeatTicks: o.cfg.HeartbeatTicks, RequestTimeout: o.reqTimeout,
			SnapshotThreshold: o.cfg.SnapshotThreshold,
		})
		if err != nil {
			return nil, err
		}
		defer cl.Stop()
		fmt.Fprintf(log, "started %d-node cluster %s (WAL under %s)\n", o.nodes, cl.Peers(), dir)
		if o.servers, err = parseServers(cl.Peers()); err != nil {
			return nil, err
		}
		pids = cl.PIDs
	}
	b, err := newBencher(o)
	if err != nil {
		return nil, err
	}
	defer b.close()
	if err := b.waitReady(ctx, 30*time.Second); err != nil {
		return nil, err
	}
	if o.preload {
		fmt.Fprintf(log, "preloading %d keys\n", o.keys)
		if err := b.preload(ctx); err != nil {
			return nil, err
		}
	}
	var reps []bench.RepResult
	for rep := 1; rep <= o.reps && ctx.Err() == nil; rep++ {
		fmt.Fprintf(log, "rep %d of %d: %v warmup, %v measurement\n", rep, o.reps, o.warmup, o.duration)
		r := b.rep(ctx, rep)
		fmt.Fprintf(log, "rep %d: %.0f ops/s, p50 %.0f us, p99 %.0f us, %d errors, %d elections\n",
			rep, r.ThroughputOpsS, r.LatencyUs.P50, r.LatencyUs.P99, r.Errors, r.Elections)
		reps = append(reps, r)
	}
	res.Results = bench.Summarize(reps)
	res.Env.End = readNoise()
	res.Env.ServerRSSMB = map[string]float64{}
	for id, pid := range pids() {
		res.Env.ServerRSSMB[id] = bench.ProcessRSSMB(pid)
	}
	return res, nil
}

// preflight waits up to settle for the 1-minute load average to fall
// below the noise threshold (a previous run's load decays with a
// one-minute time constant), then returns the host's noise and how long
// it waited.
func preflight(ctx context.Context, settle time.Duration, cores int, readNoise func() bench.Noise, log io.Writer) (bench.Noise, float64) {
	start := time.Now()
	limit := bench.DefaultNoiseThresholds.LoadPerCore * float64(cores)
	n := readNoise()
	for n.Load1 > limit && time.Since(start) < settle && ctx.Err() == nil {
		fmt.Fprintf(log, "preflight: 1-minute load average %.2f > %.1f, waiting\n", n.Load1, limit)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
		n = readNoise()
	}
	return n, time.Since(start).Seconds()
}

// bencher holds the clients of one benchmark.
type bencher struct {
	o       runOptions
	ids     []clientsm.ServerID
	status  *client.Client
	clients []*client.Client
	value   []byte
}

func newBencher(o runOptions) (*bencher, error) {
	b := &bencher{o: o, value: make([]byte, o.valueBytes)}
	for id := range o.servers {
		b.ids = append(b.ids, id)
	}
	slices.Sort(b.ids)
	for i := range b.value {
		b.value[i] = byte('a' + i%26)
	}
	cfg := client.Config{Servers: o.servers, AttemptTimeout: o.attemptTimeout, OpTimeout: o.opTimeout,
		ReadIndex: o.workload == "read-index"}
	var err error
	if b.status, err = client.New(cfg); err != nil {
		return nil, err
	}
	for range o.clients {
		c, err := client.New(cfg)
		if err != nil {
			b.close()
			return nil, err
		}
		b.clients = append(b.clients, c)
	}
	return b, nil
}

func (b *bencher) close() {
	if b.status != nil {
		b.status.Close()
	}
	for _, c := range b.clients {
		c.Close()
	}
}

func (b *bencher) key(i int) string { return fmt.Sprintf("key%06d", i) }

// waitReady waits until the cluster acknowledges a write.
func (b *bencher) waitReady(ctx context.Context, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		err := b.status.Put(ctx, "bench/ready", []byte("1"))
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("cluster not ready after %v: %w", timeout, err)
		}
	}
}

// preloadSessions is how many sessions write the keyspace before the
// first repetition, whatever the benchmark's own client count (one
// session would write 10,000 keys one at a time).
const preloadSessions = 64

// preload writes every key once, spread over preloadSessions sessions of
// its own.
func (b *bencher) preload(ctx context.Context) error {
	var sessions []*client.Client
	defer func() {
		for _, c := range sessions {
			c.Close()
		}
	}()
	for range preloadSessions {
		c, err := client.New(client.Config{Servers: b.o.servers, AttemptTimeout: b.o.attemptTimeout, OpTimeout: b.o.opTimeout})
		if err != nil {
			return err
		}
		sessions = append(sessions, c)
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(sessions))
	for w, c := range sessions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := w; k < b.o.keys; k += len(sessions) {
				if err := c.Put(ctx, b.key(k), b.value); err != nil {
					errs <- fmt.Errorf("preload %s: %w", b.key(k), err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs
}

// clusterState returns the highest term any server reports, the leader
// of that term (0 if none answered as leader) and every answering
// server's metrics, by node ID. With reset, every server starts a new
// metrics window after answering.
func (b *bencher) clusterState(ctx context.Context, reset bool) (term, leader uint64, metrics map[string]bench.NodeMetrics) {
	type st struct {
		id           clientsm.ServerID
		term, leader uint64
		m            *bench.NodeMetrics
	}
	ch := make(chan st, len(b.ids))
	for _, id := range b.ids {
		go func() {
			ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			status := b.status.Status
			if reset {
				status = b.status.StatusAndReset
			}
			r, err := status(ctx, id)
			if err != nil {
				ch <- st{id: id}
				return
			}
			m := nodeMetrics(r.GetMetrics())
			ch <- st{id: id, term: r.GetTerm(), leader: r.GetLeader(), m: &m}
		}()
	}
	metrics = map[string]bench.NodeMetrics{}
	for range b.ids {
		s := <-ch
		if s.m != nil {
			metrics[strconv.Itoa(int(s.id))] = *s.m
		}
		if s.term > term {
			term, leader = s.term, 0
		}
		if s.term == term && s.leader != 0 {
			leader = s.leader
		}
	}
	return term, leader, metrics
}

// workerStats is one client's measurement of a window.
type workerStats struct {
	all, get, put   bench.Recorder
	errors, retries int
}

// rep runs one repetition: every client runs closed-loop operations from
// now until the end of the window; operations that complete inside the
// window are measured.
func (b *bencher) rep(ctx context.Context, rep int) bench.RepResult {
	begin := time.Now()
	winStart := begin.Add(b.o.warmup)
	winEnd := winStart.Add(b.o.duration)

	var termStart, leaderStart uint64
	stateDone := make(chan struct{})
	go func() {
		defer close(stateDone)
		select {
		case <-ctx.Done():
		case <-time.After(time.Until(winStart)):
		}
		termStart, leaderStart, _ = b.clusterState(ctx, true)
	}()

	stats := make([]workerStats, len(b.clients))
	var wg sync.WaitGroup
	for w, c := range b.clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st := &stats[w]
			rng := rand.New(rand.NewPCG(uint64(rep), uint64(w)))
			getPct := workloads[b.o.workload]
			for time.Now().Before(winEnd) && ctx.Err() == nil {
				op := clientsm.Op{Key: b.key(rng.IntN(b.o.keys))}
				if rng.IntN(100) < getPct {
					op.Kind = clientsm.Get
				} else {
					op.Kind, op.Value = clientsm.Put, b.value
				}
				t0 := time.Now()
				r, err := c.Do(ctx, op)
				t1 := time.Now()
				if t1.Before(winStart) || t1.After(winEnd) {
					continue
				}
				if err != nil {
					st.errors++
					continue
				}
				d := t1.Sub(t0)
				st.all.Add(d)
				if op.Kind == clientsm.Get {
					st.get.Add(d)
				} else {
					st.put.Add(d)
				}
				st.retries += r.Attempts - 1
			}
		}()
	}
	wg.Wait()
	<-stateDone
	termEnd, leaderEnd, metrics := b.clusterState(ctx, false)

	var all, get, put bench.Recorder
	r := bench.RepResult{Rep: rep, WindowS: b.o.duration.Seconds(), TermStart: termStart, TermEnd: termEnd,
		LeaderStart: leaderStart, LeaderEnd: leaderEnd, ServerMetrics: metrics}
	for i := range stats {
		all.Merge(&stats[i].all)
		get.Merge(&stats[i].get)
		put.Merge(&stats[i].put)
		r.Errors += stats[i].errors
		r.Retries += stats[i].retries
	}
	if termEnd > termStart {
		r.Elections = int(termEnd - termStart)
	}
	r.Ops = all.Len()
	r.ThroughputOpsS = float64(r.Ops) / r.WindowS
	r.LatencyUs = all.Stats()
	r.LatencyByOpUs = map[string]bench.LatencyStats{}
	if get.Len() > 0 {
		r.LatencyByOpUs["get"] = get.Stats()
	}
	if put.Len() > 0 {
		r.LatencyByOpUs["put"] = put.Stats()
	}
	return r
}

func printResult(w io.Writer, r *bench.BenchResult) {
	fsync := "on"
	if !r.Config.Fsync {
		fsync = "OFF (UNSAFE)"
	}
	fmt.Fprintf(w, "\n%s, %d clients, fsync %s, %d nodes, election ticks %d: median rep %d of %d\n",
		r.Workload.Name, r.Workload.Clients, fsync, r.Config.Nodes, r.Config.ElectionTicks, r.Results.MedianRep, len(r.Results.Reps))
	fmt.Fprintf(w, "  throughput per rep (ops/s): %v; median %.0f\n", roundAll(r.Results.ThroughputOpsS), r.Results.MedianThroughput)
	l := r.Results.LatencyUs
	fmt.Fprintf(w, "  latency (us): p50 %.0f, p90 %.0f, p99 %.0f, p99.9 %.0f, max %.0f (%d samples)\n", l.P50, l.P90, l.P99, l.P999, l.Max, l.Count)
	fmt.Fprintf(w, "  errors %d, retries %d, elections per rep %v\n", r.Results.Errors, r.Results.Retries, r.Results.ElectionsDuringRun)
	for _, rep := range r.Results.Reps {
		fmt.Fprintf(w, "  rep %d server metrics (window):\n", rep.Rep)
		printMetrics(w, "    ", rep.ServerMetrics)
	}
	if r.Noisy {
		fmt.Fprintf(w, "  NOISY: %s\n", strings.Join(r.NoisyReasons, "; "))
	}
}

func roundAll(v []float64) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = float64(int64(x + 0.5))
	}
	return out
}
