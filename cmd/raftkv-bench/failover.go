package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
)

// failoverOptions are the flags of the failover command.
type failoverOptions struct {
	clusterBin    string
	nodes         int
	dataDir       string
	trials        int
	out, outDir   string
	settleLoad    time.Duration
	writeInterval time.Duration
	attemptTO     time.Duration
	backoff       time.Duration
	poll          time.Duration
	timeout       time.Duration
	reqTimeout    time.Duration
	cfg           bench.ClusterConfig
}

func parseFailoverFlags(args []string, stderr io.Writer) (failoverOptions, error) {
	o := failoverOptions{cfg: bench.ClusterConfig{
		MaxEntriesPerMsg: 256, MaxInflightMsgs: 1, Snapshots: "on: a snapshot every snapshot_threshold applied entries, the log before it compacted", ReadMode: "log",
		Transport: "gRPC client stream per peer", WAL: "file WAL, one write and one fsync per Ready",
	}}
	fs := flag.NewFlagSet("raftkv-bench failover", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.clusterBin, "cluster-bin", "", "the raftkv-server `binary` of the localhost cluster to start (required)")
	fs.IntVar(&o.nodes, "nodes", 5, "cluster size")
	fs.StringVar(&o.dataDir, "data-dir", "", "directory of the cluster's WALs and logs (default: a temporary directory, removed afterwards)")
	fs.IntVar(&o.trials, "trials", 30, "kill-the-leader trials")
	fs.StringVar(&o.out, "out", "", "results file (default: <out-dir>/<date>-failover.json)")
	fs.StringVar(&o.outDir, "out-dir", bench.ResultsDir, "directory of the default results file")
	fs.DurationVar(&o.settleLoad, "settle-load", 3*time.Minute, "preflight: wait at most this long for the 1-minute load average to fall below half the cores")
	fs.DurationVar(&o.writeInterval, "write-interval", 5*time.Millisecond, "the writer's pause between Puts")
	fs.DurationVar(&o.attemptTO, "attempt-timeout", 50*time.Millisecond, "the writer's per-attempt timeout")
	fs.DurationVar(&o.backoff, "backoff", 5*time.Millisecond, "the writer's backoff between attempts (drawn from [b/2, b])")
	fs.DurationVar(&o.poll, "poll", 5*time.Millisecond, "status polling interval on the survivors")
	fs.DurationVar(&o.timeout, "timeout", 10*time.Second, "give up on a trial this long after the kill")
	fs.BoolVar(&o.cfg.Fsync, "fsync", true, "the servers fsync the WAL")
	fs.IntVar(&o.cfg.TickMs, "tick-ms", 10, "the servers' tick interval")
	fs.IntVar(&o.cfg.ElectionTicks, "election-ticks", 15, "the servers' election ticks (D9)")
	fs.IntVar(&o.cfg.HeartbeatTicks, "heartbeat-ticks", 1, "the servers' heartbeat ticks")
	fs.DurationVar(&o.reqTimeout, "request-timeout", 2*time.Second, "the servers' request timeout")
	fs.IntVar(&o.cfg.SnapshotThreshold, "snapshot-threshold", 10_000, "the servers' snapshot threshold in applied entries (docs/PLAN.md §6)")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %v", fs.Args())
	}
	switch {
	case o.clusterBin == "":
		return o, errors.New("-cluster-bin is required")
	case o.nodes < 3:
		return o, errors.New("-nodes must be at least 3 (a leader must be replaceable)")
	case o.trials < 1:
		return o, errors.New("-trials must be at least 1")
	case o.poll <= 0 || o.writeInterval < 0 || o.attemptTO <= 0 || o.backoff <= 0 || o.timeout <= 0:
		return o, errors.New("need positive -poll, -attempt-timeout, -backoff and -timeout")
	}
	o.cfg.Nodes = o.nodes
	o.cfg.Unsafe = !o.cfg.Fsync
	o.cfg.RequestTimeoutMs = o.reqTimeout.Milliseconds()
	return o, nil
}

// trialSample is one failover trial; times in milliseconds after t0, -1
// if not observed.
type trialSample struct {
	Trial      int     `json:"trial"`
	Killed     int     `json:"killed"`
	TermBefore uint64  `json:"term_before"`
	TermAfter  uint64  `json:"term_after"`
	Elections  int     `json:"elections"`
	ElectionMs float64 `json:"election_ms"`
	FailoverMs float64 `json:"failover_ms"`
	// RecoverMs is how long the restarted node and the cluster took to be
	// healthy again (not part of the failover).
	RecoverMs float64 `json:"recover_ms"`
	// RestartTerms is the term inflation after the restart: the highest
	// term any node reports at the end of the trial (0.5 s after the
	// cluster is healthy again) minus the highest term just before the
	// killed node was restarted. 0 means the restarted node rejoined
	// without an election; -1 if not observed.
	RestartTerms int    `json:"restart_terms"`
	Error        string `json:"error,omitempty"`
}

// failoverResult is the results file of `make failover` (docs/PLAN.md §8).
type failoverResult struct {
	Schema  int                 `json:"schema"`
	Kind    string              `json:"kind"`
	Date    string              `json:"date"`
	Command string              `json:"command"`
	Source  bench.Source        `json:"source"`
	Host    bench.Host          `json:"host"`
	Config  bench.ClusterConfig `json:"config"`
	// Writer and Poll describe the measurement; Definition restates it.
	Writer     map[string]float64 `json:"writer_ms"`
	PollMs     float64            `json:"poll_interval_ms"`
	Definition map[string]string  `json:"definition"`
	Trials     int                `json:"trials"`
	OK         int                `json:"ok"`
	// ElectionMs and FailoverMs are over the trials that observed both
	// times; every trial is in Samples, the failed ones also in Failed.
	ElectionMs        bench.Distribution `json:"election_ms"`
	FailoverMs        bench.Distribution `json:"failover_ms"`
	ElectionsPerTrial []int              `json:"elections_per_trial"`
	// RestartTermsPerTrial is RestartTerms of every trial that observed
	// it: the terms gained after restarting the killed node (term
	// inflation; docs/PLAN.md §5.6, task 7.0b).
	RestartTermsPerTrial []int         `json:"restart_terms_per_trial"`
	Samples              []trialSample `json:"samples"`
	Failed               []trialSample `json:"failed"`
	// ServerMetrics are every server's metrics at the end of the run, by
	// node ID, since its process last started (task 7.0c).
	ServerMetrics map[string]bench.NodeMetrics `json:"server_metrics"`
	Env           bench.Environment            `json:"environment"`
	Noisy         bool                         `json:"noisy"`
	NoisyReasons  []string                     `json:"noisy_reasons"`
	Caveats       []string                     `json:"caveats"`
	WallS         float64                      `json:"wall_s"`
}

func cmdFailover(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	o, err := parseFailoverFlags(args, stderr)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-bench failover:", err)
		return 2
	}
	start := time.Now()
	res, err := runFailover(ctx, o, stdout)
	if ctx.Err() != nil {
		// Whatever failed, the run was cut short by SIGINT or SIGTERM.
		err = fmt.Errorf("interrupted (%v); results not written", errors.Join(ctx.Err(), err))
	}
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-bench failover:", err)
		return 1
	}
	res.Command = "raftkv-bench failover " + strings.Join(args, " ")
	res.WallS = time.Since(start).Seconds()
	path := o.out
	if path == "" {
		path = filepath.Join(o.outDir, start.Format("2006-01-02")+"-failover.json")
	}
	if err := bench.WriteJSON(path, res); err != nil {
		fmt.Fprintln(stderr, "raftkv-bench failover:", err)
		return 1
	}
	fmt.Fprintf(stdout, "\nfailover, %d trials (%d observed), %d nodes, election ticks %d x %d ms:\n", res.Trials, res.OK, o.nodes, o.cfg.ElectionTicks, o.cfg.TickMs)
	for _, d := range []struct {
		name string
		d    bench.Distribution
	}{{"election_ms", res.ElectionMs}, {"failover_ms", res.FailoverMs}} {
		fmt.Fprintf(stdout, "  %s: median %.1f, p90 %.1f, max %.1f (min %.1f)\n", d.name, d.d.Median, d.d.P90, d.d.Max, d.d.Min)
	}
	fmt.Fprintf(stdout, "  elections per trial: %v\n", res.ElectionsPerTrial)
	fmt.Fprintf(stdout, "  terms gained after restarting the killed node, per trial: %v\n", res.RestartTermsPerTrial)
	fmt.Fprintln(stdout, "  server metrics (since each process started):")
	printMetrics(stdout, "    ", res.ServerMetrics)
	if res.Noisy {
		fmt.Fprintf(stdout, "  NOISY: %s\n", strings.Join(res.NoisyReasons, "; "))
	}
	fmt.Fprintln(stdout, "results:", path)
	if len(res.Failed) > 0 {
		return 1
	}
	return 0
}

// ack is a write the writer saw acknowledged.
type ack struct {
	at     time.Time
	server clientsm.ServerID
}

// writer issues Puts in a loop and records every acknowledgment.
type writer struct {
	mu   sync.Mutex
	acks []ack
}

// firstAfter returns the first acknowledgment after t0 by a server other
// than not.
func (w *writer) firstAfter(t0 time.Time, not clientsm.ServerID) (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, a := range w.acks {
		if a.at.After(t0) && a.server != not {
			return a.at, true
		}
	}
	return time.Time{}, false
}

func runFailover(ctx context.Context, o failoverOptions, log io.Writer) (*failoverResult, error) {
	host := bench.HostInfo()
	res := &failoverResult{
		Schema: bench.SchemaVersion, Kind: "failover", Date: time.Now().Format(time.RFC3339),
		Source: bench.SourceInfo(), Host: host, Config: o.cfg, Trials: o.trials,
		Writer: map[string]float64{"interval": ms(o.writeInterval), "attempt_timeout": ms(o.attemptTO), "backoff_max": ms(o.backoff)},
		PollMs: ms(o.poll),
		Definition: map[string]string{
			"t0":            "immediately before SIGKILL is sent to the leader (found via the Status RPC)",
			"election_ms":   "t1 - t0, t1 = first Status response from a survivor (polled every poll_interval_ms) reporting itself leader with a higher term",
			"failover_ms":   "t2 - t0, t2 = response time of the first write acknowledged after t0 by a node other than the killed leader (client-visible unavailability)",
			"elections":     "term of the first new leader minus the killed leader's term; more than 1 means a split vote",
			"restart_terms": "term inflation after the restart: highest term any node reports 0.5 s after the cluster is healthy again (after the killed node restarted), minus the highest term just before the restart",
			"resolution":    "about poll_interval_ms for election_ms and write interval + backoff for failover_ms",
		},
		Caveats: append(bench.Caveats(host, o.cfg.Fsync), "failover depends mostly on the election timeout, recorded in config"),
	}
	res.Env.Thresholds = bench.DefaultNoiseThresholds
	res.Env.Start, res.Env.LoadSettleS = preflight(ctx, o.settleLoad, host.Cores, bench.ReadNoise, log)
	res.NoisyReasons = bench.DefaultNoiseThresholds.Reasons(res.Env.Start, host.Cores)
	res.Noisy = len(res.NoisyReasons) > 0
	if res.NoisyReasons == nil {
		res.NoisyReasons = []string{}
	}

	dir := o.dataDir // created by StartCluster if missing
	if dir == "" {
		tmp, err := os.MkdirTemp("", "raftkv-failover-")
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
	servers, err := parseServers(cl.Peers())
	if err != nil {
		return nil, err
	}
	status, err := client.New(client.Config{Servers: servers})
	if err != nil {
		return nil, err
	}
	defer status.Close()
	wc, err := client.New(client.Config{Servers: servers, AttemptTimeout: o.attemptTO, OpTimeout: o.timeout,
		BackoffMin: o.backoff, BackoffMax: o.backoff})
	if err != nil {
		return nil, err
	}
	defer wc.Close()

	if err := waitHealthy(ctx, status, servers, 30*time.Second); err != nil {
		return nil, err
	}
	w := &writer{}
	wctx, stopWriter := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for seq := 0; wctx.Err() == nil; seq++ {
			r, err := wc.Do(wctx, clientsm.Op{Kind: clientsm.Put, Key: "failover/w", Value: []byte(strconv.Itoa(seq))})
			if err == nil {
				w.mu.Lock()
				w.acks = append(w.acks, ack{time.Now(), r.Server})
				w.mu.Unlock()
			}
			time.Sleep(o.writeInterval)
		}
	}()
	defer func() {
		stopWriter()
		wg.Wait()
	}()
	time.Sleep(500 * time.Millisecond)

	var el, fo []float64
	for trial := 1; trial <= o.trials && ctx.Err() == nil; trial++ {
		s := failoverTrial(ctx, o, cl, status, servers, w, trial)
		fmt.Fprintf(log, "trial %d: killed %d (term %d), leader of term %d after %.1f ms, first write after %.1f ms, %d election(s)%s\n",
			trial, s.Killed, s.TermBefore, s.TermAfter, s.ElectionMs, s.FailoverMs, s.Elections, errSuffix(s.Error))
		res.Samples = append(res.Samples, s)
		if s.Error != "" {
			res.Failed = append(res.Failed, s)
			if s.Killed == 0 {
				return nil, fmt.Errorf("trial %d: %s", trial, s.Error)
			}
			continue
		}
		res.OK++
		el, fo = append(el, s.ElectionMs), append(fo, s.FailoverMs)
		res.ElectionsPerTrial = append(res.ElectionsPerTrial, s.Elections)
		if s.RestartTerms >= 0 {
			res.RestartTermsPerTrial = append(res.RestartTermsPerTrial, s.RestartTerms)
		}
	}
	if res.Failed == nil {
		res.Failed = []trialSample{}
	}
	if res.RestartTermsPerTrial == nil {
		res.RestartTermsPerTrial = []int{}
	}
	res.ElectionMs, res.FailoverMs = bench.Distribute(el), bench.Distribute(fo)
	res.ServerMetrics = map[string]bench.NodeMetrics{}
	for id := range servers {
		rctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		r, err := status.Status(rctx, id)
		cancel()
		if err == nil {
			res.ServerMetrics[strconv.Itoa(int(id))] = nodeMetrics(r.GetMetrics())
		}
	}
	res.Env.End = bench.ReadNoise()
	res.Env.ServerRSSMB = map[string]float64{}
	for id, pid := range cl.PIDs() {
		res.Env.ServerRSSMB[id] = bench.ProcessRSSMB(pid)
	}
	return res, nil
}

func errSuffix(e string) string {
	if e == "" {
		return ""
	}
	return ": " + e
}

// failoverTrial kills the leader, measures, restarts the killed node and
// waits until the cluster is healthy again.
func failoverTrial(ctx context.Context, o failoverOptions, cl *bench.Cluster, status *client.Client, servers map[clientsm.ServerID]string, w *writer, trial int) trialSample {
	s := trialSample{Trial: trial, ElectionMs: -1, FailoverMs: -1, RecoverMs: -1, RestartTerms: -1}
	lead, term, err := findLeader(ctx, status, servers)
	if err != nil {
		s.Error = err.Error()
		return s
	}
	s.Killed, s.TermBefore = int(lead), term
	t0 := time.Now()
	if err := cl.Kill(int(lead)); err != nil {
		s.Error = err.Error()
		return s
	}
	// Poll every survivor every o.poll; the first response that reports a
	// leader with a higher term is t1.
	type obs struct {
		at   time.Time
		term uint64
	}
	found := make(chan obs, len(servers))
	pctx, stopPoll := context.WithTimeout(ctx, o.timeout)
	var pw sync.WaitGroup
	for id := range servers {
		if id == lead {
			continue
		}
		pw.Add(1)
		go func() {
			defer pw.Done()
			tick := time.NewTicker(o.poll)
			defer tick.Stop()
			for {
				rctx, cancel := context.WithTimeout(pctx, 50*time.Millisecond)
				r, err := status.Status(rctx, id)
				cancel()
				if err == nil && r.GetRole() == "Leader" && r.GetTerm() > term {
					found <- obs{time.Now(), r.GetTerm()}
					return
				}
				select {
				case <-pctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	}
	var t1 obs
	select {
	case t1 = <-found:
	case <-pctx.Done():
	}
	stopPoll()
	pw.Wait()
	if !t1.at.IsZero() {
		s.ElectionMs = ms(t1.at.Sub(t0))
		s.TermAfter = t1.term
		s.Elections = int(t1.term - term)
	}
	deadline := t0.Add(o.timeout)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if t2, ok := w.firstAfter(t0, lead); ok {
			s.FailoverMs = ms(t2.Sub(t0))
			break
		}
		time.Sleep(time.Millisecond)
	}
	switch {
	case t1.at.IsZero():
		s.Error = fmt.Sprintf("no leader of a higher term within %v", o.timeout)
	case s.FailoverMs < 0:
		s.Error = fmt.Sprintf("no write acknowledged within %v", o.timeout)
	}
	termAtRestart, termOK := maxTerm(ctx, status, servers)
	rs := time.Now()
	if err := cl.Start(int(lead)); err != nil {
		s.Error = "restart: " + err.Error()
		return s
	}
	if err := waitHealthy(ctx, status, servers, 30*time.Second); err != nil {
		s.Error = err.Error()
		return s
	}
	s.RecoverMs = ms(time.Since(rs))
	// Let the restarted node's timers and the leader's heartbeats settle
	// before the next kill.
	time.Sleep(500 * time.Millisecond)
	if after, ok := maxTerm(ctx, status, servers); ok && termOK {
		s.RestartTerms = int(after - termAtRestart)
	}
	return s
}

// maxTerm returns the highest term any server reports; ok is false if
// none answers.
func maxTerm(ctx context.Context, status *client.Client, servers map[clientsm.ServerID]string) (term uint64, ok bool) {
	for id := range servers {
		rctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		r, err := status.Status(rctx, id)
		cancel()
		if err == nil {
			term, ok = max(term, r.GetTerm()), true
		}
	}
	return term, ok
}

// findLeader returns the node that reports itself leader with the highest
// term.
func findLeader(ctx context.Context, status *client.Client, servers map[clientsm.ServerID]string) (clientsm.ServerID, uint64, error) {
	var lead clientsm.ServerID
	var term uint64
	for id := range servers {
		rctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		r, err := status.Status(rctx, id)
		cancel()
		if err == nil && r.GetRole() == "Leader" && r.GetTerm() >= term {
			lead, term = id, r.GetTerm()
		}
	}
	if lead == 0 {
		return 0, 0, errors.New("no leader found")
	}
	return lead, term, nil
}

// waitHealthy waits until every server answers, all report the same term
// and leader, and every one has applied the leader's commit index.
func waitHealthy(ctx context.Context, status *client.Client, servers map[clientsm.ServerID]string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if healthy(ctx, status, servers) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("cluster not healthy within %v", timeout)
}

func healthy(ctx context.Context, status *client.Client, servers map[clientsm.ServerID]string) bool {
	var term, lead, commit uint64
	applied := map[clientsm.ServerID]uint64{}
	for id := range servers {
		rctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		r, err := status.Status(rctx, id)
		cancel()
		if err != nil || r.GetLeader() == 0 {
			return false
		}
		if len(applied) > 0 && (r.GetTerm() != term || r.GetLeader() != lead) {
			return false
		}
		term, lead = r.GetTerm(), r.GetLeader()
		applied[id] = r.GetApplied()
		if clientsm.ServerID(r.GetId()) == clientsm.ServerID(lead) {
			commit = r.GetCommit()
		}
	}
	for _, a := range applied {
		if a < commit {
			return false
		}
	}
	return commit > 0
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
