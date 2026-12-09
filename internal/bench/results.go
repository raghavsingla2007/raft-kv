package bench

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// SchemaVersion is the version of the benchmark and failover results
// files (docs/PLAN.md §8).
const SchemaVersion = 1

// ClusterConfig is the configuration of the cluster a result was measured
// on (docs/PLAN.md §8).
type ClusterConfig struct {
	Nodes          int `json:"nodes"`
	TickMs         int `json:"tick_ms"`
	ElectionTicks  int `json:"election_ticks"`
	HeartbeatTicks int `json:"heartbeat_ticks"`
	// Fsync is false only for the labelled UNSAFE comparison.
	Fsync bool `json:"fsync"`
	// Unsafe is set when fsync is off: acknowledged writes can be lost in
	// a power failure, so the numbers are not those of a durable store.
	Unsafe           bool `json:"UNSAFE,omitempty"`
	MaxEntriesPerMsg int  `json:"max_entries_per_msg"`
	MaxInflightMsgs  int  `json:"max_inflight_msgs"`
	// Snapshots says how log compaction was configured (task 7.4), and
	// SnapshotThreshold is the servers' snapshot threshold in entries.
	Snapshots         string `json:"snapshots"`
	SnapshotThreshold int    `json:"snapshot_threshold"`
	// ReadMode is how the servers answer Gets: "log" or "readindex".
	ReadMode         string `json:"read_mode"`
	RequestTimeoutMs int64  `json:"request_timeout_ms"`
	// Transport and storage, for the reader.
	Transport string `json:"transport"`
	WAL       string `json:"wal"`
}

// Workload describes a benchmark's client load (docs/PLAN.md §8).
type Workload struct {
	Name       string `json:"name"`
	Clients    int    `json:"clients"`
	ValueBytes int    `json:"value_bytes"`
	Keys       int    `json:"keys"`
	// GetPercent is the share of Gets; the rest are Puts.
	GetPercent int  `json:"get_percent"`
	Preloaded  bool `json:"preloaded"`
	WarmupS    int  `json:"warmup_s"`
	DurationS  int  `json:"duration_s"`
	Reps       int  `json:"reps"`
	// Closed loop: each client is one session with one request
	// outstanding and no think time.
	Loop             string `json:"loop"`
	AttemptTimeoutMs int64  `json:"attempt_timeout_ms"`
	OpTimeoutMs      int64  `json:"op_timeout_ms"`
}

// RepResult is one repetition's measurement window.
type RepResult struct {
	Rep int `json:"rep"`
	// WindowS is the measured window's length.
	WindowS float64 `json:"window_s"`
	// Ops counts the operations that completed successfully in the
	// window; ThroughputOpsS is Ops / WindowS.
	Ops            int     `json:"ops"`
	ThroughputOpsS float64 `json:"throughput_ops_s"`
	// Errors counts operations that ended without a result in the window
	// (their outcome is unknown); Retries counts extra attempts
	// (redirects and retries) of the operations completed in it.
	Errors  int `json:"errors"`
	Retries int `json:"retries"`
	// LatencyUs covers every successful operation of the window, and
	// LatencyByOpUs splits it by operation kind.
	LatencyUs     LatencyStats            `json:"latency_us"`
	LatencyByOpUs map[string]LatencyStats `json:"latency_by_op_us,omitempty"`
	// Elections is the number of term changes observed on the cluster
	// during the window: the highest term any server reported at its end
	// minus the highest at its start (docs/PLAN.md §8).
	Elections   int    `json:"elections"`
	TermStart   uint64 `json:"term_start"`
	TermEnd     uint64 `json:"term_end"`
	LeaderStart uint64 `json:"leader_start"`
	LeaderEnd   uint64 `json:"leader_end"`
	// ServerMetrics are every server's metrics over the window, by node
	// ID (reset at the window's start; task 7.0c): they say what caused
	// any election in it.
	ServerMetrics map[string]NodeMetrics `json:"server_metrics,omitempty"`
}

// NodeMetrics are one server's liveness and disk measurements over a
// window (the Status RPC's metrics; docs/PLAN.md §8). Times in ms.
type NodeMetrics struct {
	WindowS float64 `json:"window_s"`
	// Fsyncs counts persisted Readies; FsyncMs has the latencies of their
	// Storage.Save (write + fsync).
	Fsyncs  int                `json:"fsyncs"`
	FsyncMs map[string]float64 `json:"fsync_ms"`
	// MaxReadyMs is the longest time the server spent on one Ready.
	MaxReadyMs float64 `json:"max_ready_ms"`
	// MaxHeartbeatGapMs is the largest interval between two appends from
	// the same leader in the same term arriving at this server;
	// LongHeartbeatGaps counts the gaps at least as long as the minimum
	// election timeout.
	MaxHeartbeatGapMs float64 `json:"max_heartbeat_gap_ms"`
	LongHeartbeatGaps int     `json:"long_heartbeat_gaps"`
	// Campaigns counts the elections this server started (its election
	// timer expired), with their terms.
	Campaigns     int      `json:"campaigns"`
	CampaignTerms []uint64 `json:"campaign_terms"`
	// Drops lists the transport's dropped messages per peer and type.
	Drops []PeerDrops `json:"drops"`
	// SnapshotsTaken counts this server's compactions, SnapshotsInstalled
	// the snapshots it installed from the leader.
	SnapshotsTaken     int `json:"snapshots_taken"`
	SnapshotsInstalled int `json:"snapshots_installed"`
}

// PeerDrops counts the dropped messages of one type to one peer:
// QueueFull found the send queue full, StreamFailed were lost with a
// failed stream.
type PeerDrops struct {
	Peer         uint64 `json:"peer"`
	Type         string `json:"type"`
	QueueFull    uint64 `json:"queue_full"`
	StreamFailed uint64 `json:"stream_failed"`
}

// Results summarizes the repetitions: the median repetition (by
// throughput) is the reported one, and every repetition is kept.
type Results struct {
	ThroughputOpsS     []float64    `json:"throughput_ops_s"`
	MedianRep          int          `json:"median_rep"`
	MedianThroughput   float64      `json:"median_throughput_ops_s"`
	LatencyUs          LatencyStats `json:"latency_us"`
	Errors             int          `json:"errors"`
	Retries            int          `json:"retries"`
	ElectionsDuringRun []int        `json:"elections_during_run"`
	Reps               []RepResult  `json:"reps"`
}

// Environment records the host's noise before and after a run and the
// memory of every server process at the end.
type Environment struct {
	// Start is read before the cluster starts (after waiting up to
	// LoadSettleS for the load average to fall), End after the last
	// repetition.
	Start Noise `json:"start"`
	End   Noise `json:"end"`
	// LoadSettleS is how long the preflight waited for the 1-minute load
	// average to fall below the threshold.
	LoadSettleS float64 `json:"load_settle_s"`
	// ServerRSSMB is each server process's resident memory at the end,
	// by node ID (-1: unknown).
	ServerRSSMB map[string]float64 `json:"server_rss_mb"`
	// Thresholds are the preflight limits that decide Noisy.
	Thresholds NoiseThresholds `json:"thresholds"`
}

// BenchResult is a benchmark results file (docs/PLAN.md §8).
type BenchResult struct {
	Schema   int           `json:"schema"`
	Kind     string        `json:"kind"`
	Date     string        `json:"date"`
	Command  string        `json:"command"`
	Source   Source        `json:"source"`
	Host     Host          `json:"host"`
	Config   ClusterConfig `json:"config"`
	Workload Workload      `json:"workload"`
	Results  Results       `json:"results"`
	Env      Environment   `json:"environment"`
	// Noisy marks a result measured on a host that failed the preflight
	// (NoisyReasons says why). A noisy result may not be used for README
	// headline numbers (CLAUDE.md).
	Noisy        bool     `json:"noisy"`
	NoisyReasons []string `json:"noisy_reasons"`
	Caveats      []string `json:"caveats"`
	WallS        float64  `json:"wall_s"`
}

// Caveats are printed in every benchmark and failover results file
// (docs/PLAN.md §8).
func Caveats(host Host, fsync bool) []string {
	c := []string{
		"localhost: no real network latency between the nodes",
		"single machine: all 5 server processes and the load generator share one CPU, memory and disk",
		"laptop: background load and thermal state affect the numbers; see environment and noisy",
		"relative behaviour only, not production capacity",
	}
	if host.OS != "" && len(host.OS) >= 5 && host.OS[:5] == "macOS" {
		c = append(c, "macOS: Go's File.Sync issues F_FULLFSYNC, which flushes the drive cache and is much slower than Linux fsync")
	}
	if !fsync {
		c = append(c, "UNSAFE: fsync off; acknowledged writes can be lost in a power failure")
	}
	return c
}

// Summarize fills the summary fields of rs from its repetitions: the
// median repetition by throughput (the lower middle one for an even
// count) is the reported one.
func Summarize(reps []RepResult) Results {
	r := Results{Reps: reps}
	if len(reps) == 0 {
		return r
	}
	idx := make([]int, len(reps))
	for i := range idx {
		idx[i] = i
	}
	slices.SortStableFunc(idx, func(a, b int) int {
		switch ta, tb := reps[a].ThroughputOpsS, reps[b].ThroughputOpsS; {
		case ta < tb:
			return -1
		case ta > tb:
			return 1
		}
		return 0
	})
	m := reps[idx[(len(idx)-1)/2]]
	for _, rep := range reps {
		r.ThroughputOpsS = append(r.ThroughputOpsS, rep.ThroughputOpsS)
		r.ElectionsDuringRun = append(r.ElectionsDuringRun, rep.Elections)
	}
	r.MedianRep = m.Rep
	r.MedianThroughput = m.ThroughputOpsS
	r.LatencyUs = m.LatencyUs
	r.Errors = m.Errors
	r.Retries = m.Retries
	return r
}

// ResultName returns the results file name of docs/PLAN.md §8:
// <date>-<workload>-c<C>-fsync<on|off>.json.
func ResultName(date time.Time, workload string, clients int, fsync bool) string {
	f := "on"
	if !fsync {
		f = "off"
	}
	return fmt.Sprintf("%s-%s-c%d-fsync%s.json", date.Format("2006-01-02"), workload, clients, f)
}

// WriteJSON writes v as indented JSON to path, creating its directory.
func WriteJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
