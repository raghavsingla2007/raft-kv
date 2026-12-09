// Command raftkv-server runs one node of a raft-kv cluster: the file WAL,
// the gRPC peer transport, the server driver and the gRPC KV service with
// its Status RPC (docs/PLAN.md §5, §4.6).
//
//	raftkv-server -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -data-dir /tmp/n1
//
// SIGTERM or SIGINT shut it down gracefully. It exits with status 1 if
// the storage fails (a failed write or fsync is never retried).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/server"
)

// DefaultSnapshotThreshold is the default -snapshot-threshold: a snapshot
// every 10,000 applied entries (docs/PLAN.md §6).
const DefaultSnapshotThreshold = 10_000

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// options are the parsed flags.
type options struct {
	id             uint64
	peers          map[raft.ID]string
	dataDir        string
	listen         string
	tickMs         int
	electionTicks  int
	heartbeatTicks int
	fsync          bool
	requestTimeout time.Duration
	readMode       string
	parentFD       int
	snapshotEvery  int
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	var peers string
	fs := flag.NewFlagSet("raftkv-server", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Uint64Var(&o.id, "id", 0, "this node's ID (must appear in -peers)")
	fs.StringVar(&peers, "peers", "", "every node, this one included: `ID=host:port,...`")
	fs.StringVar(&o.dataDir, "data-dir", "", "directory of this node's WAL")
	fs.StringVar(&o.listen, "listen", "", "address to listen on (default: this node's address in -peers)")
	fs.IntVar(&o.tickMs, "tick-ms", 10, "wall time of one Raft tick, in milliseconds")
	fs.IntVar(&o.electionTicks, "election-ticks", server.DefaultElectionTicks, "base election timeout in ticks; the timeout is drawn from [n, 2n) (docs/PLAN.md D9)")
	fs.IntVar(&o.heartbeatTicks, "heartbeat-ticks", server.DefaultHeartbeatTicks, "leader heartbeat interval in ticks")
	fs.BoolVar(&o.fsync, "fsync", true, "fsync the WAL before acknowledging; false is UNSAFE (acknowledged writes can be lost in a power failure), for benchmarks only")
	fs.DurationVar(&o.requestTimeout, "request-timeout", server.DefaultRequestTimeout, "server-side deadline of a client request")
	fs.StringVar(&o.readMode, "read-mode", "log", "how Gets are served: log (proposed through the Raft log) or readindex (ReadIndex, no log write); a client can ask for readindex per request")
	fs.IntVar(&o.snapshotEvery, "snapshot-threshold", DefaultSnapshotThreshold, "take a snapshot and compact the log every that many applied entries (0: never)")
	fs.IntVar(&o.parentFD, "parent-fd", -1, "for test and benchmark harnesses: shut down when this inherited file descriptor (the read end of a pipe the parent keeps open) reaches EOF, i.e. when the parent process dies")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %v", fs.Args())
	}
	var err error
	if o.peers, err = parsePeers(peers); err != nil {
		return o, err
	}
	switch {
	case o.id == 0:
		return o, errors.New("-id is required and must not be 0")
	case o.peers[raft.ID(o.id)] == "":
		return o, fmt.Errorf("-id %d is not in -peers", o.id)
	case o.dataDir == "":
		return o, errors.New("-data-dir is required")
	case o.tickMs < 1:
		return o, errors.New("-tick-ms must be at least 1")
	case o.heartbeatTicks < 1 || o.electionTicks <= o.heartbeatTicks:
		return o, errors.New("need -heartbeat-ticks >= 1 and -election-ticks > -heartbeat-ticks")
	case o.requestTimeout <= 0:
		return o, errors.New("-request-timeout must be positive")
	case o.snapshotEvery < 0:
		return o, errors.New("-snapshot-threshold must be >= 0")
	case o.readMode != "log" && o.readMode != "readindex":
		return o, fmt.Errorf("-read-mode must be log or readindex, not %q", o.readMode)
	}
	return o, nil
}

// watchParent closes orphaned once f, the read end of a pipe whose write
// end only the parent holds, returns EOF (or any error): the parent died.
func watchParent(f *os.File, orphaned chan<- struct{}) {
	var b [1]byte
	for {
		if _, err := f.Read(b[:]); err != nil {
			close(orphaned)
			return
		}
	}
}

// parsePeers parses "1=host:port,2=host:port".
func parsePeers(s string) (map[raft.ID]string, error) {
	if s == "" {
		return nil, errors.New("-peers is required")
	}
	out := map[raft.ID]string{}
	for _, part := range strings.Split(s, ",") {
		k, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad -peers entry %q: want ID=host:port with ID > 0", part)
		}
		if _, dup := out[raft.ID(id)]; dup {
			return nil, fmt.Errorf("-peers: duplicate ID %d", id)
		}
		out[raft.ID(id)] = addr
	}
	return out, nil
}

func run(args []string, stderr io.Writer) int {
	o, err := parseFlags(args, stderr)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv-server:", err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil)).With("node", o.id)
	logf := func(format string, args ...any) { log.Info(fmt.Sprintf(format, args...)) }
	if !o.fsync {
		log.Warn("fsync is OFF: UNSAFE, acknowledged writes can be lost in a power failure; for benchmarks only")
	}
	n, err := server.StartNode(server.NodeConfig{
		ID: raft.ID(o.id), Peers: o.peers, Listen: o.listen, DataDir: o.dataDir, Fsync: o.fsync,
		TickInterval:  time.Duration(o.tickMs) * time.Millisecond,
		ElectionTicks: o.electionTicks, HeartbeatTicks: o.heartbeatTicks,
		RequestTimeout: o.requestTimeout, ReadIndex: o.readMode == "readindex", Logf: logf,
		SnapshotThreshold: o.snapshotEvery,
	})
	if err != nil {
		log.Error("start failed", "err", err)
		return 1
	}
	log.Info("started", "addr", n.Addr(), "peers", len(o.peers), "data_dir", o.dataDir,
		"tick_ms", o.tickMs, "election_ticks", o.electionTicks, "heartbeat_ticks", o.heartbeatTicks, "fsync", o.fsync,
		"read_mode", o.readMode, "snapshot_threshold", o.snapshotEvery)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	orphaned := make(chan struct{})
	if o.parentFD >= 0 {
		go watchParent(os.NewFile(uintptr(o.parentFD), "parent-pipe"), orphaned)
	}
	select {
	case <-orphaned:
		log.Warn("the parent process exited (parent pipe closed); shutting down")
		if err := n.Stop(); err != nil {
			log.Error("shutdown", "err", err)
		}
		return 1
	case <-ctx.Done():
		log.Info("shutting down")
		if err := n.Stop(); err != nil {
			log.Error("shutdown", "err", err)
			return 1
		}
		log.Info("stopped")
		return 0
	case <-n.Done():
		// The driver stopped on its own: a fatal storage error.
		err := n.Stop()
		log.Error("node stopped", "err", err)
		return 1
	}
}
