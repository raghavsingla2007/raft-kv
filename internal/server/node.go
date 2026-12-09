package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
	"github.com/raghavsingla2007/raft-kv/internal/transport"
)

// NodeConfig configures a complete node: WAL, gRPC transport, server
// driver and the gRPC services (Raft and KV) on one listener.
type NodeConfig struct {
	ID raft.ID
	// Peers maps every node's ID, this one included, to its address.
	Peers map[raft.ID]string
	// Listener, if non-nil, is used as is; otherwise the node listens on
	// Listen, or on its own entry in Peers.
	Listener net.Listener
	Listen   string
	// DataDir holds the WAL.
	DataDir string
	// Fsync false skips every fsync. UNSAFE: acknowledged writes can be
	// lost in a power failure (benchmarks only, docs/PLAN.md §4.6).
	Fsync bool
	// Server timing (zero: the defaults of Config).
	TickInterval                  time.Duration
	ElectionTicks, HeartbeatTicks int
	RequestTimeout                time.Duration
	// ReadIndex serves every Get by ReadIndex instead of through the log.
	ReadIndex bool
	// SnapshotThreshold: take a snapshot every that many applied entries
	// (0: never; docs/PLAN.md §6).
	SnapshotThreshold int
	// Logf, if non-nil, receives diagnostics.
	Logf func(format string, args ...any)
}

// reconnectBackoffMax caps the transport's reconnect backoff at a third of
// the minimum election timeout (and at transport.DefaultBackoffMax): a
// restarted peer must hear from its leader before its own election timer
// expires, or it campaigns and deposes the leader (docs/PLAN.md §5.6).
func reconnectBackoffMax(cfg NodeConfig) time.Duration {
	tick, ticks := cfg.TickInterval, cfg.ElectionTicks
	if tick <= 0 {
		tick = DefaultTickInterval
	}
	if ticks <= 0 {
		ticks = DefaultElectionTicks
	}
	return min(transport.DefaultBackoffMax, time.Duration(ticks)*tick/3)
}

// Node is a running node.
type Node struct {
	cfg    NodeConfig
	lis    net.Listener
	wal    *storage.WAL
	tr     *transport.Transport
	srv    *Server
	grpc   *grpc.Server
	cancel context.CancelFunc
	ran    chan struct{} // closed when the driver has stopped
	once   sync.Once
}

// StartNode opens the WAL in cfg.DataDir (recovering what is there),
// starts the transport, the server driver and the gRPC server, and
// returns the running node.
func StartNode(cfg NodeConfig) (*Node, error) {
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("server: node %d is not in the peer list", cfg.ID)
	}
	wal, err := storage.OpenWAL(cfg.DataDir, storage.WALOptions{NoSync: !cfg.Fsync, Logf: cfg.Logf})
	if err != nil {
		return nil, err
	}
	others := map[raft.ID]string{}
	ids := make([]raft.ID, 0, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		ids = append(ids, id)
		if id != cfg.ID {
			others[id] = addr
		}
	}
	slices.Sort(ids)
	tr, err := transport.New(transport.Config{ID: cfg.ID, Peers: others, Logf: cfg.Logf, BackoffMax: reconnectBackoffMax(cfg)})
	if err != nil {
		wal.Close()
		return nil, err
	}
	srv, err := New(Config{
		ID: cfg.ID, Peers: ids, Storage: wal, Send: tr.Send,
		TickInterval: cfg.TickInterval, ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		RequestTimeout: cfg.RequestTimeout, ReadIndex: cfg.ReadIndex, Logf: cfg.Logf,
		PeerStats: tr.AllStats, SnapshotThreshold: cfg.SnapshotThreshold,
	})
	if err != nil {
		tr.Close()
		wal.Close()
		return nil, err
	}
	lis := cfg.Listener
	if lis == nil {
		addr := cfg.Listen
		if addr == "" {
			addr = cfg.Peers[cfg.ID]
		}
		if lis, err = net.Listen("tcp", addr); err != nil {
			tr.Close()
			wal.Close()
			return nil, err
		}
	}
	g := grpc.NewServer(transport.ServerOptions()...)
	transport.NewServer(srv.Step, cfg.Logf).Register(g)
	NewKVService(srv).Register(g)
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{cfg: cfg, lis: lis, wal: wal, tr: tr, srv: srv, grpc: g, cancel: cancel, ran: make(chan struct{})}
	go func() { _ = g.Serve(lis) }()
	go func() {
		defer close(n.ran)
		if err := srv.Run(ctx); err != nil && cfg.Logf != nil {
			cfg.Logf("server: node %d stopped: %v", cfg.ID, err)
		}
	}()
	return n, nil
}

// Addr is the address the node listens on.
func (n *Node) Addr() string { return n.lis.Addr().String() }

// Server returns the node's driver.
func (n *Node) Server() *Server { return n.srv }

// Done is closed when the node's driver has stopped, after Stop or Kill
// or because the storage failed.
func (n *Node) Done() <-chan struct{} { return n.ran }

// Err returns the fatal error that stopped the driver, if any.
func (n *Node) Err() error { return n.srv.Err() }

// Stop shuts the node down gracefully: the driver stops (waiting requests
// get RETRY), in-flight RPCs finish (for at most a few seconds), then the
// transport and the WAL close. Everything acknowledged is already durable.
func (n *Node) Stop() error { return n.shutdown(true) }

// Kill stops the node at once, like a crash of the process: open RPCs are
// cut off. With fsync on, everything the node acknowledged is durable.
func (n *Node) Kill() error { return n.shutdown(false) }

func (n *Node) shutdown(graceful bool) error {
	var err error
	n.once.Do(func() {
		n.cancel()
		<-n.ran
		if graceful {
			done := make(chan struct{})
			go func() {
				n.grpc.GracefulStop()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				n.grpc.Stop()
			}
		} else {
			n.grpc.Stop()
		}
		n.tr.Close()
		err = errors.Join(n.srv.Err(), n.wal.Close())
	})
	return err
}
