package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/lincheck"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// Real-transport integration tests (docs/PLAN.md §7.8): three nodes in
// this process, each with its own WAL (fsync on) and gRPC server on an
// ephemeral localhost port, talking over real gRPC. They assert eventual
// outcomes with generous deadlines, never exact timings.

// realCluster is a 3-node cluster over real gRPC.
type realCluster struct {
	t     *testing.T
	ids   []raft.ID
	peers map[raft.ID]string
	dirs  map[raft.ID]string
	mu    sync.Mutex
	nodes map[raft.ID]*Node // nil while down
	// base is the configuration every node starts with (ID, Peers,
	// Listener, DataDir and Fsync are filled in per node).
	base NodeConfig
	// noFsync starts the nodes without fsync (tests about memory only).
	noFsync bool
}

func newRealCluster(t *testing.T) *realCluster {
	t.Helper()
	return newRealClusterWith(t, NodeConfig{})
}

// newRealClusterWith starts a 3-node cluster whose nodes use base's
// timing and options.
func newRealClusterWith(t *testing.T, base NodeConfig) *realCluster {
	t.Helper()
	rc := &realCluster{t: t, peers: map[raft.ID]string{}, dirs: map[raft.ID]string{}, nodes: map[raft.ID]*Node{}, base: base}
	lis := map[raft.ID]net.Listener{}
	for i := 1; i <= 3; i++ {
		id := raft.ID(i)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		rc.ids = append(rc.ids, id)
		lis[id] = l
		rc.peers[id] = l.Addr().String()
		rc.dirs[id] = t.TempDir()
	}
	for _, id := range rc.ids {
		rc.startWith(id, lis[id])
	}
	t.Cleanup(func() {
		for _, id := range rc.ids {
			rc.kill(id)
		}
	})
	return rc
}

func (rc *realCluster) startWith(id raft.ID, lis net.Listener) {
	rc.t.Helper()
	cfg := rc.base
	cfg.ID, cfg.Peers, cfg.Listener, cfg.DataDir, cfg.Fsync = id, rc.peers, lis, rc.dirs[id], !rc.noFsync
	n, err := StartNode(cfg)
	if err != nil {
		rc.t.Fatalf("start node %d: %v", id, err)
	}
	rc.mu.Lock()
	rc.nodes[id] = n
	rc.mu.Unlock()
}

// restart starts node id again from its data directory on its address.
func (rc *realCluster) restart(id raft.ID) {
	rc.t.Helper()
	var lis net.Listener
	eventually(rc.t, 10*time.Second, fmt.Sprintf("node %d's address free again", id), func() bool {
		var err error
		lis, err = net.Listen("tcp", rc.peers[id])
		return err == nil
	})
	rc.startWith(id, lis)
}

// kill stops node id at once, like a crashed process (with fsync on,
// everything it acknowledged is durable).
func (rc *realCluster) kill(id raft.ID) {
	rc.mu.Lock()
	n := rc.nodes[id]
	rc.nodes[id] = nil
	rc.mu.Unlock()
	if n != nil {
		if err := n.Kill(); err != nil {
			rc.t.Errorf("node %d: %v", id, err)
		}
	}
}

func (rc *realCluster) node(id raft.ID) *Node {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.nodes[id]
}

func (rc *realCluster) status(id raft.ID) (NodeStatus, bool) {
	n := rc.node(id)
	if n == nil {
		return NodeStatus{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := n.Server().Status(ctx)
	return st, err == nil
}

// leader waits until a running node is the leader and returns it.
func (rc *realCluster) leader() raft.ID {
	rc.t.Helper()
	var lead raft.ID
	eventually(rc.t, 10*time.Second, "a leader", func() bool {
		for _, id := range rc.ids {
			if st, ok := rc.status(id); ok && st.Role == raft.RoleLeader {
				lead = id
				return true
			}
		}
		return false
	})
	return lead
}

func (rc *realCluster) client(opTimeout time.Duration) *client.Client {
	rc.t.Helper()
	return rc.clientWith(opTimeout, false)
}

// clientWith is client with Gets served by ReadIndex if readIndex is set.
func (rc *realCluster) clientWith(opTimeout time.Duration, readIndex bool) *client.Client {
	rc.t.Helper()
	servers := map[clientsm.ServerID]string{}
	for id, addr := range rc.peers {
		servers[clientsm.ServerID(id)] = addr
	}
	c, err := client.New(client.Config{Servers: servers, OpTimeout: opTimeout, ReadIndex: readIndex})
	if err != nil {
		rc.t.Fatal(err)
	}
	rc.t.Cleanup(c.Close)
	return c
}

// mustPut writes key=value within the generous deadline of c.
func mustPut(t *testing.T, c *client.Client, key, value string) {
	t.Helper()
	if err := c.Put(context.Background(), key, []byte(value)); err != nil {
		t.Fatalf("Put %s: %v", key, err)
	}
}

func mustGet(t *testing.T, c *client.Client, key, want string) {
	t.Helper()
	v, found, err := c.Get(context.Background(), key)
	if err != nil || !found || string(v) != want {
		t.Fatalf("Get %s = %q, %v, %v; want %q", key, v, found, err, want)
	}
}

// TestRealCluster_WriteThenRead: (a) a write is readable.
func TestRealCluster_WriteThenRead(t *testing.T) {
	rc := newRealCluster(t)
	c := rc.client(20 * time.Second)
	mustPut(t, c, "a", "1")
	mustGet(t, c, "a", "1")
}

// TestRealCluster_KillLeaderRestartAndCatchUp: (b) the leader is killed
// and a write succeeds within the deadline; (c) the killed node restarts
// from its data directory, keeps its log and catches up, which is shown by
// making it necessary for a quorum and reading everything back.
func TestRealCluster_KillLeaderRestartAndCatchUp(t *testing.T) {
	rc := newRealCluster(t)
	c := rc.client(20 * time.Second)
	for i := range 10 {
		mustPut(t, c, fmt.Sprintf("before%d", i), fmt.Sprint(i))
	}
	old := rc.leader()
	before, _ := rc.status(old)
	rc.kill(old)
	// (b) A write succeeds within the deadline (the client's 20 s).
	mustPut(t, c, "after-kill", "x")
	for i := range 10 {
		mustPut(t, c, fmt.Sprintf("during%d", i), fmt.Sprint(i))
	}
	// (c) Restart from the same data directory.
	rc.restart(old)
	st, ok := rc.status(old)
	if !ok || st.LastIndex < before.LastIndex {
		t.Fatalf("restarted node %d: status %+v (ok %v), want its log (last index %d) back", old, st, ok, before.LastIndex)
	}
	lead := rc.leader()
	ls, _ := rc.status(lead)
	eventually(t, 20*time.Second, fmt.Sprintf("node %d catches up to commit %d", old, ls.Commit), func() bool {
		st, ok := rc.status(old)
		return ok && st.AppliedIndex >= ls.Commit
	})
	// Kill another node: the restarted one is now needed for every quorum.
	var other raft.ID
	for _, id := range rc.ids {
		if id != old {
			other = id
			break
		}
	}
	rc.kill(other)
	mustGet(t, c, "after-kill", "x")
	for i := range 10 {
		mustGet(t, c, fmt.Sprintf("before%d", i), fmt.Sprint(i))
		mustGet(t, c, fmt.Sprintf("during%d", i), fmt.Sprint(i))
	}
}

// TestRealCluster_WholeClusterRestartKeepsAcknowledgedWrites: (d) every
// acknowledged write survives killing and restarting all three nodes.
func TestRealCluster_WholeClusterRestartKeepsAcknowledgedWrites(t *testing.T) {
	rc := newRealCluster(t)
	c := rc.client(20 * time.Second)
	const n = 30
	for i := range n {
		mustPut(t, c, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	if _, err := c.Delete(context.Background(), "k0"); err != nil {
		t.Fatal(err)
	}
	for _, id := range rc.ids {
		rc.kill(id)
	}
	for _, id := range rc.ids {
		rc.restart(id)
	}
	if _, found, err := c.Get(context.Background(), "k0"); err != nil || found {
		t.Fatalf("deleted k0 after restart: found %v, err %v", found, err)
	}
	for i := 1; i < n; i++ {
		mustGet(t, c, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
}

// TestRealCluster_Linearizable: (e) concurrent clients over real gRPC for
// about 10 s while a nemesis kills and restarts random nodes: the leader
// half the time, and in the third round and a quarter of the others a
// second node too, so the cluster loses its quorum for a while and
// operations whose 1 s deadline expires end with an unknown outcome. The history is recorded with
// monotonic wall-clock times; unknown outcomes follow docs/PLAN.md §7.4
// (unknown Gets are dropped, unknown writes never return and accept any
// output). Porcupine must say OK: UNKNOWN fails the test like a
// violation. It runs twice: Gets through the log, then Gets by ReadIndex
// (task 6.5). This checks the real driver, transport, WAL and client, not
// only the simulator.
func TestRealCluster_Linearizable(t *testing.T) {
	// Gets through the log, then by ReadIndex (task 6.5), then through
	// the log with a snapshot every 20 entries, so that killed and
	// restarted nodes catch up by InstallSnapshot over gRPC and restart
	// from snapshot plus WAL (task 7.4).
	for _, mode := range []struct {
		name      string
		readIndex bool
		snapEvery int
	}{{"log", false, 0}, {"readindex", true, 0}, {"log-snapshots", false, 20}} {
		t.Run(mode.name, func(t *testing.T) { realClusterLinearizable(t, mode.readIndex, mode.snapEvery) })
	}
}

func realClusterLinearizable(t *testing.T, readIndex bool, snapEvery int) {
	const (
		clients  = 5
		keys     = 20
		duration = 10 * time.Second
	)
	seed := uint64(time.Now().UnixNano())
	t.Logf("nemesis seed %d", seed)
	rng := rand.New(rand.NewPCG(seed, seed>>1))
	rc := newRealClusterWith(t, NodeConfig{SnapshotThreshold: snapEvery})
	rc.leader()
	if snapEvery > 0 {
		t.Cleanup(func() {
			if t.Failed() {
				return
			}
			var snaps uint64
			for _, id := range rc.ids {
				if st, ok := rc.status(id); ok {
					snaps = max(snaps, st.SnapIndex)
				}
			}
			if snaps == 0 {
				t.Errorf("no node took a snapshot with a threshold of %d", snapEvery)
			}
		})
	}
	start := time.Now()
	now := func() int64 { return time.Since(start).Microseconds() }

	var mu sync.Mutex
	var history []lincheck.Op
	var completed, unknown int
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for ci := range clients {
		c := rc.clientWith(time.Second, readIndex)
		crng := rand.New(rand.NewPCG(seed+uint64(ci)+1, 7))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				op := lincheck.Op{Client: ci, Key: fmt.Sprintf("k%d", crng.IntN(keys))}
				var kind clientsm.Kind
				switch r := crng.IntN(10); {
				case r < 4:
					op.Kind, kind = lincheck.Get, clientsm.Get
				case r < 5:
					op.Kind, kind = lincheck.Delete, clientsm.Delete
				default:
					op.Kind, kind = lincheck.Put, clientsm.Put
					op.Value = fmt.Sprintf("c%d-%d", ci, n)
				}
				op.Call = now()
				res, err := c.Do(context.Background(), clientsm.Op{Kind: kind, Key: op.Key, Value: []byte(op.Value)})
				ret := now()
				var ue *client.UnknownError
				switch {
				case err == nil:
					op.Return, op.Out, op.Found = ret, string(res.Value), res.Found
				case errors.As(err, &ue):
					if op.Kind == lincheck.Get {
						mu.Lock()
						unknown++
						mu.Unlock()
						continue // an unknown Get has no effect: dropped (§7.4)
					}
					op.Return, op.Unknown = lincheck.Infinity, true
				default:
					t.Errorf("client %d: %v", ci, err)
					return
				}
				mu.Lock()
				history = append(history, op)
				if op.Unknown {
					unknown++
				} else {
					completed++
				}
				mu.Unlock()
			}
		}()
	}

	// Nemesis: every 0.5-1.5 s kill a node (the leader half the time),
	// in a quarter of the rounds a second one as well (no quorum), and
	// restart them 0.3-1.5 s later.
	kills, noQuorum := 0, 0
	for round := 0; time.Since(start) < duration; round++ {
		time.Sleep(time.Duration(500+rng.IntN(1000)) * time.Millisecond)
		victim := rc.ids[rng.IntN(len(rc.ids))]
		if rng.IntN(2) == 0 {
			for _, id := range rc.ids {
				if st, ok := rc.status(id); ok && st.Role == raft.RoleLeader {
					victim = id
				}
			}
		}
		victims := []raft.ID{victim}
		if round == 2 || rng.IntN(4) == 0 { // round 2: at least one quorum loss
			second := rc.ids[(int(victim)+rng.IntN(2))%len(rc.ids)] // one of the other two
			victims = append(victims, second)
			noQuorum++
		}
		for _, v := range victims {
			rc.kill(v)
			kills++
		}
		time.Sleep(time.Duration(300+rng.IntN(1200)) * time.Millisecond)
		for _, v := range victims {
			rc.restart(v)
		}
	}
	close(stop)
	wg.Wait()

	t.Logf("%d kills (%d rounds without a quorum); %d completed operations, %d unknown, %d in the history", kills, noQuorum, completed, unknown, len(history))
	if kills == 0 || noQuorum == 0 || completed < 100 {
		t.Fatalf("too little coverage: %d kills, %d rounds without a quorum, %d completed operations", kills, noQuorum, completed)
	}
	res, err := lincheck.Check(history, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	switch res.Outcome {
	case lincheck.OutcomeOK:
		t.Logf("linearizable: %d operations on %d keys, largest key history %d, checked in %v", res.Ops, res.Keys, res.MaxOpsPerKey, res.Elapsed)
	case lincheck.OutcomeUnknown:
		t.Fatalf("LINEARIZABILITY_UNKNOWN: Porcupine timed out on %d operations (largest key history %d); an unknown is never a pass (nemesis seed %d)", res.Ops, res.MaxOpsPerKey, seed)
	default:
		path := "(not written)"
		if f, err := os.CreateTemp("", "raftkv-real-cluster-*.html"); err == nil {
			if res.Visualize(f) == nil {
				path = f.Name()
			}
			f.Close()
		}
		t.Fatalf("LINEARIZABILITY_VIOLATION: the history of %d operations is not linearizable; Porcupine visualization %s (nemesis seed %d)", res.Ops, path, seed)
	}
}
