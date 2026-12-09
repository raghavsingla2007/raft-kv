package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// snapFiles lists the snapshot files in a node's data directory.
func snapFiles(t *testing.T, dir string) []string {
	t.Helper()
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, de := range des {
		if strings.HasPrefix(de.Name(), "snap-") {
			out = append(out, de.Name())
		}
	}
	return out
}

// TestRealCluster_LaggingFollowerCatchesUpByInstallSnapshot: a follower
// that is down while the others write well past the snapshot threshold
// restarts behind the leader's snapshot; the leader sends it the snapshot
// over gRPC (MsgSnap), it installs it (its metrics count the install and
// a snapshot file appears in its data directory) and catches up, and
// then serves every key as the only other node of a quorum.
func TestRealCluster_LaggingFollowerCatchesUpByInstallSnapshot(t *testing.T) {
	rc := newRealClusterWith(t, NodeConfig{SnapshotThreshold: 20})
	lead := rc.leader()
	var follower raft.ID
	for _, id := range rc.ids {
		if id != lead {
			follower = id
			break
		}
	}
	rc.kill(follower)
	c := rc.client(10 * time.Second)
	for i := range 120 {
		if err := c.Put(t.Context(), fmt.Sprintf("k%d", i%30), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	ls, _ := rc.status(lead)
	if ls.SnapIndex == 0 {
		t.Fatalf("leader status %+v: no snapshot after 120 writes with a threshold of 20", ls.Status)
	}
	rc.restart(follower)
	eventually(t, 15*time.Second, "the follower installs a snapshot and catches up", func() bool {
		st, ok := rc.status(follower)
		return ok && st.Metrics.SnapshotsInstalled > 0 && st.AppliedIndex >= ls.Commit
	})
	if files := snapFiles(t, rc.dirs[follower]); len(files) != 1 {
		t.Fatalf("follower's snapshot files %v, want one", files)
	}
	// The other follower goes away: the restarted node is needed for
	// every quorum, and must hold every value.
	for _, id := range rc.ids {
		if id != lead && id != follower {
			rc.kill(id)
		}
	}
	for i := 90; i < 120; i++ {
		v, found, err := c.Get(t.Context(), fmt.Sprintf("k%d", i%30))
		if err != nil || !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%d = %q %v %v, want %d", i%30, v, found, err, i)
		}
	}
}

// TestRealCluster_WholeClusterRestartFromSnapshotAndWAL: every node takes
// snapshots and compacts its WAL; after killing and restarting all of
// them, each recovers from its snapshot plus the WAL after it, and every
// acknowledged write is there.
func TestRealCluster_WholeClusterRestartFromSnapshotAndWAL(t *testing.T) {
	rc := newRealClusterWith(t, NodeConfig{SnapshotThreshold: 15})
	rc.leader()
	c := rc.client(10 * time.Second)
	for i := range 100 {
		if err := c.Put(t.Context(), fmt.Sprintf("k%d", i%25), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Delete(t.Context(), "k0"); err != nil {
		t.Fatal(err)
	}
	ls, _ := rc.status(rc.leader())
	eventually(t, 10*time.Second, "every node applied and compacted", func() bool {
		for _, id := range rc.ids {
			st, ok := rc.status(id)
			if !ok || st.AppliedIndex < ls.Commit || st.SnapIndex == 0 {
				return false
			}
		}
		return true
	})
	for _, id := range rc.ids {
		rc.kill(id)
	}
	for _, id := range rc.ids {
		rc.restart(id)
	}
	for _, id := range rc.ids {
		st, ok := rc.status(id)
		if !ok || st.SnapIndex == 0 || st.AppliedIndex < st.SnapIndex {
			t.Fatalf("node %d after the restart: %+v (want it restored from its snapshot)", id, st.Status)
		}
	}
	for k := 1; k < 25; k++ {
		want := fmt.Sprint(75 + k)
		if v, found, err := c.Get(t.Context(), fmt.Sprintf("k%d", k)); err != nil || !found || string(v) != want {
			t.Fatalf("k%d = %q %v %v, want %s", k, v, found, err, want)
		}
	}
	if _, found, err := c.Get(t.Context(), "k0"); err != nil || found {
		t.Fatalf("k0 = found %v %v, want deleted", found, err)
	}
}

// dirBytes is the total size of the files in dir.
func dirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	err := filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		fi, err := d.Info()
		if err == nil {
			n += fi.Size()
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestRealCluster_MemoryStaysBoundedUnderSustainedWrites: with snapshots,
// a sustained write load over a fixed keyspace keeps every node's
// in-memory log (entries after its snapshot), its WAL on disk and the
// process's live heap bounded: the log never holds much more than the
// threshold, and after four times as many writes the heap and the WAL
// have not grown with them. (fsync off: this is about memory, and it
// keeps the test short.)
func TestRealCluster_MemoryStaysBoundedUnderSustainedWrites(t *testing.T) {
	const threshold = 300
	rc := newRealClusterWith(t, NodeConfig{SnapshotThreshold: threshold})
	for _, id := range rc.ids { // restart without fsync
		rc.kill(id)
	}
	rc.noFsync = true
	for _, id := range rc.ids {
		rc.restart(id)
	}
	rc.leader()
	var clients []*client.Client
	for range 8 {
		clients = append(clients, rc.client(10*time.Second))
	}
	write := func(n int) {
		t.Helper()
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for w, c := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; i < n; i += 8 {
					if err := c.Put(context.Background(), fmt.Sprintf("k%d", i%200), make([]byte, 100)); err != nil {
						errs <- err
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errs)
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	maxLog := uint64(0)
	sample := func() (heap uint64, wal int64) {
		t.Helper()
		for _, id := range rc.ids {
			st, ok := rc.status(id)
			if !ok {
				t.Fatalf("node %d down", id)
			}
			maxLog = max(maxLog, st.LastIndex-st.SnapIndex)
			wal = max(wal, dirBytes(t, rc.dirs[id]))
		}
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc, wal
	}
	write(2_000)
	heap1, wal1 := sample()
	for range 4 {
		write(2_000)
		sample()
	}
	heap2, wal2 := sample()
	t.Logf("after 2,000 writes: heap %.1f MB, largest WAL %d KB; after 10,000: heap %.1f MB, WAL %d KB; largest in-memory log %d entries",
		float64(heap1)/1e6, wal1/1024, float64(heap2)/1e6, wal2/1024, maxLog)
	if maxLog > 2*threshold {
		t.Errorf("an in-memory log held %d entries, want at most %d (twice the threshold)", maxLog, 2*threshold)
	}
	if heap2 > heap1+8<<20 {
		t.Errorf("heap grew from %d to %d bytes over 8,000 more writes", heap1, heap2)
	}
	if wal2 > 2*wal1+1<<20 {
		t.Errorf("WAL grew from %d to %d bytes over 8,000 more writes", wal1, wal2)
	}
}

// TestServer_SnapshotCatchUpRespectsPersistenceOrdering: in the in-process
// network, where every sent message is checked against the sender's
// durable state (a MsgSnap's snapshot and a MsgSnapResp's acknowledged
// position included), a node that was stopped while the others wrote past
// the threshold catches up by InstallSnapshot and applies what they did.
func TestServer_SnapshotCatchUpRespectsPersistenceOrdering(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{SnapshotThreshold: 10})
	}
	tn.doAtLeader(cmd(kv.OpPut, "a", "0"), tn.ids...)
	tn.stop(3)
	for i := range 40 {
		tn.doAtLeader(cmd(kv.OpPut, fmt.Sprintf("k%d", i%7), fmt.Sprint(i)), 1, 2)
	}
	lead := tn.leader(1, 2)
	ls, err := tn.nodes[lead].srv.Status(context.Background())
	if err != nil || ls.SnapIndex == 0 {
		t.Fatalf("leader status %+v, %v: want a snapshot", ls.Status, err)
	}
	tn.start(3, Config{SnapshotThreshold: 10})
	eventually(t, 10*time.Second, "node 3 installs a snapshot and catches up", func() bool {
		st, err := tn.nodes[3].srv.Status(context.Background())
		return err == nil && st.Metrics.SnapshotsInstalled > 0 && st.AppliedIndex >= ls.Commit
	})
	if v, ok := tn.nodes[3].srv.sm.Read("k6"); !ok || string(v) != "34" {
		t.Fatalf("node 3 has k6 = %q %v, want 34", v, ok)
	}
}
