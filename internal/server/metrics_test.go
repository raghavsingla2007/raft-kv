package server

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/transport"
)

// TestMetrics_HeartbeatGapsCampaignsAndFsync: the metrics measure the gap
// between appends of the same leader and term only, count gaps at least
// as long as the election timeout, count a campaign once per term in
// which the node voted for itself, report exact fsync percentiles and the
// transport's drops of the window, and start over on reset.
func TestMetrics_HeartbeatGapsCampaignsAndFsync(t *testing.T) {
	drops := map[raft.ID]transport.PeerStats{2: {DroppedByType: []transport.TypeDrops{{Type: raft.MsgApp, QueueFull: 3}}}}
	// Like Transport.AllStats, a fresh map on every call.
	m := newMetrics(150*time.Millisecond, func() map[raft.ID]transport.PeerStats { return maps.Clone(drops) })
	t0 := time.Unix(1000, 0)
	app := func(from raft.ID, term uint64) raft.Message {
		return raft.Message{Type: raft.MsgApp, From: from, Term: term}
	}
	m.arrived(app(1, 2), t0)
	m.arrived(app(1, 2), t0.Add(10*time.Millisecond))
	m.arrived(raft.Message{Type: raft.MsgVote, From: 3, Term: 2}, t0.Add(500*time.Millisecond)) // not an append
	m.arrived(app(1, 2), t0.Add(210*time.Millisecond))                                          // 200 ms gap: long
	m.arrived(app(3, 3), t0.Add(900*time.Millisecond))                                          // a new leader: no gap
	m.arrived(app(3, 3), t0.Add(960*time.Millisecond))
	for _, st := range []raft.Status{
		{ID: 1, Term: 2, Vote: 3},         // voted for another: no campaign
		{ID: 1, Term: 3, Vote: 1},         // campaigned in term 3
		{ID: 1, Term: 3, Vote: 1},         // the same term again
		{ID: 1, Term: 4, Vote: 1},         // campaigned again
		{ID: 1, Term: 5, Vote: raft.None}, // a higher term from a message
	} {
		m.observe(st)
	}
	for i := 1; i <= 100; i++ {
		m.save(time.Duration(i) * time.Millisecond)
	}
	m.ready(42 * time.Millisecond)
	drops[2] = transport.PeerStats{DroppedByType: []transport.TypeDrops{{Type: raft.MsgApp, QueueFull: 5}, {Type: raft.MsgVote, StreamFailed: 1}}}
	got := m.snapshot(t0)
	if got.MaxHeartbeatGap != 200*time.Millisecond || got.LongHeartbeatGaps != 1 {
		t.Errorf("heartbeat gap %v (%d long), want 200ms (1 long)", got.MaxHeartbeatGap, got.LongHeartbeatGaps)
	}
	if got.Campaigns != 2 || len(got.CampaignTerms) != 2 || got.CampaignTerms[0] != 3 || got.CampaignTerms[1] != 4 {
		t.Errorf("campaigns %d %v, want 2 [3 4]", got.Campaigns, got.CampaignTerms)
	}
	if got.Fsyncs != 100 || got.FsyncP50 != 50*time.Millisecond || got.FsyncP99 != 99*time.Millisecond || got.FsyncMax != 100*time.Millisecond {
		t.Errorf("fsync %d p50 %v p99 %v max %v", got.Fsyncs, got.FsyncP50, got.FsyncP99, got.FsyncMax)
	}
	if got.MaxReady != 42*time.Millisecond {
		t.Errorf("max Ready %v", got.MaxReady)
	}
	want := []PeerDrops{{Peer: 2, TypeDrops: transport.TypeDrops{Type: raft.MsgApp, QueueFull: 2}}, {Peer: 2, TypeDrops: transport.TypeDrops{Type: raft.MsgVote, StreamFailed: 1}}}
	if len(got.Drops) != len(want) || got.Drops[0] != want[0] || got.Drops[1] != want[1] {
		t.Errorf("drops %+v, want %+v (the window's, not the total)", got.Drops, want)
	}
	m.reset(t0.Add(time.Second))
	if got := m.snapshot(t0.Add(3 * time.Second)); got.Fsyncs != 0 || got.Campaigns != 0 || got.MaxHeartbeatGap != 0 || len(got.Drops) != 0 || got.Window != 2*time.Second {
		t.Errorf("after reset: %+v", got)
	}
}

// TestServer_StatusReportsMetrics: a running cluster reports fsyncs, the
// leader's campaign and heartbeat gaps on the followers through Status,
// and StatusAndReset starts a new window.
func TestServer_StatusReportsMetrics(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{})
	}
	tn.doAtLeader(cmd(kv.OpPut, "a", "1"), tn.ids...)
	lead := tn.leader(tn.ids...)
	ls, err := tn.nodes[lead].srv.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if ls.Metrics.Fsyncs == 0 || ls.Metrics.Campaigns < 1 || ls.Metrics.CampaignTerms[len(ls.Metrics.CampaignTerms)-1] != ls.Term {
		t.Fatalf("leader metrics %+v (term %d): want fsyncs and its own campaign of the current term", ls.Metrics, ls.Term)
	}
	for _, id := range tn.ids {
		if id == lead {
			continue
		}
		eventually(t, 5*time.Second, "a follower measured heartbeat gaps", func() bool {
			st, err := tn.nodes[id].srv.Status(context.Background())
			return err == nil && st.Metrics.MaxHeartbeatGap > 0
		})
	}
	if _, err := tn.nodes[lead].srv.StatusAndReset(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, err := tn.nodes[lead].srv.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Metrics.Campaigns != 0 || st.Metrics.Window > time.Second {
		t.Fatalf("after reset: %+v", st.Metrics)
	}
}
