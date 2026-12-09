package main

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/raghavsingla2007/raft-kv/internal/bench"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

// nodeMetrics converts a server's Status metrics for the results file.
func nodeMetrics(m *pb.NodeMetrics) bench.NodeMetrics {
	ms := func(us uint64) float64 { return float64(us) / 1000 }
	out := bench.NodeMetrics{
		WindowS: float64(m.GetWindowUs()) / 1e6, Fsyncs: int(m.GetFsyncs()),
		FsyncMs:           map[string]float64{"p50": ms(m.GetFsyncP50Us()), "p99": ms(m.GetFsyncP99Us()), "max": ms(m.GetFsyncMaxUs())},
		MaxReadyMs:        ms(m.GetMaxReadyUs()),
		MaxHeartbeatGapMs: ms(m.GetMaxHeartbeatGapUs()), LongHeartbeatGaps: int(m.GetLongHeartbeatGaps()),
		Campaigns: int(m.GetCampaigns()), CampaignTerms: slices.Clone(m.GetCampaignTerms()),
		Drops:          []bench.PeerDrops{},
		SnapshotsTaken: int(m.GetSnapshotsTaken()), SnapshotsInstalled: int(m.GetSnapshotsInstalled()),
	}
	if out.CampaignTerms == nil {
		out.CampaignTerms = []uint64{}
	}
	for _, d := range m.GetDrops() {
		out.Drops = append(out.Drops, bench.PeerDrops{Peer: d.GetPeer(), Type: raft.MessageType(d.GetType()).String(),
			QueueFull: d.GetQueueFull(), StreamFailed: d.GetStreamFailed()})
	}
	return out
}

// printMetrics prints one line per server: campaigns, the largest
// heartbeat gap, fsync latency and drops.
func printMetrics(w io.Writer, indent string, ms map[string]bench.NodeMetrics) {
	ids := make([]string, 0, len(ms))
	for id := range ms {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b string) int {
		x, _ := strconv.Atoi(a)
		y, _ := strconv.Atoi(b)
		return x - y
	})
	for _, id := range ids {
		m := ms[id]
		var drops []string
		for _, d := range m.Drops {
			drops = append(drops, fmt.Sprintf("%s->%d full %d failed %d", d.Type, d.Peer, d.QueueFull, d.StreamFailed))
		}
		fmt.Fprintf(w, "%snode %s: campaigns %d %v, max heartbeat gap %.1f ms (%d long), fsync p50/p99/max %.1f/%.1f/%.1f ms (%d), max Ready %.1f ms, snapshots taken %d installed %d, drops [%s]\n",
			indent, id, m.Campaigns, m.CampaignTerms, m.MaxHeartbeatGapMs, m.LongHeartbeatGaps,
			m.FsyncMs["p50"], m.FsyncMs["p99"], m.FsyncMs["max"], m.Fsyncs, m.MaxReadyMs, m.SnapshotsTaken, m.SnapshotsInstalled, strings.Join(drops, ", "))
	}
}
