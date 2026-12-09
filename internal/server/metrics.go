package server

import (
	"slices"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/transport"
)

// Metrics are a node's liveness and disk measurements over a window: since
// the node started, or since the last status request that reset them
// (docs/PLAN.md §8, task 7.0c). They explain elections that no fault
// caused: a leader whose Readies (fsync) stall longer than the election
// timeout, heartbeats that arrive late, or messages the transport drops.
type Metrics struct {
	// Window is the length of the measured window.
	Window time.Duration
	// Fsyncs counts persisted Readies (one write and one fsync each) and
	// FsyncP50/P99/Max are the exact nearest-rank latencies of their
	// Storage.Save calls.
	Fsyncs                       int
	FsyncP50, FsyncP99, FsyncMax time.Duration
	// MaxReady is the longest time the driver spent on one Ready
	// (persist, send, apply); nothing else, heartbeats included, runs
	// meanwhile.
	MaxReady time.Duration
	// MaxHeartbeatGap is the largest interval between the arrivals (at the
	// transport) of two consecutive appends from the same leader in the
	// same term; LongHeartbeatGaps counts gaps at least as long as the
	// minimum election timeout.
	MaxHeartbeatGap   time.Duration
	LongHeartbeatGaps int
	// Campaigns counts the elections this node started (its election
	// timer expired), and CampaignTerms lists their terms.
	Campaigns     int
	CampaignTerms []uint64
	// Drops are the transport's dropped messages per peer and type.
	Drops []PeerDrops
	// SnapshotsTaken counts the snapshots the node took of its state
	// machine (compactions), SnapshotsInstalled those it installed from
	// the leader (InstallSnapshot).
	SnapshotsTaken, SnapshotsInstalled int
}

// PeerDrops counts the dropped messages of one type to one peer.
type PeerDrops struct {
	Peer raft.ID
	transport.TypeDrops
}

// maxSaveSamples bounds the Save latencies kept per window.
const maxSaveSamples = 1 << 20

// metrics is the driver's metrics state; only the Run goroutine touches it.
type metrics struct {
	start     time.Time
	saves     []time.Duration
	maxReady  time.Duration
	maxGap    time.Duration
	longGaps  int
	longGap   time.Duration // the minimum election timeout
	campaigns []uint64
	appFrom   raft.ID
	appTerm   uint64
	appAt     time.Time
	lastTerm  uint64 // the term of the last campaign seen
	dropsBase map[raft.ID]transport.PeerStats
	peerStats func() map[raft.ID]transport.PeerStats

	snapshotsTaken, snapshotsInstalled int
}

func newMetrics(longGap time.Duration, peerStats func() map[raft.ID]transport.PeerStats) *metrics {
	m := &metrics{longGap: longGap, peerStats: peerStats}
	m.reset(time.Now())
	return m
}

// reset starts a new window at now.
func (m *metrics) reset(now time.Time) {
	m.start = now
	m.saves = m.saves[:0]
	m.maxReady, m.maxGap, m.longGaps = 0, 0, 0
	m.campaigns = nil
	m.snapshotsTaken, m.snapshotsInstalled = 0, 0
	m.dropsBase = nil
	if m.peerStats != nil {
		m.dropsBase = m.peerStats()
	}
}

func (m *metrics) save(d time.Duration) {
	if len(m.saves) < maxSaveSamples {
		m.saves = append(m.saves, d)
	}
}

func (m *metrics) ready(d time.Duration) { m.maxReady = max(m.maxReady, d) }

// arrived records the arrival of a message from a peer at time at.
func (m *metrics) arrived(msg raft.Message, at time.Time) {
	if msg.Type != raft.MsgApp {
		return
	}
	if msg.From == m.appFrom && msg.Term == m.appTerm && !m.appAt.IsZero() && at.After(m.appAt) {
		gap := at.Sub(m.appAt)
		m.maxGap = max(m.maxGap, gap)
		if gap >= m.longGap {
			m.longGaps++
		}
	}
	m.appFrom, m.appTerm, m.appAt = msg.From, msg.Term, at
}

// observe records a campaign: the node's term rose with a vote for
// itself, which only starting an election does.
func (m *metrics) observe(st raft.Status) {
	if st.Term > m.lastTerm && st.Vote == st.ID {
		m.campaigns = append(m.campaigns, st.Term)
	}
	m.lastTerm = max(m.lastTerm, st.Term)
}

// snapshot returns the window's metrics at now.
func (m *metrics) snapshot(now time.Time) Metrics {
	out := Metrics{
		Window: now.Sub(m.start), Fsyncs: len(m.saves), MaxReady: m.maxReady,
		MaxHeartbeatGap: m.maxGap, LongHeartbeatGaps: m.longGaps,
		Campaigns: len(m.campaigns), CampaignTerms: slices.Clone(m.campaigns),
		SnapshotsTaken: m.snapshotsTaken, SnapshotsInstalled: m.snapshotsInstalled,
	}
	if len(m.saves) > 0 {
		s := slices.Clone(m.saves)
		slices.Sort(s)
		out.FsyncP50, out.FsyncP99, out.FsyncMax = nearestRank(s, 50), nearestRank(s, 99), s[len(s)-1]
	}
	if m.peerStats != nil {
		stats := m.peerStats()
		ids := make([]raft.ID, 0, len(stats))
		for id := range stats {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			base := map[raft.MessageType]transport.TypeDrops{}
			for _, d := range m.dropsBase[id].DroppedByType {
				base[d.Type] = d
			}
			for _, d := range stats[id].DroppedByType {
				b := base[d.Type]
				if d.QueueFull-b.QueueFull+d.StreamFailed-b.StreamFailed == 0 {
					continue
				}
				out.Drops = append(out.Drops, PeerDrops{Peer: id, TypeDrops: transport.TypeDrops{
					Type: d.Type, QueueFull: d.QueueFull - b.QueueFull, StreamFailed: d.StreamFailed - b.StreamFailed,
				}})
			}
		}
	}
	return out
}

// nearestRank returns the q-th percentile of sorted s (the smallest value
// with at least q% of s at or below it).
func nearestRank(s []time.Duration, q int) time.Duration {
	k := (q*len(s) + 99) / 100
	return s[min(max(k-1, 0), len(s)-1)]
}
