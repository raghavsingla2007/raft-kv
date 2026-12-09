package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

// KVService is the KV gRPC service of one node.
type KVService struct {
	pb.UnimplementedKVServer
	s *Server
}

// NewKVService returns the KV service of s.
func NewKVService(s *Server) *KVService { return &KVService{s: s} }

// Register registers the service on g.
func (k *KVService) Register(g *grpc.Server) { pb.RegisterKVServer(g, k) }

// Do implements pb.KVServer.
func (k *KVService) Do(ctx context.Context, req *pb.KVRequest) (*pb.KVResponse, error) {
	var op kv.Op
	switch req.GetOp() {
	case pb.Op_OP_GET:
		op = kv.OpGet
	case pb.Op_OP_PUT:
		op = kv.OpPut
	case pb.Op_OP_DELETE:
		op = kv.OpDelete
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown op %v", req.GetOp())
	}
	var r Response
	var err error
	if op == kv.OpGet && (req.GetReadIndex() || k.s.cfg.ReadIndex) {
		// ReadIndex: no log entry, so the session table is not involved;
		// a retried read is simply read again.
		r, err = k.s.Read(ctx, req.GetKey())
	} else {
		r, err = k.s.Do(ctx, kv.Command{ClientID: req.GetClientId(), Seq: req.GetSeq(), Op: op, Key: req.GetKey(), Value: req.GetValue()})
	}
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	out := &pb.KVResponse{LeaderHint: r.LeaderHint, Value: r.Value, Found: r.Found}
	switch r.Status {
	case StatusOK:
		out.Status = pb.KVStatus_KV_STATUS_OK
	case StatusNotLeader:
		out.Status = pb.KVStatus_KV_STATUS_NOT_LEADER
	case StatusRetry:
		out.Status = pb.KVStatus_KV_STATUS_RETRY
	case StatusTimeout:
		out.Status = pb.KVStatus_KV_STATUS_TIMEOUT
	}
	return out, nil
}

// Status implements pb.KVServer.
func (k *KVService) Status(ctx context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	st, err := k.s.status(ctx, req.GetResetMetrics())
	if errors.Is(err, ErrStopped) {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &pb.StatusResponse{
		Id: uint64(st.ID), Role: st.Role.String(), Term: st.Term, Leader: uint64(st.Lead),
		Commit: st.Commit, Applied: st.AppliedIndex, LastIndex: st.LastIndex, LastTerm: st.LastTerm,
		SnapshotIndex: st.SnapIndex, SnapshotTerm: st.SnapTerm,
		Metrics: metricsProto(st.Metrics),
	}, nil
}

// metricsProto converts a node's metrics for the Status RPC.
func metricsProto(m Metrics) *pb.NodeMetrics {
	us := func(d time.Duration) uint64 { return uint64(d.Microseconds()) }
	out := &pb.NodeMetrics{
		WindowUs: us(m.Window), Fsyncs: uint64(m.Fsyncs),
		FsyncP50Us: us(m.FsyncP50), FsyncP99Us: us(m.FsyncP99), FsyncMaxUs: us(m.FsyncMax),
		MaxReadyUs: us(m.MaxReady), MaxHeartbeatGapUs: us(m.MaxHeartbeatGap), LongHeartbeatGaps: uint64(m.LongHeartbeatGaps),
		Campaigns: uint64(m.Campaigns), CampaignTerms: m.CampaignTerms,
		SnapshotsTaken: uint64(m.SnapshotsTaken), SnapshotsInstalled: uint64(m.SnapshotsInstalled),
	}
	for _, d := range m.Drops {
		out.Drops = append(out.Drops, &pb.PeerDrops{Peer: uint64(d.Peer), Type: pb.MessageType(d.Type), QueueFull: d.QueueFull, StreamFailed: d.StreamFailed})
	}
	return out
}
