package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/proto"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

// Defaults for Config fields left at zero.
const (
	DefaultQueueSize  = 1024
	DefaultBackoffMin = 10 * time.Millisecond
	// DefaultBackoffMax caps both reconnect backoffs (the transport's own
	// after a failed stream, and gRPC's connect backoff) well below the
	// minimum election timeout (150 ms on the real server), so a peer that
	// restarts hears from its leader before it times out and campaigns
	// (term inflation, docs/PLAN.md §5.6).
	DefaultBackoffMax = 50 * time.Millisecond
	// ConnectBackoffBase, ConnectBackoffMultiplier and
	// ConnectBackoffJitter shape gRPC's connect backoff; its maximum is
	// Config.BackoffMax. gRPC's defaults (1 s base, factor 1.6, up to
	// 120 s) left a restarted peer unreachable for seconds.
	ConnectBackoffBase       = 10 * time.Millisecond
	ConnectBackoffMultiplier = 1.6
	ConnectBackoffJitter     = 0.2
	// ConnectTimeout is the shortest time a connection attempt gets
	// before it counts as failed (gRPC's MinConnectTimeout, 20 s by
	// default).
	ConnectTimeout = time.Second
	// DefaultMaxBatchBytes bounds the encoded size of one MessageBatch (a
	// single larger message still goes alone).
	DefaultMaxBatchBytes = 4 << 20
	// MaxMessageBytes is the largest gRPC message the transport sends or
	// accepts.
	MaxMessageBytes = 64 << 20
	// ClientKeepaliveTime is how long a connection with an open stream
	// may be idle before the client pings the peer (gRPC's minimum).
	ClientKeepaliveTime = 10 * time.Second
	// ClientKeepaliveTimeout is how long the client waits for the ping's
	// answer before it closes the connection.
	ClientKeepaliveTimeout = 5 * time.Second
)

// Config configures a Transport.
type Config struct {
	// ID is this node's ID.
	ID raft.ID
	// Peers maps every other node's ID to its gRPC address (host:port).
	Peers map[raft.ID]string
	// QueueSize bounds each peer's send queue; a message that finds it
	// full is dropped (Raft tolerates message loss).
	QueueSize int
	// BackoffMin and BackoffMax bound the reconnect backoff after a failed
	// stream; BackoffMax also caps gRPC's connect backoff. Keep BackoffMax
	// a fraction of the minimum election timeout.
	BackoffMin, BackoffMax time.Duration
	// MaxBatchBytes bounds one batch on the wire.
	MaxBatchBytes int
	// MaxMessageBytes bounds one message: a message whose encoding is
	// larger, which only a MsgSnap can be (the whole snapshot travels in
	// one message, docs/PLAN.md §6), is dropped with a clear error, since
	// gRPC would refuse it. 0 means MaxMessageBytes; tests lower it.
	MaxMessageBytes int
	// Logf, if non-nil, receives connection errors.
	Logf func(format string, args ...any)
}

// PeerStats counts one peer's traffic.
type PeerStats struct {
	// Sent counts messages written to the peer's stream.
	Sent uint64
	// Dropped counts messages dropped: the queue was full, or they were
	// queued when the stream failed.
	Dropped uint64
	// Failures counts failed stream opens and sends (each followed by a
	// backoff and a reconnect).
	Failures uint64
	// TooLarge counts messages above the message size limit (snapshots
	// too large to send; included in Dropped).
	TooLarge uint64
	// DroppedByType splits Dropped by message type and reason.
	DroppedByType []TypeDrops
}

// TypeDrops counts the dropped messages of one type: QueueFull found the
// peer's send queue full; StreamFailed were in flight or queued when the
// stream failed.
type TypeDrops struct {
	Type                    raft.MessageType
	QueueFull, StreamFailed uint64
}

// numTypes bounds raft.MessageType values for the per-type counters.
const numTypes = int(raft.MsgSnapResp) + 1

// Transport sends Raft messages to peers and receives them from peers.
//
// Sending never blocks the caller: Send puts each message on its peer's
// bounded queue, or drops it when the queue is full. One goroutine per
// peer drains the queue into a long-lived gRPC client stream (one stream
// per peer, docs/PLAN.md §5.6), reconnecting with exponential backoff and
// jitter when the stream fails; messages queued at that moment are
// dropped, since they are stale by the time the peer is reachable.
type Transport struct {
	cfg   Config
	peers map[raft.ID]*peer
	ctx   context.Context
	stop  context.CancelFunc
	wg    sync.WaitGroup
}

type peer struct {
	id    raft.ID
	addr  string
	queue chan raft.Message
	stats struct{ sent, dropped, failures, tooLarge atomic.Uint64 }
	// queueFull and streamFailed count drops by message type.
	queueFull, streamFailed [numTypes]atomic.Uint64
}

// drop counts one dropped message; full tells whether the queue was full.
func (p *peer) drop(m raft.Message, full bool) {
	p.stats.dropped.Add(1)
	t := int(m.Type)
	if t < 0 || t >= numTypes {
		t = 0
	}
	if full {
		p.queueFull[t].Add(1)
	} else {
		p.streamFailed[t].Add(1)
	}
}

// New starts a Transport and its sender goroutines. Connections are made
// lazily and retried forever until Close.
func New(cfg Config) (*Transport, error) {
	if cfg.ID == raft.None {
		return nil, errors.New("transport: ID must not be None")
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = DefaultQueueSize
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = DefaultBackoffMin
	}
	if cfg.BackoffMax < cfg.BackoffMin {
		cfg.BackoffMax = max(DefaultBackoffMax, cfg.BackoffMin)
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if cfg.MaxMessageBytes <= 0 || cfg.MaxMessageBytes > MaxMessageBytes {
		cfg.MaxMessageBytes = MaxMessageBytes
	}
	ctx, stop := context.WithCancel(context.Background())
	t := &Transport{cfg: cfg, peers: make(map[raft.ID]*peer), ctx: ctx, stop: stop}
	ids := make([]raft.ID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if id == cfg.ID || id == raft.None {
			stop()
			return nil, errors.New("transport: Peers must not contain this node or None")
		}
		p := &peer{id: id, addr: cfg.Peers[id], queue: make(chan raft.Message, cfg.QueueSize)}
		t.peers[id] = p
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			t.runPeer(p)
		}()
	}
	return t, nil
}

// Send queues msgs for their recipients without blocking. A message to an
// unknown peer, or one that finds its peer's queue full, is dropped.
func (t *Transport) Send(msgs []raft.Message) {
	for _, m := range msgs {
		p, ok := t.peers[m.To]
		if !ok {
			continue
		}
		select {
		case p.queue <- m:
		default:
			p.drop(m, true)
		}
	}
}

// Stats returns the traffic counters of peer id.
func (t *Transport) Stats(id raft.ID) PeerStats {
	p, ok := t.peers[id]
	if !ok {
		return PeerStats{}
	}
	st := PeerStats{Sent: p.stats.sent.Load(), Dropped: p.stats.dropped.Load(), Failures: p.stats.failures.Load(), TooLarge: p.stats.tooLarge.Load()}
	for t := range numTypes {
		if f, sf := p.queueFull[t].Load(), p.streamFailed[t].Load(); f+sf > 0 {
			st.DroppedByType = append(st.DroppedByType, TypeDrops{Type: raft.MessageType(t), QueueFull: f, StreamFailed: sf})
		}
	}
	return st
}

// AllStats returns the traffic counters of every peer.
func (t *Transport) AllStats() map[raft.ID]PeerStats {
	out := make(map[raft.ID]PeerStats, len(t.peers))
	for id := range t.peers {
		out[id] = t.Stats(id)
	}
	return out
}

// Close stops the sender goroutines and closes their connections.
func (t *Transport) Close() {
	t.stop()
	t.wg.Wait()
}

// connectParams is gRPC's connect backoff for a transport whose backoff
// is capped at maxDelay.
func connectParams(maxDelay time.Duration) grpc.ConnectParams {
	return grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  min(ConnectBackoffBase, maxDelay),
			Multiplier: ConnectBackoffMultiplier,
			Jitter:     ConnectBackoffJitter,
			MaxDelay:   maxDelay,
		},
		MinConnectTimeout: ConnectTimeout,
	}
}

// runPeer is peer p's sender goroutine.
func (t *Transport) runPeer(p *peer) {
	conn, err := grpc.NewClient(p.addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMessageBytes)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: ClientKeepaliveTime, Timeout: ClientKeepaliveTimeout}),
		grpc.WithConnectParams(connectParams(t.cfg.BackoffMax)),
	)
	if err != nil {
		// Only a malformed target fails here; nothing can be sent.
		t.logf("transport: peer %d at %q: %v", p.id, p.addr, err)
		for {
			select {
			case m := <-p.queue:
				p.drop(m, false)
			case <-t.ctx.Done():
				return
			}
		}
	}
	defer conn.Close()
	client := pb.NewRaftClient(conn)
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(p.id)))
	backoff := t.cfg.BackoffMin
	for t.ctx.Err() == nil {
		err := t.stream(client, p)
		if t.ctx.Err() != nil {
			return
		}
		p.stats.failures.Add(1)
		t.logf("transport: peer %d at %s: %v; reconnecting in about %v", p.id, p.addr, err, backoff)
		// Equal jitter: wait in [backoff/2, backoff].
		wait := backoff/2 + time.Duration(rng.Int64N(int64(backoff/2)+1))
		select {
		case <-time.After(wait):
		case <-t.ctx.Done():
			return
		}
		backoff = min(2*backoff, t.cfg.BackoffMax)
		// What queued up while the peer was unreachable is stale.
		for drained := false; !drained; {
			select {
			case m := <-p.queue:
				p.drop(m, false)
			default:
				drained = true
			}
		}
	}
}

// stream opens one stream to p and sends batches until it fails or the
// transport closes. It returns the error that ended the stream.
func (t *Transport) stream(client pb.RaftClient, p *peer) error {
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	// Wait for the first message before opening the stream, so an idle
	// peer costs nothing.
	var first raft.Message
	select {
	case first = <-p.queue:
	case <-t.ctx.Done():
		return t.ctx.Err()
	}
	s, err := client.Stream(ctx)
	if err != nil {
		p.drop(first, false)
		return err
	}
	pending := []raft.Message{first}
	for {
		batch, msgs, rest := t.batch(pending, p)
		n := len(msgs)
		if err := s.Send(batch); err != nil {
			for _, m := range msgs {
				p.drop(m, false)
			}
			for _, m := range rest {
				p.drop(m, false)
			}
			if errors.Is(err, io.EOF) {
				// The server ended the stream; its status says why.
				_, err = s.CloseAndRecv()
			}
			return err
		}
		p.stats.sent.Add(uint64(n))
		if len(rest) > 0 {
			pending = rest
			continue
		}
		select {
		case m := <-p.queue:
			pending = append(pending[:0], m)
		case <-t.ctx.Done():
			_, _ = s.CloseAndRecv()
			return t.ctx.Err()
		}
	}
}

// batch builds one MessageBatch from pending plus whatever else is queued
// for p right now, in order, up to MaxBatchBytes (a single larger message
// goes alone). It returns the batch, the messages in it, and the messages
// that did not fit, which open the next batch. A message that cannot be
// encoded is dropped.
func (t *Transport) batch(pending []raft.Message, p *peer) (*pb.MessageBatch, []raft.Message, []raft.Message) {
	b := &pb.MessageBatch{}
	size := 0
	var in, rest []raft.Message
	add := func(m raft.Message) {
		if len(rest) > 0 {
			rest = append(rest, m)
			return
		}
		pm, err := ToProto(m)
		if err != nil {
			p.drop(m, false)
			t.logf("transport: dropping message to %d: %v", p.id, err)
			return
		}
		sz := proto.Size(pm)
		if sz > t.cfg.MaxMessageBytes {
			// gRPC would refuse it (and end the stream). Chunked
			// InstallSnapshot is future work (docs/PLAN.md §17).
			p.drop(m, false)
			p.stats.tooLarge.Add(1)
			what := m.Type.String()
			if m.Snapshot != nil {
				what = fmt.Sprintf("the snapshot at index %d", m.Snapshot.Index)
			}
			t.logf("transport: dropping %s to %d: %d bytes encoded, above the %d-byte gRPC message limit; a follower that needs it cannot catch up (snapshots are sent in one message; chunking is future work)",
				what, p.id, sz, t.cfg.MaxMessageBytes)
			return
		}
		if len(b.Messages) > 0 && size+sz > t.cfg.MaxBatchBytes {
			rest = append(rest, m)
			return
		}
		b.Messages = append(b.Messages, pm)
		in = append(in, m)
		size += sz
	}
	for _, m := range pending {
		add(m)
	}
	for len(rest) == 0 {
		select {
		case m := <-p.queue:
			add(m)
		default:
			return b, in, rest
		}
	}
	return b, in, rest
}

func (t *Transport) logf(format string, args ...any) {
	if t.cfg.Logf != nil {
		t.cfg.Logf(format, args...)
	}
}

// Deliver hands one received message to the node. It may block (the
// node's inbox is full) until ctx is done.
type Deliver func(ctx context.Context, m raft.Message) error

// Server is the receiving side: the Raft gRPC service. Each peer's stream
// is served by its own gRPC goroutine, which converts every message and
// hands it to deliver in the order received.
type Server struct {
	pb.UnimplementedRaftServer
	deliver Deliver
	logf    func(format string, args ...any)
}

// NewServer returns the Raft service delivering to deliver.
func NewServer(deliver Deliver, logf func(format string, args ...any)) *Server {
	return &Server{deliver: deliver, logf: logf}
}

// Register registers the service on g.
func (s *Server) Register(g *grpc.Server) { pb.RegisterRaftServer(g, s) }

// ServerKeepaliveMinTime is the shortest interval between client pings
// the server accepts. It must not exceed ClientKeepaliveTime: gRPC's
// default (5 minutes) made the server answer the third early ping on an
// idle stream with a too_many_pings GoAway, which cut the stream and
// dropped the next message (TestRegression_IdleStreamSurvivesKeepalivePings).
const ServerKeepaliveMinTime = ClientKeepaliveTime / 2

// ServerOptions are the gRPC server options the transport needs: the
// message size limit, and a keepalive enforcement policy that accepts the
// pings of every transport client (ClientKeepaliveTime), also on a
// connection without an open stream.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             ServerKeepaliveMinTime,
			PermitWithoutStream: true,
		}),
	}
}

// Stream implements pb.RaftServer.
func (s *Server) Stream(stream grpc.ClientStreamingServer[pb.MessageBatch, pb.StreamAck]) error {
	ctx := stream.Context()
	for {
		b, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&pb.StreamAck{})
		}
		if err != nil {
			return err
		}
		for _, pm := range b.GetMessages() {
			m, err := FromProto(pm)
			if err != nil {
				if s.logf != nil {
					s.logf("transport: dropping a received message: %v", err)
				}
				continue
			}
			if err := s.deliver(ctx, m); err != nil {
				return err
			}
		}
	}
}
