package transport

import (
	"context"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

// fullMessage returns a message of type t with every field set to a
// distinct non-zero value, so a field lost in conversion shows.
func fullMessage(t raft.MessageType) raft.Message {
	return raft.Message{
		Type: t, From: 3, To: 5, Term: 7,
		LastLogIndex: 11, LastLogTerm: 13, VoteGranted: true,
		PrevLogIndex: 17, PrevLogTerm: 19,
		Entries: []raft.Entry{
			{Index: 18, Term: 19, Type: raft.EntryNoop},
			{Index: 19, Term: 19, Type: raft.EntryNormal, Data: []byte("put k v")},
		},
		LeaderCommit: 23, Success: true, MatchIndex: 29,
		ConflictIndex: 31, ConflictTerm: 37, RejectIndex: 41, Context: 53,
		Snapshot: &raft.Snapshot{Index: 43, Term: 47, Data: []byte("snapshot")},
	}
}

// TestConvert_RoundTripEveryMessageType: every message type survives
// raft -> proto -> raft unchanged, with every field set, and with every
// optional part absent.
func TestConvert_RoundTripEveryMessageType(t *testing.T) {
	types := []raft.MessageType{raft.MsgVote, raft.MsgVoteResp, raft.MsgApp, raft.MsgAppResp, raft.MsgSnap, raft.MsgSnapResp}
	for _, mt := range types {
		for _, m := range []raft.Message{fullMessage(mt), {Type: mt, From: 1, To: 2, Term: 1}} {
			t.Run(mt.String(), func(t *testing.T) {
				pm, err := ToProto(m)
				if err != nil {
					t.Fatal(err)
				}
				got, err := FromProto(pm)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, m) {
					t.Fatalf("round trip:\n got %+v\nwant %+v", got, m)
				}
			})
		}
	}
}

// TestConvert_RejectsUnknownTypes: unknown message or entry types are
// errors in both directions, never silently converted.
func TestConvert_RejectsUnknownTypes(t *testing.T) {
	if _, err := ToProto(raft.Message{Type: 99}); err == nil {
		t.Fatal("ToProto accepted an unknown message type")
	}
	if _, err := ToProto(raft.Message{Type: raft.MsgApp, Entries: []raft.Entry{{Type: 9}}}); err == nil {
		t.Fatal("ToProto accepted an unknown entry type")
	}
	if _, err := FromProto(&pb.Message{Type: pb.MessageType_MESSAGE_TYPE_UNSPECIFIED}); err == nil {
		t.Fatal("FromProto accepted MESSAGE_TYPE_UNSPECIFIED")
	}
	if _, err := FromProto(&pb.Message{Type: pb.MessageType_MESSAGE_TYPE_APP, Entries: []*pb.Entry{{Type: 7}}}); err == nil {
		t.Fatal("FromProto accepted an unknown entry type")
	}
	if _, err := FromProto(nil); err == nil {
		t.Fatal("FromProto accepted nil")
	}
}

// receiver is a Raft gRPC server collecting what it receives.
type receiver struct {
	mu   sync.Mutex
	msgs []raft.Message
	lis  net.Listener
	g    *grpc.Server
}

func startReceiver(t *testing.T, addr string) *receiver {
	t.Helper()
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	r := &receiver{lis: lis, g: grpc.NewServer(ServerOptions()...)}
	NewServer(func(_ context.Context, m raft.Message) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.msgs = append(r.msgs, m)
		return nil
	}, nil).Register(r.g)
	go func() { _ = r.g.Serve(lis) }()
	t.Cleanup(r.g.Stop)
	return r
}

func (r *receiver) received() []raft.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]raft.Message(nil), r.msgs...)
}

// eventually polls cond until it holds or the deadline passes.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %v: %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newTransport(t *testing.T, cfg Config) *Transport {
	t.Helper()
	tr, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

// TestTransport_DeliversInOrderAcrossBatches: messages to one peer arrive
// in the order they were sent, also when large entries split them over
// many batches.
func TestTransport_DeliversInOrderAcrossBatches(t *testing.T) {
	r := startReceiver(t, "127.0.0.1:0")
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: r.lis.Addr().String()}, MaxBatchBytes: 2 << 10})
	const n = 300
	for i := range n {
		m := raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: uint64(i)}
		if i%10 == 0 {
			m.Entries = []raft.Entry{{Index: uint64(i) + 1, Term: 1, Data: make([]byte, 1500)}}
		}
		tr.Send([]raft.Message{m})
		if i%50 == 0 {
			time.Sleep(time.Millisecond) // let some batches go out alone
		}
	}
	eventually(t, 10*time.Second, "all messages delivered", func() bool { return len(r.received()) == n })
	for i, m := range r.received() {
		if m.PrevLogIndex != uint64(i) {
			t.Fatalf("message %d has PrevLogIndex %d: out of order", i, m.PrevLogIndex)
		}
	}
	if st := tr.Stats(2); st.Sent != n || st.Dropped != 0 {
		t.Fatalf("stats %+v, want %d sent and none dropped", st, n)
	}
}

// TestTransport_SendNeverBlocks: with the peer unreachable, Send returns
// at once however many messages it gets; the bounded queue drops the
// excess (Raft tolerates message loss).
func TestTransport_SendNeverBlocks(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close() // nothing listens there now
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: addr}, QueueSize: 16})
	start := time.Now()
	for range 10_000 {
		tr.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 2, Term: 1}})
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("10,000 Sends took %v", d)
	}
	if st := tr.Stats(2); st.Dropped < 10_000-16-1 {
		t.Fatalf("stats %+v, want almost every message dropped", st)
	}
	// Messages to unknown peers are dropped too, without blocking.
	tr.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 9}})
}

// TestTransport_ReconnectsAfterThePeerRestarts: the peer's server goes
// away and comes back on the same address; the sender reconnects with
// backoff and messages sent after the restart arrive.
func TestTransport_ReconnectsAfterThePeerRestarts(t *testing.T) {
	r := startReceiver(t, "127.0.0.1:0")
	addr := r.lis.Addr().String()
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: addr}, BackoffMax: 50 * time.Millisecond})
	send := func(i int) { tr.Send([]raft.Message{{Type: raft.MsgVote, From: 1, To: 2, Term: uint64(i)}}) }
	send(1)
	eventually(t, 5*time.Second, "first message", func() bool { return len(r.received()) == 1 })
	r.g.Stop()
	// Sends while the peer is down fail and are dropped.
	for i := 2; i < 20; i++ {
		send(i)
		time.Sleep(2 * time.Millisecond)
	}
	var r2 *receiver
	eventually(t, 5*time.Second, "restart the receiver on the same address", func() bool {
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			return false
		}
		lis.Close()
		r2 = startReceiver(t, addr)
		return true
	})
	eventually(t, 10*time.Second, "a message after the restart", func() bool {
		send(100)
		for _, m := range r2.received() {
			if m.Term == 100 {
				return true
			}
		}
		return false
	})
	if st := tr.Stats(2); st.Failures == 0 {
		t.Fatalf("stats %+v, want at least one failure", st)
	}
}

// TestTransport_RejectsBadConfig: the node itself or None as a peer.
func TestTransport_RejectsBadConfig(t *testing.T) {
	for _, cfg := range []Config{{ID: 0}, {ID: 1, Peers: map[raft.ID]string{1: "x"}}, {ID: 1, Peers: map[raft.ID]string{0: "x"}}} {
		if tr, err := New(cfg); err == nil {
			tr.Close()
			t.Fatalf("New(%+v) accepted", cfg)
		}
	}
}

// TestServer_DeliverErrorEndsTheStream: when the node cannot take a
// message (it is shutting down), the stream ends and the sender
// reconnects later.
func TestServer_DeliverErrorEndsTheStream(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	var mu sync.Mutex
	calls := 0
	NewServer(func(ctx context.Context, m raft.Message) error {
		mu.Lock()
		defer mu.Unlock()
		calls++
		return context.Canceled
	}, nil).Register(g)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: lis.Addr().String()}, BackoffMax: 20 * time.Millisecond})
	eventually(t, 5*time.Second, "a failed stream", func() bool {
		tr.Send([]raft.Message{{Type: raft.MsgVote, From: 1, To: 2, Term: 1}})
		return tr.Stats(2).Failures > 0
	})
}
