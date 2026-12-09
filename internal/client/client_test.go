package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

// fakeKV is a scripted KV server: answer decides each reply and every
// request is recorded.
type fakeKV struct {
	pb.UnimplementedKVServer
	mu     sync.Mutex
	reqs   []*pb.KVRequest
	answer func(n int, req *pb.KVRequest) *pb.KVResponse
}

func (f *fakeKV) Do(_ context.Context, req *pb.KVRequest) (*pb.KVResponse, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	n := len(f.reqs)
	f.mu.Unlock()
	return f.answer(n, req), nil
}

func (f *fakeKV) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	return &pb.StatusResponse{Id: 7, Role: "Leader", Term: 3}, nil
}

func (f *fakeKV) requests() []*pb.KVRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*pb.KVRequest(nil), f.reqs...)
}

func serve(t *testing.T, f *fakeKV) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterKVServer(g, f)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	return lis.Addr().String()
}

func deadAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close()
	return addr
}

func newClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func ok(value string, found bool) *pb.KVResponse {
	return &pb.KVResponse{Status: pb.KVStatus_KV_STATUS_OK, Value: []byte(value), Found: found}
}

// TestClient_RedirectsToTheHintedLeader: a NOT_LEADER reply with a hint
// sends the next attempt to the hinted server at once, with the same
// (client ID, seq).
func TestClient_RedirectsToTheHintedLeader(t *testing.T) {
	follower := &fakeKV{answer: func(int, *pb.KVRequest) *pb.KVResponse {
		return &pb.KVResponse{Status: pb.KVStatus_KV_STATUS_NOT_LEADER, LeaderHint: 2}
	}}
	leader := &fakeKV{answer: func(int, *pb.KVRequest) *pb.KVResponse { return ok("", false) }}
	c := newClient(t, Config{Servers: map[clientsm.ServerID]string{1: serve(t, follower), 2: serve(t, leader)}})
	res, err := c.Do(context.Background(), clientsm.Op{Kind: clientsm.Put, Key: "k", Value: []byte("v")})
	if err != nil {
		t.Fatal(err)
	}
	if res.Attempts != 2 || res.Server != 2 {
		t.Fatalf("result: %d attempts, answered by %d; want 2 attempts answered by the leader 2", res.Attempts, res.Server)
	}
	f, l := follower.requests(), leader.requests()
	if len(f) != 1 || len(l) != 1 {
		t.Fatalf("follower got %d requests, leader %d; want 1 each", len(f), len(l))
	}
	if f[0].GetClientId() != c.ClientID() || l[0].GetClientId() != c.ClientID() || f[0].GetSeq() != 1 || l[0].GetSeq() != 1 ||
		l[0].GetOp() != pb.Op_OP_PUT || string(l[0].GetValue()) != "v" {
		t.Fatalf("requests %v / %v", f[0], l[0])
	}
}

// TestClient_RetriesWithTheSameSeq: RETRY and TIMEOUT answers make the
// client retry the same (client ID, seq) after a backoff; the next
// operation uses seq+1.
func TestClient_RetriesWithTheSameSeq(t *testing.T) {
	srv := &fakeKV{answer: func(n int, req *pb.KVRequest) *pb.KVResponse {
		switch n {
		case 1:
			return &pb.KVResponse{Status: pb.KVStatus_KV_STATUS_RETRY}
		case 2:
			return &pb.KVResponse{Status: pb.KVStatus_KV_STATUS_TIMEOUT}
		}
		return ok("val", true)
	}}
	c := newClient(t, Config{Servers: map[clientsm.ServerID]string{1: serve(t, srv)}})
	res, err := c.Do(context.Background(), clientsm.Op{Kind: clientsm.Get, Key: "k"})
	if err != nil || !res.Found || string(res.Value) != "val" || res.Attempts != 3 || res.Server != 1 {
		t.Fatalf("Get = %+v %v, want val found after 3 attempts at server 1", res, err)
	}
	if existed, err := c.Delete(context.Background(), "k"); err != nil || !existed {
		t.Fatalf("Delete = %v %v", existed, err)
	}
	reqs := srv.requests()
	if len(reqs) != 4 {
		t.Fatalf("%d requests, want 3 attempts of the Get and 1 of the Delete", len(reqs))
	}
	for i, want := range []uint64{1, 1, 1, 2} {
		if reqs[i].GetSeq() != want {
			t.Fatalf("request %d has seq %d, want %d", i, reqs[i].GetSeq(), want)
		}
	}
}

// TestClient_UnknownWhenNoLeaderIsReachable: with every server down, the
// operation ends at its deadline with an *UnknownError that says so.
func TestClient_UnknownWhenNoLeaderIsReachable(t *testing.T) {
	c := newClient(t, Config{
		Servers:        map[clientsm.ServerID]string{1: deadAddr(t), 2: deadAddr(t)},
		AttemptTimeout: 100 * time.Millisecond, OpTimeout: 500 * time.Millisecond,
	})
	start := time.Now()
	err := c.Put(context.Background(), "k", []byte("v"))
	var ue *UnknownError
	if !errors.As(err, &ue) || ue.Attempts == 0 || ue.Unreachable == 0 || ue.LastErr == nil {
		t.Fatalf("err = %v, want an UnknownError with unreachable attempts", err)
	}
	if d := time.Since(start); d < 400*time.Millisecond || d > 10*time.Second {
		t.Fatalf("returned after %v, want about the 500 ms deadline", d)
	}
}

// TestClient_ContextEndsTheOperationAsUnknown: a cancelled context ends
// the operation as unknown, and the client stays usable.
func TestClient_ContextEndsTheOperationAsUnknown(t *testing.T) {
	var mu sync.Mutex
	block := true
	srv := &fakeKV{answer: func(int, *pb.KVRequest) *pb.KVResponse {
		mu.Lock()
		b := block
		mu.Unlock()
		if b {
			time.Sleep(200 * time.Millisecond)
			return &pb.KVResponse{Status: pb.KVStatus_KV_STATUS_TIMEOUT}
		}
		return ok("", false)
	}}
	c := newClient(t, Config{Servers: map[clientsm.ServerID]string{1: serve(t, srv)}})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := c.Put(ctx, "k", []byte("v"))
	var ue *UnknownError
	if !errors.As(err, &ue) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want an UnknownError caused by the context", err)
	}
	mu.Lock()
	block = false
	mu.Unlock()
	if err := c.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("the next operation: %v", err)
	}
	if reqs := srv.requests(); reqs[len(reqs)-1].GetSeq() != 2 {
		t.Fatalf("the next operation used seq %d, want 2", reqs[len(reqs)-1].GetSeq())
	}
}

// TestClient_RandomClientIDs: client IDs come from crypto/rand, are never
// 0, and differ between clients (decision D8).
func TestClient_RandomClientIDs(t *testing.T) {
	seen := map[uint64]bool{}
	for range 20 {
		c := newClient(t, Config{Servers: map[clientsm.ServerID]string{1: "127.0.0.1:1"}})
		if c.ClientID() == 0 || seen[c.ClientID()] {
			t.Fatalf("client ID %d is zero or repeated", c.ClientID())
		}
		seen[c.ClientID()] = true
	}
	if c := newClient(t, Config{Servers: map[clientsm.ServerID]string{1: "x:1"}, ClientID: 42}); c.ClientID() != 42 {
		t.Fatalf("explicit ClientID ignored: %d", c.ClientID())
	}
}

// TestClient_Status asks one server for its state.
func TestClient_Status(t *testing.T) {
	c := newClient(t, Config{Servers: map[clientsm.ServerID]string{1: serve(t, &fakeKV{})}})
	st, err := c.Status(context.Background(), 1)
	if err != nil || st.GetId() != 7 || st.GetRole() != "Leader" {
		t.Fatalf("Status = %v, %v", st, err)
	}
	if _, err := c.Status(context.Background(), 9); err == nil {
		t.Fatal("Status of an unknown server succeeded")
	}
}
