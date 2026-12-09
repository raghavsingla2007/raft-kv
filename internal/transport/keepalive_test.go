package transport

import (
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/grpclog"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// grpcLog captures everything gRPC logs in this package's tests, so a
// test can assert that gRPC never complained (for example about a
// too_many_pings GoAway). It is installed once, before any test runs
// (grpclog.SetLoggerV2 must not race with gRPC's own goroutines).
var grpcLog = &captureLogger{}

func TestMain(m *testing.M) {
	grpclog.SetLoggerV2(grpcLog)
	os.Exit(m.Run())
}

// captureLogger is a grpclog.LoggerV2 that keeps every line.
type captureLogger struct {
	mu    sync.Mutex
	lines []string
}

func (l *captureLogger) add(level string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, level+": "+fmt.Sprint(args...))
}

func (l *captureLogger) contains(s string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, line := range l.lines {
		if strings.Contains(line, s) {
			out = append(out, line)
		}
	}
	return out
}

func (l *captureLogger) Info(args ...any)   { l.add("INFO", args...) }
func (l *captureLogger) Infoln(args ...any) { l.add("INFO", args...) }
func (l *captureLogger) Infof(format string, args ...any) {
	l.add("INFO", fmt.Sprintf(format, args...))
}
func (l *captureLogger) Warning(args ...any)   { l.add("WARNING", args...) }
func (l *captureLogger) Warningln(args ...any) { l.add("WARNING", args...) }
func (l *captureLogger) Warningf(format string, args ...any) {
	l.add("WARNING", fmt.Sprintf(format, args...))
}
func (l *captureLogger) Error(args ...any)   { l.add("ERROR", args...) }
func (l *captureLogger) Errorln(args ...any) { l.add("ERROR", args...) }
func (l *captureLogger) Errorf(format string, args ...any) {
	l.add("ERROR", fmt.Sprintf(format, args...))
}
func (l *captureLogger) Fatal(args ...any)   { l.add("FATAL", args...); os.Exit(1) }
func (l *captureLogger) Fatalln(args ...any) { l.add("FATAL", args...); os.Exit(1) }
func (l *captureLogger) Fatalf(format string, args ...any) {
	l.add("FATAL", fmt.Sprintf(format, args...))
	os.Exit(1)
}
func (l *captureLogger) V(int) bool { return true }

// TestRegression_IdleStreamSurvivesKeepalivePings: two transports whose
// streams stay open but idle for longer than several client keepalive
// intervals (gRPC sends a ping every ClientKeepaliveTime on an idle
// connection with an open stream) still deliver a vote and an append
// afterwards, on the same streams, and gRPC never sends a too_many_pings
// GoAway. Before the fix the server kept gRPC's default enforcement
// policy (at most one ping per 5 minutes): its third early ping, about
// 40 s into an idle stream, made it close the connection with
// ENHANCE_YOUR_CALM "too_many_pings", so the next message (often a vote:
// streams between followers carry traffic only during elections) was
// dropped and the stream reconnected with backoff.
func TestRegression_IdleStreamSurvivesKeepalivePings(t *testing.T) {
	t.Parallel()
	r1 := startReceiver(t, "127.0.0.1:0")
	r2 := startReceiver(t, "127.0.0.1:0")
	var mu sync.Mutex
	var logs []string
	logf := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		logs = append(logs, fmt.Sprintf(format, args...))
	}
	t1 := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: r2.lis.Addr().String()}, Logf: logf})
	t2 := newTransport(t, Config{ID: 2, Peers: map[raft.ID]string{1: r1.lis.Addr().String()}, Logf: logf})
	t1.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 2, Term: 1}})
	t2.Send([]raft.Message{{Type: raft.MsgAppResp, From: 2, To: 1, Term: 1, Success: true}})
	eventually(t, 5*time.Second, "the first messages", func() bool { return len(r1.received()) == 1 && len(r2.received()) == 1 })

	// Idle for more than four keepalive intervals: enough for the default
	// server policy to have sent its GoAway (after the fourth ping).
	idle := 4*ClientKeepaliveTime + 5*time.Second
	t.Logf("streams idle for %v", idle)
	time.Sleep(idle)

	t1.Send([]raft.Message{{Type: raft.MsgVote, From: 1, To: 2, Term: 2, LastLogIndex: 1, LastLogTerm: 1}})
	t2.Send([]raft.Message{{Type: raft.MsgApp, From: 2, To: 1, Term: 2}})
	eventually(t, 5*time.Second, "a vote and an append after the idle period", func() bool {
		return len(r1.received()) == 2 && len(r2.received()) == 2
	})
	if got := r2.received()[1]; got.Type != raft.MsgVote || got.Term != 2 {
		t.Fatalf("node 2 got %+v after the idle period, want the term-2 vote", got)
	}
	for _, tr := range []*Transport{t1, t2} {
		for _, id := range []raft.ID{1, 2} {
			if st := tr.Stats(id); st.Failures != 0 || st.Dropped != 0 {
				t.Errorf("stats to %d: %+v, want no failure and no drop (the idle stream must survive)", id, st)
			}
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, l := range logs {
		if strings.Contains(l, "too_many_pings") || strings.Contains(l, "ENHANCE_YOUR_CALM") {
			t.Errorf("transport log: %s", l)
		}
	}
	for _, l := range grpcLog.contains("too_many_pings") {
		t.Errorf("gRPC log: %s", l)
	}
}

// TestKeepalive_ServerAcceptsTheClientsPings: the server's enforcement
// policy accepts a ping as often as a transport client sends one, also
// without an open stream, so it never answers with a too_many_pings
// GoAway (the fast check of the rule the regression test above shows).
func TestKeepalive_ServerAcceptsTheClientsPings(t *testing.T) {
	if ServerKeepaliveMinTime <= 0 || ServerKeepaliveMinTime > ClientKeepaliveTime {
		t.Fatalf("server accepts pings every %v, clients ping every %v", ServerKeepaliveMinTime, ClientKeepaliveTime)
	}
	if len(ServerOptions()) < 2 {
		t.Fatal("ServerOptions has no keepalive enforcement policy")
	}
}

// TestConnectBackoff_CappedBelowTheElectionTimeout: gRPC's connect
// backoff starts at ConnectBackoffBase and never exceeds the transport's
// BackoffMax, which defaults to a fraction of the real server's minimum
// election timeout (150 ms), instead of gRPC's default 1 s base and 120 s
// maximum (TestRegression_RestartedFollowerIsReachableAtOnce in
// internal/server shows the effect).
func TestConnectBackoff_CappedBelowTheElectionTimeout(t *testing.T) {
	if DefaultBackoffMax > 150*time.Millisecond/3 {
		t.Fatalf("DefaultBackoffMax %v is not below a third of the 150 ms minimum election timeout", DefaultBackoffMax)
	}
	for _, maxDelay := range []time.Duration{DefaultBackoffMax, 5 * time.Millisecond} {
		p := connectParams(maxDelay)
		if p.Backoff.MaxDelay != maxDelay || p.Backoff.BaseDelay > maxDelay || p.Backoff.BaseDelay <= 0 {
			t.Fatalf("connectParams(%v) = %+v", maxDelay, p.Backoff)
		}
		if p.Backoff.Jitter <= 0 || p.Backoff.Multiplier <= 1 || p.MinConnectTimeout <= 0 {
			t.Fatalf("connectParams(%v) = %+v", maxDelay, p)
		}
	}
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: "127.0.0.1:1"}})
	if tr.cfg.BackoffMax != DefaultBackoffMax {
		t.Fatalf("default BackoffMax %v, want %v", tr.cfg.BackoffMax, DefaultBackoffMax)
	}
}

// TestTransport_CountsDropsByType: drops are split by message type and by
// reason (a full queue here; the peer is unreachable).
func TestTransport_CountsDropsByType(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close()
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: addr}, QueueSize: 1})
	for range 50 {
		tr.Send([]raft.Message{{Type: raft.MsgApp, From: 1, To: 2, Term: 1}, {Type: raft.MsgVote, From: 1, To: 2, Term: 1}})
	}
	st := tr.Stats(2)
	var full, failed uint64
	types := map[raft.MessageType]bool{}
	for _, d := range st.DroppedByType {
		full += d.QueueFull
		failed += d.StreamFailed
		types[d.Type] = true
	}
	if full == 0 || !types[raft.MsgApp] || !types[raft.MsgVote] {
		t.Fatalf("drops by type %+v: want queue-full drops of both types", st.DroppedByType)
	}
	if full+failed != st.Dropped {
		t.Fatalf("drops by type add up to %d, Dropped is %d", full+failed, st.Dropped)
	}
	if all := tr.AllStats(); len(all) != 1 || all[2].Dropped < st.Dropped {
		t.Fatalf("AllStats %+v", all)
	}
}
