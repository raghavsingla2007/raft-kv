package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/kv"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/storage"
)

// testNet connects in-process servers: Send drops each message into the
// recipient's inbox (or drops it if the inbox is full or the link is cut),
// and one goroutine per server feeds its inbox to Server.Step.
type testNet struct {
	t     *testing.T
	ids   []raft.ID
	mu    sync.Mutex
	nodes map[raft.ID]*testNode
	cut   map[[2]raft.ID]bool // directed links that drop everything
}

type testNode struct {
	id     raft.ID
	dir    string
	st     *recordingStorage
	srv    *Server
	inbox  chan raft.Message
	cancel context.CancelFunc
	done   chan struct{}
}

func newTestNet(t *testing.T, n int) *testNet {
	tn := &testNet{t: t, nodes: map[raft.ID]*testNode{}, cut: map[[2]raft.ID]bool{}}
	for i := 1; i <= n; i++ {
		tn.ids = append(tn.ids, raft.ID(i))
	}
	return tn
}

// start starts node id from its data directory (created on first start).
func (tn *testNet) start(id raft.ID, cfg Config) *testNode {
	tn.t.Helper()
	tn.mu.Lock()
	nd := tn.nodes[id]
	tn.mu.Unlock()
	dir := ""
	if nd != nil {
		dir = nd.dir
	} else {
		dir = tn.t.TempDir()
	}
	w, err := storage.OpenWAL(dir, storage.WALOptions{NoSync: true})
	if err != nil {
		tn.t.Fatal(err)
	}
	rec := &recordingStorage{inner: w}
	cfg.ID, cfg.Peers, cfg.Storage = id, tn.ids, rec
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 5 * time.Millisecond
	}
	cfg.Send = func(ms []raft.Message) { tn.send(id, rec, ms) }
	srv, err := New(cfg)
	if err != nil {
		tn.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	nd = &testNode{id: id, dir: dir, st: rec, srv: srv, inbox: make(chan raft.Message, 1024), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(nd.done)
		_ = srv.Run(ctx)
		w.Close()
	}()
	go func() {
		for {
			select {
			case m := <-nd.inbox:
				if srv.Step(ctx, m) != nil {
					return
				}
			case <-srv.Done():
				return
			}
		}
	}()
	tn.mu.Lock()
	tn.nodes[id] = nd
	tn.mu.Unlock()
	tn.t.Cleanup(func() { tn.stop(id) })
	return nd
}

// stop stops node id (like a crash: in-flight messages to it are lost).
func (tn *testNet) stop(id raft.ID) {
	tn.mu.Lock()
	nd := tn.nodes[id]
	tn.mu.Unlock()
	if nd == nil {
		return
	}
	nd.cancel()
	<-nd.done
}

func (tn *testNet) send(from raft.ID, st *recordingStorage, ms []raft.Message) {
	for _, m := range ms {
		if err := st.checkSendable(m); err != nil {
			tn.t.Errorf("node %d: %v", from, err)
		}
		tn.mu.Lock()
		nd, cut := tn.nodes[m.To], tn.cut[[2]raft.ID{from, m.To}]
		tn.mu.Unlock()
		if nd == nil || cut {
			continue
		}
		select {
		case nd.inbox <- m:
		case <-nd.done:
		default:
		}
	}
}

// isolate cuts (or restores) every link to and from id.
func (tn *testNet) isolate(id raft.ID, cut bool) {
	tn.mu.Lock()
	defer tn.mu.Unlock()
	for _, o := range tn.ids {
		if o != id {
			tn.cut[[2]raft.ID{id, o}] = cut
			tn.cut[[2]raft.ID{o, id}] = cut
		}
	}
}

// leader waits for a node among ids that reports itself leader and that
// every other running node among ids follows.
func (tn *testNet) leader(ids ...raft.ID) raft.ID {
	tn.t.Helper()
	var lead raft.ID
	eventually(tn.t, 10*time.Second, "a leader", func() bool {
		lead = 0
		for _, id := range ids {
			st, err := tn.nodes[id].srv.Status(context.Background())
			if err != nil {
				return false
			}
			if st.Role == raft.RoleLeader {
				lead = id
			}
		}
		return lead != 0
	})
	return lead
}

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

// recordingStorage wraps the node's storage, counts Saves and keeps the
// durable hard state and log positions, so the network can check every
// message against what is durable when it is sent (P20).
type recordingStorage struct {
	inner storage.Storage
	mu    sync.Mutex
	saves int
	empty int // Saves with nothing to persist (must stay 0)
	hs    raft.HardState
	base  uint64   // the durable snapshot's index (0: none)
	bterm uint64   // its term
	terms []uint64 // terms[i] is the durable term of entry base+1+i
	fail  error    // if set, Save returns it
}

// rebase moves the mirror onto snapshot (index, term) with the storage
// rule (Fig. 13): the entries after it stay only if the entry there has
// its term.
func (r *recordingStorage) rebase(index, term uint64) {
	if t, ok := r.termAt(index); ok && t == term && index >= r.base {
		r.terms = append([]uint64(nil), r.terms[index-r.base:]...)
	} else {
		r.terms = nil
	}
	r.base, r.bterm = index, term
}

// termAt returns the durable term at index i; an index inside the
// snapshot is covered (ok, term unknown).
func (r *recordingStorage) termAt(i uint64) (uint64, bool) {
	switch {
	case i == r.base:
		return r.bterm, true
	case i < r.base:
		return 0, true
	case i > r.base+uint64(len(r.terms)):
		return 0, false
	}
	return r.terms[i-r.base-1], true
}

func (r *recordingStorage) Load() (raft.RestoredState, error) {
	rs, err := r.inner.Load()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hs = rs.HardState
	if rs.Snapshot != nil {
		r.base, r.bterm = rs.Snapshot.Index, rs.Snapshot.Term
	}
	for _, e := range rs.Entries {
		r.terms = append(r.terms, e.Term)
	}
	return rs, err
}

func (r *recordingStorage) Save(hs *raft.HardState, trunc uint64, ents []raft.Entry, snap *raft.Snapshot) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saves++
	if hs == nil && trunc == 0 && len(ents) == 0 && snap == nil {
		r.empty++
	}
	if r.fail != nil {
		return r.fail
	}
	if err := r.inner.Save(hs, trunc, ents, snap); err != nil {
		return err
	}
	if hs != nil {
		r.hs = *hs
	}
	if snap != nil {
		r.rebase(snap.Index, snap.Term)
	}
	if trunc != 0 && trunc <= r.base+uint64(len(r.terms)) {
		r.terms = r.terms[:trunc-1-r.base]
	}
	for _, e := range ents {
		r.terms = append(r.terms, e.Term)
	}
	return nil
}

// Compact persists a snapshot the node took and moves the mirror onto it.
func (r *recordingStorage) Compact(snap raft.Snapshot) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.inner.Compact(snap); err != nil {
		return err
	}
	r.rebase(snap.Index, snap.Term)
	return nil
}

// checkSendable checks m against the durable state (docs/PLAN.md §4.5
// persistence ordering): the durable term covers m.Term; a vote request or
// grant has its vote durable; an append's entries and a success reply's
// acknowledged entry are durable with the same term.
func (r *recordingStorage) checkSendable(m raft.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hs.Term < m.Term {
		return fmt.Errorf("sent %v in term %d with durable term %d", m.Type, m.Term, r.hs.Term)
	}
	if r.hs.Term > m.Term {
		return nil
	}
	termAt := r.termAt
	switch {
	case m.Type == raft.MsgVote && r.hs.Vote != m.From:
		return fmt.Errorf("sent MsgVote without a durable self-vote")
	case m.Type == raft.MsgVoteResp && m.VoteGranted && r.hs.Vote != m.To:
		return fmt.Errorf("granted a vote to %d with durable vote %d", m.To, r.hs.Vote)
	case m.Type == raft.MsgApp:
		for _, e := range m.Entries {
			if t, ok := termAt(e.Index); !ok || t != e.Term {
				return fmt.Errorf("sent entry (%d, t%d) that is not durable", e.Index, e.Term)
			}
		}
	case m.Type == raft.MsgAppResp && m.Success, m.Type == raft.MsgSnapResp:
		if _, ok := termAt(m.MatchIndex); !ok {
			return fmt.Errorf("acknowledged index %d with durable entries up to %d", m.MatchIndex, r.base+uint64(len(r.terms)))
		}
	case m.Type == raft.MsgSnap:
		if t, ok := termAt(m.Snapshot.Index); !ok || (m.Snapshot.Index == r.base && t != m.Snapshot.Term) {
			return fmt.Errorf("sent the snapshot at (%d, t%d), which is not durable", m.Snapshot.Index, m.Snapshot.Term)
		}
	}
	return nil
}

var clientSeq struct {
	mu  sync.Mutex
	seq uint64
}

// cmd builds a command of a fresh session-less client sequence.
func cmd(op kv.Op, key, value string) kv.Command {
	clientSeq.mu.Lock()
	defer clientSeq.mu.Unlock()
	clientSeq.seq++
	c := kv.Command{ClientID: 1000 + clientSeq.seq, Seq: 1, Op: op, Key: key}
	if op == kv.OpPut {
		c.Value = []byte(value)
	}
	return c
}

// doAtLeader retries c at the current leader until it is applied.
func (tn *testNet) doAtLeader(c kv.Command, ids ...raft.ID) Response {
	tn.t.Helper()
	var r Response
	eventually(tn.t, 10*time.Second, fmt.Sprintf("%v %q applied", c.Op, c.Key), func() bool {
		lead := tn.leader(ids...)
		var err error
		r, err = tn.nodes[lead].srv.Do(context.Background(), c)
		if err != nil {
			tn.t.Fatal(err)
		}
		return r.Status == StatusOK
	})
	return r
}

// TestServer_ServesRequestsThroughTheLog: a 3-node cluster elects a
// leader and answers Put, Get and Delete, all through the log; every
// follower applies the same entries; nothing left a node before its
// state was durable, and no Save was empty.
func TestServer_ServesRequestsThroughTheLog(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{})
	}
	tn.doAtLeader(cmd(kv.OpPut, "a", "1"), tn.ids...)
	if r := tn.doAtLeader(cmd(kv.OpGet, "a", ""), tn.ids...); !r.Found || string(r.Value) != "1" {
		t.Fatalf("Get a = %+v", r)
	}
	if r := tn.doAtLeader(cmd(kv.OpDelete, "a", ""), tn.ids...); !r.Found {
		t.Fatalf("Delete a = %+v, want found", r)
	}
	if r := tn.doAtLeader(cmd(kv.OpGet, "a", ""), tn.ids...); r.Found {
		t.Fatalf("Get a after delete = %+v", r)
	}
	lead := tn.leader(tn.ids...)
	ls, _ := tn.nodes[lead].srv.Status(context.Background())
	eventually(t, 5*time.Second, "every node applied the leader's commit index", func() bool {
		for _, id := range tn.ids {
			st, err := tn.nodes[id].srv.Status(context.Background())
			if err != nil || st.AppliedIndex < ls.Commit {
				return false
			}
		}
		return true
	})
	for _, id := range tn.ids {
		st := tn.nodes[id].st
		st.mu.Lock()
		saves, empty := st.saves, st.empty
		st.mu.Unlock()
		if saves == 0 || empty != 0 {
			t.Fatalf("node %d: %d saves, %d empty; want some and none empty", id, saves, empty)
		}
	}
}

// TestServer_FollowerAnswersNotLeaderWithHint: a follower does not propose;
// it names the leader.
func TestServer_FollowerAnswersNotLeaderWithHint(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{})
	}
	lead := tn.leader(tn.ids...)
	tn.doAtLeader(cmd(kv.OpPut, "x", "y"), tn.ids...) // the followers know the leader now
	for _, id := range tn.ids {
		if id == lead {
			continue
		}
		eventually(t, 5*time.Second, "NotLeader with the leader as hint", func() bool {
			r, err := tn.nodes[id].srv.Do(context.Background(), cmd(kv.OpGet, "x", ""))
			return err == nil && r.Status == StatusNotLeader && r.LeaderHint == uint64(lead)
		})
	}
}

// TestServer_LeadershipLossFailsWaiters: a request waits at a leader that
// is then cut off; the others elect a new leader, and once the old leader
// hears of the higher term it steps down and answers the waiting request
// with StatusRetry, long before the server-side deadline.
func TestServer_LeadershipLossFailsWaiters(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{RequestTimeout: time.Minute})
	}
	old := tn.leader(tn.ids...)
	tn.doAtLeader(cmd(kv.OpPut, "k", "0"), tn.ids...)
	tn.isolate(old, true)
	result := make(chan Response, 1)
	start := time.Now()
	go func() {
		r, _ := tn.nodes[old].srv.Do(context.Background(), cmd(kv.OpPut, "k", "lost"))
		result <- r
	}()
	var others []raft.ID
	for _, id := range tn.ids {
		if id != old {
			others = append(others, id)
		}
	}
	tn.leader(others...)
	tn.isolate(old, false)
	select {
	case r := <-result:
		if r.Status != StatusRetry {
			t.Fatalf("waiting request answered %+v, want RETRY", r)
		}
		if d := time.Since(start); d > 30*time.Second {
			t.Fatalf("answered after %v", d)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the waiting request was not answered after the leader stepped down")
	}
}

// TestServer_ServerSideDeadline: without a quorum, a proposal at the
// leader never commits and the request ends with StatusTimeout after the
// server-side deadline.
func TestServer_ServerSideDeadline(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{RequestTimeout: 300 * time.Millisecond})
	}
	lead := tn.leader(tn.ids...)
	for _, id := range tn.ids {
		if id != lead {
			tn.stop(id)
		}
	}
	start := time.Now()
	r, err := tn.nodes[lead].srv.Do(context.Background(), cmd(kv.OpPut, "k", "v"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != StatusTimeout {
		t.Fatalf("response %+v, want TIMEOUT", r)
	}
	if d := time.Since(start); d < 250*time.Millisecond {
		t.Fatalf("timed out after %v, before the 300 ms deadline", d)
	}
}

// TestServer_StorageFailureStopsTheNode: a failed Save is fatal: Run
// returns the error, the waiting request gets StatusRetry, and later
// requests are refused.
func TestServer_StorageFailureStopsTheNode(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{RequestTimeout: time.Minute})
	}
	lead := tn.leader(tn.ids...)
	nd := tn.nodes[lead]
	injected := errors.New("injected fsync failure")
	nd.st.mu.Lock()
	nd.st.fail = injected
	nd.st.mu.Unlock()
	r, err := nd.srv.Do(context.Background(), cmd(kv.OpPut, "k", "v"))
	if err != nil || r.Status != StatusRetry {
		t.Fatalf("Do = %+v, %v; want RETRY", r, err)
	}
	<-nd.srv.Done()
	if !errors.Is(nd.srv.Err(), injected) {
		t.Fatalf("Run returned %v, want the storage error", nd.srv.Err())
	}
	if r, _ := nd.srv.Do(context.Background(), cmd(kv.OpGet, "k", "")); r.Status != StatusRetry {
		t.Fatalf("Do after the stop = %+v, want RETRY", r)
	}
	if _, err := nd.srv.Status(context.Background()); !errors.Is(err, ErrStopped) {
		t.Fatalf("Status after the stop: %v", err)
	}
}

// TestServer_RestartKeepsAppliedData: every node restarts from its WAL;
// the cluster elects a leader again and the data written before is there.
func TestServer_RestartKeepsAppliedData(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{})
	}
	for i := range 20 {
		tn.doAtLeader(cmd(kv.OpPut, fmt.Sprintf("k%d", i), fmt.Sprint(i)), tn.ids...)
	}
	for _, id := range tn.ids {
		tn.stop(id)
	}
	for _, id := range tn.ids {
		tn.start(id, Config{})
	}
	for i := range 20 {
		r := tn.doAtLeader(cmd(kv.OpGet, fmt.Sprintf("k%d", i), ""), tn.ids...)
		if !r.Found || string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("after restart, k%d = %+v", i, r)
		}
	}
}

// TestServer_RejectsInvalidCommands: an invalid command never reaches the
// log.
func TestServer_RejectsInvalidCommands(t *testing.T) {
	tn := newTestNet(t, 1)
	nd := tn.start(1, Config{})
	for _, c := range []kv.Command{{ClientID: 0, Seq: 1, Op: kv.OpGet, Key: "k"}, {ClientID: 1, Seq: 1, Op: kv.OpGet}} {
		if _, err := nd.srv.Do(context.Background(), c); err == nil {
			t.Fatalf("Do(%+v) accepted", c)
		}
	}
}

// TestWaiters_AnsweredByIndexAndTerm: a waiter is answered with the result
// only by the entry at its index with its term; another entry at its index
// (a new leader's), a no-op there, or an index passed over all answer
// StatusRetry (P15); failAll answers everyone with StatusRetry.
func TestWaiters_AnsweredByIndexAndTerm(t *testing.T) {
	mk := func(index uint64) waiter { return waiter{index: index, term: 2, reply: make(chan Response, 1)} }
	var l waiters
	a, b, c, d := mk(5), mk(6), mk(7), mk(9)
	for _, w := range []waiter{a, b, c, d} {
		l.add(w)
	}
	l.onApply(5, 2, kv.Result{Value: []byte("v"), Found: true}, true) // a: its own entry
	l.onApply(6, 3, kv.Result{}, true)                                // b: another term's entry at its index
	l.onApply(8, 2, kv.Result{}, false)                               // c passed over; a no-op at 8
	if r := <-a.reply; r.Status != StatusOK || string(r.Value) != "v" || !r.Found {
		t.Fatalf("a = %+v, want OK v", r)
	}
	for name, w := range map[string]waiter{"b": b, "c": c} {
		if r := <-w.reply; r.Status != StatusRetry {
			t.Fatalf("%s = %+v, want RETRY", name, r)
		}
	}
	if l.len() != 1 {
		t.Fatalf("%d waiters left, want d only", l.len())
	}
	l.failAll()
	if r := <-d.reply; r.Status != StatusRetry || l.len() != 0 {
		t.Fatalf("d = %+v after failAll", r)
	}
	// A no-op at a waiter's own index is not its entry either.
	e := mk(10)
	l.add(e)
	l.onApply(10, 2, kv.Result{}, false)
	if r := <-e.reply; r.Status != StatusRetry {
		t.Fatalf("waiter at a no-op = %+v, want RETRY", r)
	}
}

// TestWaiters_StaleResultsBecomeRetries: ErrStale and ErrBadCommand
// results are never reported as OK.
func TestWaiters_StaleResultsBecomeRetries(t *testing.T) {
	for _, err := range []error{kv.ErrStale, kv.ErrBadCommand} {
		if r := resultResponse(kv.Result{Err: err}); r.Status != StatusRetry {
			t.Fatalf("%v -> %+v", err, r)
		}
	}
	if !slices.Equal(resultResponse(kv.Result{Value: []byte("x"), Found: true}).Value, []byte("x")) {
		t.Fatal("value lost")
	}
}

// TestServer_ReadIndexServesWithoutLogWrites: a ReadIndex read at the
// leader returns the latest value without appending to the log; a
// follower answers NotLeader with the hint and does not forward.
func TestServer_ReadIndexServesWithoutLogWrites(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{})
	}
	tn.doAtLeader(cmd(kv.OpPut, "a", "1"), tn.ids...)
	lead := tn.leader(tn.ids...)
	srv := tn.nodes[lead].srv
	before, _ := srv.Status(context.Background())
	for range 20 {
		var r Response
		eventually(t, 5*time.Second, "a ReadIndex read at the leader", func() bool {
			var err error
			r, err = srv.Read(context.Background(), "a")
			return err == nil && r.Status == StatusOK
		})
		if !r.Found || string(r.Value) != "1" {
			t.Fatalf("Read a = %+v, want 1", r)
		}
	}
	if after, _ := srv.Status(context.Background()); after.LastIndex != before.LastIndex {
		t.Fatalf("last index %d -> %d: reads wrote to the log", before.LastIndex, after.LastIndex)
	}
	for _, id := range tn.ids {
		if id == lead {
			continue
		}
		if r, err := tn.nodes[id].srv.Read(context.Background(), "a"); err != nil || r.Status != StatusNotLeader || r.LeaderHint != uint64(lead) {
			t.Fatalf("follower %d: %+v %v, want NotLeader with hint %d", id, r, err, lead)
		}
	}
	if _, err := srv.Read(context.Background(), ""); err == nil {
		t.Fatal("empty key accepted")
	}
}

// TestServer_IsolatedLeaderServesNoReadIndexRead (P16): a leader cut off
// from its peers cannot confirm leadership, so its ReadIndex read never
// answers OK (it times out, or fails once it steps down), while the new
// leader serves the newer value.
func TestServer_IsolatedLeaderServesNoReadIndexRead(t *testing.T) {
	tn := newTestNet(t, 3)
	for _, id := range tn.ids {
		tn.start(id, Config{RequestTimeout: 2 * time.Second})
	}
	old := tn.leader(tn.ids...)
	tn.doAtLeader(cmd(kv.OpPut, "k", "old"), tn.ids...)
	tn.isolate(old, true)
	var others []raft.ID
	for _, id := range tn.ids {
		if id != old {
			others = append(others, id)
		}
	}
	tn.leader(others...)
	tn.doAtLeader(cmd(kv.OpPut, "k", "new"), others...)
	if r, err := tn.nodes[old].srv.Read(context.Background(), "k"); err != nil || r.Status == StatusOK {
		t.Fatalf("isolated old leader answered %+v %v; want no OK", r, err)
	}
	lead := tn.leader(others...)
	eventually(t, 5*time.Second, "the new leader reads the new value", func() bool {
		r, err := tn.nodes[lead].srv.Read(context.Background(), "k")
		return err == nil && r.Status == StatusOK && string(r.Value) == "new"
	})
	tn.isolate(old, false)
}
