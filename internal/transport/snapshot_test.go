package transport

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// TestTransport_SnapshotAboveTheMessageLimitIsDroppedWithAClearError: a
// MsgSnap whose encoding exceeds the gRPC message limit is not sent (gRPC
// would refuse it and end the stream): it is counted as too large and
// dropped, the log says why, and the stream keeps working for the
// messages after it. A snapshot below the limit goes through whole.
func TestTransport_SnapshotAboveTheMessageLimitIsDroppedWithAClearError(t *testing.T) {
	r := startReceiver(t, "127.0.0.1:0")
	var mu sync.Mutex
	var logs []string
	tr := newTransport(t, Config{ID: 1, Peers: map[raft.ID]string{2: r.lis.Addr().String()}, MaxMessageBytes: 4 << 10,
		Logf: func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			logs = append(logs, fmt.Sprintf(format, args...))
		}})
	snap := func(index uint64, size int) raft.Message {
		return raft.Message{Type: raft.MsgSnap, From: 1, To: 2, Term: 1, Snapshot: &raft.Snapshot{Index: index, Term: 1, Data: make([]byte, size)}}
	}
	tr.Send([]raft.Message{snap(7, 8<<10), {Type: raft.MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: 7}, snap(9, 1<<10)})
	eventually(t, 5*time.Second, "the append and the small snapshot", func() bool { return len(r.received()) == 2 })
	got := r.received()
	if got[0].Type != raft.MsgApp || got[1].Type != raft.MsgSnap || got[1].Snapshot.Index != 9 || len(got[1].Snapshot.Data) != 1<<10 {
		t.Fatalf("received %+v", got)
	}
	if st := tr.Stats(2); st.TooLarge != 1 || st.Dropped != 1 || st.Failures != 0 {
		t.Fatalf("stats %+v, want one snapshot too large and no stream failure", st)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(logs) != 1 || !strings.Contains(logs[0], "the snapshot at index 7") || !strings.Contains(logs[0], "gRPC message limit") {
		t.Fatalf("log %q, want one clear error naming the snapshot and the limit", logs)
	}
}
