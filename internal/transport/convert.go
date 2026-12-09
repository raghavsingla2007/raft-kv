// Package transport carries Raft messages between real nodes over gRPC
// (docs/PLAN.md §5.6, decision D2). It converts raft.Message to and from
// the protobuf types of proto/raftkv/v1, so the Raft core never sees them,
// and sends with one goroutine per peer so that the server's Ready loop
// never blocks on the network.
package transport

import (
	"fmt"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	pb "github.com/raghavsingla2007/raft-kv/proto/raftkv/v1"
)

var msgTypes = []struct {
	r raft.MessageType
	p pb.MessageType
}{
	{raft.MsgVote, pb.MessageType_MESSAGE_TYPE_VOTE},
	{raft.MsgVoteResp, pb.MessageType_MESSAGE_TYPE_VOTE_RESP},
	{raft.MsgApp, pb.MessageType_MESSAGE_TYPE_APP},
	{raft.MsgAppResp, pb.MessageType_MESSAGE_TYPE_APP_RESP},
	{raft.MsgSnap, pb.MessageType_MESSAGE_TYPE_SNAP},
	{raft.MsgSnapResp, pb.MessageType_MESSAGE_TYPE_SNAP_RESP},
}

// ToProto converts a Raft message to its wire form. It returns an error
// for a message type or entry type it does not know.
func ToProto(m raft.Message) (*pb.Message, error) {
	t, ok := pbType(m.Type)
	if !ok {
		return nil, fmt.Errorf("transport: unknown message type %v", m.Type)
	}
	out := &pb.Message{
		Type: t, From: uint64(m.From), To: uint64(m.To), Term: m.Term,
		LastLogIndex: m.LastLogIndex, LastLogTerm: m.LastLogTerm,
		VoteGranted:  m.VoteGranted,
		PrevLogIndex: m.PrevLogIndex, PrevLogTerm: m.PrevLogTerm, LeaderCommit: m.LeaderCommit,
		Success: m.Success, MatchIndex: m.MatchIndex,
		ConflictIndex: m.ConflictIndex, ConflictTerm: m.ConflictTerm, RejectIndex: m.RejectIndex, Context: m.Context,
	}
	if len(m.Entries) > 0 {
		out.Entries = make([]*pb.Entry, len(m.Entries))
		for i, e := range m.Entries {
			var et pb.EntryType
			switch e.Type {
			case raft.EntryNormal:
				et = pb.EntryType_ENTRY_TYPE_NORMAL
			case raft.EntryNoop:
				et = pb.EntryType_ENTRY_TYPE_NOOP
			default:
				return nil, fmt.Errorf("transport: unknown entry type %v", e.Type)
			}
			out.Entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Type: et, Data: e.Data}
		}
	}
	if m.Snapshot != nil {
		out.Snapshot = &pb.Snapshot{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Data: m.Snapshot.Data}
	}
	return out, nil
}

// FromProto converts a wire message to a Raft message. It rejects unknown
// message and entry types; raft.Node.Step checks the rest (sender,
// recipient, entry indices).
func FromProto(m *pb.Message) (raft.Message, error) {
	if m == nil {
		return raft.Message{}, fmt.Errorf("transport: nil message")
	}
	t, ok := raftType(m.GetType())
	if !ok {
		return raft.Message{}, fmt.Errorf("transport: unknown message type %v", m.GetType())
	}
	out := raft.Message{
		Type: t, From: raft.ID(m.GetFrom()), To: raft.ID(m.GetTo()), Term: m.GetTerm(),
		LastLogIndex: m.GetLastLogIndex(), LastLogTerm: m.GetLastLogTerm(),
		VoteGranted:  m.GetVoteGranted(),
		PrevLogIndex: m.GetPrevLogIndex(), PrevLogTerm: m.GetPrevLogTerm(), LeaderCommit: m.GetLeaderCommit(),
		Success: m.GetSuccess(), MatchIndex: m.GetMatchIndex(),
		ConflictIndex: m.GetConflictIndex(), ConflictTerm: m.GetConflictTerm(), RejectIndex: m.GetRejectIndex(), Context: m.GetContext(),
	}
	if es := m.GetEntries(); len(es) > 0 {
		out.Entries = make([]raft.Entry, len(es))
		for i, e := range es {
			var et raft.EntryType
			switch e.GetType() {
			case pb.EntryType_ENTRY_TYPE_NORMAL:
				et = raft.EntryNormal
			case pb.EntryType_ENTRY_TYPE_NOOP:
				et = raft.EntryNoop
			default:
				return raft.Message{}, fmt.Errorf("transport: unknown entry type %v", e.GetType())
			}
			out.Entries[i] = raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Type: et, Data: e.GetData()}
		}
	}
	if s := m.GetSnapshot(); s != nil {
		out.Snapshot = &raft.Snapshot{Index: s.GetIndex(), Term: s.GetTerm(), Data: s.GetData()}
	}
	return out, nil
}

func pbType(t raft.MessageType) (pb.MessageType, bool) {
	for _, mt := range msgTypes {
		if mt.r == t {
			return mt.p, true
		}
	}
	return 0, false
}

func raftType(t pb.MessageType) (raft.MessageType, bool) {
	for _, mt := range msgTypes {
		if mt.p == t {
			return mt.r, true
		}
	}
	return 0, false
}
