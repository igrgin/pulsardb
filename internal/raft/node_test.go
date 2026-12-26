package raft

import (
	"context"
	"testing"

	rafttransportpb "pulsardb/internal/transport/gen/raft"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
)

type drainingPeer struct {
	rafttransportpb.RaftTransportServiceClient
	sent bool
}

func (p *drainingPeer) SendRaftMessage(context.Context, *rafttransportpb.RaftMessage, ...grpc.CallOption) (*rafttransportpb.RaftMessageResponse, error) {
	p.sent = true
	return &rafttransportpb.RaftMessageResponse{Ok: true}, nil
}

func TestDrainQueuedHeartbeatDuringShutdown(t *testing.T) {
	peer := &drainingPeer{}
	n := &Node{clients: map[uint64]Client{2: {raftClient: peer}}}
	n.shuttingDown.Store(true)
	ch := make(chan raftpb.Message, 1)
	ch <- raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 2}
	n.drainPeerQueue(ch)
	if !peer.sent {
		t.Fatal("queued heartbeat was not drained")
	}
}
