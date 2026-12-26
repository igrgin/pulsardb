package integration

import (
	"context"
	"pulsardb/convert"
	"pulsardb/internal/raft/ports"
	commandeventspb "pulsardb/internal/transport/gen/command"
	"pulsardb/test/integration/helper"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pausedPromotion struct {
	ports.WALStorage
	paused chan uint64
	resume chan struct{}
	id     uint64
}

func (w pausedPromotion) SaveSnapshot(snap raftpb.Snapshot) error {
	if len(snap.Metadata.ConfState.Voters) == 4 {
		w.paused <- w.id
		<-w.resume
	}
	return w.WALStorage.SaveSnapshot(snap)
}

func TestSlowPromotionLeaseRead(t *testing.T) {
	paused, resume := make(chan uint64, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	cfg := helper.DefaultConfig
	cfg.PromotionCheckInterval = time.Hour
	cfg.WrapRaftNode = func(n ports.RaftNode) ports.RaftNode {
		return snapshotNode{n, pausedPromotion{n.Storage(), paused, resume, n.ID()}}
	}
	c := helper.NewCluster(t, &cfg, "info")
	defer unblock()
	c.StartNodes(3, 10, true)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	require.NoError(t, c.Set(ctx, "k", "before"))
	raftAddr, clientAddr, err := c.AddNewNode(4)
	require.NoError(t, err)
	leader := c.GetLeader()
	require.NoError(t, leader.Coordinator.ProposeAddLearnerNode(ctx, 4, raftAddr, clientAddr))
	require.Eventually(t, func() bool {
		return len(c.GetNode(4).RaftNode.ConfState().Learners) == 1
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, c.WaitForConvergence(5*time.Second))
	// The add-learner snapshot must restore reads even with no new client writes.
	require.Eventually(t, func() bool {
		resp, err := c.SendToNode(ctx, leader.ID, &commandeventspb.CommandEventRequest{
			EventId: helper.NewEventID(), Type: commandeventspb.CommandEventType_GET, Key: "k",
		})
		return err == nil && resp.Success && resp.Value.GetStringValue() == "before"
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, leader.Coordinator.PromoteToVoter(ctx, 4, raftAddr, clientAddr))
	select {
	case id := <-paused:
		require.Equal(t, leader.ID, id)
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not start its promotion snapshot")
	}

	// The paused node still believes it leads. Address both nodes directly.
	var replacement uint64
	require.Eventually(t, func() bool {
		for id := uint64(1); id <= 4; id++ {
			if id != leader.ID && c.GetNode(id).Coordinator.IsLeader() {
				replacement = id
				return true
			}
		}
		return false
	}, 8*time.Second, 20*time.Millisecond)
	resp, err := c.SendToNode(ctx, replacement, &commandeventspb.CommandEventRequest{
		EventId: helper.NewEventID(), Type: commandeventspb.CommandEventType_SET,
		Key: "k", Value: convert.ToCommandProto("after"),
	})
	require.NoError(t, err)
	require.True(t, resp.Success)
	require.True(t, leader.Coordinator.IsLeader())

	read := &commandeventspb.CommandEventRequest{EventId: helper.NewEventID(), Type: commandeventspb.CommandEventType_GET, Key: "k"}
	// The leader must reject the read while capture is still paused. A client
	// timeout alone would not prove it refused to use its old lease.
	readCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	_, err = c.SendToNode(readCtx, leader.ID, read)
	require.Equal(t, codes.Unavailable, status.Code(err))

	unblock()
	_, err = c.WaitForLeaderConvergence(5 * time.Second)
	require.NoError(t, err)
	require.NoError(t, c.WaitForConvergence(5*time.Second))
	requireClientValue(t, ctx, c, "k", "after")
	got, ok := leader.StorageService.Get("k")
	require.True(t, ok)
	require.Equal(t, "after", got)
}
