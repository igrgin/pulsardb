package integration

import (
	"context"
	"pulsardb/convert"
	"pulsardb/internal/raft/ports"
	commandeventspb "pulsardb/internal/transport/gen/command"
	"pulsardb/test/integration/helper"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Keep the quorum-mode learner connected to the old leader while the
// remaining voters elect a replacement. Drop other messages to the pair.
type promotionNode struct {
	snapshotNode
	isolatedLeader *atomic.Uint64
}

func (n promotionNode) Step(ctx context.Context, m raftpb.Message) error {
	if id := n.isolatedLeader.Load(); id != 0 && (n.ID() == id || n.ID() == 5) && m.From != id && m.From != 5 {
		return nil
	}
	return n.RaftNode.Step(ctx, m)
}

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
	var isolatedLeader atomic.Uint64
	cfg := helper.DefaultConfig
	cfg.PromotionCheckInterval = time.Hour
	cfg.WrapRaftNode = func(n ports.RaftNode) ports.RaftNode {
		return promotionNode{snapshotNode{n, pausedPromotion{n.Storage(), paused, resume, n.ID()}}, &isolatedLeader}
	}
	c := helper.NewCluster(t, &cfg, "info")
	defer unblock()
	defer isolatedLeader.Store(0)
	c.StartNodes(3, 10, true)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	require.NoError(t, c.Set(ctx, "k", "before"))
	raftAddr, clientAddr, err := c.AddNewNode(4)
	require.NoError(t, err)
	leader := c.GetLeader()
	require.NoError(t, leader.Coordinator.ProposeAddLearnerNode(ctx, 4, raftAddr, clientAddr))
	require.Eventually(t, func() bool {
		return len(c.GetNode(4).RaftNode.ConfState().Learners) == 1
	}, 5*time.Second, 20*time.Millisecond)
	learnerRaft, learnerClient, err := c.AddNewNode(5)
	require.NoError(t, err)
	require.NoError(t, leader.Coordinator.ProposeAddLearnerNode(ctx, 5, learnerRaft, learnerClient))
	require.Eventually(t, func() bool {
		return len(c.GetNode(5).RaftNode.ConfState().Learners) == 2
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, c.WaitForConvergence(5*time.Second))
	// The add-learner snapshot must restore reads even with no new client writes.
	require.Eventually(t, func() bool {
		resp, err := c.SendToNode(ctx, leader.ID, &commandeventspb.CommandEventRequest{
			EventId: helper.NewEventID(), Type: commandeventspb.CommandEventType_GET, Key: "k",
		})
		return err == nil && resp.Success && resp.Value.GetStringValue() == "before"
	}, 5*time.Second, 20*time.Millisecond)
	get := func(ctx context.Context, id uint64) (string, error) {
		reply, err := c.SendToNode(ctx, id, &commandeventspb.CommandEventRequest{
			EventId: helper.NewEventID(), Type: commandeventspb.CommandEventType_GET, Key: "k",
		})
		if err != nil {
			return "", err
		}
		require.True(t, reply.Success)
		return reply.Value.GetStringValue(), nil
	}
	v, err := get(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, "before", v)
	require.NoError(t, leader.Coordinator.PromoteToVoter(ctx, 4, raftAddr, clientAddr))
	select {
	case id := <-paused:
		require.Equal(t, leader.ID, id)
		isolatedLeader.Store(id)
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

	// The leader must reject the read while capture is still paused. A client
	// timeout alone would not prove it refused to use its old lease.
	readCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	_, err = get(readCtx, leader.ID)
	require.Equal(t, codes.Unavailable, status.Code(err))

	promotion, err := leader.RaftNode.Storage().RaftStorage().Snapshot()
	require.NoError(t, err)
	require.Len(t, promotion.Metadata.ConfState.Voters, 4)
	unblock()
	// The learner forwards MsgReadIndex to the old leader. The two of them
	// cannot establish a voting majority even after the snapshot finishes.
	require.Eventually(t, func() bool {
		return leader.Coordinator.LastApplied() == promotion.Metadata.Index &&
			leader.RaftNode.Storage().SnapshotIndex() == promotion.Metadata.Index
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, leader.ID, c.GetNode(5).Coordinator.LeaderID())
	// The leader's rejection is a peer RPC error. No ReadState will arrive
	// at the learner, even after the connection to the majority recovers.
	// Give the client no deadline. The watchdog cancels only a stuck test.
	forwardCtx, cancelForward := context.WithCancel(context.Background())
	defer cancelForward()
	watchdog := time.AfterFunc(8*time.Second, cancelForward)
	defer watchdog.Stop()
	reconnect := time.AfterFunc(500*time.Millisecond, func() { isolatedLeader.Store(0) })
	defer reconnect.Stop()
	v, err = get(forwardCtx, 5)
	require.NoError(t, forwardCtx.Err(), "forwarded GET was still waiting after reconnect")
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "forwarded GET returned %q", v)
	isolatedLeader.Store(0)
	_, err = c.WaitForLeaderConvergence(5 * time.Second)
	require.NoError(t, err)
	require.NoError(t, c.WaitForConvergence(5*time.Second))
	requireClientValue(t, ctx, c, "k", "after")
	got, ok := leader.StorageService.Get("k")
	require.True(t, ok)
	require.Equal(t, "after", got)

	v, err = get(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, "after", v)

	// A replaced old-term entry must not reappear after reopening. Keep
	// the new leader in the same term and verify a later write reaches disk.
	term := c.GetNode(replacement).RaftNode.Status().Term
	for _, want := range []string{"after", "fresh"} {
		before := leader.RaftNode.Storage().HardState().Commit
		require.NoError(t, c.RestartNode(leader.ID))
		leader = c.GetNode(leader.ID)
		last, err := leader.RaftNode.Storage().RaftStorage().LastIndex()
		require.NoError(t, err)
		require.Equal(t, before, last, "reopened log end")
		firstTerm, err := leader.RaftNode.Storage().RaftStorage().Term(promotion.Metadata.Index + 1)
		require.NoError(t, err)
		require.Equal(t, term, firstTerm, "term of the replacement leader's election entry")
		got, ok := leader.StorageService.Get("k")
		require.True(t, ok)
		require.Equal(t, want, got)
		if want == "after" {
			require.NoError(t, c.Set(ctx, "k", "fresh"))
			require.NoError(t, c.WaitForApplied(c.GetNode(replacement).RaftNode.Status().Commit, 5*time.Second))
			requireClientValue(t, ctx, c, "k", "fresh")
		}
		require.Equal(t, term, c.GetNode(replacement).RaftNode.Status().Term)
	}

	stopped := make(chan error, 1)
	go func() { stopped <- c.StopNode(5) }()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("learner shutdown blocked after forwarded GET")
	}
}
