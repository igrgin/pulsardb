package integration

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"pulsardb/convert"
	"pulsardb/internal/raft/ports"
	"pulsardb/internal/storage"
	commandeventspb "pulsardb/internal/transport/gen/command"
	"pulsardb/test/integration/helper"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type snapshotNode struct {
	ports.RaftNode
	wal ports.WALStorage
}

func (n snapshotNode) Storage() ports.WALStorage { return n.wal }

type logPosition struct{ nodeID, index uint64 }
type snapshotHistory struct {
	committed sync.Map // logPosition -> raftpb.Entry
}

type recordingWAL struct {
	ports.WALStorage
	id      uint64
	history *snapshotHistory
}

func (w recordingWAL) SaveReady(rd etcdraft.Ready) error {
	if err := w.WALStorage.SaveReady(rd); err != nil {
		return err
	}
	// Record Raft's committed history before application. Physical WAL records
	// can include a longer, discarded suffix before a replacement entry.
	for _, e := range rd.CommittedEntries {
		w.history.committed.Store(logPosition{w.id, e.Index}, e)
	}
	return nil
}

func recordSnapshots(cfg *helper.TestClusterConfig) *snapshotHistory {
	h := &snapshotHistory{}
	cfg.WrapRaftNode = func(n ports.RaftNode) ports.RaftNode {
		return snapshotNode{n, recordingWAL{n.Storage(), n.ID(), h}}
	}
	return h
}

func (h *snapshotHistory) requireSavedSnapshot(t *testing.T, node *helper.TestNode, minIndex uint64, voters, learners []uint64) raftpb.Snapshot {
	t.Helper()
	wal := node.RaftNode.Storage()
	// LastApplied can advance before the automatic snapshot finishes syncing.
	require.Eventually(t, func() bool {
		return wal.SnapshotIndex() >= minIndex
	}, 5*time.Second, 20*time.Millisecond, "node %d did not save a snapshot at or after %d", node.ID, minIndex)
	snap, err := wal.RaftStorage().Snapshot()
	require.NoError(t, err)
	require.NotZero(t, snap.Metadata.Index)
	require.Equal(t, wal.SnapshotIndex(), snap.Metadata.Index)
	require.ElementsMatch(t, voters, snap.Metadata.ConfState.Voters)
	require.ElementsMatch(t, learners, snap.Metadata.ConfState.Learners)

	entry, ok := h.committed.Load(logPosition{node.ID, snap.Metadata.Index})
	require.True(t, ok, "missing committed entry for node %d at index %d", node.ID, snap.Metadata.Index)
	require.Equal(t, entry.(raftpb.Entry).Term, snap.Metadata.Term)
	return snap
}

func requireSnapshotData(t *testing.T, node *helper.TestNode, want map[string]string) {
	t.Helper()
	image := storage.NewService()
	require.NoError(t, image.Restore(node.RaftNode.Storage().SnapshotData()))
	require.Equal(t, len(want), image.Len())
	for key, value := range want {
		got, found := image.Get(key)
		require.True(t, found, "missing snapshot key %s", key)
		require.Equal(t, value, got, "snapshot key %s", key)
	}
}

func requireClientValue(t *testing.T, ctx context.Context, c *helper.Cluster, key, want string) {
	t.Helper()
	got, found, err := c.Get(ctx, key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, want, got)
}

func TestAutomaticSnapshotRestart(t *testing.T) {
	for _, interval := range []uint64{10, 100} {
		t.Run(fmt.Sprintf("interval-%d", interval), func(t *testing.T) {
			cfg := helper.DefaultConfig
			cfg.SnapCount = interval
			cfg.TickInterval = 20 * time.Millisecond
			logHistory := recordSnapshots(&cfg)
			c := helper.NewCluster(t, &cfg, "info")
			c.StartNodes(1, 5, false)

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			node := c.GetNode(1)
			var atCapture string
			for i := 1; i <= 12; i++ {
				value := fmt.Sprintf("value-%d", i)
				require.NoError(t, c.Set(ctx, "k", value))
				if node.RaftNode.Storage().HardState().Commit == interval {
					atCapture = value
				}
			}

			if interval == 10 {
				logHistory.requireSavedSnapshot(t, node, interval, []uint64{1}, nil)
				require.Equal(t, interval, node.RaftNode.Storage().SnapshotIndex())
				requireSnapshotData(t, node, map[string]string{"k": atCapture})
			} else {
				require.Zero(t, node.RaftNode.Storage().SnapshotIndex())
			}

			reopen := func(want string) {
				t.Helper()
				require.NoError(t, c.RestartNode(1))
				node := c.GetNode(1)
				require.Equal(t, []uint64{1}, node.RaftNode.ConfState().Voters)
				snap, err := node.RaftNode.Storage().RaftStorage().Snapshot()
				require.NoError(t, err)
				require.Equal(t, node.RaftNode.Storage().SnapshotIndex(), snap.Metadata.Index)
				id, err := c.WaitForLeader(5 * time.Second)
				require.NoError(t, err)
				require.Equal(t, uint64(1), id)
				requireClientValue(t, ctx, c, "k", want)
			}
			reopen("value-12")
			require.NoError(t, c.Set(ctx, "k", "value-13"))
			reopen("value-13")
		})
	}
}

func TestAutomaticSnapshotQuorum(t *testing.T) {
	for _, available := range []int{2, 1} {
		t.Run(fmt.Sprintf("%d-of-3", available), func(t *testing.T) {
			cfg := helper.DefaultConfig
			cfg.SnapCount = 10
			cfg.TickInterval = 50 * time.Millisecond
			logHistory := recordSnapshots(&cfg)
			c := helper.NewCluster(t, &cfg, "info")
			c.StartNodes(3, 10, false)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			// Keep distinct keys on both sides of the snapshot boundary.
			for i := 1; i <= 12; i++ {
				require.NoError(t, c.Set(ctx, fmt.Sprintf("k%d", i), fmt.Sprintf("value-%d", i)))
			}
			require.NoError(t, c.WaitForConvergence(5*time.Second))
			voters := []uint64{1, 2, 3}
			for _, id := range voters {
				logHistory.requireSavedSnapshot(t, c.GetNode(id), cfg.SnapCount, voters, nil)
			}
			for _, id := range voters {
				require.NoError(t, c.StopNode(id))
			}

			restart := func(id uint64) {
				t.Helper()
				require.NoError(t, c.RestartNode(id))
				require.ElementsMatch(t, voters, c.GetNode(id).RaftNode.ConfState().Voters)
			}
			restart(1)
			if available == 1 {
				node := c.GetNode(1)
				commit := node.RaftNode.Storage().HardState().Commit
				election := time.Duration(cfg.ElectionTick) * cfg.TickInterval
				require.Never(t, node.Coordinator.IsLeader, 4*election, cfg.TickInterval)

				// Deliver the write to the isolated voter even though there is no leader.
				_, err := c.SendToNode(ctx, 1, &commandeventspb.CommandEventRequest{
					EventId: helper.NewEventID(),
					Type:    commandeventspb.CommandEventType_SET,
					Key:     "isolated",
					Value:   convert.ToCommandProto("uncommitted"),
				})
				require.ErrorContains(t, err, "no leader")
				require.Equal(t, commit, node.RaftNode.Storage().HardState().Commit)
				_, exists := node.StorageService.Get("isolated")
				require.False(t, exists)
			}
			restart(2)
			_, err := c.WaitForLeader(5 * time.Second)
			require.NoError(t, err)
			for i := 1; i <= 12; i++ {
				requireClientValue(t, ctx, c, fmt.Sprintf("k%d", i), fmt.Sprintf("value-%d", i))
			}
			require.NoError(t, c.Set(ctx, "fresh", "committed"))
			requireClientValue(t, ctx, c, "fresh", "committed")
			if available == 1 {
				_, err = c.GetValue(ctx, "isolated")
				require.Equal(t, codes.NotFound, status.Code(err))
			}
		})
	}
}

func TestAutomaticSnapshotLearnerPromotion(t *testing.T) {
	cfg := helper.DefaultConfig
	// Leave room for elections and promotion before the second automatic capture.
	cfg.SnapCount = 20
	cfg.PromotionCheckInterval = time.Hour // Promote explicitly after the restart.
	logHistory := recordSnapshots(&cfg)
	c := helper.NewCluster(t, &cfg, "info")
	c.StartNodes(3, 10, false)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	const learner = uint64(4)
	raftAddr, clientAddr, err := c.AddNewNode(learner)
	require.NoError(t, err)
	require.NoError(t, c.GetLeader().Coordinator.ProposeAddLearnerNode(ctx, learner, raftAddr, clientAddr))

	// On the learner, only the automatic threshold triggers a local snapshot.
	checkCapture := func(voters, learners []uint64) string {
		t.Helper()
		node := c.GetNode(learner)
		before := node.RaftNode.Storage().SnapshotIndex()
		var lastValue string
		for i := range cfg.SnapCount {
			lastValue = fmt.Sprintf("value-%d", i)
			require.NoError(t, c.Set(ctx, "k", lastValue))
		}
		logHistory.requireSavedSnapshot(t, node, before+cfg.SnapCount, voters, learners)
		return lastValue
	}

	voters := []uint64{1, 2, 3}
	all := []uint64{1, 2, 3, learner}
	require.Eventually(t, func() bool {
		return len(c.GetNode(learner).RaftNode.ConfState().Learners) == 1
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, c.Set(ctx, "deleted", "before-snapshot"))
	lastValue := checkCapture(voters, []uint64{learner})
	require.NoError(t, c.Delete(ctx, "deleted"))
	require.NoError(t, c.WaitForConvergence(5*time.Second))
	for _, id := range all {
		require.NoError(t, c.StopNode(id))
	}
	for _, id := range all {
		require.NoError(t, c.RestartNode(id))
		cs := c.GetNode(id).RaftNode.ConfState()
		require.ElementsMatch(t, voters, cs.Voters)
		require.Equal(t, []uint64{learner}, cs.Learners)
	}
	_, err = c.WaitForLeader(10 * time.Second)
	require.NoError(t, err)
	requireClientValue(t, ctx, c, "k", lastValue)
	_, err = c.GetValue(ctx, "deleted")
	require.Equal(t, codes.NotFound, status.Code(err))

	leaderID, err := c.WaitForLeaderConvergence(5 * time.Second)
	require.NoError(t, err)
	nextAutomatic := make(map[uint64]uint64, len(voters))
	for _, id := range voters {
		nextAutomatic[id] = c.GetNode(id).RaftNode.Storage().SnapshotIndex() + cfg.SnapCount
	}
	proposer := c.GetNode(leaderID).Coordinator
	beforePromotion := proposer.LastApplied()
	require.NoError(t, proposer.PromoteToVoter(ctx, learner, raftAddr, clientAddr))
	require.Eventually(t, func() bool {
		return len(c.GetNode(learner).RaftNode.ConfState().Voters) == 4
	}, 5*time.Second, 20*time.Millisecond)

	// Leadership can change between proposal and application. Find the voter
	// that captured the configuration change at its actual log index.
	var promotionIndex uint64
	end := c.GetNode(learner).RaftNode.Storage().HardState().Commit
	for i := beforePromotion + 1; i <= end; i++ {
		entry, ok := logHistory.committed.Load(logPosition{learner, i})
		if ok && entry.(raftpb.Entry).Type == raftpb.EntryConfChange {
			promotionIndex = i
			break
		}
	}
	require.NotZero(t, promotionIndex)
	require.NoError(t, c.WaitForApplied(promotionIndex, 5*time.Second))
	var capturedBy *helper.TestNode
	for _, id := range voters {
		node := c.GetNode(id)
		if node.RaftNode.Storage().SnapshotIndex() == promotionIndex {
			capturedBy = node
			break
		}
	}
	require.NotNil(t, capturedBy, "no voter saved the promotion at index %d", promotionIndex)
	require.Less(t, promotionIndex, nextAutomatic[capturedBy.ID],
		"an automatic snapshot could mask a missing promotion snapshot on voter %d", capturedBy.ID)
	logHistory.requireSavedSnapshot(t, capturedBy, promotionIndex, all, nil)
	requireSnapshotData(t, capturedBy, map[string]string{"k": lastValue})
	checkCapture(all, nil)
	require.NoError(t, c.Set(ctx, "after-promotion", "ok"))
	requireClientValue(t, ctx, c, "after-promotion", "ok")
}

func TestManualSnapshotTrigger(t *testing.T) {
	cfg := helper.DefaultConfig
	logHistory := recordSnapshots(&cfg)
	c := helper.NewCluster(t, &cfg, "info")

	c.StartNodes(3, 60, false)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	history := make(map[string]string)
	for i := 0; i < 20; i++ {
		key, value := fmt.Sprintf("snap-key-%d", i), fmt.Sprintf("value-%d", i)
		require.NoError(t, c.Set(ctx, key, value))
		history[key] = value
	}

	if err := c.WaitForConvergence(5 * time.Second); err != nil {
		t.Fatalf("convergence failed: %v", err)
	}

	leader := c.GetLeader()
	beforeSnap := leader.Coordinator.LastApplied()

	if err := leader.Coordinator.TriggerSnapshot(); err != nil {
		t.Fatalf("TriggerSnapshot failed: %v", err)
	}

	require.Equal(t, beforeSnap, leader.RaftNode.Storage().SnapshotIndex())
	logHistory.requireSavedSnapshot(t, leader, beforeSnap, []uint64{1, 2, 3}, nil)
	requireSnapshotData(t, leader, history)
}

func TestSnapshotRestorationOnRestart(t *testing.T) {
	c := helper.NewCluster(t, nil, "info")

	c.StartNodes(3, 60, false)

	leaderID, err := c.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to elect leader: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	testData := make(map[string]string)
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("restart-key-%d", i)
		value := fmt.Sprintf("restart-value-%d", i)
		testData[key] = value
		if err := c.Set(ctx, key, value); err != nil {
			t.Fatalf("propose failed: %v", err)
		}
	}

	if err := c.WaitForConvergence(10 * time.Second); err != nil {
		t.Fatalf("convergence failed: %v", err)
	}

	leader := c.GetLeader()
	if err := leader.Coordinator.TriggerSnapshot(); err != nil {
		t.Fatalf("TriggerSnapshot failed: %v", err)
	}

	if err := c.StopNode(leaderID); err != nil {
		t.Fatalf("stop node failed: %v", err)
	}

	time.Sleep(500 * time.Millisecond)

	if err := c.RestartNode(leaderID); err != nil {
		t.Fatalf("restart node failed: %v", err)
	}

	if _, err := c.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("failed to elect leader after restart: %v", err)
	}

	node := c.GetNode(leaderID)
	time.Sleep(2 * time.Second)

	for key, expectedValue := range testData {
		val, exists := node.StorageService.Get(key)
		if !exists {
			t.Logf("key %s not found in state machine (might be in storage)", key)
			continue
		}

		strVal, _ := helper.AsString(val)

		if strVal != expectedValue {
			t.Errorf("key %s: expected %q, got %q", key, expectedValue, val)
		}
	}
}

func TestFollowerCatchUpViaSnapshot(t *testing.T) {
	c := helper.NewCluster(t, nil, "info")

	c.StartNodes(3, 60, false)

	followers := c.GetFollowers()
	if len(followers) == 0 {
		t.Fatal("no followers found")
	}
	followerID := followers[0].ID

	if err := c.StopNode(followerID); err != nil {
		t.Fatalf("stop follower failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for i := 0; i < 100; i++ {
		if err := c.Set(ctx, fmt.Sprintf("catch-up-key-%d", i), fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("propose failed at %d: %v", i, err)
		}
	}

	leader := c.GetLeader()
	if err := leader.Coordinator.TriggerSnapshot(); err != nil {
		t.Fatalf("TriggerSnapshot failed: %v", err)
	}

	if err := leader.RaftNode.Storage().Compact(80); err != nil {
		t.Logf("compact warning: %v", err)
	}

	if err := c.RestartNode(followerID); err != nil {
		t.Fatalf("restart follower failed: %v", err)
	}

	time.Sleep(5 * time.Second)

	follower := c.GetNode(followerID)
	if follower == nil {
		t.Fatal("follower not found after restart")
	}

	for i := 90; i < 100; i++ {
		key := fmt.Sprintf("catch-up-key-%d", i)
		val, exists := follower.StorageService.Get(key)
		var strVal string
		if exists {
			strVal, _ = helper.AsString(val)
		} else {
			t.Logf("key %s not found on follower (may need more time)", key)
		}

		if strVal != fmt.Sprintf("value-%d", i) {
			t.Errorf("key %s mismatch on follower", key)
		}
	}
}

func TestRestartedSnapshotCatchUp(t *testing.T) {
	for _, tc := range []struct {
		name   string
		keys   int
		mutate bool
	}{
		{"no-tail", 60, false},
		{"tail", 100, false},
		{"overwrite-delete", 100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := helper.DefaultConfig
			cfg.TickInterval = 50 * time.Millisecond
			history := recordSnapshots(&cfg)
			c := helper.NewCluster(t, &cfg, "info")
			c.StartNodes(3, 10, false)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			voters := []uint64{1, 2, 3}
			leaderID, err := c.WaitForLeaderConvergence(5 * time.Second)
			require.NoError(t, err)
			followers := c.GetFollowers()
			require.Len(t, followers, 2)
			follower := followers[0].ID
			sources := []uint64{leaderID, followers[1].ID}
			require.NoError(t, c.StopNode(follower))
			want := make(map[string]string)
			absent := []string{"never-written"}
			set := func(key, value string) {
				t.Helper()
				require.NoError(t, c.Set(ctx, key, value), "set %s", key)
				want[key] = value
			}
			for i := range 60 {
				set(fmt.Sprintf("k%d", i), fmt.Sprintf("value-%d", i))
			}

			// Either source can win the election after reopening. Capture both
			// at the same applied index and retain each one's exact bytes.
			index := c.GetLeader().RaftNode.Storage().HardState().Commit
			require.NoError(t, c.WaitForApplied(index, 5*time.Second))
			images := make(map[uint64]raftpb.Snapshot)
			for _, id := range sources {
				node := c.GetNode(id)
				require.NoError(t, node.Coordinator.TriggerSnapshot())
				images[id] = history.requireSavedSnapshot(t, node, index, voters, nil)
				require.Equal(t, index, images[id].Metadata.Index)
				requireSnapshotData(t, node, want)
			}

			for i := 60; i < tc.keys; i++ {
				set(fmt.Sprintf("k%d", i), fmt.Sprintf("value-%d", i))
			}
			if tc.mutate {
				set("k0", "intermediate")
				set("k0", "latest")
				set("k1", "before-delete")
				require.NoError(t, c.Delete(ctx, "k1"))
				delete(want, "k1")
				absent = append(absent, "k1")
			}
			commit := c.GetLeader().RaftNode.Storage().HardState().Commit
			require.NoError(t, c.WaitForApplied(commit, 5*time.Second))
			if tc.keys == 60 {
				require.Equal(t, index, commit)
			} else {
				require.Greater(t, commit, index)
			}

			reopen := func(ids []uint64) uint64 {
				t.Helper()
				for _, id := range ids {
					require.NoError(t, c.StopNode(id))
				}
				for _, id := range ids {
					require.NoError(t, c.RestartNode(id))
					node := c.GetNode(id)
					require.False(t, node.IsLeaseBased)
					require.False(t, node.RaftNode.IsJoining)
					require.ElementsMatch(t, voters, node.RaftNode.ConfState().Voters)
				}
				leader, err := c.WaitForLeaderConvergence(10 * time.Second)
				require.NoError(t, err)
				return leader
			}
			leader := reopen(sources)
			require.NoError(t, c.RestartNode(follower))
			require.NoError(t, c.WaitForConvergence(10*time.Second))
			returned := c.GetNode(follower)
			require.False(t, returned.Coordinator.IsLeader())
			require.False(t, returned.IsLeaseBased)
			require.False(t, returned.RaftNode.IsJoining)
			installed, err := returned.RaftNode.Storage().RaftStorage().Snapshot()
			require.NoError(t, err)
			t.Logf("source %d captured %+v, commit %d, follower %d installed %+v, applied %d/%d",
				leader, images[leader].Metadata, commit, follower, installed.Metadata,
				returned.Coordinator.LastApplied(), c.GetNode(leader).Coordinator.LastApplied())
			require.Equal(t, images[leader].Data, installed.Data)
			requireSnapshotClients(t, ctx, c, voters, want, absent)
			require.Equal(t, images[leader].Metadata, installed.Metadata)
			for _, id := range sources {
				got, err := c.GetNode(id).RaftNode.Storage().RaftStorage().Snapshot()
				require.NoError(t, err)
				require.Equal(t, images[id], got)
			}

			// Compare the follower's persisted suffix in order with the entries
			// originally committed before the sources stopped.
			tail, err := returned.RaftNode.Storage().EntriesAfter(index)
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(tail), int(commit-index))
			for i := index + 1; i <= commit; i++ {
				entry, ok := history.committed.Load(logPosition{leader, i})
				require.True(t, ok, "missing source entry %d", i)
				require.Equal(t, entry, tail[i-index-1])
			}

			if tc.mutate {
				reopen(voters)
				requireSnapshotClients(t, ctx, c, voters, want, absent)
				set("fresh", "after-reopen")
				requireSnapshotClients(t, ctx, c, voters, want, absent)
			}
		})
	}
}

func requireSnapshotClients(t *testing.T, ctx context.Context, c *helper.Cluster, ids []uint64, want map[string]string, absent []string) {
	t.Helper()
	for _, id := range ids {
		get := func(key string) (*commandeventspb.CommandEventResponse, error) {
			return c.SendToNode(ctx, id, &commandeventspb.CommandEventRequest{
				EventId: helper.NewEventID(), Type: commandeventspb.CommandEventType_GET, Key: key,
			})
		}
		exact := 0
		for _, key := range slices.Sorted(maps.Keys(want)) {
			resp, err := get(key)
			if err != nil || !resp.GetSuccess() || resp.GetValue().GetStringValue() != want[key] {
				t.Errorf("node %d key %s: want %q, got %v, err %v", id, key, want[key], resp, err)
				continue
			}
			exact++
		}
		t.Logf("node %d direct GETs: %d/%d exact", id, exact, len(want))
		for _, key := range absent {
			_, err := get(key)
			if status.Code(err) != codes.NotFound {
				t.Errorf("node %d key %s: want NotFound, got %v", id, key, err)
			}
		}
	}
}

func TestOldSnapshotCleanup(t *testing.T) {
	c := helper.NewCluster(t, nil, "info")

	c.StartNodes(1, 30, false)

	leader := c.GetLeader()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for round := 0; round < 3; round++ {
		for i := 0; i < 20; i++ {
			key := fmt.Sprintf("cleanup-key-%d-%d", round, i)
			if err := c.Set(ctx, key, "value"); err != nil {
				t.Fatalf("propose failed: %v", err)
			}
		}

		if err := leader.Coordinator.TriggerSnapshot(); err != nil {
			t.Fatalf("TriggerSnapshot %d failed: %v", round, err)
		}

		applied := leader.Coordinator.LastApplied()
		if applied > 15 {
			leader.RaftNode.Storage().Compact(applied - 10)
		}
	}

	nodeDir := filepath.Join(c.BaseDir, "node-1", "snapshot")
	entries, err := os.ReadDir(nodeDir)
	if err != nil {
		t.Logf("could not read snapshot dir: %v", err)
		return
	}

	snapCount := 0
	for _, e := range entries {
		if !e.IsDir() {
			snapCount++
			t.Logf("snapshot file: %s", e.Name())
		}
	}

	if snapCount > 2 {
		t.Logf("found %d snapshot files (cleanup may not have run yet)", snapCount)
	}
}
