package coordinator

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type mockStoreForSnapshot struct {
	snapData []byte
	snapErr  error
	lenVal   int
}

func (s *mockStoreForSnapshot) Set(key string, value any)  {}
func (s *mockStoreForSnapshot) Get(key string) (any, bool) { return nil, false }
func (s *mockStoreForSnapshot) Delete(key string)          {}
func (s *mockStoreForSnapshot) Snapshot() ([]byte, error)  { return s.snapData, s.snapErr }
func (s *mockStoreForSnapshot) Restore([]byte) error       { return nil }
func (s *mockStoreForSnapshot) Len() int                   { return s.lenVal }

func TestCoordinator_maybeTriggerSnapshot_SnapCountZero_NoOp(t *testing.T) {
	c := &Coordinator{snapCount: 0}
	if err := c.maybeTriggerSnapshot(100); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
}

func TestCoordinator_maybeTriggerSnapshot_NotEnoughDistance_NoOp(t *testing.T) {
	w := &mockWAL{SnapIndex: 90}
	n := &mockNode{id: 1, wal: w}

	c := &Coordinator{
		node:      n,
		snapCount: 20,
		store:     &mockStoreForSnapshot{snapData: []byte("x"), lenVal: 1},
	}

	if err := c.maybeTriggerSnapshot(100); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if w.CreateSnapshotCalled {
		t.Fatalf("expected no snapshot creation")
	}
}

func TestCoordinator_triggerSnapshot_AppliedIndexZero_NoOp(t *testing.T) {
	c := &Coordinator{}
	if err := c.triggerSnapshot(0); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
}

func TestCoordinator_triggerSnapshot_StoreSnapshotError(t *testing.T) {

	w := &mockWAL{}
	n := &mockNode{id: 1, wal: w}

	sentinel := errors.New("snap")
	c := &Coordinator{
		node:  n,
		store: &mockStoreForSnapshot{snapErr: sentinel},
	}

	err := c.triggerSnapshot(10)
	if err == nil || !errors.Is(err, sentinel) {
		t.Fatalf("expected wrapped sentinel, got %v", err)
	}
}

func TestCoordinator_triggerSnapshot_EmptyData_NoOp(t *testing.T) {
	w := &mockWAL{}
	n := &mockNode{id: 1, wal: w}

	c := &Coordinator{
		node:  n,
		store: &mockStoreForSnapshot{snapData: nil, lenVal: 0},
	}

	if err := c.triggerSnapshot(10); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if w.CreateSnapshotCalled || w.SaveSnapshotCalled || w.CompactCalled {
		t.Fatalf("expected no WAL calls when snapshot data empty")
	}
}

func TestCoordinator_triggerSnapshot_SnapOutOfDate_IsIgnored(t *testing.T) {
	w := &mockWAL{CreateSnapshotErr: etcdraft.ErrSnapOutOfDate}
	n := &mockNode{id: 1, wal: w}

	c := &Coordinator{
		node:      n,
		snapCount: 5,
		store:     &mockStoreForSnapshot{snapData: []byte("data"), lenVal: 1},
	}

	if err := c.triggerSnapshot(10); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if !w.CreateSnapshotCalled {
		t.Fatalf("expected CreateSnapshot called")
	}
	if w.SaveSnapshotCalled {
		t.Fatalf("expected SaveSnapshot NOT called on out-of-date")
	}
}

func TestCoordinator_maybeTriggerSnapshot_SavesMembershipAndCompacts(t *testing.T) {
	w := &mockWAL{}
	want := raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}
	n := &mockNode{id: 1, wal: w, confState: want}

	c := &Coordinator{
		node:      n,
		snapCount: 5,
		store:     &mockStoreForSnapshot{snapData: []byte("data"), lenVal: 1},
	}

	if err := c.maybeTriggerSnapshot(10); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if !w.CreateSnapshotCalled || !w.SaveSnapshotCalled || !w.CompactCalled {
		t.Fatalf("expected WAL create/save/compact all called")
	}
	if got := w.SavedSnapshot.Metadata.ConfState; !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot membership = %+v, want %+v", got, want)
	}
	if w.CompactArg != 5 {
		t.Fatalf("expected compact index 5, got %d", w.CompactArg)
	}
}

type pausedStore struct {
	mockStoreForSnapshot
	captured chan struct{}
	resume   chan struct{}
}

func (s *pausedStore) Snapshot() ([]byte, error) {
	data, err := s.mockStoreForSnapshot.Snapshot()
	close(s.captured)
	<-s.resume
	return data, err
}

type readyNode struct {
	*mockNode
	ready chan etcdraft.Ready
}

func (n readyNode) Ready() <-chan etcdraft.Ready { return n.ready }

func TestManualSnapshotConcurrentRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &pausedStore{mockStoreForSnapshot{snapData: []byte("before")}, make(chan struct{}), make(chan struct{})}
		wal := &mockWAL{}
		n := &mockNode{id: 1, wal: wal, confState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}
		n.ApplyConfFn = func(raftpb.ConfChange) *raftpb.ConfState {
			return &raftpb.ConfState{Voters: []uint64{1, 2}}
		}
		ready := make(chan etcdraft.Ready, 1)
		c := New(readyNode{n, ready}, &mockTransport{}, store, nil, Config{TickInterval: time.Second, PromotionCheckInterval: time.Hour})
		c.SetLastApplied(5)
		c.startLoops()
		defer c.stoppedWg.Wait()
		defer close(c.stopCh)
		cc := raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode, NodeID: 3}
		data, err := cc.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- c.TriggerSnapshot() }()
		<-store.captured
		ready <- etcdraft.Ready{CommittedEntries: []raftpb.Entry{{Type: raftpb.EntryConfChange, Index: 6, Data: data}}}
		synctest.Wait()
		close(store.resume)
		require.NoError(t, <-done)
		synctest.Wait()
		meta := wal.SavedSnapshot.Metadata
		require.Equal(t, uint64(5), meta.Index)
		require.Equal(t, []uint64{1, 2, 3}, meta.ConfState.Voters)
		require.Equal(t, uint64(6), c.LastApplied())
		require.Equal(t, []uint64{1, 2}, n.ConfState().Voters)
		close(ready)
		synctest.Wait()
		require.ErrorIs(t, c.TriggerSnapshot(), ErrShuttingDown)
	})
}

func TestForcedSnapshotLeaseBarrier(t *testing.T) {
	// Entries 6 and 7 may already be in flight when index 5 is captured.
	n := &mockNode{id: 1, wal: &mockWAL{Last: 7}, confState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}
	n.status.RaftState, n.status.Lead, n.status.Term, n.status.Commit = etcdraft.StateLeader, 1, 2, 5
	failed := errors.New("snapshot failed")
	c := New(n, &mockTransport{}, &mockStoreForSnapshot{snapErr: failed}, nil, Config{LeaseBasedRead: true, TickInterval: time.Second})
	defer c.stopCancel()
	attempts := 0
	n.ProposeFn = func(ctx context.Context, data []byte) error {
		require.Empty(t, data)
		attempts++
		if attempts == 1 {
			return etcdraft.ErrProposalDropped
		}
		return nil
	}
	n.ReadIndexFn = func(ctx context.Context, data []byte) error {
		c.handleReadStates([]etcdraft.ReadState{{RequestCtx: data, Index: n.status.Commit}})
		return nil
	}
	require.ErrorIs(t, c.forceSnapshot(5), failed)
	for _, i := range []uint64{5, 6, 7} {
		n.status.Commit = i
		c.SetLastApplied(i)
		_, err := c.ReadIndex(t.Context())
		require.ErrorIs(t, err, ErrLeaseUnavailable)
	}
	require.Equal(t, 2, attempts)
	n.status.Commit = 8
	c.SetLastApplied(8)
	idx, err := c.ReadIndex(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(8), idx)
}
