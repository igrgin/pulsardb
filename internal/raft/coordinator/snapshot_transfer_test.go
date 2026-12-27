package coordinator

import (
	"errors"
	"pulsardb/internal/metrics"
	"pulsardb/internal/raft"
	"pulsardb/internal/raft/ops"
	"pulsardb/internal/statemachine"
	"pulsardb/internal/storage"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func initTransferMetrics() {
	if metrics.WALSyncDuration == nil {
		metrics.Init(0)
	}
}

func TestEmptySnapshotReplacesStateAndReopens(t *testing.T) {
	initTransferMetrics()
	dir := t.TempDir()
	store := storage.NewService()
	open := func() (*Coordinator, *raft.Storage) {
		t.Helper()
		wal, _, err := raft.OpenStorage(dir, true)
		require.NoError(t, err)
		n := &mockNode{id: 2, wal: &WALStorageAdapter{storage: wal}}
		return &Coordinator{node: n, store: store, transport: &mockTransport{}}, wal
	}

	c, wal := open()
	store.Set("obsolete", "old")
	cs := raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	require.NoError(t, c.processReady(etcdraft.Ready{
		Snapshot:  ops.SerializeSnapshot(8, 2, nil, cs),
		HardState: raftpb.HardState{Term: 2, Commit: 8},
		MustSync:  true,
	}))
	require.NoError(t, wal.Close())
	require.Equal(t, uint64(8), c.LastApplied())
	require.Zero(t, store.Len())

	store.Set("obsolete", "old")
	c, wal = open()
	defer wal.Close()
	require.Equal(t, uint64(8), wal.SnapshotIndex())
	require.Equal(t, cs, wal.ConfState())
	require.NoError(t, c.recoverState())
	require.Equal(t, uint64(8), c.LastApplied())
	require.Zero(t, store.Len())
}

type transferWAL struct {
	mockWAL
	syncResult chan error
	termIndex  uint64
	termErr    error
	entries    []raftpb.Entry
}

func (w *transferWAL) SaveReady(rd etcdraft.Ready) error {
	if rd.MustSync {
		return <-w.syncResult
	}
	return nil
}

func (w *transferWAL) Term(index uint64) (uint64, error) {
	w.termIndex = index
	return 3, w.termErr
}

func (w *transferWAL) EntriesAfter(uint64) ([]raftpb.Entry, error) {
	return w.entries, nil
}

func TestSnapshotTransferAfterSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &transferWAL{syncResult: make(chan error)}
		current := raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}
		n := &mockNode{id: 1, wal: w, confState: current}
		n.status.RaftState, n.status.Term = etcdraft.StateLeader, 4
		tr := &mockTransport{}
		store := &mockStoreForSnapshot{snapData: []byte("at 10")}
		c := New(n, tr, store, nil, Config{LeaseBasedRead: true})
		defer c.stopCancel()
		c.SetLastApplied(10)

		// 3 has since been promoted. Its original learner image still works.
		old := ops.SerializeSnapshot(8, 2, []byte("at 8"), raftpb.ConfState{
			Voters: []uint64{1, 2}, Learners: []uint64{3},
		})
		rd := etcdraft.Ready{
			MustSync:         true,
			HardState:        raftpb.HardState{Term: 4, Commit: 11},
			CommittedEntries: []raftpb.Entry{{Term: 4, Index: 11}},
			Messages: []raftpb.Message{
				{Type: raftpb.MsgSnap, To: 3, Snapshot: &old},
				{Type: raftpb.MsgSnap, To: 4, Snapshot: &old},
				{Type: raftpb.MsgApp, To: 2},
			},
		}
		done := make(chan error, 1)
		for _, syncErr := range []error{errors.New("wal.Sync failed"), nil} {
			go func() { done <- c.processReady(rd) }()
			synctest.Wait()
			require.Empty(t, tr.sent)
			require.Nil(t, c.leaseBarrier.Load())
			w.syncResult <- syncErr
			require.ErrorIs(t, <-done, syncErr)
			if syncErr != nil {
				require.Empty(t, tr.sent)
				require.False(t, n.AdvanceCalled)
			}
		}

		require.Equal(t, uint64(11), c.LastApplied())
		require.Equal(t, uint64(10), w.termIndex)
		require.Equal(t, uint64(4), c.leaseBarrier.Load().term)
		require.Len(t, tr.sent, 3)
		require.Same(t, &old, tr.sent[0].Snapshot)
		require.Same(t, &old, rd.Messages[1].Snapshot)
		require.Equal(t, ops.SerializeSnapshot(10, 3, store.snapData, current), *tr.sent[1].Snapshot)
		require.Equal(t, rd.Messages[2], tr.sent[2])
		require.False(t, w.CreateSnapshotCalled || w.SaveSnapshotCalled || w.CompactCalled)
	})
}

func TestSnapshotTransferFailure(t *testing.T) {
	initTransferMetrics()
	for _, fault := range []string{"restore", "replay", "gap", "apply", "term", "capture", "removed", "missing"} {
		t.Run(fault, func(t *testing.T) {
			w := &transferWAL{}
			w.SnapIndex = 8
			n := &mockNode{id: 1, wal: w, confState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}
			n.status.RaftState, n.status.Term = etcdraft.StateLeader, 4
			tr := &mockTransport{}
			store := storage.NewService()
			c := New(n, tr, store, statemachine.New(store), Config{LeaseBasedRead: true})
			defer c.stopCancel()
			bad := raftpb.Entry{Index: 9, Term: 3, Data: []byte{0xff}}
			// A partial keyspace must never be sent, even if the caller
			// receives an error from recovery or application.
			switch fault {
			case "restore":
				w.SnapData = bad.Data
				require.Error(t, c.recoverState())
			case "replay":
				w.entries = []raftpb.Entry{bad}
				_ = c.recoverState()
			case "gap":
				n.status.Applied = 9
				_ = c.recoverState()
			case "apply":
				c.SetLastApplied(8)
				_, _ = c.applyEntries([]raftpb.Entry{bad})
			case "term":
				w.termErr = etcdraft.ErrUnavailable
			case "capture":
				c.store = &mockStoreForSnapshot{snapErr: errors.New("capture failed")}
			case "removed":
				n.confState.Voters = []uint64{1, 2}
			}
			// A later successful entry cannot repair missing earlier state.
			c.SetLastApplied(10)
			old := ops.SerializeSnapshot(8, 2, []byte("old"), raftpb.ConfState{Voters: []uint64{1, 2}})
			rd := etcdraft.Ready{Messages: []raftpb.Message{
				{Type: raftpb.MsgSnap, To: 3, Snapshot: &old},
				{Type: raftpb.MsgSnap, To: 2, Snapshot: &old},
			}}
			if fault == "missing" {
				rd.Messages[0].Snapshot = nil
			}
			require.NoError(t, c.processReady(rd))
			require.Equal(t, []uint64{3}, n.SnapshotFailures)
			require.Equal(t, rd.Messages[1:], tr.sent)
			require.True(t, n.AdvanceCalled)
			if fault == "capture" {
				require.NotNil(t, c.leaseBarrier.Load())
			}
		})
	}
}
