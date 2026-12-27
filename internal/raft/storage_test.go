package raft

import (
	"pulsardb/internal/metrics"
	"testing"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestRestartKeepsSnapshotSeparateFromInitialState(t *testing.T) {
	if metrics.WALSyncDuration == nil {
		metrics.Init(0)
	}
	dir := t.TempDir()
	store, _, err := OpenStorage(dir, true)
	require.NoError(t, err)
	image := raftpb.Snapshot{
		Metadata: raftpb.SnapshotMetadata{
			Index: 10, Term: 2,
			ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}},
		},
		Data: []byte("image at 10"),
	}
	require.NoError(t, store.SaveReady(etcdraft.Ready{
		Snapshot: image, HardState: raftpb.HardState{Term: 2, Commit: 10},
	}))

	// A later term promotes the learner and appends an uncommitted entry.
	promotion, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 4}).Marshal()
	require.NoError(t, err)
	current := raftpb.ConfState{Voters: []uint64{1, 2, 3, 4}}
	hs := raftpb.HardState{Term: 3, Commit: 11}
	tail := []raftpb.Entry{
		{Index: 11, Term: 3, Type: raftpb.EntryConfChange, Data: promotion},
		{Index: 12, Term: 3, Data: []byte("uncommitted")},
	}
	require.NoError(t, store.SaveReady(etcdraft.Ready{Entries: tail, HardState: hs}))
	require.NoError(t, store.SaveConfState(current))
	require.NoError(t, store.Close())

	reopened, applied, err := OpenStorage(dir, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.Equal(t, hs.Commit, applied)
	rs := reopened.RaftStorage()
	gotHS, gotCS, err := rs.InitialState()
	require.NoError(t, err)
	require.Equal(t, hs, gotHS)
	require.Equal(t, current, gotCS)
	committed, err := reopened.EntriesAfter(image.Metadata.Index)
	require.NoError(t, err)
	require.Equal(t, tail[:1], committed)
	got, err := rs.Snapshot()
	require.NoError(t, err)
	require.Equal(t, image, got)
}
