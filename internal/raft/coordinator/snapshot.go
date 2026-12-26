package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"pulsardb/internal/metrics"
	"sync/atomic"
	"time"

	etcdraft "go.etcd.io/raft/v3"
)

// A forced snapshot pauses Raft ticks and inbound messages. While paused,
// an old leader can still answer a lease ReadIndex using its previous commit.
// Only the Raft loop sends replication messages. An index beyond the entire
// persisted suffix cannot reach quorum until that loop resumes.
type snapshotBarrier struct {
	term, lastIndex uint64
	retry           atomic.Bool
}

func (c *Coordinator) forceSnapshot(index uint64) error {
	if !c.leaseBasedRead || index == 0 || len(c.node.ConfState().Voters) <= 1 {
		return c.triggerSnapshot(index)
	}
	st := c.node.Status()
	if st.RaftState != etcdraft.StateLeader {
		return c.triggerSnapshot(index)
	}
	last, err := c.node.Storage().LastIndex()
	if err != nil {
		return fmt.Errorf("get log end before snapshot: %w", err)
	}
	b := &snapshotBarrier{term: st.Term, lastIndex: last}
	c.leaseBarrier.Store(b)
	err = c.triggerSnapshot(index)
	// Even a failed capture can outlast the lease. A no-op restores reads
	// on an idle cluster without waiting for a client write.
	c.proposeBarrier(c.stopCtx, b)
	return err
}

func (c *Coordinator) proposeBarrier(ctx context.Context, b *snapshotBarrier) {
	ctx, cancel := context.WithTimeout(ctx, c.tickInterval)
	defer cancel()
	if err := c.node.Propose(ctx, nil); err != nil {
		b.retry.Store(true)
		slog.Warn("snapshot barrier proposal failed", "error", err)
	}
}

func (c *Coordinator) maybeTriggerSnapshot(appliedIndex uint64) error {
	if c.snapCount == 0 {
		return nil
	}

	snapIndex := c.snapshotIndex()

	if appliedIndex <= snapIndex {
		return nil
	}

	if (appliedIndex - snapIndex) >= c.snapCount {
		slog.Debug("snapshot threshold reached",
			"lastApplied", appliedIndex,
			"snapIndex", snapIndex,
			"snapCount", c.snapCount,
		)
		return c.triggerSnapshot(appliedIndex)
	}

	return nil
}

func (c *Coordinator) triggerSnapshot(appliedIndex uint64) error {
	start := time.Now()

	if appliedIndex == 0 {
		slog.Debug("skip snapshot: no applied entries")
		return nil
	}

	slog.Debug("triggering snapshot", "lastApplied", appliedIndex)

	data, err := c.store.Snapshot()
	metrics.StorageSnapshotSize.Set(float64(len(data)))

	if err != nil {
		return fmt.Errorf("get snapshot data: %w", err)
	}

	if len(data) == 0 {
		slog.Debug("no application data to snapshot",
			"last_applied", appliedIndex,
			"storage_len", c.store.Len(),
		)
		return nil
	}

	metrics.StorageSnapshotSize.Set(float64(len(data)))

	snap, err := c.node.Storage().CreateSnapshot(appliedIndex, c.node.ConfState(), data)
	if err != nil {
		if errors.Is(err, etcdraft.ErrSnapOutOfDate) {
			slog.Debug("snapshot already exists", "index", appliedIndex)
			return nil
		}
		return fmt.Errorf("create snapshot: %w", err)
	}

	if err := c.node.Storage().SaveSnapshot(snap); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}

	compactIndex := uint64(1)
	if appliedIndex > c.snapCount {
		compactIndex = appliedIndex - c.snapCount
	}

	if err := c.node.Storage().Compact(compactIndex); err != nil {
		slog.Warn("compact failed", "error", err)
	}

	metrics.RaftSnapshotsTotal.Inc()
	metrics.RaftSnapshotDuration.Observe(time.Since(start).Seconds())

	slog.Info("triggered snapshot",
		"index", snap.Metadata.Index,
		"term", snap.Metadata.Term,
		"compact_index", compactIndex,
		"data_size", len(data),
	)

	return nil
}

func (c *Coordinator) snapshotIndex() uint64 {
	return c.node.Storage().SnapshotIndex()
}

func (c *Coordinator) snapshotData() []byte {
	return c.node.Storage().SnapshotData()
}
