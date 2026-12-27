package coordinator

import (
	"fmt"
	"log/slog"
	"pulsardb/internal/raft/ops"
	"slices"

	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Raft ignores an image that omits the recipient, leaving replication paused.
// Match the membership check in raft.restore, including outgoing voters.
func snapshotIncludes(cs raftpb.ConfState, id uint64) bool {
	return ops.IsInCluster(cs, id) || slices.Contains(cs.VotersOutgoing, id)
}

// Called by the Raft loop after SaveReady and before applying this Ready.
// Leave Raft's message slice and the source's advertised snapshot intact.
func (c *Coordinator) prepareSnapshotTransfers(msgs []raftpb.Message) []raftpb.Message {
	var out []raftpb.Message
	for i, m := range msgs {
		if m.Type == raftpb.MsgSnap && (m.Snapshot == nil || !snapshotIncludes(m.Snapshot.Metadata.ConfState, m.To)) {
			if out == nil {
				out = make([]raftpb.Message, 0, len(msgs))
				out = append(out, msgs[:i]...)
			}
			snap, err := c.transferSnapshot(m.To, m.Snapshot)
			if err != nil {
				slog.Warn("withholding snapshot", "peer_id", m.To, "error", err)
				c.node.ReportSnapshot(m.To, etcdraft.SnapshotFailure)
				continue
			}
			m.Snapshot = &snap
		}
		if out != nil {
			out = append(out, m)
		}
	}
	if out != nil {
		return out
	}
	return msgs
}

// The applied point can precede both the current commit and election term.
// Serialize the actual keyspace there without publishing or compacting it.
func (c *Coordinator) transferSnapshot(to uint64, previous *raftpb.Snapshot) (raftpb.Snapshot, error) {
	index := c.LastApplied()
	cs := c.node.ConfState()
	if c.transferUnsafe || previous == nil || index <= previous.Metadata.Index || !snapshotIncludes(cs, to) {
		return raftpb.Snapshot{}, fmt.Errorf("no complete applied image for peer at index %d", index)
	}
	term, err := c.node.Storage().Term(index)
	if err != nil {
		return raftpb.Snapshot{}, fmt.Errorf("term at %d: %w", index, err)
	}
	if term == 0 {
		return raftpb.Snapshot{}, fmt.Errorf("missing term at %d", index)
	}
	c.beginSnapshotBarrier(index)
	data, err := c.store.Snapshot()
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	return ops.SerializeSnapshot(index, term, data, cs), nil
}
