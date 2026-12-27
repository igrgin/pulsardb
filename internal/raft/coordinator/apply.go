package coordinator

import (
	"fmt"
	"log/slog"
	"pulsardb/convert"
	"pulsardb/internal/metrics"
	"pulsardb/internal/raft/ops"
	commandeventspb "pulsardb/internal/transport/gen/command"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func (c *Coordinator) applyEntries(entries []raftpb.Entry) (uint64, error) {
	if len(entries) > 0 {
		slog.Debug("applying committed entries", "count", len(entries))
	}

	var lastIndex uint64
	for _, entry := range entries {
		switch entry.Type {
		case raftpb.EntryConfChange:
			c.applyConfChange(entry)
		case raftpb.EntryNormal:
			c.applyNormalEntry(entry)
		default:
			c.transferUnsafe = true
			slog.Warn("ignoring unsupported raft entry type",
				"node_id", c.node.ID(),
				"index", entry.Index,
				"term", entry.Term,
				"type", entry.Type,
			)
		}

		lastIndex = entry.Index
		c.SetLastApplied(entry.Index)
	}

	return lastIndex, nil
}

func (c *Coordinator) applyNormalEntry(entry raftpb.Entry) {
	slog.Debug("applying entry", "index", entry.Index, "term", entry.Term, "data_len", len(entry.Data))
	if len(entry.Data) == 0 {
		return
	}
	start := time.Now()
	err := c.stateMachine.Apply(entry.Data)
	metrics.CommandDuration.WithLabelValues("apply").Observe(time.Since(start).Seconds())

	if err != nil {
		c.transferUnsafe = true
		metrics.CommandsTotal.WithLabelValues("apply", "error").Inc()
		slog.Error("state machine apply failed",
			"node_id", c.node.ID(),
			"index", entry.Index,
			"error", err,
		)
	} else {
		metrics.CommandsTotal.WithLabelValues("apply", "success").Inc()
	}
}

func (c *Coordinator) applyConfChange(entry raftpb.Entry) {
	var cc raftpb.ConfChange
	if err := cc.Unmarshal(entry.Data); err != nil {
		c.transferUnsafe = true
		slog.Error("failed to unmarshal conf change",
			"node_id", c.node.ID(),
			"index", entry.Index,
			"error", err,
		)
		return
	}

	slog.Debug("applying conf change",
		"node_id", c.node.ID(),
		"type", cc.Type,
		"target_node", cc.NodeID,
		"index", entry.Index,
	)

	confState := c.node.ApplyConfChange(cc)
	if confState == nil {
		c.transferUnsafe = true
	} else {
		c.node.SetConfState(*confState)
		if err := c.node.Storage().SaveConfState(*confState); err != nil {
			c.transferUnsafe = true
			slog.Error("failed to persist confState",
				"node_id", c.node.ID(),
				"error", err,
			)
		}
	}

	switch cc.Type {
	case raftpb.ConfChangeAddNode:
		c.handleAddNode(cc)
	case raftpb.ConfChangeRemoveNode:
		c.handleRemoveNode(cc)
		return
	case raftpb.ConfChangeAddLearnerNode:
		c.handleAddLearner(cc)
	default:
		slog.Debug("unhandled conf change type",
			"node_id", c.node.ID(),
			"type", cc.Type,
		)
		return
	}

	// LastApplied still points to the preceding entry. Capture the new
	// membership here, before the apply loop can process another entry.
	if confState != nil && cc.NodeID != c.node.ID() && c.IsLeader() {
		if err := c.forceSnapshot(entry.Index); err != nil {
			slog.Warn("failed to snapshot new member", "peer_id", cc.NodeID, "error", err)
		}
	}
}

func (c *Coordinator) recoverState() error {
	// A restore or WAL read error can leave the store only partly rebuilt.
	c.transferUnsafe = true
	snapIndex := c.snapshotIndex()
	snapData := c.snapshotData()

	slog.Info("recovering state", "node_id", c.node.ID())

	if snapIndex != 0 {
		if err := c.store.Restore(snapData); err != nil {
			return fmt.Errorf("restore state machine from snapshot: %w", err)
		}
		slog.Info("restored application state from snapshot", "index", snapIndex)
	}

	entries, err := c.node.Storage().EntriesAfter(snapIndex)
	if err != nil {
		return fmt.Errorf("get entries after snapshot: %w", err)
	}

	// Raft already regards the recovered prefix as applied at startup.
	c.transferUnsafe = snapIndex+uint64(len(entries)) < c.node.Status().Applied
	if len(entries) == 0 {
		if snapIndex > c.LastApplied() {
			c.SetLastApplied(snapIndex)
		}
		slog.Debug("no entries to replay", "snapIndex", snapIndex)
		return nil
	}

	slog.Debug("replaying entries", "count", len(entries), "afterIndex", snapIndex)
	for i, entry := range entries {
		if entry.Index != snapIndex+uint64(i)+1 {
			c.transferUnsafe = true
		}
		if err := c.replayEntry(entry); err != nil {
			c.transferUnsafe = true
			slog.Error("failed to replay entry",
				"node_id", c.node.ID(),
				"index", entry.Index,
				"error", err,
			)
		}
	}

	lastIndex := entries[len(entries)-1].Index
	c.SetLastApplied(lastIndex)

	slog.Info("replayed entries to application",
		"count", len(entries),
		"last_index", lastIndex,
	)

	return nil
}

func (c *Coordinator) replayEntry(entry raftpb.Entry) error {
	switch entry.Type {
	case raftpb.EntryConfChange:
		return nil

	case raftpb.EntryNormal:
		if len(entry.Data) == 0 {
			return nil
		}

		var batch commandeventspb.BatchedCommands
		if err := proto.Unmarshal(entry.Data, &batch); err == nil && len(batch.Commands) > 0 {
			for _, req := range batch.Commands {
				if err := c.applyToStorage(req); err != nil {
					return err
				}
			}
			return nil
		}

		var req commandeventspb.CommandEventRequest
		if err := proto.Unmarshal(entry.Data, &req); err != nil {
			return err
		}
		return c.applyToStorage(&req)

	default:
		c.transferUnsafe = true
		return nil
	}
}

func (c *Coordinator) applyToStorage(req *commandeventspb.CommandEventRequest) error {
	switch req.GetType() {
	case commandeventspb.CommandEventType_SET:
		val := convert.FromCommandProto(req.GetValue())
		c.store.Set(req.GetKey(), val)
		slog.Debug("replayed SET", "key", req.GetKey())
	case commandeventspb.CommandEventType_DELETE:
		c.store.Delete(req.GetKey())
		slog.Debug("replayed DELETE", "key", req.GetKey())
	}
	return nil
}

func (c *Coordinator) applyLeaderSnapshot(snap raftpb.Snapshot) error {
	slog.Info("applying snapshot to application",
		"node_id", c.node.ID(),
		"index", snap.Metadata.Index,
		"term", snap.Metadata.Term,
		"data_size", len(snap.Data),
	)

	// An indexed snapshot with a zero-byte protobuf replaces the store
	// with an empty keyspace, including on a previously populated peer.
	if err := c.store.Restore(snap.Data); err != nil {
		slog.Error("failed to restore from snapshot", "node_id", c.node.ID(), "error", err)
		return err
	}
	c.transferUnsafe = false
	slog.Info("application state restored from snapshot", "node_id", c.node.ID())

	c.node.SetConfState(snap.Metadata.ConfState)
	c.SetLastApplied(snap.Metadata.Index)

	return nil
}

func (c *Coordinator) handleAddLearner(cc raftpb.ConfChange) {
	if cc.NodeID == c.node.ID() {
		slog.Info("this node added as learner", "node_id", c.node.ID())
		return
	}

	raftAddr, clientAddr := ops.DecodePeerMetadata(cc.Context)

	c.transport.AddPeer(cc.NodeID, raftAddr, clientAddr)

	if err := c.transport.InitPeerClient(cc.NodeID, raftAddr); err != nil {
		slog.Error("failed to init client for learner",
			"learner_id", cc.NodeID,
			"error", err,
		)
	}

	c.transport.StartPeerSender(cc.NodeID, c.sendQueueSize)

	slog.Info("learner added to cluster",
		"node_id", c.node.ID(),
		"learner_id", cc.NodeID,
		"raftAddr", raftAddr,
	)
}

func (c *Coordinator) handleAddNode(cc raftpb.ConfChange) {
	if cc.NodeID == c.node.ID() {
		slog.Info("this node added as voter", "node_id", c.node.ID())
		return
	}

	raftAddr, clientAddr := ops.DecodePeerMetadata(cc.Context)

	if raftAddr == "" {
		raftAddr, _ = c.transport.GetPeerAddrs(cc.NodeID)
	}

	if raftAddr == "" {
		slog.Warn("no address for new voter", "voter_id", cc.NodeID)
		return
	}

	c.transport.AddPeer(cc.NodeID, raftAddr, clientAddr)

	if err := c.transport.InitPeerClient(cc.NodeID, raftAddr); err != nil {
		slog.Error("failed to init client for voter",
			"voter_id", cc.NodeID,
			"error", err,
		)
		return
	}

	c.transport.StartPeerSender(cc.NodeID, c.sendQueueSize)

	slog.Info("voter added to cluster",
		"node_id", c.node.ID(),
		"voter_id", cc.NodeID,
		"raftAddr", raftAddr,
	)
}

func (c *Coordinator) handleRemoveNode(cc raftpb.ConfChange) {
	if cc.NodeID == c.node.ID() {
		slog.Warn("this node was removed from cluster", "node_id", c.node.ID())
		return
	}

	slog.Info("removing node from cluster", "node_id", c.node.ID(), "removed_id", cc.NodeID)

	c.transport.StopPeerSender(cc.NodeID)
	if err := c.transport.ClosePeerClient(cc.NodeID); err != nil {
		slog.Warn("failed to close removed peer client",
			"peer_id", cc.NodeID,
			"error", err,
		)
	}
	c.transport.RemovePeer(cc.NodeID)

	slog.Info("node removed from cluster",
		"node_id", c.node.ID(),
		"removed_id", cc.NodeID,
	)
}
