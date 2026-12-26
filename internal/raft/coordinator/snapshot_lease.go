package coordinator

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/quorum"
	"go.etcd.io/raft/v3/raftpb"
)

// Readers only inspect the immutable term. The Raft loop owns the heartbeat
// round, including replacement on timeout or another forced capture.
type snapshotBarrier struct {
	term     uint64
	token    []byte
	deadline time.Time
	acks     map[uint64]bool
}

func (c *Coordinator) snapshotBlocksRead(st etcdraft.Status) bool {
	b := c.leaseBarrier.Load()
	if b == nil || b.term != st.Term || st.RaftState != etcdraft.StateLeader {
		return false
	}
	// A removal may have reduced the voting set to just this leader.
	return st.Config.Voters.VoteResult(map[uint64]bool{c.node.ID(): true}) != quorum.VoteWon
}

// Raft echoes heartbeat contexts. Only tag ordinary heartbeats sent after
// capture, preserving any contexts already assigned by Raft. A fresh round
// confirms leadership without appending anything to the former leader's WAL.
func (c *Coordinator) tagSnapshotHeartbeats(msgs []raftpb.Message) []raftpb.Message {
	b := c.leaseBarrier.Load()
	if b == nil {
		return msgs
	}
	var tagged []raftpb.Message
	for i, m := range msgs {
		if m.Type != raftpb.MsgHeartbeat || m.Term != b.term || len(m.Context) != 0 {
			continue
		}
		if tagged == nil {
			tagged = slices.Clone(msgs)
			now := time.Now()
			if !now.Before(b.deadline) {
				b.token = fmt.Appendf(nil, "snapshot-%d-%d", b.term, c.idGen.Next())
				b.deadline = now.Add(c.electionTimeout)
				b.acks = map[uint64]bool{c.node.ID(): true}
			}
		}
		tagged[i].Context = b.token
	}
	if tagged != nil {
		return tagged
	}
	return msgs
}

func (c *Coordinator) step(ctx context.Context, m raftpb.Message) error {
	b := c.leaseBarrier.Load()
	// A follower's ReadIndex goes straight through Raft, bypassing doReadIndex.
	if b != nil && m.Type == raftpb.MsgReadIndex && c.snapshotBlocksRead(c.node.Status()) {
		return ErrLeaseUnavailable
	}
	if err := c.node.Step(ctx, m); err != nil {
		return err
	}
	if b == nil || m.Type != raftpb.MsgHeartbeatResp || m.Term != b.term || m.Reject ||
		m.To != c.node.ID() || len(b.token) == 0 || !bytes.Equal(m.Context, b.token) {
		return nil
	}
	st := c.node.Status()
	if st.RaftState == etcdraft.StateLeader && st.Term == b.term && time.Now().Before(b.deadline) {
		b.acks[m.From] = true
		if st.Config.Voters.VoteResult(b.acks) == quorum.VoteWon {
			c.leaseBarrier.Store(nil)
		}
	}
	return nil
}
