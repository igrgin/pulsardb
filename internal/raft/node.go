package raft

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"pulsardb/internal/configuration"
	"pulsardb/internal/metrics"
	"pulsardb/internal/raft/ops"
	rafttransportpb "pulsardb/internal/transport/gen/raft"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Node struct {
	Id           uint64
	raftNode     etcdraft.Node
	storage      *Storage
	raftPeers    map[uint64]string
	clientPeers  map[uint64]string
	clients      map[uint64]Client
	confState    raftpb.ConfState
	mu           sync.RWMutex
	Timeout      time.Duration
	peerQueues   map[uint64]chan raftpb.Message
	peerQueueMu  sync.RWMutex
	sendStopCh   chan struct{}
	sendWg       sync.WaitGroup
	IsJoining    bool
	shuttingDown atomic.Bool
	inFlight     sync.WaitGroup
	drainTimeout time.Duration
}

func NewNode(rc *configuration.RaftConfigurationProperties, localAddr string) (*Node, error) {
	slog.Info("creating raft node", "node_id", rc.NodeID, "addr", localAddr)

	cfg, err := newNodeConfig(rc, localAddr)
	if err != nil {
		return nil, err
	}

	n := &Node{
		Id:           rc.NodeID,
		storage:      cfg.storage,
		raftPeers:    rc.RaftPeers,
		clientPeers:  make(map[uint64]string),
		clients:      make(map[uint64]Client),
		confState:    cfg.storage.ConfState(),
		Timeout:      rc.Timeout,
		raftNode:     cfg.raftNode,
		drainTimeout: rc.NodeDrainTimeout,
		IsJoining:    rc.Join,
	}

	for id, raftAddr := range rc.RaftPeers {
		if id == rc.NodeID {
			continue
		}

		host, portStr, err := net.SplitHostPort(raftAddr)
		if err == nil {
			port, _ := strconv.Atoi(portStr)
			if port > 0 {
				clientAddr := net.JoinHostPort(host, strconv.Itoa(port-1))
				n.clientPeers[id] = clientAddr
				slog.Debug("bootstrapped client peer", "id", id, "addr", clientAddr)
			}
		}
	}

	if err := n.InitAllPeerClients(); err != nil {
		slog.Error("failed to init peer clients", "error", err)
		return nil, err
	}

	n.initSendPool(rc.SendQueueSize)

	slog.Info("raft node created",
		"id", rc.NodeID,
		"peers", len(rc.RaftPeers),
		"timeout", rc.Timeout,
	)
	return n, nil
}

func (n *Node) Status() etcdraft.Status {
	return n.raftNode.Status()
}

func (n *Node) Storage() *Storage {
	return n.storage
}

func (n *Node) ConfState() raftpb.ConfState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.confState
}

func (n *Node) SetConfState(cs raftpb.ConfState) {
	n.mu.Lock()
	defer n.mu.Unlock()
	slog.Debug("updating confState", "node_id", n.Id, "voters", cs.Voters, "learners", cs.Learners)
	n.confState = cs
}

func (n *Node) initSendPool(queueSize int) {
	n.sendStopCh = make(chan struct{})
	n.peerQueues = make(map[uint64]chan raftpb.Message)

	count := 0
	for peerID := range n.raftPeers {
		if peerID == n.Id {
			continue
		}
		n.startPeerSender(peerID, queueSize)
		count++
	}
	slog.Debug("send pool initialized", "node_id", n.Id, "peers", count, "queueSize", queueSize)
}

func (n *Node) startPeerSender(peerID uint64, queueSize int) {
	ch := make(chan raftpb.Message, queueSize)

	n.peerQueueMu.Lock()
	n.peerQueues[peerID] = ch
	n.peerQueueMu.Unlock()

	n.sendWg.Add(1)
	go func() {
		defer n.sendWg.Done()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				n.sendMessage(msg)
			case <-n.sendStopCh:
				n.drainPeerQueue(ch)
				return
			}
		}
	}()
	slog.Debug("peer sender started", "node_id", n.Id, "peer_id", peerID)
}

func (n *Node) drainPeerQueue(ch chan raftpb.Message) {
	for {
		select {
		case msg, ok := <-ch:
			if !ok {
				return
			}
			n.sendMessage(msg)
		default:
			return
		}
	}
}

func (n *Node) stopSendPool() {
	if n.sendStopCh == nil {
		return
	}
	slog.Debug("stopping send pool", "node_id", n.Id)

	n.drainQueues()

	close(n.sendStopCh)

	n.peerQueueMu.Lock()
	for _, ch := range n.peerQueues {
		close(ch)
	}
	n.peerQueues = nil
	n.peerQueueMu.Unlock()

	n.sendWg.Wait()
	slog.Debug("send pool stopped", "node_id", n.Id)
}

func (n *Node) drainQueues() {
	deadline := time.Now().Add(n.drainTimeout)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for time.Now().Before(deadline) {
		allEmpty := true

		n.peerQueueMu.RLock()
		for peerID, ch := range n.peerQueues {
			if remaining := len(ch); remaining > 0 {
				allEmpty = false
				slog.Debug("queue not empty", "peer_id", peerID, "remaining", remaining)
			}
		}
		n.peerQueueMu.RUnlock()

		if allEmpty {
			slog.Debug("all queues drained", "node_id", n.Id)
			return
		}

		<-ticker.C
	}

	n.peerQueueMu.RLock()
	for peerID, ch := range n.peerQueues {
		if remaining := len(ch); remaining > 0 {
			slog.Warn("queue not fully drained", "peer_id", peerID, "remaining", remaining)
		}
	}
	n.peerQueueMu.RUnlock()
}

func (n *Node) acquireInflight() bool {
	if n.shuttingDown.Load() {
		return false
	}
	n.inFlight.Add(1)
	if n.shuttingDown.Load() {
		n.inFlight.Done()
		return false
	}
	return true
}

func (n *Node) releaseInflight() {
	n.inFlight.Done()
}

func (n *Node) waitForInflight() {
	done := make(chan struct{})
	go func() {
		n.inFlight.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Debug("all in-flight node operations completed", "node_id", n.Id)
	case <-time.After(n.drainTimeout):
		slog.Warn("timed out waiting for in-flight node operations", "node_id", n.Id)
	}
}

func (n *Node) stopPeerSender(peerID uint64) {
	n.peerQueueMu.Lock()
	ch, ok := n.peerQueues[peerID]
	if ok {
		delete(n.peerQueues, peerID)
	}
	n.peerQueueMu.Unlock()

	if ok && ch != nil {
		close(ch)
		slog.Debug("peer sender stopped", "node_id", n.Id, "peer_id", peerID)
	}
}

func (n *Node) Peers() map[uint64]string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	peersCopy := make(map[uint64]string, len(n.raftPeers))
	for k, v := range n.raftPeers {
		peersCopy[k] = v
	}
	return peersCopy
}

func (n *Node) Propose(ctx context.Context, data []byte) error {
	slog.Debug("proposing data", "node_id", n.Id, "bytes", len(data))
	return n.raftNode.Propose(ctx, data)
}

func (n *Node) ReadIndex(ctx context.Context, rctx []byte) error {
	slog.Debug("requesting read index", "node_id", n.Id)
	return n.raftNode.ReadIndex(ctx, rctx)
}

func (n *Node) ApplyConfChange(cc raftpb.ConfChange) *raftpb.ConfState {
	slog.Debug("applying conf change", "node_id", n.Id, "type", cc.Type, "target", cc.NodeID)

	raftAddr, clientAddr := ops.DecodePeerMetadata(cc.Context)

	switch cc.Type {
	case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode:
		if cc.NodeID != n.Id {
			n.AddPeer(cc.NodeID, raftAddr, clientAddr)

			n.mu.RLock()
			_, hasClient := n.clients[cc.NodeID]
			n.mu.RUnlock()

			if !hasClient {
				if err := n.initPeerClient(cc.NodeID, raftAddr); err != nil {
					slog.Error("failed to init client from conf change", "error", err)
				} else {
					n.peerQueueMu.Lock()
					if n.peerQueues != nil {
						n.peerQueueMu.Unlock()
						n.startPeerSender(cc.NodeID, 1024)
					} else {
						n.peerQueueMu.Unlock()
					}
				}
			}
		}
	case raftpb.ConfChangeRemoveNode:
		n.mu.Lock()
		delete(n.raftPeers, cc.NodeID)
		delete(n.clientPeers, cc.NodeID)
		delete(n.clients, cc.NodeID)
		n.mu.Unlock()
	}

	return n.raftNode.ApplyConfChange(cc)
}

func (n *Node) ReportUnreachable(id uint64) {
	slog.Debug("reporting peer unreachable", "node_id", n.Id, "peer_id", id)
	n.raftNode.ReportUnreachable(id)
}

func (n *Node) ReportSnapshot(id uint64, status etcdraft.SnapshotStatus) {
	slog.Debug("reporting snapshot status", "node_id", n.Id, "peer_id", id, "status", status)
	n.raftNode.ReportSnapshot(id, status)
}

func (n *Node) restoreFromConfState() {
	slog.Debug("restoring peer connections from confState",
		"node_id", n.Id,
		"voters", n.confState.Voters,
		"learners", n.confState.Learners,
	)

	if len(n.confState.Voters) == 0 {
		return
	}

	for _, voterID := range n.confState.Voters {
		if voterID == n.Id {
			continue
		}

		addr, ok := n.raftPeers[voterID]
		if !ok {
			continue
		}

		n.mu.RLock()
		_, exists := n.clients[voterID]
		n.mu.RUnlock()

		if !exists {
			if err := n.initPeerClient(voterID, addr); err != nil {
				slog.Warn("failed to init peer client",
					"peer_id", voterID,
					"addr", addr,
					"error", err,
				)
			}
		}
	}
}

func (n *Node) InitAllPeerClients() error {
	slog.Debug("initializing all peer clients", "node_id", n.Id, "peers", len(n.raftPeers))
	for id, raftAddr := range n.raftPeers {
		if id == n.Id {
			continue
		}

		if err := n.initPeerClient(id, raftAddr); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) initPeerClient(id uint64, raftAddr string) error {
	slog.Debug("initializing peer client", "peer_id", id, "raftAddr", raftAddr)

	raftConn, err := grpc.NewClient(raftAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		slog.Warn("failed to create raft connection", "peer_id", id, "addr", raftAddr, "error", err)
		return err
	}

	client := newClient(raftConn)

	n.mu.Lock()
	n.clients[id] = client
	n.mu.Unlock()

	slog.Debug("peer client initialized", "peer_id", id, "raftAddr", raftAddr)
	return nil
}

func (n *Node) sendMessages(msgs []raftpb.Message) {
	if len(msgs) == 0 {
		return
	}

	if n.shuttingDown.Load() {
		return
	}

	for _, msg := range msgs {
		if msg.To == 0 || msg.To == n.Id {
			continue
		}

		n.peerQueueMu.RLock()
		ch, ok := n.peerQueues[msg.To]
		n.peerQueueMu.RUnlock()

		if !ok {
			n.raftNode.ReportUnreachable(msg.To)
			continue
		}

		select {
		case ch <- msg:
		default:
			n.raftNode.ReportUnreachable(msg.To)
		}
	}
}

func (n *Node) sendMessage(msg raftpb.Message) {
	// Shutdown still drains queued messages under sendWg. Only balance an
	// in-flight slot if this send acquired one before shutdown began.
	if n.acquireInflight() {
		defer n.releaseInflight()
	}

	n.mu.RLock()
	client, ok := n.clients[msg.To]
	n.mu.RUnlock()

	if !ok {
		n.raftNode.ReportUnreachable(msg.To)
		metrics.RaftMessageErrors.WithLabelValues(fmt.Sprintf("%d", msg.To)).Inc()
		return
	}

	data, err := msg.Marshal()
	if err != nil {
		slog.Error("failed to marshal raft message", "error", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), n.Timeout)
	defer cancel()

	if _, err := client.SendRaftMessage(ctx, &rafttransportpb.RaftMessage{Data: data}); err != nil {
		n.raftNode.ReportUnreachable(msg.To)

		if msg.Type == raftpb.MsgSnap {
			n.raftNode.ReportSnapshot(msg.To, etcdraft.SnapshotFailure)
		}

		metrics.RaftMessageErrors.WithLabelValues(fmt.Sprintf("%d", msg.To)).Inc()
	}
}

func (n *Node) GetLeaderClient(leaderID uint64) (Client, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	client, ok := n.clients[leaderID]
	return client, ok
}

func (n *Node) StopClients() {
	n.mu.Lock()
	clients := n.clients
	n.clients = make(map[uint64]Client)
	n.mu.Unlock()

	for _, c := range clients {
		_ = c.Close()
	}
}

func (n *Node) Stop() {
	n.shuttingDown.Store(true)
	n.waitForInflight()
	n.stopSendPool()
	n.StopClients()
	n.raftNode.Stop()
	_ = n.storage.Close()
}

func (n *Node) AddPeer(id uint64, raftAddr, clientAddr string) {
	n.mu.Lock()
	n.raftPeers[id] = raftAddr
	if clientAddr != "" {
		n.clientPeers[id] = clientAddr
	}
	n.mu.Unlock()
}

func (n *Node) AllPeers() (raftPeers, clientPeers map[uint64]string) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	raftPeers = make(map[uint64]string, len(n.raftPeers))
	for k, v := range n.raftPeers {
		raftPeers[k] = v
	}

	clientPeers = make(map[uint64]string, len(n.clientPeers))
	for k, v := range n.clientPeers {
		clientPeers[k] = v
	}

	return raftPeers, clientPeers
}

func (n *Node) RaftNode() etcdraft.Node {
	return n.raftNode
}

func (n *Node) GetPeerAddrs(nodeID uint64) (raftAddr, clientAddr string) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.raftPeers[nodeID], n.clientPeers[nodeID]
}

func (n *Node) InitPeerClient(nodeID uint64, raftAddr string) error {
	return n.initPeerClient(nodeID, raftAddr)
}

func (n *Node) StartPeerSender(nodeID uint64, queueSize int) {
	n.startPeerSender(nodeID, queueSize)
}

func (n *Node) StopPeerSender(nodeID uint64) {
	n.stopPeerSender(nodeID)
}

func (n *Node) ClosePeerClient(nodeID uint64) error {
	n.mu.Lock()
	client, exists := n.clients[nodeID]
	delete(n.clients, nodeID)
	n.mu.Unlock()

	if exists {
		return client.Close()
	}
	return nil
}

func (n *Node) RemovePeer(nodeID uint64) {
	n.mu.Lock()
	delete(n.raftPeers, nodeID)
	delete(n.clientPeers, nodeID)
	n.mu.Unlock()
}

func (n *Node) SendMessages(msgs []raftpb.Message) {
	n.sendMessages(msgs)
}

func (n *Node) RestoreFromConfState() {
	n.restoreFromConfState()
}

func (n *Node) DrainQueues(timeout time.Duration) {
	oldTimeout := n.drainTimeout
	n.drainTimeout = timeout
	n.drainQueues()
	n.drainTimeout = oldTimeout
}
