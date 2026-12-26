package coordinator

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"pulsardb/internal/raft/ops"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
)

func TestCoordinator_doReadIndex_NoLeader(t *testing.T) {

	n := &mockNode{
		id:     1,
		status: etcdraft.Status{BasicStatus: etcdraft.BasicStatus{SoftState: etcdraft.SoftState{Lead: 0, RaftState: etcdraft.StateLeader}}},
		wal:    &mockWAL{},
	}
	c := &Coordinator{
		node:        n,
		idGen:       ops.NewRequestIDGenerator(),
		readWaiters: map[string]*readWaiter{},
	}

	_, err := c.doReadIndex(context.Background())
	if !errors.Is(err, ErrNoLeader) {
		t.Fatalf("expected ErrNoLeader, got %v", err)
	}
}

func TestCoordinator_doReadIndex_LeaseBasedRead_NotLeader(t *testing.T) {

	n := &mockNode{
		id:     1,
		status: etcdraft.Status{BasicStatus: etcdraft.BasicStatus{SoftState: etcdraft.SoftState{Lead: 2, RaftState: etcdraft.StateFollower}}},
		wal:    &mockWAL{},
	}
	c := &Coordinator{
		node:           n,
		leaseBasedRead: true,
		idGen:          ops.NewRequestIDGenerator(),
		readWaiters:    map[string]*readWaiter{},
	}

	_, err := c.doReadIndex(context.Background())
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}
}

func TestCoordinator_doReadIndex_ReadIndexCallError(t *testing.T) {
	sentinel := errors.New("ri")

	n := &mockNode{
		id:     1,
		status: etcdraft.Status{BasicStatus: etcdraft.BasicStatus{SoftState: etcdraft.SoftState{Lead: 2, RaftState: etcdraft.StateLeader}}},
		wal:    &mockWAL{},
		ReadIndexFn: func(ctx context.Context, rctx []byte) error {
			return sentinel
		},
	}

	c := &Coordinator{
		node:           n,
		leaseBasedRead: true,
		idGen:          ops.NewRequestIDGenerator(),
		readWaiters:    map[string]*readWaiter{},
	}

	_, err := c.doReadIndex(context.Background())
	if err == nil || !errors.Is(err, sentinel) {
		t.Fatalf("expected wrapped sentinel error, got %v", err)
	}
}

func TestCoordinator_doReadIndex_SuccessViaHandleReadStates(t *testing.T) {
	n := &mockNode{
		id:          1,
		status:      etcdraft.Status{BasicStatus: etcdraft.BasicStatus{SoftState: etcdraft.SoftState{Lead: 2, RaftState: etcdraft.StateLeader}}},
		wal:         &mockWAL{},
		ReadIndexFn: func(ctx context.Context, rctx []byte) error { return nil },
	}

	c := &Coordinator{
		node:           n,
		leaseBasedRead: true,
		idGen:          ops.NewRequestIDGenerator(),
		readWaiters:    map[string]*readWaiter{},
	}

	c.SetLastApplied(100)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	done := make(chan struct{})
	var got uint64
	var gotErr error

	go func() {
		defer close(done)
		got, gotErr = c.doReadIndex(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	var key string
	for time.Now().Before(deadline) {
		c.readMu.Lock()
		for k := range c.readWaiters {
			key = k
			break
		}
		c.readMu.Unlock()
		if key != "" {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	if key == "" {
		t.Fatalf("waiter was not registered")
	}

	c.handleReadStates([]etcdraft.ReadState{
		{RequestCtx: []byte(key), Index: 42},
	})

	<-done

	if gotErr != nil {
		t.Fatalf("unexpected err: %v", gotErr)
	}
	if got != 42 {
		t.Fatalf("expected idx=42, got %d", got)
	}
}

func TestQuorumReadMissingResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &mockNode{id: 2}
		n.status.Lead = 1
		n.status.RaftState = etcdraft.StateFollower
		c := New(n, &mockTransport{}, nil, nil, Config{QuorumReadTimeout: time.Second})
		defer c.stopCancel()
		for _, timeout := range []time.Duration{0, 100 * time.Millisecond, 2 * time.Second} {
			ctx := t.Context()
			want := time.Second
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
				want = timeout
			}
			start := time.Now()
			_, err := c.ReadIndex(ctx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, want, time.Since(start))
			require.Empty(t, c.readWaiters)
		}
		n.ReadIndexFn = func(context.Context, []byte) error {
			c.cancelAllReadWaiters()
			return nil
		}
		_, err := c.ReadIndex(t.Context())
		require.ErrorIs(t, err, ErrShuttingDown)
	})
}
