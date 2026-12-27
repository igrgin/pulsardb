package command

import (
	"context"
	"pulsardb/internal/domain"
	"pulsardb/internal/metrics"
	"pulsardb/internal/statemachine"
	"pulsardb/internal/storage"
	pb "pulsardb/internal/transport/gen/command"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type setProposer struct {
	domain.Consensus
	proposals chan []byte
	sm        *statemachine.StateMachine
}

func (setProposer) Done() <-chan struct{} { return nil }
func (p setProposer) LeaderID() uint64    { return 1 }
func (p setProposer) IsLeader() bool      { return true }
func (p setProposer) Propose(_ context.Context, data []byte) error {
	p.proposals <- data
	return p.sm.Apply(data)
}

func TestSetRejectsMissingVariantBeforeBatching(t *testing.T) {
	if metrics.CommandsInFlight == nil {
		metrics.Init(0)
	}
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewService()
		proposer := setProposer{proposals: make(chan []byte, 4), sm: statemachine.New(store)}
		processor := NewProcessor(store, proposer, BatchConfig{
			MaxSize: 2, MaxWait: time.Second, CleanupTickInterval: time.Second,
		})
		defer processor.Stop()
		proposer.sm.OnApply(processor.HandleApplied)

		set := func(id uint64, key string, value *pb.CommandEventValue) *pb.CommandEventRequest {
			return &pb.CommandEventRequest{EventId: id, Type: pb.CommandEventType_SET, Key: key, Value: value}
		}
		first := set(1, "first", &pb.CommandEventValue{Value: &pb.CommandEventValue_BoolValue{}})
		last := set(4, "last", &pb.CommandEventValue{Value: &pb.CommandEventValue_IntValue{IntValue: 42}})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		var firstResp *pb.CommandEventResponse
		var firstErr error
		go func() { firstResp, firstErr = processor.ProcessCommand(ctx, first) }()
		synctest.Wait() // The first caller is waiting and the batch timer has not fired.
		for _, req := range []*pb.CommandEventRequest{
			set(2, "missing", nil),
			set(3, "empty", &pb.CommandEventValue{}),
			set(5, "typed-nil", &pb.CommandEventValue{Value: (*pb.CommandEventValue_BoolValue)(nil)}),
		} {
			resp, err := processor.ProcessCommand(ctx, req)
			require.ErrorIs(t, err, ErrInvalidCommand, "key %s, response %v", req.Key, resp)
			require.Nil(t, resp)
		}

		lastResp, err := processor.ProcessCommand(ctx, last)
		synctest.Wait()
		require.NoError(t, firstErr)
		require.NoError(t, err)
		require.True(t, proto.Equal(&pb.CommandEventResponse{EventId: first.EventId, Success: true}, firstResp), "%v", firstResp)
		require.True(t, proto.Equal(&pb.CommandEventResponse{EventId: last.EventId, Success: true}, lastResp), "%v", lastResp)

		require.Len(t, proposer.proposals, 1)
		var batch pb.BatchedCommands
		require.NoError(t, proto.Unmarshal(<-proposer.proposals, &batch))
		want := &pb.BatchedCommands{Commands: []*pb.CommandEventRequest{first, last}}
		require.True(t, proto.Equal(want, &batch), "proposed %v", &batch)
		require.Equal(t, 2, store.Len())
		for key, value := range map[string]any{"first": false, "last": int64(42)} {
			got, ok := store.Get(key)
			require.True(t, ok, key)
			require.Equal(t, value, got, key)
		}
	})
}
