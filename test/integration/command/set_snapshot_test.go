package integration

import (
	"context"
	pb "pulsardb/internal/transport/gen/command"
	"pulsardb/test/integration/helper"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestSetZeroValuesSurviveSnapshotRestart(t *testing.T) {
	cfg := helper.DefaultConfig
	cfg.TickInterval = 20 * time.Millisecond
	c := helper.NewCluster(t, &cfg, "info")
	c.StartNodes(1, 5, false)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	for _, tc := range []struct {
		key   string
		value *pb.CommandEventValue
	}{{"missing", nil}, {"empty", &pb.CommandEventValue{}}} {
		t.Run(tc.key, func(t *testing.T) {
			resp, err := c.SetValue(ctx, tc.key, tc.value)
			require.Equal(t, codes.InvalidArgument, status.Code(err), "response %v", resp)
			require.Nil(t, resp)
			st := status.Convert(err)
			require.Equal(t, "invalid command", st.Message())
			details := st.Details()
			require.Len(t, details, 1)
			require.IsType(t, &pb.InvalidCommandDetails{}, details[0])
			require.Contains(t, details[0].(*pb.InvalidCommandDetails).Reason, "SET requires a value")
		})
	}

	values := map[string]*pb.CommandEventValue{
		"bool":   {Value: &pb.CommandEventValue_BoolValue{}},
		"int":    {Value: &pb.CommandEventValue_IntValue{}},
		"double": {Value: &pb.CommandEventValue_DoubleValue{}},
		"string": {Value: &pb.CommandEventValue_StringValue{}},
		"bytes":  {Value: &pb.CommandEventValue_BytesValue{BytesValue: []byte{}}},
	}
	for key, value := range values {
		resp, err := c.SetValue(ctx, key, value)
		helper.RequireSuccess(t, resp, err)
		require.Nil(t, resp.Error)
	}

	node := c.GetNode(1)
	index := node.RaftNode.Storage().HardState().Commit
	require.NoError(t, node.Coordinator.TriggerSnapshot())
	require.NotZero(t, index)
	require.Equal(t, index, node.RaftNode.Storage().SnapshotIndex())
	image := node.RaftNode.Storage().SnapshotData()
	require.NotEmpty(t, image)

	require.NoError(t, c.RestartNode(1))
	reopened := c.GetNode(1).RaftNode.Storage()
	require.Equal(t, index, reopened.SnapshotIndex())
	require.Equal(t, image, reopened.SnapshotData())
	_, err := c.WaitForLeader(5 * time.Second)
	require.NoError(t, err)

	for key, want := range values {
		resp, err := c.GetValue(ctx, key)
		helper.RequireSuccess(t, resp, err)
		require.Nil(t, resp.Error)
		// Scalar getters also return zero for the wrong or missing variant.
		require.True(t, proto.Equal(want, resp.Value), "%s: got %v, want %v", key, resp.Value, want)
	}
	for _, key := range []string{"missing", "empty"} {
		resp, err := c.GetValue(ctx, key)
		require.Equal(t, codes.NotFound, status.Code(err), key)
		require.Nil(t, resp)
	}
	require.NoError(t, c.Set(ctx, "later", "ok"))
	resp, err := c.GetValue(ctx, "later")
	helper.RequireSuccess(t, resp, err)
	require.Equal(t, "ok", resp.Value.GetStringValue())
}
