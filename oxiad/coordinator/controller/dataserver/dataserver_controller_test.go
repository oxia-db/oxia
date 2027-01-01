// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dataserver

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	grpcstatus "google.golang.org/grpc/status"
	pb "google.golang.org/protobuf/proto"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/metric"
	commonobject "github.com/oxia-db/oxia/common/object"
	"github.com/oxia-db/oxia/common/proto"
	"github.com/oxia-db/oxia/oxiad/common/health"
	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	coordmetadata "github.com/oxia-db/oxia/oxiad/coordinator/metadata"
	coordoption "github.com/oxia-db/oxia/oxiad/coordinator/option"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc/rpctest"
)

// testHealthPolicy keeps the probing cadence fast so the tests exercising the
// consecutive-failure threshold complete quickly.
var testHealthPolicy = health.CheckPolicy{
	ProbeInterval:    20 * time.Millisecond,
	ProbeTimeout:     1 * time.Second,
	FailureThreshold: 3,
}

func expectShardAssignmentsUpdate(t *testing.T, updates <-chan *proto.ShardAssignments, expected *proto.ShardAssignments) {
	t.Helper()

	select {
	case update := <-updates:
		assert.True(t, pb.Equal(expected, update), "expected %v, got %v", expected, update)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "did not receive shard assignments update")
	}
}

func TestDataServerControllerHealthPingWithRetriesTracksServingStatus(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)

	// Controller starts unavailable and becomes available on first health check
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 100*time.Millisecond)

	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	unavailableNode := <-nal.Events
	assert.Equal(t, addr, unavailableNode)

	assert.False(t, nc.GetStatus().IsAvailable())

	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_SERVING)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 100*time.Millisecond)

	node.HealthClient.SetError(errors.New("failed to connect"))

	unavailableNode = <-nal.Events
	assert.Equal(t, addr, unavailableNode)

	assert.False(t, nc.GetStatus().IsAvailable())

	assert.NoError(t, nc.Close())
}

func TestDataServerControllerHealthPingWithRetriesToleratesTransientFailures(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	// Fail fewer consecutive probes than the threshold: a saturated node can
	// miss individual probe deadlines while being perfectly healthy.
	node.HealthClient.FailNextChecks(errors.New("context deadline exceeded"), testHealthPolicy.FailureThreshold-1)

	// Wait until all scheduled failures have been consumed, plus a few more
	// successful probe rounds.
	assert.Eventually(t, func() bool {
		return node.HealthClient.PendingCheckFailures() == 0
	}, 10*time.Second, 10*time.Millisecond)
	time.Sleep(5 * testHealthPolicy.ProbeInterval)

	select {
	case <-nal.Events:
		assert.Fail(t, "probe failures below the threshold must not mark the node unavailable")
	default:
	}
	assert.True(t, nc.GetStatus().IsAvailable())

	assert.NoError(t, nc.Close())
}

// TestDataServerControllerCloseInterruptsHealthCheckBackoff verifies that
// Close does not wait for a health check loop to sleep out its retry backoff,
// which used to hold up the coordinator shutdown for up to a minute per
// unreachable data server.
// Without a health watch, the ping loop alone fails a data server that
// reports NOT_SERVING.
func TestDataServerControllerHealthPingWithRetriesFailsNotServingDataServer(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	nal := rpctest.NewNodeAvailabilityListener()
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	node := rpc.GetNode(addr)
	rpc.getHealthClient = func(*proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
		return &fakeHealthClient{
			HealthClient: node.HealthClient,
			watch: func(context.Context, *grpc_health_v1.HealthCheckRequest, ...grpc.CallOption) (
				grpc_health_v1.Health_WatchClient, error) {
				return nil, errors.New("watch not available")
			},
		}, nil
	}

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(), nal, rpc,
		"test-instance", time.Second, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	select {
	case unavailableNode := <-nal.Events:
		assert.Equal(t, addr, unavailableNode)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the data server was not failed")
	}
	assert.False(t, nc.GetStatus().IsAvailable())
}

// The connection pool closes a connection after its own health pings fail,
// and opens a new one on the next request: the probes on the closed
// connection fail the data server, and the ping loop's next round probes
// through the new connection.
func TestDataServerControllerHealthPingWithRetriesSurvivesClosedConnection(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	nal := rpctest.NewNodeAvailabilityListener()
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	node := rpc.GetNode(addr)
	var connection atomic.Int64
	rpc.getHealthClient = func(*proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
		openedConnection := connection.Load()
		return &fakeHealthClient{
			HealthClient: node.HealthClient,
			check: func(ctx context.Context, req *grpc_health_v1.HealthCheckRequest, opts ...grpc.CallOption) (
				*grpc_health_v1.HealthCheckResponse, error) {
				if connection.Load() != openedConnection {
					return nil, grpcstatus.Error(codes.Canceled, "grpc: the client connection is closing")
				}
				return node.HealthClient.Check(ctx, req, opts...)
			},
			watch: func(context.Context, *grpc_health_v1.HealthCheckRequest, ...grpc.CallOption) (
				grpc_health_v1.Health_WatchClient, error) {
				return nil, errors.New("watch not available")
			},
		}, nil
	}

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(), nal, rpc,
		"test-instance", time.Second, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	connection.Add(1)

	select {
	case unavailableNode := <-nal.Events:
		assert.Equal(t, addr, unavailableNode)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the data server was not failed")
	}

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
}

func TestDataServerControllerCloseInterruptsHealthPing(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	nal := rpctest.NewNodeAvailabilityListener()
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	node := rpc.GetNode(addr)
	probing := make(chan struct{}, 1)
	rpc.getHealthClient = func(*proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
		return &fakeHealthClient{
			HealthClient: node.HealthClient,
			check: func(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest, _ ...grpc.CallOption) (
				*grpc_health_v1.HealthCheckResponse, error) {
				select {
				case probing <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return nil, grpcstatus.FromContextError(ctx.Err()).Err()
			},
		}, nil
	}

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(), nal, rpc,
		"test-instance", time.Second, health.CheckPolicy{
			ProbeInterval:    time.Hour,
			ProbeTimeout:     time.Hour,
			FailureThreshold: 3,
		})

	select {
	case <-probing:
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the ping loop did not probe the data server")
	}

	assert.NoError(t, nc.Close())
	assert.Empty(t, nal.Events)
}

func TestDataServerControllerCloseInterruptsHealthCheckBackoff(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", time.Hour, testHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	// Make the ping loop give up on the node: it fences the node from its
	// retry notification, right before it starts waiting out the backoff
	// interval (an hour, with jitter, in this test).
	node.HealthClient.FailNextChecks(grpcstatus.Error(codes.Unavailable, "connection refused"),
		testHealthPolicy.FailureThreshold)

	select {
	case unavailableNode := <-nal.Events:
		assert.Equal(t, addr, unavailableNode)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the node must be fenced once the ping loop gives up on it")
	}

	closed := make(chan error, 1)
	go func() {
		closed <- nc.Close()
	}()

	select {
	case err := <-closed:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "Close must not wait for the health check backoff to elapse")
	}
}

func TestDataServerControllerVerifyAfterWatchFailureDoesNotFenceAliveNode(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	// A watch stream reset while the node keeps answering pings (e.g. an
	// idle stream reset under load) must not fence the node.
	requireStartupWatch(t, node.HealthClient)
	node.HealthClient.FailWatches(errors.New("stream reset"))

	time.Sleep(10 * testHealthPolicy.ProbeInterval)

	select {
	case <-nal.Events:
		assert.Fail(t, "a watch stream failure alone must not mark the node unavailable")
	default:
	}
	assert.True(t, nc.GetStatus().IsAvailable())

	assert.NoError(t, nc.Close())
}

func TestDataServerControllerHealthWatchWithRetriesNotifiesRestartWhenWatchRecovers(t *testing.T) {
	for name, probeErr := range map[string]error{
		"probe answers":          nil,
		"probe times out":        grpcstatus.Error(codes.DeadlineExceeded, "context deadline exceeded"),
		"probe transport closes": grpcstatus.Error(codes.Unavailable, "transport is closing"),
	} {
		t.Run(name, func(t *testing.T) {
			addr := &proto.DataServerIdentity{
				Public:   "my-server:9190",
				Internal: "my-server:8190",
			}
			dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

			sap := rpctest.NewShardAssignmentsProvider()
			nal := rpctest.NewNodeAvailabilityListener()
			rpc := rpctest.NewRpcProvider()
			nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance",
				1*time.Second, slowPingHealthPolicy)

			node := rpc.GetNode(addr)
			assert.Eventually(t, func() bool {
				return nc.GetStatus().IsAvailable()
			}, 10*time.Second, 10*time.Millisecond)

			requireStartupPing(t, node.HealthClient)
			requireStartupWatch(t, node.HealthClient)
			if probeErr != nil {
				node.HealthClient.FailNextChecks(probeErr, 1)
			}
			node.HealthClient.FailWatches(errors.New("stream reset"))

			select {
			case restarted := <-nal.MaybeRestartedEvents:
				assert.Equal(t, addr.GetNameOrDefault(), restarted.GetNameOrDefault())
			case <-time.After(10 * time.Second):
				assert.Fail(t, "the shards were not notified")
			}
			assert.Zero(t, node.HealthClient.PendingCheckFailures())
			assert.Empty(t, nal.Events)
			assert.True(t, nc.GetStatus().IsAvailable())

			assert.NoError(t, nc.Close())
		})
	}
}

// slowPingHealthPolicy makes the ping cadence so slow that only the
// watch-failure verification path can possibly fence the node, so the tests
// below prove pod-death detection does not depend on the ping loop.
var slowPingHealthPolicy = health.CheckPolicy{
	ProbeInterval:    time.Hour,
	ProbeTimeout:     1 * time.Second,
	FailureThreshold: 3,
}

func TestDataServerControllerVerifyAfterWatchFailureFencesDeadNode(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, slowPingHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	// Simulate a killed pod: the watch stream breaks and every probe fails
	// fast with a hard transport error. The node must be fenced right away
	// through the watch-failure verification, without waiting for the ping
	// cadence (one hour in this test).
	node.HealthClient.SetError(grpcstatus.Error(codes.Unavailable, "connection refused"))

	select {
	case unavailableNode := <-nal.Events:
		assert.Equal(t, addr, unavailableNode)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "a dead node must be fenced when its watch stream breaks")
	}
	assert.False(t, nc.GetStatus().IsAvailable())

	assert.NoError(t, nc.Close())
}

func TestDataServerControllerVerifyAfterWatchFailureToleratesSlowNode(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, slowPingHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	// The watch stream breaks and the verification probe times out: that is
	// the signature of a saturated node, not a dead one, so it must be left
	// to the ping loop's failure threshold instead of being fenced.
	requireStartupPing(t, node.HealthClient)
	requireStartupWatch(t, node.HealthClient)
	node.HealthClient.FailNextChecks(grpcstatus.Error(codes.DeadlineExceeded, "context deadline exceeded"), 1)
	node.HealthClient.FailWatches(errors.New("stream reset"))
	// The verification probe takes the failure, not the ping loop
	assert.Eventually(t, func() bool {
		return node.HealthClient.PendingCheckFailures() == 0
	}, 10*time.Second, 10*time.Millisecond)

	select {
	case <-nal.Events:
		assert.Fail(t, "a slow verification probe must not fence the node")
	case <-time.After(500 * time.Millisecond):
	}
	assert.True(t, nc.GetStatus().IsAvailable())

	assert.NoError(t, nc.Close())
}

func TestDataServerControllerVerifyAfterWatchFailureToleratesTransportClosing(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, slowPingHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	// The connection carrying the watch is being torn down: the stream and
	// the verification probe both fail with "transport is closing". That is a
	// local teardown artifact, not evidence the node is dead: no fencing.
	requireStartupPing(t, node.HealthClient)
	requireStartupWatch(t, node.HealthClient)
	node.HealthClient.FailNextChecks(grpcstatus.Error(codes.Unavailable, "transport is closing"), 1)
	node.HealthClient.FailWatches(grpcstatus.Error(codes.Unavailable, "transport is closing"))
	// The verification probe takes the failure, not the ping loop
	assert.Eventually(t, func() bool {
		return node.HealthClient.PendingCheckFailures() == 0
	}, 10*time.Second, 10*time.Millisecond)

	select {
	case <-nal.Events:
		assert.Fail(t, "a transport teardown must not fence the node")
	case <-time.After(500 * time.Millisecond):
	}
	assert.True(t, nc.GetStatus().IsAvailable())

	assert.NoError(t, nc.Close())
}

// The status records when the state last changed, except for the transition
// of the data server joining: a data server that never failed has no
// transition time.
func TestDataServerControllerGetStatusRecordsTransitionsAfterJoining(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	assert.True(t, nc.GetStatus().GetLastTransitionTime().IsZero())

	beforeFailure := time.Now()
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	<-nal.Events
	failed := nc.GetStatus()
	assert.False(t, failed.IsAvailable())
	assert.False(t, failed.GetLastTransitionTime().Before(beforeFailure))

	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_SERVING)
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	assert.True(t, nc.GetStatus().GetLastTransitionTime().After(failed.GetLastTransitionTime()))

	assert.NoError(t, nc.Close())
}

// A draining data server stays DRAINING when it becomes unavailable, while a
// shard references it, and the listener is told.
func TestDataServerControllerDrainKeepsDataServerDrainingWhenUnavailable(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}})

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, metadata, sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	nc.Drain()
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINING, nc.GetStatus().GetState())

	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	assert.Equal(t, addr, <-nal.Events)
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINING, nc.GetStatus().GetState())

	assert.NoError(t, nc.Close())
}

// A draining data server handshakes again when it becomes available, e.g.
// after it restarted with another binary, so that the elections that move its
// shards away know the features it supports.
func TestDataServerControllerDrainHandshakesWhenAvailableAgain(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}})

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	nc := NewController(context.Background(), dataServer, metadata, sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	// Drained before its first handshake, as after a restart of the coordinator
	nc.Drain()
	assert.Zero(t, node.HandshakeCount.Load())

	upgraded := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_ORDERED_WRITES}
	node.SetNodeFeatures(upgraded)
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_SERVING)
	select {
	case discovered := <-nal.FeaturesDiscoveredEvents:
		assert.Equal(t, addr, discovered)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the features of the draining data server were not reported")
	}
	assert.Equal(t, upgraded, nc.GetFeatures())
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINING, nc.GetStatus().GetState())
	assert.True(t, nc.GetStatus().IsAvailable())
	assert.EqualValues(t, 1, node.HandshakeCount.Load())

	assert.NoError(t, nc.Close())
}

// A failure that the watch observed before the ping loop fenced the data
// server and recovered it is stale: it must not fence the data server again.
func TestDataServerControllerBecomeUnavailableIgnoresStaleEpoch(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	nal := rpctest.NewNodeAvailabilityListener()
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	node := rpc.GetNode(addr)
	watch := feedHealthWatch(rpc, node.HealthClient)
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(),
		nal, rpc, "test-instance", time.Second, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	// The watch takes the status epoch of its first observation, then the ping
	// loop makes the data server available, fences it and recovers it
	watch.requireReceiving(t)
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	select {
	case unavailableNode := <-nal.Events:
		assert.Equal(t, addr, unavailableNode)
	case <-time.After(10 * time.Second):
		require.Fail(t, "the ping loop did not fence the data server")
	}
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_SERVING)
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)

	watch.send(t, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	// The watch waits for its next observation once it handled this one
	watch.requireReceiving(t)
	assert.Len(t, nal.Events, 0, "a stale failure must not fence the data server")
	assert.True(t, nc.GetStatus().IsAvailable())
}

func TestDataServerControllerBecomeAvailableHandshakesOnlyOnTransition(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)

	// The controller starts unavailable and binds the node with a single
	// Handshake when it becomes available, even though the watch and ping
	// paths both observe SERVING at startup.
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 100*time.Millisecond)
	assert.Equal(t, int64(1), node.HandshakeCount.Load(),
		"Handshake should be called exactly once when the node first becomes available")

	// Wait for several health check cycles. If Handshake were called on every
	// health check, we'd see the count increase
	time.Sleep(5 * time.Second)

	// The count should NOT have increased while the server stayed RUNNING
	assert.Equal(t, int64(1), node.HandshakeCount.Load(),
		"Handshake should not be called repeatedly while server is already RUNNING")

	// Now simulate the server going down and coming back
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)

	unavailableNode := <-nal.Events
	assert.Equal(t, addr, unavailableNode)
	assert.False(t, nc.GetStatus().IsAvailable())

	// Bring the server back online
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_SERVING)

	// Handshake should be called again, once, when the node becomes available
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 100*time.Millisecond,
		"the server should be available again after it reports SERVING")
	assert.Equal(t, int64(2), node.HandshakeCount.Load(),
		"Handshake should be called exactly once when the node becomes available")

	// Wait again to confirm no further redundant calls
	time.Sleep(5 * time.Second)

	assert.Equal(t, int64(2), node.HandshakeCount.Load(),
		"Handshake should not be called repeatedly after recovery")

	assert.NoError(t, nc.Close())
}

// TestDataServerControllerBecomeAvailableHandshakesOnceForConcurrentObservations reproduces
// the double handshake at startup: the watch stream delivers SERVING right away
// on subscribe and the ping loop probes immediately too, so both paths observe
// SERVING for the same status epoch while the node is still unavailable. The
// node must be bound with a single Handshake.
func TestDataServerControllerBecomeAvailableHandshakesOnceForConcurrentObservations(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	// Hold the first handshake in flight, so that the second SERVING
	// observation is guaranteed to arrive before the node is RUNNING.
	node.BlockHandshakes()

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	assert.Eventually(t, func() bool {
		return node.HandshakeCount.Load() >= 1
	}, 10*time.Second, 10*time.Millisecond)

	// Let the ping loop observe SERVING a few more times while the handshake
	// is still in flight: none of them may start another handshake.
	time.Sleep(10 * testHealthPolicy.ProbeInterval)
	assert.Equal(t, int64(1), node.HandshakeCount.Load(),
		"concurrent SERVING observations must not handshake the node more than once")
	assert.False(t, nc.GetStatus().IsAvailable())

	node.ReleaseHandshakes()

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, int64(1), node.HandshakeCount.Load(),
		"the node must be bound by a single Handshake")

	assert.NoError(t, nc.Close())
}

// A failed handshake leaves the data server unavailable, and the next SERVING
// probe retries it: the health loops must keep probing instead of retrying the
// handshake in place.
func TestDataServerControllerBecomeAvailableRetriesFailedHandshakeOnNextProbe(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	node.SetHandshakeError(errors.New("handshake failed"))

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	// Each probe retries the handshake
	assert.Eventually(t, func() bool {
		return node.HandshakeCount.Load() >= 3
	}, 10*time.Second, 10*time.Millisecond)
	assert.False(t, nc.GetStatus().IsAvailable())
	assert.Len(t, nal.FeaturesDiscoveredEvents, 0)

	rpc.Lock()
	node.SetHandshakeError(nil)
	rpc.Unlock()

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	select {
	case discovered := <-nal.FeaturesDiscoveredEvents:
		assert.Equal(t, addr, discovered)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the features of the data server were not reported")
	}

	assert.NoError(t, nc.Close())
}

// The features a data server supports are unknown until its first handshake,
// which reports them to the listener. The later handshakes report them only
// if they changed: e.g. the data server restarted with a newer binary in a
// rolling upgrade.
func TestDataServerControllerBecomeAvailableReportsChangedFeatures(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	node.SetNodeFeatures([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	expectReport := func() {
		t.Helper()
		select {
		case discovered := <-nal.FeaturesDiscoveredEvents:
			assert.Equal(t, addr, discovered)
		case <-time.After(10 * time.Second):
			assert.Fail(t, "the features of the data server were not reported")
		}
	}
	restart := func(features []proto.Feature) {
		t.Helper()
		node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		assert.Equal(t, addr, <-nal.Events)
		node.SetNodeFeatures(features)
		node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_SERVING)
		assert.Eventually(t, func() bool {
			return nc.GetStatus().IsAvailable()
		}, 10*time.Second, 10*time.Millisecond)
	}

	expectReport()
	assert.True(t, nc.GetStatus().IsAvailable())
	assert.Equal(t, []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}, nc.GetFeatures())

	// The data server restarts with the same binary
	restart([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	assert.Equal(t, int64(2), node.HandshakeCount.Load())

	// The data server restarts with a binary that supports more features
	upgraded := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_ORDERED_WRITES}
	restart(upgraded)
	expectReport()
	assert.Equal(t, int64(3), node.HandshakeCount.Load())
	assert.Equal(t, upgraded, nc.GetFeatures())

	// Close waits for the health checks, so a report would be in the channel
	assert.NoError(t, nc.Close())
	assert.Len(t, nal.FeaturesDiscoveredEvents, 0, "a handshake must not report the features it already knew")
}

// A SERVING answer that the watch observed before the ping loop fenced the
// data server is stale: it must not handshake the data server, nor make it
// available again.
func TestDataServerControllerBecomeAvailableIgnoresStaleEpoch(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	nal := rpctest.NewNodeAvailabilityListener()
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	node := rpc.GetNode(addr)
	watch := feedHealthWatch(rpc, node.HealthClient)
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(),
		nal, rpc, "test-instance", time.Second, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	// The watch takes the status epoch of its first observation, then the ping
	// loop makes the data server available and fences it
	watch.requireReceiving(t)
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	node.HealthClient.SetStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	select {
	case unavailableNode := <-nal.Events:
		assert.Equal(t, addr, unavailableNode)
	case <-time.After(10 * time.Second):
		require.Fail(t, "the ping loop did not fence the data server")
	}

	watch.send(t, grpc_health_v1.HealthCheckResponse_SERVING)
	// The watch waits for its next observation once it handled this one
	watch.requireReceiving(t)
	assert.False(t, nc.GetStatus().IsAvailable(), "a stale SERVING answer must not make the data server available")
	assert.EqualValues(t, 1, node.HandshakeCount.Load())
}

func TestDataServerControllerSendAssignmentsDispatchWithRetriesSendsUpdates(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 1*time.Second, testHealthPolicy)

	node := rpc.GetNode(addr)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, &proto.ShardAssignments{})

	resp := &proto.ShardAssignments{
		Namespaces: map[string]*proto.NamespaceShardsAssignment{
			constant.DefaultNamespace: {
				Assignments: []*proto.ShardAssignment{{
					Shard:  0,
					Leader: "leader-0",
				}, {
					Shard:  1,
					Leader: "leader-1",
				}},
				ShardKeyRouter: proto.ShardKeyRouter_XXHASH3,
			},
		},
	}

	sap.Set(resp)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, resp)

	// Simulate 1 single stream send error
	node.ShardAssignmentsStream.SetError(errors.New("failed to send"))

	resp2 := &proto.ShardAssignments{
		Namespaces: map[string]*proto.NamespaceShardsAssignment{
			constant.DefaultNamespace: {
				Assignments: []*proto.ShardAssignment{{
					Shard:  0,
					Leader: "leader-1",
				}, {
					Shard:  1,
					Leader: "leader-2",
				}},
				ShardKeyRouter: proto.ShardKeyRouter_XXHASH3,
			},
		},
	}

	sap.Set(resp2)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, resp2)

	assert.NoError(t, nc.Close())
}

func TestDataServerControllerSendAssignmentsDispatchWithRetriesRetriesLatestAfterSendError(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	node.ShardAssignmentsStream.SetError(errors.New("failed to send"))
	resp := &proto.ShardAssignments{
		Namespaces: map[string]*proto.NamespaceShardsAssignment{
			constant.DefaultNamespace: {
				Assignments: []*proto.ShardAssignment{{
					Shard:  0,
					Leader: "leader-0",
				}},
				ShardKeyRouter: proto.ShardKeyRouter_XXHASH3,
			},
		},
	}

	sap.Set(resp)

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 10*time.Millisecond, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, resp)
}

// TestDataServerControllerSendAssignmentsDispatchWithRetriesReestablishesStreamAfterServerEnd reproduces the bug
// behind the "stuck shard assignment streams" fix: the server ends the assignment
// RPC while the underlying connection stays healthy and the assignment snapshot is
// unchanged. Because the coordinator only ever sends on the stream, this is noticed
// only by the background drain (RecvMsg); the controller must then re-establish the
// stream and re-send the latest (unchanged) snapshot.
func TestDataServerControllerSendAssignmentsDispatchWithRetriesReestablishesStreamAfterServerEnd(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 10*time.Millisecond, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	node := rpc.GetNode(addr)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, &proto.ShardAssignments{})

	resp := &proto.ShardAssignments{
		Namespaces: map[string]*proto.NamespaceShardsAssignment{
			constant.DefaultNamespace: {
				Assignments: []*proto.ShardAssignment{{
					Shard:  0,
					Leader: "leader-0",
				}},
				ShardKeyRouter: proto.ShardKeyRouter_XXHASH3,
			},
		},
	}
	sap.Set(resp)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, resp)

	// Server ends the RPC without any new assignment being published.
	node.ShardAssignmentsStream.EndStream()

	// The controller must reconnect and re-send the same (unchanged) snapshot.
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, resp)
}

// A data server that restarts rejects every client until it has its assignments, so the stream that carries them is
// opened again as soon as the data server is back, not after the slow retry interval of the health checks.
func TestDataServerControllerSendAssignmentsDispatchWithRetriesReestablishesStreamWithoutSlowBackoff(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", time.Hour, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	node := rpc.GetNode(addr)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, &proto.ShardAssignments{})

	node.ShardAssignmentsStream.EndStream()

	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, &proto.ShardAssignments{})
}

// TestDataServerControllerSendAssignmentsDispatchWithRetriesRecoversFromStreamRejection covers the
// other facet named in the fix's motivation: the stream is rejected at establishment
// time (e.g. before the data server is initialized). The dispatch loop must keep
// retrying and deliver the assignment once establishment succeeds.
func TestDataServerControllerSendAssignmentsDispatchWithRetriesRecoversFromStreamRejection(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()

	// Reject stream establishment up front.
	rpc.FailNode(addr, errors.New("data server not initialized"))

	resp := &proto.ShardAssignments{
		Namespaces: map[string]*proto.NamespaceShardsAssignment{
			constant.DefaultNamespace: {
				Assignments: []*proto.ShardAssignment{{
					Shard:  0,
					Leader: "leader-0",
				}},
				ShardKeyRouter: proto.ShardKeyRouter_XXHASH3,
			},
		},
	}
	sap.Set(resp)

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 10*time.Millisecond, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	node := rpc.GetNode(addr)

	// While establishment keeps failing, no assignment can be delivered.
	select {
	case <-node.ShardAssignmentsStream.Updates:
		assert.Fail(t, "should not deliver assignments while stream establishment is rejected")
	case <-time.After(1 * time.Second):
	}

	rpc.RecoverNode(addr)

	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, resp)
}

// TestDataServerControllerSendAssignmentsDispatchWithRetriesSendsRightAfterHandshake reproduces the
// late first assignments of a data server that is not bound to the coordinator
// yet: it rejects the assignments stream until the handshake binds it, and a
// rejected stream is only retried after the full retry backoff. The dispatcher
// must wait for the handshake instead, and send the assignments right after it.
func TestDataServerControllerSendAssignmentsDispatchWithRetriesSendsRightAfterHandshake(t *testing.T) {
	addr := &proto.DataServerIdentity{
		Public:   "my-server:9190",
		Internal: "my-server:8190",
	}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)

	// The data server rejects the stream until the handshake, held in flight
	// here, binds it.
	rpc.FailNode(addr, constant.ErrNotInitialized)
	node.BlockHandshakes()

	// A rejected stream would only be retried after 30s to 90s
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", time.Minute, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	assert.Eventually(t, func() bool {
		return node.HandshakeCount.Load() >= 1
	}, 10*time.Second, 10*time.Millisecond)
	// Leave the dispatcher the time to open the stream before the handshake
	// completes, if it would.
	time.Sleep(10 * testHealthPolicy.ProbeInterval)

	// The handshake binds the data server
	rpc.RecoverNode(addr)
	node.ReleaseHandshakes()

	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, &proto.ShardAssignments{})
	assert.Equal(t, int64(1), node.PushShardAssignmentsCount.Load(),
		"the stream must be opened once, after the handshake")
}

// A data server that is not initialized yet rejects the assignments stream:
// the dispatcher keeps retrying until it accepts it.
func TestDataServerControllerSendAssignmentsDispatchWithRetriesWaitsForInitialization(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	rpc.FailNode(addr, constant.ErrNotInitialized)

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 10*time.Millisecond, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	assert.Eventually(t, func() bool {
		return node.PushShardAssignmentsCount.Load() >= 2
	}, 10*time.Second, 10*time.Millisecond)
	assert.True(t, nc.GetStatus().IsAvailable())

	rpc.RecoverNode(addr)
	expectShardAssignmentsUpdate(t, node.ShardAssignmentsStream.Updates, &proto.ShardAssignments{})
}

// Both health paths retry when they can't get a health client, and the data
// server becomes RUNNING once they can.
func TestDataServerControllerHealthPingWithRetriesRetriesHealthClientErrors(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	var calls atomic.Int64
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	rpc.getHealthClient = func(node *proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
		if calls.Add(1) <= 4 {
			return nil, errors.New("no connection")
		}
		return rpc.RpcProvider.GetHealthClient(node)
	}

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 10*time.Millisecond, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable()
	}, 10*time.Second, 10*time.Millisecond)
	assert.Greater(t, calls.Load(), int64(4))
	assert.Empty(t, nal.Events)
}

// When the health watch breaks and no health client can be obtained to verify
// the data server, the verification leaves it to the ping loop: the data
// server is not fenced.
func TestDataServerControllerVerifyAfterWatchFailureLeavesHealthClientErrorToPingLoop(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	sap := rpctest.NewShardAssignmentsProvider()
	nal := rpctest.NewNodeAvailabilityListener()
	var failing atomic.Bool
	var clients, failedCalls atomic.Int64
	rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
	rpc.getHealthClient = func(node *proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
		if failing.Load() {
			failedCalls.Add(1)
			return nil, errors.New("no connection")
		}
		clients.Add(1)
		return rpc.RpcProvider.GetHealthClient(node)
	}
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), sap, nal, rpc, "test-instance", 10*time.Millisecond, slowPingHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()
	// The ping loop and the health watch each hold their client
	assert.Eventually(t, func() bool {
		return nc.GetStatus().IsAvailable() && clients.Load() >= 2
	}, 10*time.Second, 10*time.Millisecond)
	requireStartupWatch(t, rpc.GetNode(addr).HealthClient)

	failing.Store(true)
	rpc.GetNode(addr).HealthClient.FailWatches(errors.New("stream reset"))

	// The verification gets the first client, the watch retry the second one
	assert.Eventually(t, func() bool {
		return failedCalls.Load() >= 2
	}, 10*time.Second, 10*time.Millisecond)
	assert.True(t, nc.GetStatus().IsAvailable())
	assert.Empty(t, nal.Events)
}

func TestDataServerControllerDrainIsIdempotent(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	rpc := rpctest.NewRpcProvider()
	rpc.GetNode(addr).BlockHandshakes()
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}})
	nc := NewController(context.Background(), dataServer, metadata, rpctest.NewShardAssignmentsProvider(),
		rpctest.NewNodeAvailabilityListener(), rpc, "test-instance", time.Second, testHealthPolicy)
	defer func() {
		rpc.GetNode(addr).ReleaseHandshakes()
		assert.NoError(t, nc.Close())
	}()

	nc.Drain()
	drained := nc.GetStatus()
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINING, drained.GetState())

	nc.Drain()
	assert.Equal(t, drained, nc.GetStatus(), "draining again must not advance the status")
}

// A draining data server is stored DRAINING, and DRAINED once no shard
// references it and every shard caught up: not while the shard that it left
// is still catching up on the data server that replaced it.
func TestDataServerControllerDrainStoresDrainedOnceShardsCaughtUp(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	other := &proto.DataServerIdentity{Public: "other:9190", Internal: "other:8190"}
	replacement := &proto.DataServerIdentity{Public: "replacement:9190", Internal: "replacement:8190"}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{
		Ensemble:         []*proto.DataServerIdentity{addr, other},
		EnsembleCaughtUp: true,
	})
	nal := rpctest.NewNodeAvailabilityListener()
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, metadata,
		rpctest.NewShardAssignmentsProvider(), nal, rpctest.NewRpcProvider(), "test-instance", time.Second,
		testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()
	storedState := func() proto.DataServerState {
		status, _, err := metadata.GetDataServerStatus(addr.GetNameOrDefault())
		require.NoError(t, err)
		return status.UnsafeBorrow().GetState()
	}

	nc.Drain()
	require.Eventually(t, func() bool {
		return storedState() == proto.DataServerState_DATA_SERVER_STATE_DRAINING
	}, 10*time.Second, 10*time.Millisecond)

	// The change of the ensemble finished at a majority: the replacement is
	// still catching up, in the new term
	require.NoError(t, metadata.PatchShardStatus(constant.DefaultNamespace, 0, func(shard *proto.ShardMetadata) (bool, error) {
		shard.Ensemble = []*proto.DataServerIdentity{other, replacement}
		shard.EnsembleCaughtUp = false
		return true, nil
	}))
	assert.Never(t, func() bool {
		return storedState() != proto.DataServerState_DATA_SERVER_STATE_DRAINING
	}, 10*testHealthPolicy.ProbeInterval, testHealthPolicy.ProbeInterval)

	require.NoError(t, metadata.PatchShardStatus(constant.DefaultNamespace, 0, func(shard *proto.ShardMetadata) (bool, error) {
		shard.EnsembleCaughtUp = true
		return true, nil
	}))
	assert.Equal(t, addr, <-nal.DrainedEvents)
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, storedState())
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, nc.GetStatus().GetState())

	nc.Drain()
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, nc.GetStatus().GetState())
}

// A data server that another coordinator stored DRAINED already is drained.
func TestDataServerControllerDrainCompletesStoredDrained(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	metadata := newTestMetadata(t)
	require.NoError(t, metadata.PatchDataServerStatus(addr.GetNameOrDefault(),
		func(status *proto.DataServerStatus) (bool, error) {
			status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINED
			return true, nil
		}))
	nal := rpctest.NewNodeAvailabilityListener()
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, metadata,
		rpctest.NewShardAssignmentsProvider(), nal, rpctest.NewRpcProvider(), "test-instance", time.Second,
		testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()

	nc.Drain()
	assert.Equal(t, addr, <-nal.DrainedEvents)
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, nc.GetStatus().GetState())
}

// DRAINED is final: a data server stored DRAINED, e.g. before a restart, is
// reported drained again, even while an unrelated shard lags.
func TestDataServerControllerDrainKeepsStoredDrained(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	other := &proto.DataServerIdentity{Public: "other:9190", Internal: "other:8190"}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{other}})
	require.NoError(t, metadata.PatchDataServerStatus(addr.GetNameOrDefault(),
		func(status *proto.DataServerStatus) (bool, error) {
			status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINED
			return true, nil
		}))
	nal := rpctest.NewNodeAvailabilityListener()
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, metadata,
		rpctest.NewShardAssignmentsProvider(), nal, rpctest.NewRpcProvider(), "test-instance", time.Second,
		testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()

	nc.Drain()
	assert.Equal(t, addr, <-nal.DrainedEvents)
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, nc.GetStatus().GetState())
	stored, _, err := metadata.GetDataServerStatus(addr.GetNameOrDefault())
	require.NoError(t, err)
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, stored.UnsafeBorrow().GetState())
}

// A check that fails, or whose write finds the status changed since it was
// read, is left to the next probe interval.
func TestDataServerControllerDrainRetriesOnNextInterval(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	metadata := newTestMetadata(t)
	var lists, gets, patches atomic.Int32
	hooked := &hookedMetadata{
		Metadata: metadata,
		listNamespaceStatus: func() (map[string]commonobject.Borrowed[*proto.NamespaceStatus], error) {
			if lists.Add(1) == 1 {
				return nil, errors.New("status unavailable")
			}
			return metadata.ListNamespaceStatus()
		},
		getDataServerStatus: func(name string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error) {
			if gets.Add(1) == 1 {
				return commonobject.Borrowed[*proto.DataServerStatus]{}, false, errors.New("status unavailable")
			}
			return metadata.GetDataServerStatus(name)
		},
		patchDataServerStatus: func(name string, modify func(*proto.DataServerStatus) (bool, error)) error {
			switch patches.Add(1) {
			case 1:
				return errors.New("status unavailable")
			case 2:
				// Another coordinator stored it DRAINING since it was read
				require.NoError(t, metadata.PatchDataServerStatus(name, func(status *proto.DataServerStatus) (bool, error) {
					status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINING
					return true, nil
				}))
			default:
			}
			return metadata.PatchDataServerStatus(name, modify)
		},
	}
	nal := rpctest.NewNodeAvailabilityListener()
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, hooked,
		rpctest.NewShardAssignmentsProvider(), nal, rpctest.NewRpcProvider(), "test-instance", time.Second,
		testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()

	nc.Drain()
	assert.Equal(t, addr, <-nal.DrainedEvents)
	// Failed to list, to get, to write, and found it changed: the fifth
	// check stores it DRAINED
	assert.EqualValues(t, 3, patches.Load())
}

// A drain that is canceled leaves the data server RUNNING, also in its stored
// status, and it can drain again later.
func TestDataServerControllerCancelDrain(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}, EnsembleCaughtUp: true})
	nal := rpctest.NewNodeAvailabilityListener()
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, metadata,
		rpctest.NewShardAssignmentsProvider(), nal, rpctest.NewRpcProvider(), "test-instance", time.Second,
		testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()
	storedState := func() proto.DataServerState {
		status, _, err := metadata.GetDataServerStatus(addr.GetNameOrDefault())
		require.NoError(t, err)
		return status.UnsafeBorrow().GetState()
	}
	draining := func() bool { return storedState() == proto.DataServerState_DATA_SERVER_STATE_DRAINING }

	canceled, err := nc.CancelDrain()
	require.NoError(t, err)
	assert.True(t, canceled, "it doesn't drain")

	for range 2 {
		nc.Drain()
		require.Eventually(t, draining, 10*time.Second, time.Millisecond)

		canceled, err = nc.CancelDrain()
		require.NoError(t, err)
		assert.True(t, canceled)
		assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_RUNNING, nc.GetStatus().GetState())
		assert.Never(t, func() bool { return storedState() != proto.DataServerState_DATA_SERVER_STATE_RUNNING },
			5*testHealthPolicy.ProbeInterval, testHealthPolicy.ProbeInterval)
	}

	// Nothing has the data server any more: the next drain ends
	nc.Drain()
	require.NoError(t, metadata.PatchShardStatus(constant.DefaultNamespace, 0, func(shard *proto.ShardMetadata) (bool, error) {
		shard.Ensemble = []*proto.DataServerIdentity{{Public: "other:9190", Internal: "other:8190"}}
		return true, nil
	}))
	assert.Equal(t, addr, <-nal.DrainedEvents)
	canceled, err = nc.CancelDrain()
	require.NoError(t, err)
	assert.False(t, canceled, "DRAINED is final")
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, storedState())
}

// A check of the drain that read the status before the drain was canceled
// stores nothing after it.
func TestDataServerControllerCancelDrainDuringACheck(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}, EnsembleCaughtUp: true})
	checking, resume := make(chan struct{}), make(chan struct{})
	var patches atomic.Int32
	hooked := &hookedMetadata{Metadata: metadata,
		patchDataServerStatus: func(name string, modify func(*proto.DataServerStatus) (bool, error)) error {
			if patches.Add(1) == 1 {
				close(checking)
				<-resume
			}
			return metadata.PatchDataServerStatus(name, modify)
		}}
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, hooked,
		rpctest.NewShardAssignmentsProvider(), rpctest.NewNodeAvailabilityListener(), rpctest.NewRpcProvider(),
		"test-instance", time.Second, testHealthPolicy)

	nc.Drain()
	<-checking
	canceled, err := nc.CancelDrain()
	require.NoError(t, err)
	assert.True(t, canceled)
	close(resume)
	// Waits for the check
	require.NoError(t, nc.Close())

	stored, _, err := metadata.GetDataServerStatus(addr.GetNameOrDefault())
	require.NoError(t, err)
	assert.NotEqual(t, proto.DataServerState_DATA_SERVER_STATE_DRAINING, stored.UnsafeBorrow().GetState())
}

// A drain that ends while it is being canceled has ended.
func TestDataServerControllerCancelDrainThatEnds(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}, EnsembleCaughtUp: true})
	require.NoError(t, metadata.PatchDataServerStatus(addr.GetNameOrDefault(), func(status *proto.DataServerStatus) (bool, error) {
		status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINING
		return true, nil
	}))
	hooked := &hookedMetadata{Metadata: metadata}
	nal := rpctest.NewNodeAvailabilityListener()
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, hooked,
		rpctest.NewShardAssignmentsProvider(), nal, rpctest.NewRpcProvider(), "test-instance", time.Second,
		testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()
	nc.Drain()

	hooked.setPatchDataServerStatus(func(name string, modify func(*proto.DataServerStatus) (bool, error)) error {
		require.NoError(t, metadata.PatchDataServerStatus(name, func(status *proto.DataServerStatus) (bool, error) {
			status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINED
			return true, nil
		}))
		return metadata.PatchDataServerStatus(name, modify)
	})
	canceled, err := nc.CancelDrain()
	require.NoError(t, err)
	assert.False(t, canceled)
	assert.Equal(t, addr, <-nal.DrainedEvents)
	assert.Equal(t, proto.DataServerState_DATA_SERVER_STATE_DRAINED, nc.GetStatus().GetState())
}

// A cancel that can't be stored fails, and its caller calls it again.
func TestDataServerControllerCancelDrainReturnsTheWriteError(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	metadata := newTestMetadata(t)
	storeShard(t, metadata, &proto.ShardMetadata{Ensemble: []*proto.DataServerIdentity{addr}, EnsembleCaughtUp: true})
	writeErr := errors.New("status unavailable")
	hooked := &hookedMetadata{Metadata: metadata}
	nc := NewController(context.Background(), &proto.DataServer{Identity: addr}, hooked,
		rpctest.NewShardAssignmentsProvider(), rpctest.NewNodeAvailabilityListener(), rpctest.NewRpcProvider(),
		"test-instance", time.Second, testHealthPolicy)
	defer func() { assert.NoError(t, nc.Close()) }()
	nc.Drain()

	hooked.setPatchDataServerStatus(func(string, func(*proto.DataServerStatus) (bool, error)) error { return writeErr })
	_, err := nc.CancelDrain()
	require.ErrorIs(t, err, writeErr)

	hooked.setPatchDataServerStatus(nil)
	canceled, err := nc.CancelDrain()
	require.NoError(t, err)
	assert.True(t, canceled)
}

func TestDataServerControllerCloseIsIdempotent(t *testing.T) {
	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(),
		rpctest.NewNodeAvailabilityListener(), rpctest.NewRpcProvider(), "test-instance", time.Second, testHealthPolicy)

	assert.NoError(t, nc.Close())
	assert.NoError(t, nc.Close())
}

// A handshake that doesn't bind the data server leaves it unavailable, and the
// next probe retries it.
func TestDataServerControllerBecomeAvailableRejectsUnboundHandshake(t *testing.T) {
	for _, status := range []proto.HandshakeStatus{
		proto.HandshakeStatus_HANDSHAKE_STATUS_MISMATCH,
		proto.HandshakeStatus_HANDSHAKE_STATUS_UNKNOWN,
	} {
		t.Run(status.String(), func(t *testing.T) {
			addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
			dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}

			nal := rpctest.NewNodeAvailabilityListener()
			var handshakes atomic.Int64
			rpc := &fakeRpcProvider{RpcProvider: rpctest.NewRpcProvider()}
			rpc.handshake = func(context.Context, *proto.DataServerIdentity, *proto.HandshakeRequest) (
				*proto.HandshakeResponse, error) {
				handshakes.Add(1)
				return &proto.HandshakeResponse{Status: status}, nil
			}
			nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(),
				nal, rpc, "test-instance", time.Second, testHealthPolicy)

			assert.Eventually(t, func() bool {
				return handshakes.Load() >= 2
			}, 10*time.Second, 10*time.Millisecond)
			assert.False(t, nc.GetStatus().IsAvailable())
			assert.Empty(t, nal.FeaturesDiscoveredEvents)

			assert.NoError(t, nc.Close())
		})
	}
}

func TestDataServerControllerNewControllerReportsRunningGauge(t *testing.T) {
	previous := metric.GetMeter()
	reader := sdkmetric.NewManualReader()
	metric.SetMeter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	defer metric.SetMeter(previous)
	readRunning := func() int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		var total int64
		for _, scope := range rm.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != "oxia_coordinator_node_running" {
					continue
				}
				gauge, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok, "unexpected data: %#v", m.Data)
				for _, dp := range gauge.DataPoints {
					total += dp.Value
				}
			}
		}
		return total
	}

	addr := &proto.DataServerIdentity{Public: "my-server:9190", Internal: "my-server:8190"}
	dataServer := &proto.DataServer{Identity: addr, Metadata: &proto.DataServerMetadata{}}
	rpc := rpctest.NewRpcProvider()
	node := rpc.GetNode(addr)
	node.BlockHandshakes()
	nc := NewController(context.Background(), dataServer, newTestMetadata(t), rpctest.NewShardAssignmentsProvider(),
		rpctest.NewNodeAvailabilityListener(), rpc, "test-instance", time.Second, testHealthPolicy)
	defer func() {
		assert.NoError(t, nc.Close())
	}()

	assert.Eventually(t, func() bool {
		return node.HandshakeCount.Load() >= 1
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, int64(0), readRunning())

	node.ReleaseHandshakes()
	assert.Eventually(t, func() bool {
		return readRunning() == 1
	}, 10*time.Second, 10*time.Millisecond)
}

// fakeRpcProvider calls the hook of each method that has one, and the
// embedded RpcProvider otherwise.
type fakeRpcProvider struct {
	*rpctest.RpcProvider
	getHealthClient func(node *proto.DataServerIdentity) (grpc_health_v1.HealthClient, error)
	handshake       func(ctx context.Context, node *proto.DataServerIdentity, req *proto.HandshakeRequest) (
		*proto.HandshakeResponse, error)
}

func (p *fakeRpcProvider) GetHealthClient(node *proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
	if p.getHealthClient != nil {
		return p.getHealthClient(node)
	}
	return p.RpcProvider.GetHealthClient(node)
}

func (p *fakeRpcProvider) Handshake(ctx context.Context, node *proto.DataServerIdentity,
	req *proto.HandshakeRequest) (*proto.HandshakeResponse, error) {
	if p.handshake != nil {
		return p.handshake(ctx, node, req)
	}
	return p.RpcProvider.Handshake(ctx, node, req)
}

// fakeHealthClient calls the hook of each method that has one, and the
// embedded HealthClient otherwise.
type fakeHealthClient struct {
	*rpctest.HealthClient
	check func(ctx context.Context, req *grpc_health_v1.HealthCheckRequest, opts ...grpc.CallOption) (
		*grpc_health_v1.HealthCheckResponse, error)
	watch func(ctx context.Context, req *grpc_health_v1.HealthCheckRequest, opts ...grpc.CallOption) (
		grpc_health_v1.Health_WatchClient, error)
}

func (c *fakeHealthClient) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest,
	opts ...grpc.CallOption) (*grpc_health_v1.HealthCheckResponse, error) {
	if c.check != nil {
		return c.check(ctx, req, opts...)
	}
	return c.HealthClient.Check(ctx, req, opts...)
}

func (c *fakeHealthClient) Watch(ctx context.Context, req *grpc_health_v1.HealthCheckRequest,
	opts ...grpc.CallOption) (grpc_health_v1.Health_WatchClient, error) {
	if c.watch != nil {
		return c.watch(ctx, req, opts...)
	}
	return c.HealthClient.Watch(ctx, req, opts...)
}

// fakeHealthWatchClient calls its recv hook on Recv. Its other methods are not
// implemented.
type fakeHealthWatchClient struct {
	grpc.ClientStream
	recv func() (*grpc_health_v1.HealthCheckResponse, error)
}

func (w *fakeHealthWatchClient) Recv() (*grpc_health_v1.HealthCheckResponse, error) {
	return w.recv()
}

// requireStartupPing waits for the ping loop's check at startup, which would
// otherwise take a failure that the test queues for another check.
func requireStartupPing(t *testing.T, healthClient *rpctest.HealthClient) {
	t.Helper()
	require.Eventually(t, func() bool {
		return healthClient.Checks() > 0
	}, 10*time.Second, 10*time.Millisecond)
}

// requireStartupWatch waits for the watch loop to open its stream at startup, which FailWatches would otherwise miss.
func requireStartupWatch(t *testing.T, healthClient *rpctest.HealthClient) {
	t.Helper()
	require.Eventually(t, func() bool {
		return healthClient.Watches() > 0
	}, 10*time.Second, 10*time.Millisecond)
}

// healthWatchFeed delivers the responses of the health watch of a data server
// one at a time, when the test sends them. The watch loop takes the status
// epoch of an observation before it waits for the response: receiving gets a
// value on each wait, once that epoch is taken.
type healthWatchFeed struct {
	responses chan *grpc_health_v1.HealthCheckResponse
	receiving chan struct{}
}

// feedHealthWatch makes the health clients of rpc watch the data server
// through the returned feed, and check it through healthClient.
func feedHealthWatch(rpc *fakeRpcProvider, healthClient *rpctest.HealthClient) *healthWatchFeed {
	feed := &healthWatchFeed{
		responses: make(chan *grpc_health_v1.HealthCheckResponse),
		receiving: make(chan struct{}),
	}
	rpc.getHealthClient = func(*proto.DataServerIdentity) (grpc_health_v1.HealthClient, error) {
		return &fakeHealthClient{
			HealthClient: healthClient,
			watch: func(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest, _ ...grpc.CallOption) (
				grpc_health_v1.Health_WatchClient, error) {
				return &fakeHealthWatchClient{recv: func() (*grpc_health_v1.HealthCheckResponse, error) {
					return feed.recv(ctx)
				}}, nil
			},
		}, nil
	}
	return feed
}

func (f *healthWatchFeed) recv(ctx context.Context) (*grpc_health_v1.HealthCheckResponse, error) {
	select {
	case f.receiving <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case response := <-f.responses:
		return response, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// requireReceiving waits for the watch loop to wait for its next response.
func (f *healthWatchFeed) requireReceiving(t *testing.T) {
	t.Helper()
	select {
	case <-f.receiving:
	case <-time.After(10 * time.Second):
		require.Fail(t, "the health watch did not wait for a response")
	}
}

// send delivers a response with status to the watch loop.
func (f *healthWatchFeed) send(t *testing.T, status grpc_health_v1.HealthCheckResponse_ServingStatus) {
	t.Helper()
	select {
	case f.responses <- &grpc_health_v1.HealthCheckResponse{Status: status}:
	case <-time.After(10 * time.Second):
		require.Fail(t, "the health watch did not take the response")
	}
}

// newTestMetadata returns an in-memory metadata that this coordinator leads.
func newTestMetadata(t *testing.T) coordmetadata.Metadata {
	t.Helper()
	factory, err := coordmetadata.New(t.Context(), &coordoption.Options{
		Metadata: coordoption.MetadataOptions{
			ProviderOptions: coordoption.ProviderOptions{ProviderName: metadatacommon.NameMemory},
		},
	})
	require.NoError(t, err)
	metadata := factory.CreateMetadata(t.Context())
	_, err = metadata.WaitToBecomeLeader()
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, metadata.Close())
		assert.NoError(t, factory.Close())
	})
	return metadata
}

// storeShard stores the shard 0 of the default namespace.
func storeShard(t *testing.T, metadata coordmetadata.Metadata, shard *proto.ShardMetadata) {
	t.Helper()
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{0: shard},
	}))
}

// hookedMetadata is a metadata whose methods run their hook, when set.
type hookedMetadata struct {
	coordmetadata.Metadata
	// mu guards patchDataServerStatus, for the tests that change it while the
	// controller runs
	mu                    sync.Mutex
	listNamespaceStatus   func() (map[string]commonobject.Borrowed[*proto.NamespaceStatus], error)
	getDataServerStatus   func(name string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error)
	patchDataServerStatus func(name string, modify func(*proto.DataServerStatus) (bool, error)) error
}

func (m *hookedMetadata) ListNamespaceStatus() (map[string]commonobject.Borrowed[*proto.NamespaceStatus], error) {
	if m.listNamespaceStatus != nil {
		return m.listNamespaceStatus()
	}
	return m.Metadata.ListNamespaceStatus()
}

func (m *hookedMetadata) GetDataServerStatus(name string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error) {
	if m.getDataServerStatus != nil {
		return m.getDataServerStatus(name)
	}
	return m.Metadata.GetDataServerStatus(name)
}

func (m *hookedMetadata) setPatchDataServerStatus(patch func(name string,
	modify func(*proto.DataServerStatus) (bool, error)) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patchDataServerStatus = patch
}

func (m *hookedMetadata) PatchDataServerStatus(name string, modify func(*proto.DataServerStatus) (bool, error)) error {
	m.mu.Lock()
	patch := m.patchDataServerStatus
	m.mu.Unlock()
	if patch != nil {
		return patch(name, modify)
	}
	return m.Metadata.PatchDataServerStatus(name, modify)
}
