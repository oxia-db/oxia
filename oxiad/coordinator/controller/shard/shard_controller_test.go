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

package shard

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oxia-db/oxia/oxiad/common/errs"

	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	metadatacodec "github.com/oxia-db/oxia/oxiad/common/metadata/codec"

	"github.com/cenkalti/backoff/v4"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/health/grpc_health_v1"
	gproto "google.golang.org/protobuf/proto"

	commonobject "github.com/oxia-db/oxia/common/object"
	"github.com/oxia-db/oxia/common/proto"
	oxiatime "github.com/oxia-db/oxia/common/time"
	coordmetadata "github.com/oxia-db/oxia/oxiad/coordinator/metadata"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/memory"
	coordoption "github.com/oxia-db/oxia/oxiad/coordinator/option"
	coordrpc "github.com/oxia-db/oxia/oxiad/coordinator/rpc"

	"github.com/oxia-db/oxia/oxiad/coordinator/action"
	controllerapi "github.com/oxia-db/oxia/oxiad/coordinator/controller"
	dataservercontroller "github.com/oxia-db/oxia/oxiad/coordinator/controller/dataserver"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc/rpctest"

	"github.com/oxia-db/oxia/common/concurrent"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/metric"
	"github.com/oxia-db/oxia/oxiad/common/feature"
	"github.com/oxia-db/oxia/oxiad/common/health"
)

var namespaceConfig = &proto.Namespace{
	Name:              "my-namespace",
	InitialShardCount: 1,
	ReplicationFactor: 3,
}

func newTestMetadata(t *testing.T, metadataProvider provider.Provider[*proto.ClusterStatus], clusterConfig *proto.ClusterConfiguration) coordmetadata.Metadata {
	t.Helper()

	if clusterConfig == nil {
		clusterConfig = &proto.ClusterConfiguration{}
	}
	if len(clusterConfig.Namespaces) == 0 {
		clusterConfig.Namespaces = []*proto.Namespace{namespaceConfig}
	}
	if len(clusterConfig.Servers) == 0 {
		clusterConfig.Servers = []*proto.DataServerIdentity{
			{Public: "seed-public-1:6648", Internal: "seed-internal-1:6649"},
			{Public: "seed-public-2:7648", Internal: "seed-internal-2:7649"},
			{Public: "seed-public-3:8648", Internal: "seed-internal-3:8649"},
		}
	}

	dir := t.TempDir()
	snapshot, err := metadataProvider.Load()
	require.NoError(t, err)
	statusData, err := metadatacodec.ClusterStatusCodec.MarshalYAML(snapshot.Value)
	assert.NoError(t, err)
	assert.NoError(t, os.WriteFile(filepath.Join(dir, coordoption.DefaultFileStatusName), statusData, 0o600))
	configData, err := metadatacodec.ClusterConfigCodec.MarshalYAML(clusterConfig)
	assert.NoError(t, err)
	assert.NoError(t, os.WriteFile(filepath.Join(dir, coordoption.DefaultFileConfigName), configData, 0o600))
	metadataFactory, err := coordmetadata.New(t.Context(), &coordoption.Options{
		Metadata: coordoption.MetadataOptions{
			ProviderOptions: coordoption.ProviderOptions{
				ProviderName: metadatacommon.NameFile,
				File: coordoption.FileMetadata{
					Dir: dir,
				},
			},
		},
	})
	assert.NoError(t, err)
	metadata := metadataFactory.CreateMetadata(t.Context())
	_, err = metadata.WaitToBecomeLeader()
	assert.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, metadata.Close())
		assert.NoError(t, metadataFactory.Close())
	})
	return metadata
}

func newTestController( //nolint:revive // Test helper mirrors NewController and adds metadata setup.
	t *testing.T,
	metadata coordmetadata.Metadata,
	namespace string,
	shard int64,
	namespaceConfig *proto.Namespace,
	shardMetadata *proto.ShardMetadata,
	featureSupplier feature.Supplier,
	rpcProvider coordrpc.ControllerRPCProvider,
	periodicTasksInterval time.Duration,
) Controller {
	t.Helper()
	storeTestShardMetadata(t, metadata, namespace, shard, namespaceConfig, shardMetadata)
	return NewController(
		namespace,
		shard,
		namespaceConfig,
		shardMetadata,
		metadata,
		featureSupplier,
		nil,
		rpcProvider,
		periodicTasksInterval,
	)
}

func storeTestShardMetadata(
	t *testing.T,
	metadata coordmetadata.Metadata,
	namespace string,
	shard int64,
	namespaceConfig *proto.Namespace,
	shardMetadata *proto.ShardMetadata,
) {
	t.Helper()
	namespaceStatus := &proto.NamespaceStatus{
		ReplicationFactor: namespaceConfig.GetReplicationFactor(),
		Shards: map[int64]*proto.ShardMetadata{
			shard: gproto.CloneOf(shardMetadata),
		},
	}
	require.NoError(t, metadata.CreateNamespaceStatus(namespace, namespaceStatus))
}

func testShardMetadata(metadata coordmetadata.Metadata, namespace string, shard int64) (*proto.ShardMetadata, bool) {
	borrowedMeta, exists, err := metadata.GetShardStatus(namespace, shard)
	if err != nil || !exists {
		return nil, false
	}
	return gproto.CloneOf(borrowedMeta.UnsafeBorrow()), true
}

func requireShardMetadata(t *testing.T, metadata coordmetadata.Metadata, namespace string, shard int64) *proto.ShardMetadata {
	t.Helper()
	shardMetadata, exists := testShardMetadata(metadata, namespace, shard)
	require.True(t, exists)
	return shardMetadata
}

func shardStatus(metadata coordmetadata.Metadata, namespace string, shard int64) proto.ShardStatus {
	shardMetadata, exists := testShardMetadata(metadata, namespace, shard)
	if !exists {
		return proto.ShardStatusUnknown
	}
	return shardMetadata.GetStatusOrDefault()
}

func shardTerm(metadata coordmetadata.Metadata, namespace string, shard int64) int64 {
	shardMetadata, exists := testShardMetadata(metadata, namespace, shard)
	if !exists {
		return 0
	}
	return shardMetadata.Term
}

func shardLeader(metadata coordmetadata.Metadata, namespace string, shard int64) *proto.DataServerIdentity {
	shardMetadata, exists := testShardMetadata(metadata, namespace, shard)
	if !exists {
		return nil
	}
	return shardMetadata.Leader
}

func assertShardLeader(
	t *testing.T,
	metadata coordmetadata.Metadata,
	namespace string,
	shard int64,
	expected *proto.DataServerIdentity,
) {
	t.Helper()
	assert.True(t, gproto.Equal(expected, shardLeader(metadata, namespace, shard)))
}

func assertEnsembleChange(t *testing.T, actual *proto.EnsembleChangeMetadata, from *proto.DataServerIdentity,
	to *proto.DataServerIdentity) {
	t.Helper()
	require.NotNil(t, actual)
	assert.Equal(t, from.GetNameOrDefault(), actual.GetFrom().GetNameOrDefault())
	assert.Equal(t, to.GetNameOrDefault(), actual.GetTo().GetNameOrDefault())
}

func assertShardEnsemble(
	t *testing.T,
	actual []*proto.DataServerIdentity,
	expected ...*proto.DataServerIdentity,
) {
	t.Helper()
	require.Len(t, actual, len(expected))
	for i, expectedServer := range expected {
		assert.True(t, gproto.Equal(expectedServer, actual[i]))
	}
}

// requireElectionCompleted waits for the election action to complete, and
// returns its result.
func requireElectionCompleted(t *testing.T, electionAction *action.ElectionAction) (string, error) {
	t.Helper()
	type result struct {
		leader string
		err    error
	}
	completed := make(chan result, 1)
	go func() {
		leader, err := electionAction.Wait(t.Context())
		name, _ := leader.(string)
		completed <- result{name, err}
	}()
	select {
	case r := <-completed:
		return r.leader, r.err
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the election action was not completed")
		return "", nil
	}
}

func TestControllerElectLeaderReturnsNewLeader(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1},
	})

	labels := metric.LabelsForShard(constant.DefaultNamespace, shard)
	s := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		featureSupplier: feature.NoOpSupplier,
		rpc:             rpc,
		logger:          slog.Default(),
		leaderElectionLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_leader_election_latency",
			"The time it takes to elect a leader for the shard", labels),
		failedLeaderElectionsCounter: metric.NewCounter("oxia_coordinator_leader_election_failed",
			"The number of failed leader elections", "count", labels),
		newTermQuorumLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_new_term_quorum_latency",
			"The time it takes to take the ensemble of data servers to a new term", labels),
		becomeLeaderLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_become_leader_latency",
			"The time it takes for the new elected leader to start", labels),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	defer s.ctxCancel()

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	shardMeta, _ := testShardMetadata(metadata, constant.DefaultNamespace, shard)
	newLeader, err := s.electLeader(shardMeta, nil, "")
	require.NoError(t, err)
	require.NotNil(t, newLeader)
	assert.True(t, gproto.Equal(s1, newLeader))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 1)
}

// A failed election queues a new one, instead of retrying in the event loop.
func TestControllerElectLeaderQueuesElectionOnFailure(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := testDataServer("s1")
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Ensemble: []*proto.DataServerIdentity{s1},
	})
	labels := metric.LabelsForShard(constant.DefaultNamespace, shard)
	s := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		featureSupplier: feature.NoOpSupplier,
		rpc:             rpc,
		logger:          slog.Default(),
		electionOp:      make(chan *action.ElectionAction, 1),
		leaderElectionLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_leader_election_latency",
			"The time it takes to elect a leader for the shard", labels),
		failedLeaderElectionsCounter: metric.NewCounter("oxia_coordinator_leader_election_failed",
			"The number of failed leader elections", "count", labels),
		newTermQuorumLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_new_term_quorum_latency",
			"The time it takes to take the ensemble of data servers to a new term", labels),
		becomeLeaderLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_become_leader_latency",
			"The time it takes for the new elected leader to start", labels),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	defer s.ctxCancel()

	rpc.GetNode(s1).NewTermResponse(0, 0, errors.New("unreachable"))
	shardMeta, _ := testShardMetadata(metadata, constant.DefaultNamespace, shard)
	leader, err := s.electLeader(shardMeta, nil, "")
	assert.ErrorContains(t, err, "unreachable")
	assert.Nil(t, leader)

	select {
	case queued := <-s.electionOp:
		assert.EqualValues(t, shard, queued.GetShard())
	case <-time.After(10 * time.Second):
		assert.Fail(t, "no election was queued")
	}
	s.currentElection.Cancel()
}

// The split controller updates the parent while a leader election of the
// parent is fencing its ensemble: the election must store its outcome on top
// of these updates.
func TestControllerElectLeaderKeepsSplitUpdatesWhileFencing(t *testing.T) {
	for _, test := range []struct {
		name   string
		update func(parent *proto.ShardMetadata)
	}{{
		// CatchUp noticed that the parent's term changed
		name:   "back-to-bootstrap",
		update: func(parent *proto.ShardMetadata) { parent.Split.Phase = proto.SplitPhaseBootstrap },
	}, {
		name:   "abort",
		update: func(parent *proto.ShardMetadata) { parent.Split = nil },
	}} {
		t.Run(test.name, func(t *testing.T) {
			rpc, metadata, _ := setupSplitTest(t, proto.SplitPhaseCatchUp)
			elected := startElection(t, metadata, rpc, 0)

			expectParentFenced(t, rpc, 6)
			split := updateSplitParent(t, metadata, test.update)
			electParentLeader(t, rpc, elected)

			parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
			assert.True(t, gproto.Equal(split, parent.GetSplit()), "split metadata: %v", parent.GetSplit())
			assert.Equal(t, proto.ShardStatusSteadyState, parent.GetStatus())
			assert.EqualValues(t, 6, parent.GetTerm())
			assert.Equal(t, ps2.GetPublic(), parent.GetLeader().GetPublic())
		})
	}
}

// The split is aborted while a leader election of the parent waits to retry,
// e.g. because its ensemble has no quorum: the next attempt must start from
// the current metadata of the parent, or the parent stays marked as being
// split, into children that no longer exist.
func TestControllerElectLeaderKeepsSplitUpdatesBetweenAttempts(t *testing.T) {
	rpc, metadata, _ := setupSplitTest(t, proto.SplitPhaseCatchUp)
	elected := startElection(t, metadata, rpc, 0)

	// The first election cannot fence a quorum
	expectParentFenced(t, rpc, 6)
	updateSplitParent(t, metadata, func(parent *proto.ShardMetadata) { parent.Split = nil })
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		rpc.GetNode(node).NewTermResponse(0, 0, errors.New("unreachable"))
	}
	assert.Nil(t, requireElectionEnded(t, elected))

	// The next election starts from the current metadata of the parent
	elected = startElection(t, metadata, rpc, 0)
	expectParentFenced(t, rpc, 7)
	assert.Nil(t, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).GetSplit())
	electParentLeader(t, rpc, elected)

	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.Nil(t, parent.GetSplit())
	assert.Equal(t, proto.ShardStatusSteadyState, parent.GetStatus())
	assert.EqualValues(t, 7, parent.GetTerm())
	assert.Equal(t, ps2.GetPublic(), parent.GetLeader().GetPublic())
}

// Deleting the namespace marks the shard for deletion while its leader
// election is fencing the ensemble: the election must not bring the shard
// back, which would publish it again until its shard controller deletes it.
func TestControllerElectLeaderKeepsDeletingStatus(t *testing.T) {
	rpc, metadata, _ := setupSplitTest(t, proto.SplitPhaseCatchUp)
	elected := startElection(t, metadata, rpc, 0)

	expectParentFenced(t, rpc, 6)
	metadata.DeleteNamespaceStatus(constant.DefaultNamespace)
	electParentLeader(t, rpc, elected)

	shard := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.Equal(t, proto.ShardStatusDeleting, shard.GetStatus())
	assert.EqualValues(t, 6, shard.GetTerm())
	assert.Equal(t, ps2.GetPublic(), shard.GetLeader().GetPublic())
}

// statusWriteFailingMetadata fails the shard status writes, as the metadata
// does when it gives up retrying them because the coordinator is closing.
type statusWriteFailingMetadata struct {
	coordmetadata.Metadata
}

func (statusWriteFailingMetadata) UpdateShardStatus(string, int64, *proto.ShardMetadata) error {
	return context.Canceled
}

func (statusWriteFailingMetadata) PatchNamespaceStatus(string, func(*proto.NamespaceStatus) (bool, error)) error {
	return context.Canceled
}

func (statusWriteFailingMetadata) PatchShardStatus(string, int64, func(*proto.ShardMetadata) (bool, error)) error {
	return context.Canceled
}

func TestNewControllerDoesNotFenceWithUnpersistedTerm(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, statusWriteFailingMetadata{metadata}, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// The election fails to persist its new term: it must not fence the
	// ensemble with it
	rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)
	assert.EqualValues(t, 1, shardTerm(metadata, constant.DefaultNamespace, shard))

	assert.NoError(t, sc.Close())
}

func TestControllerBecameUnavailableElectsNewLeader(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Shard controller should initiate a leader election
	// and newTerm each server
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// s1 should be selected as new leader, because it has the highest offset
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	rpc.GetNode(s2).NewTermResponse(2, 0, nil)
	rpc.GetNode(s3).NewTermResponse(2, -1, nil)

	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	// Simulate the failure of the leader
	rpc.FailNode(s1, errors.New("failed to connect"))
	sc.BecameUnavailable(s1)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)

	// s2 should be selected as new leader, because it has the highest offset
	rpc.GetNode(s2).ExpectBecomeLeaderRequest(t, shard, 3, 3)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	assert.EqualValues(t, 3, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)

	// Simulate the failure of the leader
	sc.BecameUnavailable(s2)

	rpc.FailNode(s2, errors.New("failed to connect"))
	rpc.GetNode(s3).NewTermResponse(2, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 4, true)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 4, true)
	assert.NoError(t, sc.Close())
}

func TestControllerMaybeRestartedElectsNewLeaderWhenLeaderDoesNotLead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(node *rpctest.PerNodeChannels)
	}{
		{"not a member", func(node *rpctest.PerNodeChannels) {
			node.EnqueueGetStatusError(constant.ErrNodeIsNotMember)
		}},
		{"leads another term", func(node *rpctest.PerNodeChannels) {
			node.GetStatusResponse(0, proto.ServingStatus_LEADER, 0, 0)
		}},
		{"follows", func(node *rpctest.PerNodeChannels) {
			node.GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var shard int64 = 5
			rpc := rpctest.NewRpcProvider()

			s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
			s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
			s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
			metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
			sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
				Status:           proto.ShardStatusSteadyState,
				EnsembleCaughtUp: true,
				Term:             1,
				Leader:           s1,
				Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
			}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

			rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
			rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
			rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
			rpc.GetNode(s2).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
			rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
			rpc.GetNode(s3).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)

			rpc.GetNode(s1).NewTermResponse(1, 0, nil)
			rpc.GetNode(s2).NewTermResponse(1, -1, nil)
			rpc.GetNode(s3).NewTermResponse(1, -1, nil)
			rpc.GetNode(s1).BecomeLeaderResponse(nil)
			sc.MaybeRestarted(s1)
			rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
			tc.answer(rpc.GetNode(s1))

			rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
			rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
			rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)
			rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

			assert.Eventually(t, func() bool {
				return shardTerm(metadata, constant.DefaultNamespace, shard) == 2
			}, 10*time.Second, 100*time.Millisecond)
			assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)
			assert.NoError(t, sc.Close())
		})
	}
}

func TestControllerMaybeRestartedKeepsLeaderThatStillLeads(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
	rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s2).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s3).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)

	sc.MaybeRestarted(s1)
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)

	rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)
	rpc.GetNode(s2).ExpectNoMoreNewTermRequest(t)
	rpc.GetNode(s3).ExpectNoMoreNewTermRequest(t)
	assert.EqualValues(t, 1, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NoError(t, sc.Close())
}

func TestControllerMaybeRestartedRetriesWhenTheLeaderDoesNotAnswer(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
	rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s2).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s3).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)

	sc.MaybeRestarted(s1)
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).EnqueueGetStatusError(context.DeadlineExceeded)

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)

	rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)
	rpc.GetNode(s2).ExpectNoMoreNewTermRequest(t)
	rpc.GetNode(s3).ExpectNoMoreNewTermRequest(t)
	assert.EqualValues(t, 1, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NoError(t, sc.Close())
}

func TestControllerMaybeRestartedIgnoresDataServerThatDoesNotLead(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
	rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s2).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s3).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)

	sc.MaybeRestarted(s2)

	rpc.GetNode(s1).ExpectNoMoreGetStatusRequest(t)
	rpc.GetNode(s2).ExpectNoMoreGetStatusRequest(t)
	assert.EqualValues(t, 1, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NoError(t, sc.Close())
}

func TestControllerMaybeRestartedWhileBusyIsNotDropped(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
	rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s2).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s3).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)

	sc.MaybeRestarted(s1)
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)

	for i := range chanBufferSize {
		sc.MaybeRestarted(&proto.DataServerIdentity{
			Public:   fmt.Sprintf("other-%d:9091", i),
			Internal: fmt.Sprintf("other-%d:8191", i),
		})
	}
	sc.MaybeRestarted(s1)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(0, proto.ServingStatus_NOT_MEMBER, 0, 0)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	assert.Eventually(t, func() bool {
		return shardTerm(metadata, constant.DefaultNamespace, shard) == 2
	}, 10*time.Second, 100*time.Millisecond)
	assert.NoError(t, sc.Close())
}

// shardStatusFailingMetadata fails the shard status loads while failures is
// positive, each failed load decrementing it.
type shardStatusFailingMetadata struct {
	coordmetadata.Metadata
	failures atomic.Int32
}

func (m *shardStatusFailingMetadata) GetShardStatus(namespace string, shard int64) (
	commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
	if m.failures.Add(-1) >= 0 {
		return commonobject.Borrowed[*proto.ShardMetadata]{}, false, errors.New("status unavailable")
	}
	return m.Metadata.GetShardStatus(namespace, shard)
}

// The shard controller retries the shard status loads that fail when it
// starts, and when it handles the failure of the leader, which is notified
// once: it elects a leader in both cases.
func TestNewControllerRetriesShardStatusLoadError(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(2)

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	t.Cleanup(func() {
		assert.NoError(t, sc.Close())
	})

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	// The failure of the leader is notified once: its handling retries the
	// load of the shard status
	rpc.GetNode(s2).NewTermResponse(2, 0, nil)
	rpc.GetNode(s3).NewTermResponse(2, -1, nil)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	metadata.failures.Store(2)
	rpc.FailNode(s1, errors.New("failed to connect"))
	sc.BecameUnavailable(s1)

	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectBecomeLeaderRequest(t, shard, 3, 3)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
			shardTerm(metadata, constant.DefaultNamespace, shard) == 3
	}, 10*time.Second, 100*time.Millisecond)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)

	// An election request is sent again too: its caller gets the new leader
	rpc.GetNode(s2).NewTermResponse(3, 0, nil)
	rpc.GetNode(s3).NewTermResponse(3, -1, nil)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	metadata.failures.Store(1)
	electionAction := action.NewElectionAction(shard)
	sc.Dispatch(electionAction)

	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s2).ExpectBecomeLeaderRequest(t, shard, 4, 3)
	leader, err := requireElectionCompleted(t, electionAction)
	require.NoError(t, err)
	assert.Equal(t, s2.GetNameOrDefault(), leader)
}

// The periodic tasks skip a round whose shard status load fails, instead of
// panicking as if the shard was missing.
func TestControllerHandlePeriodicTasksSkipsShardStatusLoadError(t *testing.T) {
	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         5,
		metadataStore: metadata,
		rpc:           rpctest.NewRpcProvider(),
		ctx:           t.Context(),
		logger:        slog.Default(),
	}
	assert.NotPanics(t, s.handlePeriodicTasks)
	assert.Zero(t, metadata.failures.Load(), "the status load failed")
}

func TestNewControllerKeepsPresentLeader(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	n1 := rpc.GetNode(s1)
	n2 := rpc.GetNode(s2)
	n3 := rpc.GetNode(s3)

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	n1.ExpectGetStatusRequest(t, shard)
	n1.GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
	n2.ExpectGetStatusRequest(t, shard)
	n2.GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	n3.ExpectGetStatusRequest(t, shard)
	n3.GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)

	n1.ExpectNoMoreNewTermRequest(t)
	n2.ExpectNoMoreNewTermRequest(t)
	n3.ExpectNoMoreNewTermRequest(t)

	assert.NoError(t, sc.Close())
}

// A leader transfer elects its target when the target has every committed
// entry, over the leader that it replaces.
func TestControllerLeaderTransferElectsThePreferredLeader(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	defer func() {
		assert.NoError(t, sc.Close())
	}()
	// The controller verifies the present leader first
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_LEADER, 0, 0)
	rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s2).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s3).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	for _, s := range []*proto.DataServerIdentity{s1, s2, s3} {
		rpc.GetNode(s).NewTermResponse(1, 0, nil)
	}
	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	transfer := action.NewLeaderTransferAction(shard, s2.GetNameOrDefault())
	sc.Dispatch(transfer)

	rpc.GetNode(s2).ExpectBecomeLeaderRequest(t, shard, 2, 3)
	leader, err := requireElectionCompleted(t, transfer)
	require.NoError(t, err)
	assert.Equal(t, s2.GetNameOrDefault(), leader)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)
}

// The catch-up of the ensemble is only known to the election that waited for
// it: a restarted coordinator elects a leader, and ticks it to persist the
// catch-up once the election posts to its mailbox.
func TestNewControllerElectsLeaderWhenEnsembleNotCaughtUp(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := testDataServer("s1")
	s2 := testDataServer("s2")
	s3 := testDataServer("s3")
	ensemble := []*proto.DataServerIdentity{s1, s2, s3}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	// s1 has the highest head entry, and leads
	rpc.GetNode(s1).NewTermResponse(1, 10, nil)
	rpc.GetNode(s2).NewTermResponse(1, 9, nil)
	rpc.GetNode(s3).NewTermResponse(1, 9, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Leader:   s1,
		Ensemble: ensemble,
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	defer func() { assert.NoError(t, sc.Close()) }()

	for _, member := range ensemble {
		rpc.GetNode(member).ExpectNewTermRequest(t, shard, 2, true)
	}
	expectEnsembleCaughtUp(t, metadata, rpc, shard, 2, ensemble...)
}

// TestNewControllerDoesNotElectFinalizingSplitParent verifies that the parent
// of a split past the point of no return is never elected again: neither when
// its controller starts, e.g. on a coordinator restart, nor on an election
// request.
func TestNewControllerDoesNotElectFinalizingSplitParent(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusElection,
		Term:     6,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
		Split: &proto.SplitMetadata{
			Phase:                 proto.SplitPhaseFinalize,
			ChildShardIds:         []int64{6, 7},
			SplitPoint:            500,
			ParentTermAtBootstrap: 5,
		},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	defer func() {
		assert.NoError(t, sc.Close())
	}()

	// An election would never complete, since no data server answers: the
	// request completes only if neither the startup nor the request itself
	// started one
	electionAction := action.NewElectionAction(shard)
	sc.Dispatch(electionAction)
	_, err := requireElectionCompleted(t, electionAction)
	assert.ErrorIs(t, err, errs.ErrUnavailable)

	for _, s := range []*proto.DataServerIdentity{s1, s2, s3} {
		assert.Empty(t, rpc.GetNode(s).NewTermRequests)
	}
	shardMeta := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.Equal(t, int64(6), shardMeta.Term)
	assert.Nil(t, shardMeta.Leader)
}

func TestNewControllerRetriesElectionWhenDataServerNotInitialized(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).NewTermResponse(0, 0, constant.ErrNotInitialized)
	rpc.GetNode(s2).NewTermResponse(0, 0, constant.ErrNotInitialized)
	rpc.GetNode(s3).NewTermResponse(0, 0, constant.ErrNotInitialized)

	rpc.GetNode(s1).NewTermResponse(2, 0, nil)
	rpc.GetNode(s2).NewTermResponse(2, -1, nil)
	rpc.GetNode(s3).NewTermResponse(2, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)

	// s1 has the highest offset, so it becomes the leader.
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 3, 3)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 3, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	assert.NoError(t, sc.Close())
}

func TestNewControllerElectsLeaderWithNonRespondingServer(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	timeStart := time.Now()

	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	// Shard controller should initiate a leader election
	// and newTerm each server
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	// s3 is not responding

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// s1 should be selected as new leader, without waiting for s3 to timeout
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	assert.WithinDuration(t, timeStart, time.Now(), 1*time.Second)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	assert.Equal(t, proto.ShardStatusSteadyState, shardStatus(metadata, constant.DefaultNamespace, shard))
	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	assert.NoError(t, sc.Close())
}

// A coordinator that takes over verifies the shards of the cluster. The pod of a data server that is gone neither
// refuses nor answers the connection, so the verification gives up on it after the status timeout and elects a leader,
// instead of waiting for the connect timeout of gRPC.
func TestNewControllerElectsLeaderWhenLeaderStatusDoesNotAnswer(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	timeStart := time.Now()
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, &unreachableRpcProvider{RpcProvider: rpc, unreachable: s1}, DefaultPeriodicTasksInterval)

	rpc.GetNode(s2).NewTermResponse(1, 0, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	assert.WithinDuration(t, timeStart, time.Now(), getStatusTimeout+3*time.Second)
	assert.Eventually(t, func() bool {
		return shardTerm(metadata, constant.DefaultNamespace, shard) == 2
	}, 10*time.Second, 100*time.Millisecond)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)

	assert.NoError(t, sc.Close())
}

func TestNewControllerSendsNewTermToFollowerUntilItRecovers(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// s3 is failing, though we can still elect a leader
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, errors.New("fails"))

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// s1 should be selected as new leader, without waiting for s3 to timeout
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NotNil(t, shardLeader(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	// One more failure from s1
	rpc.GetNode(s3).NewTermResponse(1, -1, errors.New("fails"))
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// Now it succeeds
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// Leader should be notified
	rpc.GetNode(s1).AddFollowerResponse(nil)
	rpc.GetNode(s1).ExpectAddFollowerRequest(t, shard, 2)

	assert.NoError(t, sc.Close())
}

func TestNewControllerElectsLeaderWhenFollowerNotFenced(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	n1 := rpc.GetNode(s1)
	n2 := rpc.GetNode(s2)
	n3 := rpc.GetNode(s3)

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             4,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	n1.ExpectGetStatusRequest(t, 5)
	n1.GetStatusResponse(4, proto.ServingStatus_LEADER, 0, 0)

	n2.ExpectGetStatusRequest(t, 5)
	n2.GetStatusResponse(4, proto.ServingStatus_FOLLOWER, 0, 0)

	// The `s3` server was not properly fenced and it's stuck term 3
	// It needs to be fenced again
	n3.ExpectGetStatusRequest(t, 5)
	n3.GetStatusResponse(3, proto.ServingStatus_FOLLOWER, 0, 0)

	// This should have triggered a new election, since s3 was in the wrong term
	n1.ExpectNewTermRequest(t, shard, 5, true)
	n2.ExpectNewTermRequest(t, shard, 5, true)
	n3.ExpectNewTermRequest(t, shard, 5, true)

	assert.NoError(t, sc.Close())
}

func TestNewControllerElectsLeaderWithNotificationsDisabled(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	notificationsEnabled := false
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{
		Namespaces: []*proto.Namespace{
			{
				Name:                 "default",
				InitialShardCount:    1,
				ReplicationFactor:    1,
				NotificationsEnabled: &notificationsEnabled,
			},
		},
	})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Shard controller should initiate a leader election
	// and newTerm each server
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, false)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, false)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, false)

	assert.NoError(t, sc.Close())
}

func TestControllerDispatchChangeEnsembleWithLeaderElectionFailure(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// s1 should be selected as new leader, without waiting for s3 to timeout
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NotNil(t, shardLeader(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	wg := concurrent.NewWaitGroup(1)

	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		// After an election, follower catch-up runs in a background
		// goroutine; ChangeEnsemble is rejected until it completes.
		for {
			a := action.NewChangeEnsembleAction(shard, s1, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if err == nil {
				return nil
			}
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	// The election of the change fails to fence a quorum
	rpc.GetNode(s1).NewTermResponse(2, 0, nil)
	rpc.GetNode(s2).NewTermResponse(2, 0, errors.New("fails"))
	rpc.GetNode(s3).NewTermResponse(2, 0, errors.New("fails"))
	rpc.GetNode(s4).NewTermResponse(2, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	// The change isn't retried: the election that follows elects a leader of
	// the current ensemble
	rpc.GetNode(s1).NewTermResponse(2, 2, nil)
	rpc.GetNode(s2).NewTermResponse(2, 0, nil)
	rpc.GetNode(s3).NewTermResponse(2, 0, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 4, 3)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.ErrorContains(t, wg.Wait(ctx), "quorum not reached")
	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.EqualValues(t, 4, metaSnap.Term)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s3)

	assert.NoError(t, sc.Close())
}

func TestControllerDispatchChangeEnsembleDoesNotFailIfRemoveFails(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, 1*time.Second)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// s1 should be selected as new leader
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NotNil(t, shardLeader(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	// Now start the swap dataServer, which will trigger a new election
	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		// After an election, follower catch-up runs in a background
		// goroutine; ChangeEnsemble is rejected until it completes.
		for {
			a := action.NewChangeEnsembleAction(shard, s1, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if err == nil {
				return nil
			}
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	rpc.GetNode(s1).NewTermResponse(2, 1, nil)
	rpc.GetNode(s2).NewTermResponse(2, 2, nil)
	rpc.GetNode(s3).NewTermResponse(2, 1, nil)
	rpc.GetNode(s4).NewTermResponse(2, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	// s2 should be selected as new leader
	rpc.GetNode(s2).BecomeLeaderResponse(nil)
	rpc.GetNode(s2).ExpectBecomeLeaderRequest(t, shard, 3, 3)

	rpc.GetNode(s2).GetStatusResponse(3, proto.ServingStatus_LEADER, 1, 1)
	// The followers catch up with the leader: s1 is pending deletion
	rpc.GetNode(s3).GetStatusResponse(3, proto.ServingStatus_FOLLOWER, 2, 2)
	rpc.GetNode(s4).GetStatusResponse(3, proto.ServingStatus_FOLLOWER, 2, 2)

	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s4).ExpectGetStatusRequest(t, shard)

	// s1 fails in removing the shard the first time
	rpc.GetNode(s1).DeleteShardResponse(errors.New("could not delete shard"))

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 3, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NotNil(t, shardLeader(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)

	// The swap dataServer should be free to complete as well
	assert.NoError(t, wg.Wait(context.Background()))

	// Eventually, the shard should get deleted
	rpc.GetNode(s1).ExpectDeleteShardRequest(t, shard, 3)
	assert.Eventually(t, func() bool {
		shardMeta := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
		return len(shardMeta.PendingDeleteShardNodes) == 1
	}, 10*time.Second, 100*time.Millisecond)

	// Next attempt wlll succeed
	rpc.GetNode(s1).DeleteShardResponse(nil)
	rpc.GetNode(s1).ExpectDeleteShardRequest(t, shard, 3)

	// s1 should be completely removed from list
	assert.Eventually(t, func() bool {
		shardMeta := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
		return len(shardMeta.PendingDeleteShardNodes) == 0
	}, 10*time.Second, 100*time.Millisecond)

	assert.NoError(t, sc.Close())
}

func TestControllerDispatchChangeEnsembleKeepsEnsembleOnFailedElection(t *testing.T) {
	var shardId = rand.Int63()
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}
	s5 := &proto.DataServerIdentity{Public: "s5:9091", Internal: "s5:8191"}
	s6 := &proto.DataServerIdentity{Public: "s6:9091", Internal: "s6:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shardId, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, 1*time.Second)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shardId, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shardId, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shardId, 2, true)

	// s1 should be selected as new leader
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shardId, 2, 3)

	// test newTerm stage error would not change metadata ensemble
	action1 := action.NewChangeEnsembleAction(shardId, s1, s4)
	sc.Dispatch(action1)
	action2 := action.NewChangeEnsembleAction(shardId, s2, s5)
	sc.Dispatch(action2)
	action3 := action.NewChangeEnsembleAction(shardId, s3, s6)
	sc.Dispatch(action3)

	_, err := action1.Wait(context.Background())
	assert.Error(t, err)
	_, err = action2.Wait(context.Background())
	assert.Error(t, err)
	_, err = action3.Wait(context.Background())
	assert.Error(t, err)

	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shardId)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s3)

	// test become leader would not change metadata ensemble
	wait := sync.WaitGroup{}
	wait.Go(func() {
		action1 := action.NewChangeEnsembleAction(shardId, s1, s4)
		sc.Dispatch(action1)
		_, err := action1.Wait(context.Background())
		assert.Error(t, err)
	})

	rpc.GetNode(s1).NewTermResponse(2, 3, nil)
	rpc.GetNode(s2).NewTermResponse(2, 3, nil)
	rpc.GetNode(s3).NewTermResponse(2, 3, nil)
	rpc.GetNode(s4).NewTermResponse(2, -1, nil)
	wait.Wait()

	wait = sync.WaitGroup{}
	wait.Go(func() {
		action1 := action.NewChangeEnsembleAction(shardId, s2, s5)
		sc.Dispatch(action1)
		_, err := action1.Wait(context.Background())
		assert.Error(t, err)
	})
	rpc.GetNode(s2).NewTermResponse(3, 3, nil)
	rpc.GetNode(s3).NewTermResponse(3, 3, nil)
	rpc.GetNode(s4).NewTermResponse(3, -1, nil)
	rpc.GetNode(s5).NewTermResponse(3, 3, nil)
	wait.Wait()

	wait = sync.WaitGroup{}
	wait.Go(func() {
		action1 := action.NewChangeEnsembleAction(shardId, s3, s6)
		sc.Dispatch(action1)
		_, err := action1.Wait(context.Background())
		assert.Error(t, err)
	})
	rpc.GetNode(s3).NewTermResponse(4, 3, nil)
	rpc.GetNode(s4).NewTermResponse(4, -1, nil)
	rpc.GetNode(s5).NewTermResponse(4, 3, nil)
	rpc.GetNode(s6).NewTermResponse(4, 3, nil)
	wait.Wait()

	metaSnap = requireShardMetadata(t, metadata, constant.DefaultNamespace, shardId)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s3)
}

// The removed data server counts toward the fence quorum of the ensemble
// before the change, but it is neither a leader nor a follower candidate. With
// RF=2, the leader and the removed follower reach that quorum on their own:
// the election must still wait for the new member, otherwise the leader gets
// no follower to commit its head entry and BecomeLeader cannot complete.
func TestControllerDispatchChangeEnsembleWaitsForNewEnsembleQuorum(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, &proto.Namespace{
		Name:              "my-namespace",
		InitialShardCount: 1,
		ReplicationFactor: 2,
	}, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 2)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		for {
			a := action.NewChangeEnsembleAction(shard, s2, s3)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	// s1 appended an entry that s2 never acked: it can only commit it, and so
	// complete BecomeLeader, with the ack of a follower of the new ensemble
	rpc.GetNode(s1).NewTermResponse(2, 1, nil)
	rpc.GetNode(s2).NewTermResponse(1, 0, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)

	// s3 is still opening the shard and answers after the grace period: the
	// election must wait for it
	rpc.GetNode(s1).ExpectNoBecomeLeaderRequest(t)
	rpc.GetNode(s3).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 2, s3)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.NoError(t, wg.Wait(ctx))
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.Equal(t, proto.ShardStatusSteadyState, metaSnap.GetStatusOrDefault())
	assert.EqualValues(t, 3, metaSnap.Term)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s3)

	assert.NoError(t, sc.Close())
}

// A change ensemble election fences the retained data server, which is a
// candidate as well: it can be the only responder that holds a committed entry.
// RF=3: s1 committed the entry at offset 5 with the ack of s2, while s3 is still
// at offset 4. Swapping s2 out while s1 misses the fence must not elect s3: s2
// goes back into the ensemble and leads, and the change is undone.
func TestControllerDispatchChangeEnsembleKeepsEntryOfRemovedFollower(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		for {
			a := action.NewChangeEnsembleAction(shard, s2, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	// s1 fails to answer the fence of the new term
	rpc.GetNode(s1).NewTermResponse(-1, -1, errors.New("fails"))
	rpc.GetNode(s2).NewTermResponse(2, 5, nil)
	rpc.GetNode(s3).NewTermResponse(2, 4, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	// s3 misses the committed entry: it must not become the leader. s2 leads,
	// in place of s4, the member the change added
	rpc.GetNode(s3).ExpectNoBecomeLeaderRequest(t)
	rpc.GetNode(s2).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 3, s3)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.ErrorIs(t, wg.Wait(ctx), errs.ErrFailedPrecondition)
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.Equal(t, proto.ShardStatusSteadyState, metaSnap.GetStatusOrDefault())
	assert.EqualValues(t, 3, metaSnap.Term)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s3, s2)
	assert.Nil(t, metaSnap.EnsembleChange)
	assertShardEnsemble(t, metaSnap.PendingDeleteShardNodes, s4)

	assert.NoError(t, sc.Close())
}

// The retained data server stays fenced after the change: it may hold a
// committed entry that the new ensemble misses until its followers catch up.
// RF=3: s1 committed the entry at offset 5 with the ack of s2, while s3 is still
// at offset 4. s2 misses the fence of the change, and s1 leads. s1 crashes
// before s3 and s4 catch up: the next election must not elect s3, and s2 goes
// back into the ensemble and leads.
func TestControllerDispatchChangeEnsembleKeepsEntryOfRetainedFollowerAfterLeaderCrash(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		for {
			a := action.NewChangeEnsembleAction(shard, s2, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	// s2 misses the fence of the change: s1 leads
	rpc.GetNode(s1).NewTermResponse(2, 5, nil)
	rpc.GetNode(s2).NewTermResponse(-1, -1, errors.New("fails"))
	rpc.GetNode(s3).NewTermResponse(2, 4, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 3, s3, s4)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.NoError(t, wg.Wait(ctx))
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s3, s4)
	assertEnsembleChange(t, metaSnap.EnsembleChange, s2, s4)
	assert.Empty(t, metaSnap.PendingDeleteShardNodes)

	// s1 crashes before s3 and s4 catch up: the next election fences s2 again
	rpc.GetNode(s1).NewTermResponse(-1, -1, errors.New("fails"))
	rpc.GetNode(s2).NewTermResponse(2, 5, nil)
	rpc.GetNode(s3).NewTermResponse(2, 4, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)
	sc.BecameUnavailable(s1)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 4, true)

	// s3 misses the committed entry: it must not become the leader. s2 leads,
	// in place of s4, the member the change added
	rpc.GetNode(s3).ExpectNoBecomeLeaderRequest(t)
	rpc.GetNode(s2).ExpectBecomeLeaderRequestWithFollowers(t, shard, 4, 3, s3)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)

	assert.Eventually(t, func() bool {
		return shardTerm(metadata, constant.DefaultNamespace, shard) == 4 &&
			shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	metaSnap = requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s2)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s3, s2)
	assert.Nil(t, metaSnap.EnsembleChange)
	assertShardEnsemble(t, metaSnap.PendingDeleteShardNodes, s4)

	assert.NoError(t, sc.Close())
}

// A dead follower doesn't block the change that replaces it: a majority of the
// ensemble caught up is enough.
func TestControllerDispatchChangeEnsembleReplacesDeadFollower(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// s2 caught up, s3 is dead
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		for {
			a := action.NewChangeEnsembleAction(shard, s3, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	rpc.GetNode(s1).NewTermResponse(2, 1, nil)
	rpc.GetNode(s2).NewTermResponse(2, 0, nil)
	rpc.GetNode(s3).NewTermResponse(-1, -1, errors.New("fails"))
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 3, s2, s4)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.NoError(t, wg.Wait(ctx))
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s4)
	assertEnsembleChange(t, metaSnap.EnsembleChange, s3, s4)

	assert.NoError(t, sc.Close())
}

// Same as TestControllerDispatchChangeEnsembleKeepsEntryOfRemovedFollower,
// when the swapped out data server is the leader: s1 committed the entry at
// offset 5 with the ack of s2, and s2 is slow to answer the fence of the new
// term. s1 leads again, and the change is undone.
func TestControllerDispatchChangeEnsembleKeepsEntryOfRemovedLeader(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		for {
			a := action.NewChangeEnsembleAction(shard, s1, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	// s2 does not answer the fence of the new term yet
	rpc.GetNode(s1).NewTermResponse(2, 5, nil)
	rpc.GetNode(s3).NewTermResponse(2, 4, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	// s3 misses the committed entry: it must not become the leader
	rpc.GetNode(s3).ExpectNoBecomeLeaderRequest(t)
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 3, s3)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.ErrorIs(t, wg.Wait(ctx), errs.ErrFailedPrecondition)
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.Equal(t, proto.ShardStatusSteadyState, metaSnap.GetStatusOrDefault())
	assert.EqualValues(t, 3, metaSnap.Term)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)
	assertShardEnsemble(t, metaSnap.Ensemble, s2, s3, s1)
	assert.Nil(t, metaSnap.EnsembleChange)
	assertShardEnsemble(t, metaSnap.PendingDeleteShardNodes, s4)

	assert.NoError(t, sc.Close())
}

// A change whose BecomeLeader fails after the new ensemble is persisted keeps
// the retained data server: the next election fences it again, and releases it
// once enough members of the new ensemble have its entries.
func TestControllerDispatchChangeEnsembleKeepsEntriesAfterFailedBecomeLeader(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	// Do initial election
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 3)

	// caught-up the leader election entry
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error {
		// Retry until the shard controller is ready for ensemble change.
		for {
			a := action.NewChangeEnsembleAction(shard, s2, s4)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	// s3 has the entries of s2 too: the change is safe. s1 is ahead, and leads
	rpc.GetNode(s1).NewTermResponse(2, 6, nil)
	rpc.GetNode(s2).NewTermResponse(2, 5, nil)
	rpc.GetNode(s3).NewTermResponse(2, 5, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 3, true)

	// The new ensemble is persisted, then the coordinator sees BecomeLeader
	// fail, though s1 may lead the term
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 3, s3, s4)
	rpc.GetNode(s1).BecomeLeaderResponse(errors.New("fails"))

	// s1 misses the next election, which fences s2 again: s3 ties with it, and
	// leads
	rpc.GetNode(s1).NewTermResponse(-1, -1, errors.New("fails"))
	rpc.GetNode(s2).NewTermResponse(2, 5, nil)
	rpc.GetNode(s3).NewTermResponse(2, 5, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 4, true)

	rpc.GetNode(s3).ExpectBecomeLeaderRequestWithFollowers(t, shard, 4, 3, s4)
	rpc.GetNode(s3).BecomeLeaderResponse(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.ErrorContains(t, wg.Wait(ctx), "fails")
	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
			shardTerm(metadata, constant.DefaultNamespace, shard) == 4
	}, 10*time.Second, 100*time.Millisecond)
	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s3)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s3, s4)
	// The periodic tasks complete the change once the followers caught up
	assertEnsembleChange(t, metaSnap.EnsembleChange, s2, s4)

	assert.NoError(t, sc.Close())
}

// Test feature negotiation with all nodes supporting the same features.
func TestNewControllerNegotiatesFeaturesSupportedByAllNodes(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	// All nodes support FINGERPRINT feature
	rpc.GetNode(s1).SetNodeFeatures(feature.SupportedFeatures())
	rpc.GetNode(s2).SetNodeFeatures(feature.SupportedFeatures())
	rpc.GetNode(s3).SetNodeFeatures(feature.SupportedFeatures())

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	// Create a feature supplier that queries the mock RPC
	featureSupplier := func(servers []*proto.DataServerIdentity) map[string][]proto.Feature {
		result := make(map[string][]proto.Feature)
		for _, server := range servers {
			info, err := rpc.GetInfo(context.Background(), server, &proto.GetInfoRequest{})
			if err == nil {
				result[server.Internal] = info.FeaturesSupported
			}
		}
		return result
	}

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, featureSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// Verify BecomeLeader includes all features supported by the ensemble.
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, feature.SupportedFeatures())

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	sc.Close()
}

// Test feature negotiation with mixed node versions (one old node).
func TestNewControllerNegotiatesFeaturesOfMixedVersions(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	// s1 and s2 are new nodes with DB checksum support
	rpc.GetNode(s1).SetNodeFeatures([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	rpc.GetNode(s2).SetNodeFeatures([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	// s3 is an old node without feature support
	rpc.GetNode(s3).SetNodeFeatures([]proto.Feature{})

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	featureSupplier := func(servers []*proto.DataServerIdentity) map[string][]proto.Feature {
		result := make(map[string][]proto.Feature)
		for _, server := range servers {
			info, err := rpc.GetInfo(context.Background(), server, &proto.GetInfoRequest{})
			if err == nil {
				result[server.Internal] = info.FeaturesSupported
			}
		}
		return result
	}

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, featureSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)

	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 2, true)

	// No features should be negotiated because s3 does not support FINGERPRINT
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, []proto.Feature{})

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	sc.Close()
}

func TestControllerDispatchChangeEnsembleRejectsFeatureSupportRegression(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	rpc.GetNode(s1).SetNodeFeatures([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	rpc.GetNode(s2).SetNodeFeatures([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	rpc.GetNode(s3).SetNodeFeatures([]proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM})
	rpc.GetNode(s4).SetNodeFeatures([]proto.Feature{})

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	featureSupplier := func(servers []*proto.DataServerIdentity) map[string][]proto.Feature {
		result := make(map[string][]proto.Feature)
		for _, server := range servers {
			info, err := rpc.GetInfo(context.Background(), server, &proto.GetInfoRequest{})
			if err == nil {
				result[server.GetNameOrDefault()] = info.FeaturesSupported
			}
		}
		return result
	}

	rpc.GetNode(s1).GetStatusResponse(2, proto.ServingStatus_LEADER, 1, 1)
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 1, 1)
	rpc.GetNode(s3).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 1, 1)

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             2,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1, s2, s3},
	}, featureSupplier, rpc, DefaultPeriodicTasksInterval)
	defer sc.Close()

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s2).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s3).ExpectGetStatusRequest(t, shard)

	change := action.NewChangeEnsembleAction(shard, s1, s4)
	sc.Dispatch(change)

	waitResult := make(chan error, 1)
	go func() {
		_, err := change.Wait(context.Background())
		waitResult <- err
	}()

	select {
	case err := <-waitResult:
		assert.ErrorIs(t, err, errs.ErrInvalidArgument)
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for change ensemble to be rejected")
	}

	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s3)
}

// A change of the ensemble is refused, without a new term, while a removed
// data server is not released: a second change could let a fence quorum miss a
// committed entry that only the retained data server has.
func TestControllerDispatchChangeEnsembleRejectsWhileChangePending(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}
	s5 := &proto.DataServerIdentity{Public: "s5:9091", Internal: "s5:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{shard: {
			Status:         proto.ShardStatusSteadyState,
			Term:           2,
			Leader:         s1,
			Ensemble:       []*proto.DataServerIdentity{s1, s2, s3},
			EnsembleChange: &proto.EnsembleChangeMetadata{From: s4, To: s3},
		}},
	}))
	// The election caught up, but leaves the change pending, as one of an
	// earlier term does
	current := &fakeElection{quorumCaughtUp: true}
	sc := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		rpc:             rpc,
		ctx:             t.Context(),
		logger:          slog.Default(),
		currentElection: current,
	}

	change := action.NewChangeEnsembleAction(shard, s2, s5)
	sc.onChangeEnsemble(change)
	_, err := change.Wait(context.Background())
	assert.ErrorIs(t, err, errs.ErrFailedPrecondition)

	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.EqualValues(t, 2, metaSnap.Term)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s3)
	assertEnsembleChange(t, metaSnap.EnsembleChange, s4, s3)
	assert.Empty(t, drainNewTermRequests(rpc.GetNode(s5)))
}

// A change of the ensemble to a data server that left is refused, without a
// new term: e.g. one planned before the data server was removed, which could
// otherwise complete after its drain.
func TestControllerDispatchChangeEnsembleRejectsLeftDataServer(t *testing.T) {
	var shard int64 = 5
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{shard: {
			Status:   proto.ShardStatusSteadyState,
			Term:     2,
			Leader:   s1,
			Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
		}},
	}))
	require.NoError(t, metadata.PatchDataServerStatus(s4.GetNameOrDefault(), func(status *proto.DataServerStatus) (bool, error) {
		status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINING
		return true, nil
	}))
	sc := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		rpc:             rpctest.NewRpcProvider(),
		ctx:             t.Context(),
		logger:          slog.Default(),
		currentElection: &fakeElection{quorumCaughtUp: true},
	}

	change := action.NewChangeEnsembleAction(shard, s2, s4)
	sc.onChangeEnsemble(change)
	_, err := change.Wait(context.Background())
	assert.ErrorIs(t, err, errs.ErrFailedPrecondition)

	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.EqualValues(t, 2, metaSnap.Term)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s2, s3)
}

// A status of the target data server that can't be read fails the change,
// which its caller retries.
func TestControllerDispatchChangeEnsembleReturnsDataServerStatusError(t *testing.T) {
	var shard int64 = 5
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	stored := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	require.NoError(t, stored.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{shard: {
			Status:   proto.ShardStatusSteadyState,
			Term:     2,
			Leader:   s1,
			Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
		}},
	}))
	readErr := errors.New("status unavailable")
	metadata := &hookedMetadata{
		Metadata: stored,
		getDataServerStatus: func(string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error) {
			return commonobject.Borrowed[*proto.DataServerStatus]{}, false, readErr
		},
	}
	sc := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		rpc:             rpctest.NewRpcProvider(),
		ctx:             t.Context(),
		logger:          slog.Default(),
		currentElection: &fakeElection{quorumCaughtUp: true},
	}

	change := action.NewChangeEnsembleAction(shard, s2, s4)
	sc.onChangeEnsemble(change)
	_, err := change.Wait(context.Background())
	assert.ErrorIs(t, err, readErr)
}

// The mail of the election finishes the pending change once a majority of the
// ensemble caught up, and the next change starts then.
func TestControllerDispatchChangeEnsembleFinishesCaughtUpChange(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, &proto.Namespace{
		Name:              "my-namespace",
		InitialShardCount: 1,
		ReplicationFactor: 2,
	}, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 2, true)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 2)
	rpc.GetNode(s2).GetStatusResponse(2, proto.ServingStatus_FOLLOWER, 0, 0)

	changeEnsemble := func(from, to *proto.DataServerIdentity) error {
		for {
			a := action.NewChangeEnsembleAction(shard, from, to)
			sc.Dispatch(a)
			_, err := a.Wait(context.Background())
			if !errors.Is(err, errs.ErrUnavailable) {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	// s3 is behind at the fence: the change stays pending until it caught up
	wg := concurrent.NewWaitGroup(1)
	wg.Go(func() error { return changeEnsemble(s2, s3) })
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, 0, nil)
	rpc.GetNode(s3).NewTermResponse(-1, -1, nil)
	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s2).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 3, true)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 3, 2, s3)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, wg.Wait(ctx))
	assertEnsembleChange(t, requireShardMetadata(t, metadata, constant.DefaultNamespace, shard).EnsembleChange, s2, s3)
	rpc.GetNode(s3).GetStatusResponse(3, proto.ServingStatus_FOLLOWER, 0, 0)
	require.Eventually(t, func() bool {
		return requireShardMetadata(t, metadata, constant.DefaultNamespace, shard).EnsembleChange == nil
	}, 10*time.Second, 10*time.Millisecond)

	wg = concurrent.NewWaitGroup(1)
	wg.Go(func() error { return changeEnsemble(s3, s4) })
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s3).NewTermResponse(1, 0, nil)
	rpc.GetNode(s4).NewTermResponse(-1, -1, nil)
	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s4).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFollowers(t, shard, 4, 2, s4)
	require.NoError(t, wg.Wait(ctx))

	metaSnap := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.EqualValues(t, 4, metaSnap.Term)
	assertShardEnsemble(t, metaSnap.Ensemble, s1, s4)
	assertEnsembleChange(t, metaSnap.EnsembleChange, s3, s4)
	assertShardEnsemble(t, metaSnap.PendingDeleteShardNodes, s2)
	assert.Empty(t, drainNewTermRequests(rpc.GetNode(s2)))

	assert.NoError(t, sc.Close())
}

func TestControllerValidateChangeEnsembleFeaturesRejectsMissingFeatureInfo(t *testing.T) {
	var shard int64 = 5

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     2,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	})

	tests := []struct {
		name     string
		missing  string
		features []proto.Feature
	}{
		{name: "current ensemble member", missing: s3.GetNameOrDefault(), features: []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}},
		{name: "target ensemble member", missing: s4.GetNameOrDefault(), features: []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}},
		{name: "target ensemble member with no negotiated features", missing: s4.GetNameOrDefault(), features: []proto.Feature{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &controller{
				namespace:     constant.DefaultNamespace,
				shard:         shard,
				metadataStore: metadata,
				featureSupplier: func(servers []*proto.DataServerIdentity) map[string][]proto.Feature {
					result := make(map[string][]proto.Feature)
					for _, server := range servers {
						if server.GetNameOrDefault() == tt.missing {
							continue
						}
						result[server.GetNameOrDefault()] = tt.features
					}
					return result
				},
				logger: slog.Default(),
			}

			shardMeta, _ := testShardMetadata(s.metadataStore, constant.DefaultNamespace, shard)
			err := s.validateChangeEnsembleFeatures(shardMeta, action.NewChangeEnsembleAction(shard, s1, s4))
			assert.ErrorIs(t, err, errs.ErrUnavailable)
		})
	}
}

func TestControllerValidateChangeEnsembleFeaturesRejectsInvalidAction(t *testing.T) {
	var shard int64 = 5

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}
	s5 := &proto.DataServerIdentity{Public: "s5:9091", Internal: "s5:8191"}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     2,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	})

	s := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		featureSupplier: feature.NoOpSupplier,
		logger:          slog.Default(),
	}

	tests := []struct {
		name string
		from *proto.DataServerIdentity
		to   *proto.DataServerIdentity
	}{
		{name: "nil from", from: nil, to: s4},
		{name: "nil to", from: s1, to: nil},
		{name: "missing from", from: s4, to: s5},
		{name: "duplicate to", from: s1, to: s2},
	}

	shardMeta, _ := testShardMetadata(metadata, constant.DefaultNamespace, shard)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := s.validateChangeEnsembleFeatures(shardMeta, action.NewChangeEnsembleAction(shard, tt.from, tt.to))
			assert.ErrorIs(t, err, errs.ErrInvalidArgument)
		})
	}

	assert.NoError(t, s.validateChangeEnsembleFeatures(shardMeta, action.NewChangeEnsembleAction(shard, s1, s4)))
}

// A change of the ensemble of the parent or of a child of a split is rejected
// until the split ends, e.g. one that the balancer planned before the split
// started.
func TestControllerValidateChangeEnsembleFeaturesRejectsSplitShard(t *testing.T) {
	_, metadata, _ := setupSplitTest(t, proto.SplitPhaseBootstrap)
	spare := &proto.DataServerIdentity{Public: "spare:9091", Internal: "spare:8191"}

	for _, test := range []struct {
		name  string
		shard int64
		from  *proto.DataServerIdentity
	}{
		{name: "parent", shard: 0, from: ps3},
		{name: "child", shard: 1, from: ls3},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := &controller{
				namespace:       constant.DefaultNamespace,
				shard:           test.shard,
				metadataStore:   metadata,
				featureSupplier: feature.NoOpSupplier,
				logger:          slog.Default(),
			}

			shardMeta, _ := testShardMetadata(metadata, constant.DefaultNamespace, test.shard)
			err := s.validateChangeEnsembleFeatures(shardMeta, action.NewChangeEnsembleAction(test.shard, test.from, spare))
			assert.ErrorIs(t, err, errs.ErrUnavailable)
		})
	}
}

// A split of the shard that starts after a change of its ensemble was
// validated, but before the election that changes the ensemble starts, stops
// the election: the change must be reported as failed, and leave the shard as
// it was. Once the split is aborted, the ensemble of the shard can change
// again.
func TestControllerDispatchChangeEnsembleStopsWhenSplitStarts(t *testing.T) {
	rpc := rpctest.NewRpcProvider()
	spare := &proto.DataServerIdentity{Public: "spare:9091", Internal: "spare:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	election := newHoldingMetadata(metadata, func() bool { return true })

	// The shard controller verifies the ensemble when it starts
	rpc.GetNode(ps1).GetStatusResponse(5, proto.ServingStatus_LEADER, 0, 0)
	rpc.GetNode(ps2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(ps3).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 0, 0)
	sc := newTestController(t, election, constant.DefaultNamespace, 0, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             5,
		Leader:           ps1,
		Ensemble:         []*proto.DataServerIdentity{ps1, ps2, ps3},
		Int32HashRange:   &proto.HashRange{Min: 0, Max: 1000},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	defer func() {
		assert.NoError(t, sc.Close())
	}()

	// What the election would need to move the shard from ps3 to spare
	rpc.GetNode(ps1).NewTermResponse(5, 10, nil)
	rpc.GetNode(ps2).NewTermResponse(5, 9, nil)
	rpc.GetNode(ps3).NewTermResponse(5, 9, nil)
	rpc.GetNode(spare).NewTermResponse(-1, -1, nil)
	rpc.GetNode(ps1).BecomeLeaderResponse(nil)

	// The change of the ensemble is validated, and its election waits to make
	// its first status update...
	swap := action.NewChangeEnsembleAction(0, ps3, spare)
	sc.Dispatch(swap)
	requireClosed(t, election.held, "the election to start")

	// ...when the split of the shard starts
	require.NoError(t, metadata.PatchNamespaceStatus(constant.DefaultNamespace, func(status *proto.NamespaceStatus) (bool, error) {
		shards := status.Shards
		shards[0].Split = &proto.SplitMetadata{
			Phase:         proto.SplitPhaseBootstrap,
			ChildShardIds: []int64{1, 2},
			SplitPoint:    500,
		}
		return true, nil
	}))
	close(election.release)

	_, err := swap.Wait(context.Background())
	assert.ErrorIs(t, err, errs.ErrShardNotElectable)
	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.NotNil(t, parent.GetSplit())
	assert.Equal(t, proto.ShardStatusSteadyState, parent.GetStatus())
	assert.EqualValues(t, 5, parent.GetTerm())
	assert.Equal(t, ps1.GetPublic(), parent.GetLeader().GetPublic())
	assertShardEnsemble(t, parent.GetEnsemble(), ps1, ps2, ps3)
	assert.Empty(t, parent.GetPendingDeleteShardNodes())
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3, spare} {
		assert.Empty(t, drainNewTermRequests(rpc.GetNode(node)), "NewTerm requests to %s", node.GetPublic())
	}

	// The split is aborted, and the balancer moves the shard again: the
	// stopped election must not hold the change back as not ready
	require.NoError(t, metadata.PatchNamespaceStatus(constant.DefaultNamespace, func(status *proto.NamespaceStatus) (bool, error) {
		shards := status.Shards
		shards[0].Split = nil
		return true, nil
	}))
	swap = action.NewChangeEnsembleAction(0, ps3, spare)
	sc.Dispatch(swap)
	_, err = swap.Wait(context.Background())
	require.NoError(t, err)
	shard := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.EqualValues(t, 6, shard.GetTerm())
	assertShardEnsemble(t, shard.GetEnsemble(), ps1, ps2, spare)
	assertEnsembleChange(t, shard.GetEnsembleChange(), ps3, spare)
}

// Each UpdateShardStatus persists the full cluster status. A periodic tick
// should only persist after it changes shard state.
func TestControllerHandlePeriodicTasksPersistsOnlyDirtyState(t *testing.T) {
	var shard int64 = 5
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	rpc := rpctest.NewRpcProvider()
	pendingDeleteNode := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}

	shardMeta := &proto.ShardMetadata{
		Status: proto.ShardStatusSteadyState,
		Term:   1,
		Leader: &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"},
	}
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{shard: shardMeta},
	}))

	// Built by hand instead of through NewController so the run loop's
	// own periodic timer cannot race the direct handlePeriodicTasks calls
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		rpc:           rpc,
		ctx:           t.Context(),
		logger:        slog.Default(),
	}

	borrowedBefore, exists, err := metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.True(t, exists)

	// Steady state without pending-delete nodes: no persist
	s.handlePeriodicTasks()
	borrowedAfter, _, err := metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.Same(t, borrowedBefore.UnsafeBorrow(), borrowedAfter.UnsafeBorrow())

	updatedShardMeta := gproto.CloneOf(shardMeta)
	updatedShardMeta.PendingDeleteShardNodes = []*proto.DataServerIdentity{pendingDeleteNode}
	require.NoError(t, metadata.UpdateShardStatus(constant.DefaultNamespace, shard, updatedShardMeta))
	borrowedBefore, _, err = metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)

	rpc.GetNode(pendingDeleteNode).DeleteShardResponse(nil)
	s.handlePeriodicTasks()
	rpc.GetNode(pendingDeleteNode).ExpectDeleteShardRequest(t, shard, shardMeta.Term)

	borrowedAfter, _, err = metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.NotSame(t, borrowedBefore.UnsafeBorrow(), borrowedAfter.UnsafeBorrow())
	assert.Empty(t, borrowedAfter.UnsafeBorrow().PendingDeleteShardNodes)

	borrowedBefore = borrowedAfter
	s.handlePeriodicTasks()
	borrowedAfter, _, err = metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.Same(t, borrowedBefore.UnsafeBorrow(), borrowedAfter.UnsafeBorrow())
}

// A failed tick of the election posts to the mailbox again, and the event loop
// finishes the pending change then.
func TestControllerRunRetriesFailedElectionTick(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := testDataServer("s1")
	s2 := testDataServer("s2")
	s3 := testDataServer("s3")
	base := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	var failed atomic.Bool
	metadata := &hookedMetadata{Metadata: base}
	metadata.patchShardStatus = func(namespace string, shard int64, modify func(*proto.ShardMetadata) (bool, error)) error {
		return base.PatchShardStatus(namespace, shard, func(current *proto.ShardMetadata) (bool, error) {
			changed, err := modify(current)
			// The write that finishes the change fails once
			if current.EnsembleChange == nil && failed.CompareAndSwap(false, true) {
				return false, errors.New("store unavailable")
			}
			return changed, err
		})
	}
	// s1 has the highest head entry, and leads: the change stays pending
	rpc.GetNode(s1).NewTermResponse(1, 10, nil)
	rpc.GetNode(s2).NewTermResponse(1, 9, nil)
	rpc.GetNode(s3).NewTermResponse(1, 8, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:         proto.ShardStatusSteadyState,
		Term:           3,
		Leader:         s1,
		Ensemble:       []*proto.DataServerIdentity{s1, s2},
		EnsembleChange: &proto.EnsembleChangeMetadata{From: s3, To: s2},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	defer func() { assert.NoError(t, sc.Close()) }()

	for _, member := range []*proto.DataServerIdentity{s1, s2, s3} {
		rpc.GetNode(member).ExpectNewTermRequest(t, shard, 4, true)
	}
	rpc.GetNode(s2).GetStatusResponse(4, proto.ServingStatus_FOLLOWER, 10, 10)
	require.Eventually(t, func() bool {
		return requireShardMetadata(t, base, constant.DefaultNamespace, shard).EnsembleChange == nil
	}, 10*time.Second, 10*time.Millisecond)
	assert.True(t, failed.Load())
	assertShardEnsemble(t, requireShardMetadata(t, base, constant.DefaultNamespace, shard).PendingDeleteShardNodes, s3)
}

// After a restart of the coordinator, a pending change of the ensemble starts
// an election, even with a leader: only an election finishes it.
func TestControllerRunElectsToFinishPendingEnsembleChange(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:         proto.ShardStatusSteadyState,
		Term:           3,
		Leader:         s1,
		Ensemble:       []*proto.DataServerIdentity{s1, s2},
		EnsembleChange: &proto.EnsembleChangeMetadata{From: s3, To: s2},
	}, newTestFeaturesSupplier().supply, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).ExpectNewTermRequest(t, shard, 4, true)
	rpc.GetNode(s3).ExpectNewTermRequest(t, shard, 4, true)
	assert.NoError(t, sc.Close())
}

// assertPeriodicTasksKeepUpdate runs the periodic tasks of the shard, which
// delete it from the removed data server, applies update while their status
// update waits, i.e. after they read the metadata of the shard, and checks
// that the shard keeps the update and only loses the removed data server.
func assertPeriodicTasksKeepUpdate(t *testing.T, metadata coordmetadata.Metadata, shard int64,
	removed *proto.DataServerIdentity, update func()) {
	t.Helper()
	rpc := rpctest.NewRpcProvider()
	periodic := newHoldingMetadata(metadata, func() bool { return true })
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: periodic,
		rpc:           rpc,
		ctx:           t.Context(),
		logger:        slog.Default(),
	}
	term := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard).GetTerm()

	rpc.GetNode(removed).DeleteShardResponse(nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.handlePeriodicTasks()
	}()
	rpc.GetNode(removed).ExpectDeleteShardRequest(t, shard, term)
	requireClosed(t, periodic.held, "the periodic tasks to delete the shard from the removed data server")

	update()
	expected := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	expected.PendingDeleteShardNodes = nil
	close(periodic.release)
	requireClosed(t, done, "the periodic tasks to end")

	actual := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	assert.True(t, gproto.Equal(expected, actual), "expected %v, got %v", expected, actual)
}

// A namespace is deleted while the periodic tasks of one of its shards delete
// it from a data server removed from its ensemble: the shard stays marked for
// deletion.
func TestControllerHandlePeriodicTasksKeepsNamespaceDeletion(t *testing.T) {
	var shard int64 = 5
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	removed := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		ReplicationFactor: 3,
		Shards: map[int64]*proto.ShardMetadata{shard: {
			Status:                  proto.ShardStatusSteadyState,
			Term:                    1,
			Leader:                  s1,
			Ensemble:                []*proto.DataServerIdentity{s1, s2, s3},
			PendingDeleteShardNodes: []*proto.DataServerIdentity{removed},
		}},
	}))

	assertPeriodicTasksKeepUpdate(t, metadata, shard, removed, func() {
		metadata.DeleteNamespaceStatus(constant.DefaultNamespace)
	})
}

// The split controller updates the parent of a split while the parent's
// periodic tasks delete it from a data server removed from its ensemble: the
// parent keeps the split's updates. The shards of a split no longer change
// their ensemble, but a status stored by an earlier coordinator can still have
// such a parent.
func TestControllerHandlePeriodicTasksKeepsSplitUpdates(t *testing.T) {
	removed := &proto.DataServerIdentity{Public: "ps4:9091", Internal: "ps4:8191"}
	for _, test := range []struct {
		name   string
		update func(parent *proto.ShardMetadata)
	}{{
		// The parent must never be elected again, only deleted
		name: "point-of-no-return",
		update: func(parent *proto.ShardMetadata) {
			parent.Term++
			parent.Leader = nil
			parent.Status = proto.ShardStatusElection
			parent.Split.Phase = proto.SplitPhaseFinalize
		},
	}, {
		// Cutover noticed that the parent's term changed
		name:   "back-to-bootstrap",
		update: func(parent *proto.ShardMetadata) { parent.Split.Phase = proto.SplitPhaseBootstrap },
	}, {
		name:   "abort",
		update: func(parent *proto.ShardMetadata) { parent.Split = nil },
	}, {
		name: "complete",
		update: func(parent *proto.ShardMetadata) {
			parent.Status = proto.ShardStatusDeleting
			parent.Split = nil
		},
	}} {
		t.Run(test.name, func(t *testing.T) {
			_, metadata, _ := setupSplitTest(t, proto.SplitPhaseCutover)
			updateParent := func(update func(parent *proto.ShardMetadata)) {
				require.NoError(t, metadata.PatchNamespaceStatus(constant.DefaultNamespace,
					func(status *proto.NamespaceStatus) (bool, error) {
						shards := status.Shards
						update(shards[0])
						return true, nil
					}))
			}
			updateParent(func(parent *proto.ShardMetadata) {
				parent.PendingDeleteShardNodes = []*proto.DataServerIdentity{removed}
			})

			assertPeriodicTasksKeepUpdate(t, metadata, 0, removed, func() { updateParent(test.update) })
		})
	}
}

func TestControllerDispatchElectionDiscardsWhenQueueIsFull(t *testing.T) {
	var shard int64 = 5
	s := &controller{
		shard:      shard,
		electionOp: make(chan *action.ElectionAction, chanBufferSize),
		logger:     slog.Default(),
	}
	for range chanBufferSize {
		s.electionOp <- action.NewElectionAction(shard)
	}

	electionAction := action.NewElectionAction(shard)
	s.Dispatch(electionAction)
	_, err := requireElectionCompleted(t, electionAction)
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.Len(t, s.electionOp, chanBufferSize)
}

func TestControllerRefreshDiscardsElectionWhenQueueIsFull(t *testing.T) {
	var shard int64 = 5
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	serverName := "s1"
	oldIdentity := &proto.DataServerIdentity{Name: &serverName, Public: "old-public:9091", Internal: "old-internal:8191"}
	newIdentity := &proto.DataServerIdentity{Name: &serverName, Public: "new-public:9091", Internal: "new-internal:8191"}
	assert.NoError(t, metadata.CreateDataServer(&proto.DataServer{Identity: newIdentity}))
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Leader:   oldIdentity,
		Ensemble: []*proto.DataServerIdentity{oldIdentity},
	})

	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		electionOp:    make(chan *action.ElectionAction, chanBufferSize),
		logger:        slog.Default(),
	}
	for range chanBufferSize {
		s.electionOp <- action.NewElectionAction(shard)
	}

	done := make(chan struct{})
	go func() {
		s.Refresh()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Refresh blocked on a full election queue")
	}
	assert.Len(t, s.electionOp, chanBufferSize)
}

// deleteShardStatusFailingMetadata fails the shard status deletions while
// failures is positive, each failed deletion decrementing it.
type deleteShardStatusFailingMetadata struct {
	coordmetadata.Metadata
	failures atomic.Int32
}

func (m *deleteShardStatusFailingMetadata) DeleteShardStatus(namespace string, shard int64) error {
	if m.failures.Add(-1) >= 0 {
		return errors.New("store unavailable")
	}
	return m.Metadata.DeleteShardStatus(namespace, shard)
}

// A shard deletion whose status deletion fails keeps the shard controller
// running, and sends the deletion again to the event loop.
func TestControllerDeleteRetriesStatusDeletion(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	metadata := &deleteShardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)

	leader := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{
			shard: {
				Status:   proto.ShardStatusDeleting,
				Term:     1,
				Leader:   leader,
				Ensemble: []*proto.DataServerIdentity{leader},
			},
		},
	}))

	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		rpc:           rpc,
		deleteOp:      make(chan any, chanBufferSize),
		logger:        slog.Default(),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	defer s.ctxCancel()

	rpc.GetNode(leader).DeleteShardResponse(nil)
	s.deleteShardWithRetries()
	rpc.GetNode(leader).ExpectDeleteShardRequest(t, shard, 1)
	assert.False(t, s.terminating.Load())
	_, exists, err := metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.True(t, exists)

	select {
	case <-s.deleteOp:
	case <-time.After(10 * time.Second):
		t.Fatal("the shard deletion was not sent again")
	}

	rpc.GetNode(leader).DeleteShardResponse(nil)
	s.deleteShardWithRetries()
	rpc.GetNode(leader).ExpectDeleteShardRequest(t, shard, 1)
	assert.True(t, s.terminating.Load())
	_, exists, err = metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.False(t, exists)
}

// A shard deletion cancels the current election, whose fences would create the
// shard again, and deletes the copies of the retained and pending-delete data
// servers too: a failure there leaves the copy, and doesn't block the deletion.
func TestControllerDeleteDeletesRetainedAndPendingCopies(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	leader := testDataServer("s1")
	retained := testDataServer("s2")
	pending := testDataServer("s3")
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{shard: {
			Status:                  proto.ShardStatusDeleting,
			Term:                    1,
			Leader:                  leader,
			Ensemble:                []*proto.DataServerIdentity{leader},
			EnsembleChange:          &proto.EnsembleChangeMetadata{From: retained, To: leader},
			PendingDeleteShardNodes: []*proto.DataServerIdentity{pending},
		}},
	}))
	current := &fakeElection{}
	s := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		rpc:             rpc,
		currentElection: current,
		ctx:             t.Context(),
		logger:          slog.Default(),
	}

	rpc.GetNode(leader).DeleteShardResponse(nil)
	rpc.GetNode(retained).DeleteShardResponse(errors.New("unreachable"))
	rpc.GetNode(pending).DeleteShardResponse(nil)
	require.NoError(t, s.deleteShard())

	assert.True(t, current.canceled)
	assert.Nil(t, s.currentElection)
	rpc.GetNode(leader).ExpectDeleteShardRequest(t, shard, 1)
	rpc.GetNode(retained).ExpectDeleteShardRequest(t, shard, 1)
	rpc.GetNode(pending).ExpectDeleteShardRequest(t, shard, 1)
	_, exists, err := metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestControllerDeleteAllowsNilEventListener(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	leader := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, &proto.NamespaceStatus{
		Shards: map[int64]*proto.ShardMetadata{
			shard: &proto.ShardMetadata{
				Status:   proto.ShardStatusDeleting,
				Term:     1,
				Leader:   leader,
				Ensemble: []*proto.DataServerIdentity{leader},
			},
		},
	}))

	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		rpc:           rpc,
		logger:        slog.Default(),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	defer s.ctxCancel()

	done := make(chan struct{})
	go func() {
		s.deleteShardWithRetries()
		close(done)
	}()

	rpc.GetNode(leader).ExpectDeleteShardRequest(t, shard, 1)
	rpc.GetNode(leader).DeleteShardResponse(nil)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deleteShardWithRetries did not complete")
	}
	_, exists, err := metadata.GetShardStatus(constant.DefaultNamespace, shard)
	require.NoError(t, err)
	assert.False(t, exists)
	assert.True(t, s.terminating.Load())
}

// testFeaturesSupplier is a mutable feature.Supplier for
// simulating nodes running different binary versions.
type testFeaturesSupplier struct {
	sync.Mutex
	features map[string][]proto.Feature
}

func newTestFeaturesSupplier() *testFeaturesSupplier {
	return &testFeaturesSupplier{features: make(map[string][]proto.Feature)}
}

func (s *testFeaturesSupplier) set(node *proto.DataServerIdentity, features ...proto.Feature) {
	s.Lock()
	defer s.Unlock()
	s.features[node.GetNameOrDefault()] = features
}

func (s *testFeaturesSupplier) supply(dataServers []*proto.DataServerIdentity) map[string][]proto.Feature {
	s.Lock()
	defer s.Unlock()
	out := make(map[string][]proto.Feature, len(dataServers))
	for _, ds := range dataServers {
		out[ds.GetNameOrDefault()] = s.features[ds.GetNameOrDefault()]
	}
	return out
}

// An ensemble that contains a node not supporting a feature already enabled
// on the shard must not be able to elect a leader: the old node would apply
// entries with different semantics and silently diverge.
func TestNewControllerDoesNotElectEnsembleMissingEnabledFeature(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s3) // old binary: no features supported

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	// s1 reports FEATURE_DB_CHECKSUM as already enabled in its database, but
	// the negotiated set is empty because s3 does not support it. Enqueue the
	// responses for the first attempt and its retry.
	for i := 0; i < 2; i++ {
		rpc.GetNode(s1).NewTermResponseWithFeatures(1, 0, []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}, nil)
		rpc.GetNode(s2).NewTermResponse(1, -1, nil)
		rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	}

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)

	// The election must abort before electing a leader...
	rpc.GetNode(s1).ExpectNoBecomeLeaderRequest(t)
	// ...and keep retrying (loudly) with a new term.
	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 3, nil)

	assert.NotEqual(t, proto.ShardStatusSteadyState, shardStatus(metadata, constant.DefaultNamespace, shard))
	assert.NoError(t, sc.Close())
}

// When the whole ensemble supports the negotiated features, the election pins
// them in the NewTerm options of every member and passes them to the leader.
func TestNewControllerPinsNegotiatedFeatures(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	rpc.GetNode(s1).NewTermResponseWithFeatures(1, 0, checksum, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	assert.NoError(t, sc.Close())
}

// A member whose features are not known yet (it has not completed a handshake
// since the coordinator started, e.g. because it is down) must not block the
// election of a shard that already has features enabled: the election pins
// the enabled features, and the member is checked when it joins the term.
func TestNewControllerPinsEnabledFeaturesWithUnknownMember(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	// s3's features are unknown

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	// s3 is down. The first attempt finds the feature already enabled on the
	// shard, and the second one pins it.
	for i := 0; i < 2; i++ {
		rpc.GetNode(s1).NewTermResponseWithFeatures(1, 0, checksum, nil)
		rpc.GetNode(s2).NewTermResponse(1, -1, nil)
		rpc.GetNode(s3).NewTermResponse(0, 0, errors.New("node not available"))
	}
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 3, 3, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 3, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	assert.NoError(t, sc.Close())
}

// A member counts as not supporting any feature until it completes its
// handshake, which can happen while the election is fencing the ensemble
// (e.g. at coordinator startup). The election must then start over to pin
// the features the whole ensemble supports, instead of leaving them disabled
// until the next election.
func TestNewControllerPinsFeaturesOfHandshakeDuringFencing(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	// s3 completes its handshake right after the election negotiated the
	// features of the new term
	var handshake sync.Once
	supply := func(dataServers []*proto.DataServerIdentity) map[string][]proto.Feature {
		features := supplier.supply(dataServers)
		handshake.Do(func() {
			supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)
		})
		return features
	}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supply, rpc, DefaultPeriodicTasksInterval)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	for i := 0; i < 2; i++ {
		rpc.GetNode(s1).NewTermResponse(1, 0, nil)
		rpc.GetNode(s2).NewTermResponse(1, -1, nil)
		rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	}
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 3, 3, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)
	assert.EqualValues(t, 3, shardTerm(metadata, constant.DefaultNamespace, shard))
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	assert.NoError(t, sc.Close())
}

// A member can reject the NewTerm because it has not completed its handshake
// yet, and complete it only after the rest of the ensemble elected a leader:
// the term was negotiated while its features were unknown, and a new election
// must pin the features that the whole ensemble supports once they are known.
func TestControllerFeaturesDiscoveredPinsFeaturesAfterElection(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	// s3's features are unknown

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(0, 0, constant.ErrNotInitialized)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, nil)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	// s3 completes its handshake. s3 is left without responses from now on,
	// so the retries of the term 2 fence can't rejoin it.
	rpc.GetNode(s1).NewTermResponse(2, 0, nil)
	rpc.GetNode(s2).NewTermResponse(2, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(2, proto.ServingStatus_LEADER, 0, 0, nil)
	supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)
	sc.FeaturesDiscovered(s3)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 3, 3, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
			shardTerm(metadata, constant.DefaultNamespace, shard) == 3
	}, 10*time.Second, 100*time.Millisecond)

	assert.NoError(t, sc.Close())
}

// Discovering the features of a member only starts a new election if the
// whole ensemble then supports more features than the term pinned. The first
// handshake of a data server outside of the ensemble doesn't either, even if
// the ensemble supports more features by then: the members report their own
// features when they change.
func TestControllerFeaturesDiscoveredWithoutNewFeaturesKeepsTerm(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	s4 := &proto.DataServerIdentity{Public: "s4:9091", Internal: "s4:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	// s3's features are unknown

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(0, 0, constant.ErrNotInitialized)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, nil)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	// s3 turns out to run an old binary, which doesn't support any feature
	supplier.set(s3)
	sc.FeaturesDiscovered(s3)
	rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)

	// s3 is upgraded, and s4 completes its first handshake before s3's
	// handshake reports its new features
	supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s4, proto.Feature_FEATURE_DB_CHECKSUM)
	sc.FeaturesDiscovered(s4)
	rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)

	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NoError(t, sc.Close())
}

// Discovering the features of a member doesn't start a new election when the
// term pins them already: e.g. at coordinator startup, when the handshake
// completes before the election negotiates the features of the term.
func TestControllerFeaturesDiscoveredAlreadyPinnedKeepsTerm(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	// s3 completes its handshake while the election is running: the shard
	// controller handles it once the election is done
	sc.FeaturesDiscovered(s3)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(2, proto.ServingStatus_LEADER, 0, 0, checksum)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	// The leader reports the features pinned by its term
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)

	assert.EqualValues(t, 2, shardTerm(metadata, constant.DefaultNamespace, shard))
	assert.NoError(t, sc.Close())
}

// The features of a data server are reported only when they change, so the
// shard controller must not lose the notification while it is busy with an
// election, however many data servers complete their first handshake in the
// meantime (e.g. all of them at coordinator startup).
func TestControllerFeaturesDiscoveredDuringElectionIsNotDropped(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	// s3's features are unknown

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(0, 0, constant.ErrNotInitialized)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, nil)

	// While the election waits for the leader, many other data servers
	// complete their first handshake, and then s3
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, nil)
	for i := range chanBufferSize {
		sc.FeaturesDiscovered(&proto.DataServerIdentity{
			Public:   fmt.Sprintf("other-%d:9091", i),
			Internal: fmt.Sprintf("other-%d:8191", i),
		})
	}
	supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)
	sc.FeaturesDiscovered(s3)

	// s3 is left without responses, so the retries of the term 2 fence can't
	// rejoin it
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(2, proto.ServingStatus_LEADER, 0, 0, nil)
	rpc.GetNode(s1).NewTermResponse(2, 0, nil)
	rpc.GetNode(s2).NewTermResponse(2, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 3, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 3, 3, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
			shardTerm(metadata, constant.DefaultNamespace, shard) == 3
	}, 10*time.Second, 100*time.Millisecond)

	assert.NoError(t, sc.Close())
}

// dataServerEventsRelay relays the events of the data server controllers to
// the shard controller, as the coordinator runtime does.
type dataServerEventsRelay struct {
	sync.RWMutex
	listener controllerapi.DataServerEventListener
}

func (r *dataServerEventsRelay) set(listener controllerapi.DataServerEventListener) {
	r.Lock()
	defer r.Unlock()
	r.listener = listener
}

func (r *dataServerEventsRelay) BecameUnavailable(dataServer *proto.DataServerIdentity) {
	r.RLock()
	defer r.RUnlock()
	if r.listener != nil {
		r.listener.BecameUnavailable(dataServer)
	}
}

func (r *dataServerEventsRelay) MaybeRestarted(dataServer *proto.DataServerIdentity) {
	r.RLock()
	defer r.RUnlock()
	if r.listener != nil {
		r.listener.MaybeRestarted(dataServer)
	}
}

func (r *dataServerEventsRelay) FeaturesDiscovered(dataServer *proto.DataServerIdentity) {
	r.RLock()
	defer r.RUnlock()
	if r.listener != nil {
		r.listener.FeaturesDiscovered(dataServer)
	}
}

// BecameDrained isn't relayed: the data servers of the tests don't drain.
func (*dataServerEventsRelay) BecameDrained(*proto.DataServerIdentity) {}

// A rolling upgrade restarts the followers first and the leader last, with a
// binary that supports a new feature. The restarts of the followers don't
// replace the leader, and the election that replaces the leader runs while it
// is down, with the features of its previous binary. Once the leader is back
// and the whole ensemble supports the new feature, a new term must pin it.
// The data server controllers report the features, as in the coordinator.
func TestControllerFeaturesDiscoveredPinsNewFeaturesOfRollingUpgrade(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	ensemble := []*proto.DataServerIdentity{s1, s2, s3}

	previous := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}
	upgraded := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_ORDERED_WRITES}

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	relay := &dataServerEventsRelay{}
	dataServers := make(map[string]dataservercontroller.Controller, len(ensemble))
	for _, dataServer := range ensemble {
		rpc.GetNode(dataServer).SetNodeFeatures(previous)
		dataServers[dataServer.GetNameOrDefault()] = dataservercontroller.NewController(context.Background(),
			&proto.DataServer{Identity: dataServer}, metadata, rpctest.NewShardAssignmentsProvider(), relay, rpc, "test-instance",
			oxiatime.SlowInitialInterval, health.DefaultCheckPolicy)
	}
	defer func() {
		for _, dataServer := range dataServers {
			assert.NoError(t, dataServer.Close())
		}
	}()
	// The health watch of a data server controller discards a report as
	// stale if its ping loop changed the status while the watch waited for
	// it: the data server reports its health until the controller acts on it.
	setHealth := func(dataServer *proto.DataServerIdentity, servingStatus grpc_health_v1.HealthCheckResponse_ServingStatus,
		available bool) {
		t.Helper()
		require.Eventually(t, func() bool {
			rpc.GetNode(dataServer).HealthClient.SetStatus(servingStatus)
			return dataServers[dataServer.GetNameOrDefault()].GetStatus().IsAvailable() == available
		}, 10*time.Second, 100*time.Millisecond)
	}
	for _, dataServer := range ensemble {
		setHealth(dataServer, grpc_health_v1.HealthCheckResponse_SERVING, true)
	}
	supply := func(servers []*proto.DataServerIdentity) map[string][]proto.Feature {
		features := make(map[string][]proto.Feature, len(servers))
		for _, server := range servers {
			features[server.GetNameOrDefault()] = dataServers[server.GetNameOrDefault()].GetFeatures()
		}
		return features
	}
	stop := func(dataServer *proto.DataServerIdentity) {
		t.Helper()
		setHealth(dataServer, grpc_health_v1.HealthCheckResponse_NOT_SERVING, false)
	}
	startUpgraded := func(dataServer *proto.DataServerIdentity) {
		t.Helper()
		rpc.GetNode(dataServer).SetNodeFeatures(upgraded)
		setHealth(dataServer, grpc_health_v1.HealthCheckResponse_SERVING, true)
	}

	steadyInTerm := func(term int64) {
		t.Helper()
		require.Eventually(t, func() bool {
			return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
				shardTerm(metadata, constant.DefaultNamespace, shard) == term
		}, 10*time.Second, 100*time.Millisecond)
	}

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: ensemble,
	}, supply, rpc, DefaultPeriodicTasksInterval)
	defer func() {
		assert.NoError(t, sc.Close())
	}()
	relay.set(sc)

	for _, dataServer := range ensemble {
		rpc.GetNode(dataServer).ExpectNewTermRequestWithFeatures(t, shard, 2, previous)
	}
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, previous)
	steadyInTerm(2)

	// The followers restart first, while the leader runs the previous binary
	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(2, proto.ServingStatus_LEADER, 0, 0, previous)
	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(2, proto.ServingStatus_LEADER, 0, 0, previous)
	stop(s2)
	startUpgraded(s2)
	stop(s3)
	startUpgraded(s3)
	rpc.GetNode(s2).ExpectNoMoreNewTermRequest(t)

	// The leader restarts last: the election that replaces it can only
	// negotiate the features of its previous binary
	rpc.GetNode(s1).NewTermResponse(0, 0, errors.New("data server is down"))
	rpc.GetNode(s2).NewTermResponse(2, 0, nil)
	rpc.GetNode(s3).NewTermResponse(2, -1, nil)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)
	stop(s1)

	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 3, previous)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 3, previous)
	rpc.GetNode(s2).ExpectBecomeLeaderRequestWithFeatures(t, shard, 3, 3, previous)
	steadyInTerm(3)

	// s1 is left without responses from now on, so the retries of the term 3
	// fence can't rejoin it
	rpc.GetNode(s2).NewTermResponse(3, 0, nil)
	rpc.GetNode(s3).NewTermResponse(3, -1, nil)
	rpc.GetNode(s2).BecomeLeaderResponse(nil)
	rpc.GetNode(s2).GetStatusResponseWithTermFeatures(3, proto.ServingStatus_LEADER, 0, 0, previous)
	startUpgraded(s1)

	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 4, upgraded)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 4, upgraded)
	rpc.GetNode(s2).ExpectBecomeLeaderRequestWithFeatures(t, shard, 4, 3, upgraded)
	steadyInTerm(4)
}

// newRestartedTestController creates the shard controller of a restarted
// coordinator, which keeps the leader of a shard in steady state after
// verifying the ensemble, without negotiating the features of its term.
func newRestartedTestController(t *testing.T, metadata coordmetadata.Metadata, shard int64,
	ensemble []*proto.DataServerIdentity, supplier *testFeaturesSupplier, rpc *rpctest.RpcProvider,
	periodicTasksInterval time.Duration) Controller {
	t.Helper()

	for i, dataServer := range ensemble {
		status := proto.ServingStatus_FOLLOWER
		if i == 0 {
			status = proto.ServingStatus_LEADER
		}
		rpc.GetNode(dataServer).GetStatusResponse(3, status, 10, 10)
	}
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             3,
		Leader:           ensemble[0],
		Ensemble:         ensemble,
	}, supplier.supply, rpc, periodicTasksInterval)
	for _, dataServer := range ensemble {
		rpc.GetNode(dataServer).ExpectGetStatusRequest(t, shard)
	}
	return sc
}

// The features of the members can change while the coordinator is down, e.g.
// in a rolling upgrade. The restarted coordinator keeps the leader of the
// shard, whose term it didn't negotiate: once the first handshakes make the
// features of the whole ensemble known, the leader reports the ones pinned by
// its term, and a new term must pin the ones that the ensemble supports.
func TestControllerFeaturesDiscoveredPinsFeaturesOfEnsembleUpgradedWhileCoordinatorDown(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	ensemble := []*proto.DataServerIdentity{s1, s2, s3}

	previous := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}
	upgraded := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_ORDERED_WRITES}

	// The features are unknown until the first handshakes
	supplier := newTestFeaturesSupplier()
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newRestartedTestController(t, metadata, shard, ensemble, supplier, rpc, DefaultPeriodicTasksInterval)

	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(3, proto.ServingStatus_LEADER, 10, 10, previous)
	rpc.GetNode(s1).NewTermResponse(3, 10, nil)
	rpc.GetNode(s2).NewTermResponse(3, 9, nil)
	rpc.GetNode(s3).NewTermResponse(3, 9, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	for _, dataServer := range ensemble {
		supplier.set(dataServer, upgraded...)
		sc.FeaturesDiscovered(dataServer)
	}

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	for _, dataServer := range ensemble {
		rpc.GetNode(dataServer).ExpectNewTermRequestWithFeatures(t, shard, 4, upgraded)
	}
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 4, 3, upgraded)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
			shardTerm(metadata, constant.DefaultNamespace, shard) == 4
	}, 10*time.Second, 100*time.Millisecond)
	assertShardLeader(t, metadata, constant.DefaultNamespace, shard, s1)

	assert.NoError(t, sc.Close())
}

// After a restart of the coordinator, the first handshakes of the members
// don't start a new election when the term of the leader pins the features
// that the ensemble supports already, or when the leader runs a binary that
// predates the report of the features pinned by its term: the election that
// replaces it when it restarts with a newer binary negotiates them.
func TestControllerFeaturesDiscoveredAfterRestartKeepsTerm(t *testing.T) {
	upgraded := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_ORDERED_WRITES}

	for _, tt := range []struct {
		name         string
		leaderStatus func(leader *rpctest.PerNodeChannels)
	}{{
		name: "term pins the features",
		leaderStatus: func(leader *rpctest.PerNodeChannels) {
			leader.GetStatusResponseWithTermFeatures(3, proto.ServingStatus_LEADER, 10, 10, upgraded)
		},
	}, {
		name: "leader predates the report",
		leaderStatus: func(leader *rpctest.PerNodeChannels) {
			leader.GetStatusResponse(3, proto.ServingStatus_LEADER, 10, 10)
		},
	}} {
		t.Run(tt.name, func(t *testing.T) {
			var shard int64 = 5
			rpc := rpctest.NewRpcProvider()

			s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
			s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
			s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
			ensemble := []*proto.DataServerIdentity{s1, s2, s3}

			supplier := newTestFeaturesSupplier()
			metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
			sc := newRestartedTestController(t, metadata, shard, ensemble, supplier, rpc, DefaultPeriodicTasksInterval)

			tt.leaderStatus(rpc.GetNode(s1))
			for _, dataServer := range ensemble {
				supplier.set(dataServer, upgraded...)
				sc.FeaturesDiscovered(dataServer)
			}

			rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
			rpc.GetNode(s1).ExpectNoMoreNewTermRequest(t)
			assert.EqualValues(t, 3, shardTerm(metadata, constant.DefaultNamespace, shard))

			assert.NoError(t, sc.Close())
		})
	}
}

// The periodic tasks retry the check of the features pinned by the term when
// it can't complete, e.g. because the leader couldn't report them for a
// moment.
func TestControllerHandlePeriodicTasksRetriesTermFeaturesCheck(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}
	ensemble := []*proto.DataServerIdentity{s1, s2, s3}

	previous := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}
	upgraded := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_ORDERED_WRITES}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, upgraded...)
	supplier.set(s2, upgraded...)
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})
	sc := newRestartedTestController(t, metadata, shard, ensemble, supplier, rpc, 200*time.Millisecond)

	rpc.GetNode(s1).EnqueueGetStatusError(errors.New("leader unreachable"))
	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(3, proto.ServingStatus_LEADER, 10, 10, previous)
	rpc.GetNode(s1).NewTermResponse(3, 10, nil)
	rpc.GetNode(s2).NewTermResponse(3, 9, nil)
	rpc.GetNode(s3).NewTermResponse(3, 9, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)

	// The last member completes its first handshake
	supplier.set(s3, upgraded...)
	sc.FeaturesDiscovered(s3)

	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	for _, dataServer := range ensemble {
		rpc.GetNode(dataServer).ExpectNewTermRequestWithFeatures(t, shard, 4, upgraded)
	}
	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 4, 3, upgraded)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState &&
			shardTerm(metadata, constant.DefaultNamespace, shard) == 4
	}, 10*time.Second, 100*time.Millisecond)

	assert.NoError(t, sc.Close())
}

// A follower that failed the election fence rejoins later through
// AddFollower: the coordinator must report the joiner's supported features so
// the leader can validate them.
func TestNewControllerReportsFeaturesOfRejoiningFollower(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()

	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s2 := &proto.DataServerIdentity{Public: "s2:9091", Internal: "s2:8191"}
	s3 := &proto.DataServerIdentity{Public: "s3:9091", Internal: "s3:8191"}

	supplier := newTestFeaturesSupplier()
	supplier.set(s1, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s2, proto.Feature_FEATURE_DB_CHECKSUM)
	supplier.set(s3, proto.Feature_FEATURE_DB_CHECKSUM)

	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""), &proto.ClusterConfiguration{})

	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusUnknown,
		Term:     1,
		Leader:   nil,
		Ensemble: []*proto.DataServerIdentity{s1, s2, s3},
	}, supplier.supply, rpc, DefaultPeriodicTasksInterval)

	checksum := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}

	// s3 fails the initial fence and rejoins through the retry path.
	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s2).NewTermResponse(1, -1, nil)
	rpc.GetNode(s3).NewTermResponse(0, 0, errors.New("node not available"))
	rpc.GetNode(s3).NewTermResponse(1, -1, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).AddFollowerResponse(nil)

	rpc.GetNode(s1).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s2).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)

	rpc.GetNode(s1).ExpectBecomeLeaderRequestWithFeatures(t, shard, 2, 3, checksum)

	// Rejoin: NewTerm to s3 pins the same feature set, and the AddFollower
	// to the leader carries s3's supported features.
	rpc.GetNode(s3).ExpectNewTermRequestWithFeatures(t, shard, 2, checksum)
	rpc.GetNode(s1).ExpectAddFollowerRequestWithFeatures(t, shard, 2, checksum)

	assert.Eventually(t, func() bool {
		return shardStatus(metadata, constant.DefaultNamespace, shard) == proto.ShardStatusSteadyState
	}, 10*time.Second, 100*time.Millisecond)

	assert.NoError(t, sc.Close())
}

// The notifications that reach a closed shard controller are dropped, and the
// actions are failed, instead of being queued for an event loop that is gone.
func TestControllerNotificationsAfterCloseAreDropped(t *testing.T) {
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s := &controller{
		shard:                 5,
		electionOp:            make(chan *action.ElectionAction, chanBufferSize),
		dataServerFailureOp:   make(chan *proto.DataServerIdentity, chanBufferSize),
		discoveredDataServers: make(map[string]*proto.DataServerIdentity),
		featuresDiscoveredOp:  make(chan any, 1),
		restartedDataServers:  make(map[string]*proto.DataServerIdentity),
		dataServerRestartedOp: make(chan any, 1),
		logger:                slog.Default(),
	}
	s.terminating.Store(true)

	s.BecameUnavailable(s1)
	s.FeaturesDiscovered(s1)
	s.MaybeRestarted(s1)
	electionAction := action.NewElectionAction(5)
	s.Dispatch(electionAction)

	_, err := requireElectionCompleted(t, electionAction)
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.Empty(t, s.electionOp)
	assert.Empty(t, s.dataServerFailureOp)
	assert.Empty(t, s.featuresDiscoveredOp)
	assert.Empty(t, s.discoveredDataServers)
	assert.Empty(t, s.dataServerRestartedOp)
	assert.Empty(t, s.restartedDataServers)
}

func TestControllerBecameUnavailableDiscardsWhenQueueIsFull(t *testing.T) {
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	s := &controller{
		shard:               5,
		dataServerFailureOp: make(chan *proto.DataServerIdentity, chanBufferSize),
		logger:              slog.Default(),
	}
	for range chanBufferSize {
		s.dataServerFailureOp <- s1
	}

	done := make(chan struct{})
	go func() {
		s.BecameUnavailable(s1)
		close(done)
	}()
	requireClosed(t, done, "BecameUnavailable on a full queue")
	assert.Len(t, s.dataServerFailureOp, chanBufferSize)
}

// A drained data server is in no ensemble: the shard controller queues nothing.
func TestControllerBecameDrainedQueuesNothing(t *testing.T) {
	s := &controller{
		shard:                5,
		electionOp:           make(chan *action.ElectionAction, chanBufferSize),
		dataServerFailureOp:  make(chan *proto.DataServerIdentity, chanBufferSize),
		featuresDiscoveredOp: make(chan any, 1),
		logger:               slog.Default(),
	}

	s.BecameDrained(&proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"})
	assert.Empty(t, s.electionOp)
	assert.Empty(t, s.dataServerFailureOp)
	assert.Empty(t, s.featuresDiscoveredOp)
}

func TestControllerDispatchPanicsOnUnknownAction(t *testing.T) {
	s := &controller{shard: 5, logger: slog.Default()}
	assert.PanicsWithValue(t, "unknown action type: *shard.unknownAction", func() {
		s.Dispatch(&unknownAction{})
	})
}

// A change of the ensemble that can't be queued because the shard controller
// is closing fails, instead of blocking its caller.
func TestControllerDispatchChangeEnsembleFailsWhenClosing(t *testing.T) {
	s := &controller{
		shard:            5,
		changeEnsembleOp: make(chan *action.ChangeEnsembleAction),
		logger:           slog.Default(),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	s.ctxCancel()

	changeEnsemble := action.NewChangeEnsembleAction(5, testDataServer("s1"), testDataServer("s2"))
	s.Dispatch(changeEnsemble)
	_, err := changeEnsemble.Wait(context.Background())
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
}

// A shard controller that starts on a shard being deleted, e.g. after a
// coordinator restart, resumes the deletion.
func TestNewControllerDeletesShardBeingDeleted(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})

	rpc.GetNode(s1).DeleteShardResponse(nil)
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusDeleting,
		Term:     3,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	t.Cleanup(func() {
		assert.NoError(t, sc.Close())
	})

	rpc.GetNode(s1).ExpectDeleteShardRequest(t, shard, 3)
	assert.Eventually(t, func() bool {
		_, exists := testShardMetadata(metadata, constant.DefaultNamespace, shard)
		return !exists
	}, 10*time.Second, 10*time.Millisecond)
}

// A child of a split waits for the split to complete through failed loads of
// its status, and while its status is not stored yet.
func TestControllerWaitForSplitCompleteRetriesShardStatusLoad(t *testing.T) {
	var shard int64 = 5
	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		logger:        slog.Default(),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())
	defer s.ctxCancel()

	done := make(chan struct{})
	go func() {
		s.waitForSplitComplete()
		close(done)
	}()

	// The first load fails, the next ones find no status
	require.Eventually(t, func() bool { return metadata.failures.Load() < 0 }, 10*time.Second, 10*time.Millisecond)
	select {
	case <-done:
		require.FailNow(t, "the split is not complete")
	default:
	}

	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Ensemble: []*proto.DataServerIdentity{testDataServer("s1")},
	})
	requireClosed(t, done, "waitForSplitComplete to return")
}

// The abort of a split deletes the child shards, then closes their controllers.
// A controller that only starts in between, or that is still waiting for the
// split, stops without entering its event loop, whose handlers need the shard.
func TestControllerRunStopsWhenSplitIsAborted(t *testing.T) {
	var shard int64 = 5
	for name, shardMetadata := range map[string]*proto.ShardMetadata{
		"before the start": nil,
		"during the split": {Split: &proto.SplitMetadata{ParentShardId: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			metadata := newTestMetadata(t,
				memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
				&proto.ClusterConfiguration{})
			if shardMetadata != nil {
				storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, shardMetadata)
			}
			s := &controller{
				namespace:     constant.DefaultNamespace,
				shard:         shard,
				metadataStore: metadata,
				logger:        slog.Default(),
			}
			s.ctx, s.ctxCancel = context.WithCancel(context.Background())
			s.ctxCancel()

			// The backoff is reset right before the event loop
			bo := &recordingBackOff{}
			assert.NotPanics(t, func() { assert.NoError(t, s.run(bo)) })
			assert.False(t, bo.reset, "the controller entered its event loop")
		})
	}
}

// The features of a data server are notified once: if the shard status
// can't be loaded to check them, they are sent to the event loop again.
func TestControllerHandleDataServerRestartedRetriesShardStatusLoadError(t *testing.T) {
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)
	s := &controller{
		namespace:             constant.DefaultNamespace,
		shard:                 5,
		metadataStore:         metadata,
		restartedDataServers:  map[string]*proto.DataServerIdentity{s1.GetNameOrDefault(): s1},
		dataServerRestartedOp: make(chan any, 1),
		logger:                slog.Default(),
	}

	s.handleDataServerRestartedWithRetries()

	select {
	case <-s.dataServerRestartedOp:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the restarts were not sent again")
	}
	s.restartedDataServersMu.Lock()
	defer s.restartedDataServersMu.Unlock()
	assert.Contains(t, s.restartedDataServers, s1.GetNameOrDefault())
}

func TestControllerHandleFeaturesDiscoveredRetriesShardStatusLoadError(t *testing.T) {
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)
	s := &controller{
		namespace:             constant.DefaultNamespace,
		shard:                 5,
		metadataStore:         metadata,
		discoveredDataServers: map[string]*proto.DataServerIdentity{s1.GetNameOrDefault(): s1},
		featuresDiscoveredOp:  make(chan any, 1),
		logger:                slog.Default(),
	}

	s.handleFeaturesDiscoveredWithRetries()

	select {
	case <-s.featuresDiscoveredOp:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the discovered features were not sent again")
	}
	s.discoveredDataServersMu.Lock()
	defer s.discoveredDataServersMu.Unlock()
	assert.Contains(t, s.discoveredDataServers, s1.GetNameOrDefault())
	assert.False(t, s.termFeaturesCheckPending)
}

// The features pinned by the term are checked only once the shard is in
// steady state, and not being split: until then, the check stays pending.
func TestControllerCheckTermFeaturesWaitsForSteadyState(t *testing.T) {
	s1 := testDataServer("s1")
	negotiated := false
	s := &controller{
		shard: 5,
		featureSupplier: func([]*proto.DataServerIdentity) map[string][]proto.Feature {
			negotiated = true
			return nil
		},
		logger:                   slog.Default(),
		termFeaturesCheckPending: true,
	}

	s.checkTermFeatures(&proto.ShardMetadata{
		Status:   proto.ShardStatusElection,
		Ensemble: []*proto.DataServerIdentity{s1},
	})
	assert.True(t, s.termFeaturesCheckPending)

	s.checkTermFeatures(&proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1},
		Split:    &proto.SplitMetadata{ChildShardIds: []int64{6, 7}},
	})
	assert.True(t, s.termFeaturesCheckPending)
	assert.False(t, negotiated)
}

// The features pinned by the term are read from its leader only while it
// still leads the term.
func TestControllerTermFeaturesRejectsLeaderOfOtherTerm(t *testing.T) {
	s1 := testDataServer("s1")
	rpc := rpctest.NewRpcProvider()
	s := &controller{
		shard:  5,
		rpc:    rpc,
		ctx:    t.Context(),
		logger: slog.Default(),
	}
	shardMeta := &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     2,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1},
	}

	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(3, proto.ServingStatus_LEADER, 0, 0, nil)
	_, err := s.termFeatures(shardMeta)
	assert.ErrorContains(t, err, "the leader is in term 3")

	rpc.GetNode(s1).GetStatusResponseWithTermFeatures(2, proto.ServingStatus_FOLLOWER, 0, 0, nil)
	_, err = s.termFeatures(shardMeta)
	assert.ErrorContains(t, err, "with status FOLLOWER")
}

// The current ensemble of a shard is kept only if the leader and the
// followers serve the shard as such.
func TestControllerVerifyCurrentEnsembleRejectsUnexpectedServingStatus(t *testing.T) {
	s1 := testDataServer("s1")
	s2 := testDataServer("s2")
	shardMeta := &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     2,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1, s2},
	}

	for _, test := range []struct {
		name           string
		leaderStatus   proto.ServingStatus
		followerStatus proto.ServingStatus
		verified       bool
	}{
		{name: "expected", leaderStatus: proto.ServingStatus_LEADER, followerStatus: proto.ServingStatus_FOLLOWER, verified: true},
		{name: "leader not leading", leaderStatus: proto.ServingStatus_FOLLOWER, followerStatus: proto.ServingStatus_FOLLOWER},
		{name: "follower not following", leaderStatus: proto.ServingStatus_LEADER, followerStatus: proto.ServingStatus_FENCED},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpc := rpctest.NewRpcProvider()
			s := &controller{shard: 5, rpc: rpc, ctx: t.Context(), logger: slog.Default()}
			rpc.GetNode(s1).GetStatusResponse(2, test.leaderStatus, 0, 0)
			rpc.GetNode(s2).GetStatusResponse(2, test.followerStatus, 0, 0)

			assert.Equal(t, test.verified, s.verifyCurrentEnsemble(shardMeta))
		})
	}
}

func TestControllerDeleteShardReturnsShardStatusLoadError(t *testing.T) {
	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         5,
		metadataStore: metadata,
		rpc:           rpctest.NewRpcProvider(),
		ctx:           t.Context(),
		logger:        slog.Default(),
	}

	assert.ErrorContains(t, s.deleteShard(), "status unavailable")
	assert.False(t, s.terminating.Load())
}

// The actions still queued when the shard controller closes are failed, so
// that their callers don't wait for them forever.
func TestControllerCloseFailsQueuedActions(t *testing.T) {
	var shard int64 = 5
	s := &controller{
		shard:                shard,
		electionOp:           make(chan *action.ElectionAction, chanBufferSize),
		deleteOp:             make(chan any, chanBufferSize),
		dataServerFailureOp:  make(chan *proto.DataServerIdentity, chanBufferSize),
		changeEnsembleOp:     make(chan *action.ChangeEnsembleAction, chanBufferSize),
		featuresDiscoveredOp: make(chan any, 1),
		logger:               slog.Default(),
		termGauge: metric.NewGauge("oxia_coordinator_term", "The term of the shard", "count",
			metric.LabelsForShard(constant.DefaultNamespace, shard), func() int64 { return 0 }),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())

	electionAction := action.NewElectionAction(shard)
	changeEnsemble := action.NewChangeEnsembleAction(shard, testDataServer("s1"), testDataServer("s2"))
	s.electionOp <- electionAction
	s.changeEnsembleOp <- changeEnsemble
	s.deleteOp <- nil
	s.dataServerFailureOp <- testDataServer("s1")
	s.featuresDiscoveredOp <- nil

	assert.NoError(t, s.Close())

	_, err := requireElectionCompleted(t, electionAction)
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	_, err = changeEnsemble.Wait(context.Background())
	assert.ErrorIs(t, err, constant.ErrResourceUnavailable)
	assert.Empty(t, s.deleteOp)
	assert.Empty(t, s.dataServerFailureOp)
	assert.Empty(t, s.featuresDiscoveredOp)
}

// A change of the ensemble fails fast when the shard status can't be loaded:
// its caller retries it.
func TestControllerOnChangeEnsembleReturnsShardStatusLoadError(t *testing.T) {
	metadata := &shardStatusFailingMetadata{
		Metadata: newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
			&proto.ClusterConfiguration{}),
	}
	metadata.failures.Store(1)
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         5,
		metadataStore: metadata,
		logger:        slog.Default(),
	}

	changeEnsemble := action.NewChangeEnsembleAction(5, testDataServer("s1"), testDataServer("s2"))
	s.onChangeEnsemble(changeEnsemble)
	_, err := changeEnsemble.Wait(context.Background())
	assert.ErrorContains(t, err, "status unavailable")
	assert.Nil(t, s.currentElection)
}

func TestControllerRefreshSkipsTerminatedController(t *testing.T) {
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         5,
		metadataStore: &hookedMetadata{},
		electionOp:    make(chan *action.ElectionAction, chanBufferSize),
		logger:        slog.Default(),
	}
	s.terminating.Store(true)

	s.Refresh()
	assert.Empty(t, s.electionOp)
}

// The configuration can change after the abort of a split deleted a child shard,
// and before its controller is closed.
func TestControllerRefreshSkipsDeletedShard(t *testing.T) {
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         5,
		metadataStore: metadata,
		electionOp:    make(chan *action.ElectionAction, chanBufferSize),
		logger:        slog.Default(),
	}

	assert.NotPanics(t, s.Refresh)
	assert.Empty(t, s.electionOp)
}

// A refresh that can't load the shard status or the data servers doesn't
// start an election: the next refresh checks the addresses again.
func TestControllerRefreshSkipsMetadataLoadError(t *testing.T) {
	var shard int64 = 5
	serverName := "s1"
	oldIdentity := &proto.DataServerIdentity{Name: &serverName, Public: "old-public:9091", Internal: "old-internal:8191"}
	newIdentity := &proto.DataServerIdentity{Name: &serverName, Public: "new-public:9091", Internal: "new-internal:8191"}
	base := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	require.NoError(t, base.CreateDataServer(&proto.DataServer{Identity: newIdentity}))
	storeTestShardMetadata(t, base, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Leader:   oldIdentity,
		Ensemble: []*proto.DataServerIdentity{oldIdentity},
	})

	statusFailing := &shardStatusFailingMetadata{Metadata: base}
	statusFailing.failures.Store(1)
	for name, metadata := range map[string]coordmetadata.Metadata{
		"shard status": statusFailing,
		"data server": &hookedMetadata{
			Metadata: base,
			getDataServer: func(string) (commonobject.Borrowed[*proto.DataServer], bool, error) {
				return commonobject.Borrowed[*proto.DataServer]{}, false, errors.New("config unavailable")
			},
		},
		"data server status": &hookedMetadata{
			Metadata: base,
			getDataServerStatus: func(string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error) {
				return commonobject.Borrowed[*proto.DataServerStatus]{}, false, errors.New("status unavailable")
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := &controller{
				namespace:     constant.DefaultNamespace,
				shard:         shard,
				metadataStore: metadata,
				electionOp:    make(chan *action.ElectionAction, chanBufferSize),
				logger:        slog.Default(),
			}
			s.Refresh()
			assert.Empty(t, s.electionOp)
		})
	}

	// Once the metadata loads, the changed address starts an election
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: base,
		electionOp:    make(chan *action.ElectionAction, chanBufferSize),
		logger:        slog.Default(),
	}
	s.Refresh()
	assert.Len(t, s.electionOp, 1)
}

// A data server that left keeps the addresses it drains from, also when the
// configuration has it again at other ones: no election moves it there.
func TestControllerRefreshKeepsAddressesOfLeftDataServer(t *testing.T) {
	var shard int64 = 5
	serverName := "s1"
	oldIdentity := &proto.DataServerIdentity{Name: &serverName, Public: "old-public:9091", Internal: "old-internal:8191"}
	newIdentity := &proto.DataServerIdentity{Name: &serverName, Public: "new-public:9091", Internal: "new-internal:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{Servers: []*proto.DataServerIdentity{newIdentity}})
	require.NoError(t, metadata.PatchDataServerStatus(serverName, func(status *proto.DataServerStatus) (bool, error) {
		status.State = proto.DataServerState_DATA_SERVER_STATE_DRAINING
		return true, nil
	}))
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Leader:   oldIdentity,
		Ensemble: []*proto.DataServerIdentity{oldIdentity},
	})
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		electionOp:    make(chan *action.ElectionAction, chanBufferSize),
		logger:        slog.Default(),
	}

	s.Refresh()
	assert.Empty(t, s.electionOp)
}

// A shard deleted while its controller terminates is not refreshed.
// The pending deletions of a shard that was removed meanwhile, e.g. by a
// namespace deletion, don't bring it back.
func TestControllerHandlePendingDeleteShardKeepsRemovedShard(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := testDataServer("s1")
	removed := testDataServer("removed")
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard+1, namespaceConfig, &proto.ShardMetadata{
		Status:   proto.ShardStatusSteadyState,
		Term:     1,
		Leader:   s1,
		Ensemble: []*proto.DataServerIdentity{s1},
	})
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		rpc:           rpc,
		ctx:           t.Context(),
		logger:        slog.Default(),
	}

	rpc.GetNode(removed).DeleteShardResponse(nil)
	require.NoError(t, s.handlePendingDeleteShard(&proto.ShardMetadata{
		Status:                  proto.ShardStatusSteadyState,
		Term:                    2,
		Leader:                  s1,
		Ensemble:                []*proto.DataServerIdentity{s1},
		PendingDeleteShardNodes: []*proto.DataServerIdentity{removed},
	}))

	rpc.GetNode(removed).ExpectDeleteShardRequest(t, shard, 2)
	_, exists := testShardMetadata(metadata, constant.DefaultNamespace, shard)
	assert.False(t, exists)
}

// A removed data server that fails to delete the shard, e.g. a dead one that was
// replaced, stays pending, and the others are deleted and dropped.
func TestControllerHandlePendingDeleteShardDeletesPastAFailedDataServer(t *testing.T) {
	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := testDataServer("s1")
	dead := testDataServer("dead")
	removed := testDataServer("removed")
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	shardMeta := &proto.ShardMetadata{
		Status:                  proto.ShardStatusSteadyState,
		Term:                    1,
		Leader:                  s1,
		Ensemble:                []*proto.DataServerIdentity{s1},
		PendingDeleteShardNodes: []*proto.DataServerIdentity{dead, removed},
	}
	storeTestShardMetadata(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, shardMeta)
	s := &controller{
		namespace:     constant.DefaultNamespace,
		shard:         shard,
		metadataStore: metadata,
		rpc:           rpc,
		ctx:           t.Context(),
		logger:        slog.Default(),
	}

	rpc.GetNode(dead).DeleteShardResponse(errors.New("unreachable"))
	rpc.GetNode(removed).DeleteShardResponse(nil)
	err := s.handlePendingDeleteShard(shardMeta)
	assert.ErrorContains(t, err, "unreachable")

	rpc.GetNode(dead).ExpectDeleteShardRequest(t, shard, 1)
	rpc.GetNode(removed).ExpectDeleteShardRequest(t, shard, 1)
	stored, exists := testShardMetadata(metadata, constant.DefaultNamespace, shard)
	require.True(t, exists)
	assertShardEnsemble(t, stored.PendingDeleteShardNodes, dead)
}

// The term gauge of a shard reports the term of its last leader election, and
// -1 until the shard controller runs one.
func TestNewControllerReportsTermGauge(t *testing.T) {
	previous := metric.GetMeter()
	reader := sdkmetric.NewManualReader()
	metric.SetMeter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	defer metric.SetMeter(previous)
	readTerm := func() int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		for _, scope := range rm.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != "oxia_coordinator_term" {
					continue
				}
				gauge, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok, "unexpected data: %#v", m.Data)
				require.Len(t, gauge.DataPoints, 1)
				return gauge.DataPoints[0].Value
			}
		}
		require.FailNow(t, "the term gauge was not reported")
		return 0
	}

	var shard int64 = 5
	rpc := rpctest.NewRpcProvider()
	s1 := &proto.DataServerIdentity{Public: "s1:9091", Internal: "s1:8191"}
	metadata := newTestMetadata(t, memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, ""),
		&proto.ClusterConfiguration{})
	sc := newTestController(t, metadata, constant.DefaultNamespace, shard, namespaceConfig, &proto.ShardMetadata{
		Status:           proto.ShardStatusSteadyState,
		EnsembleCaughtUp: true,
		Term:             1,
		Leader:           s1,
		Ensemble:         []*proto.DataServerIdentity{s1},
	}, feature.NoOpSupplier, rpc, DefaultPeriodicTasksInterval)
	t.Cleanup(func() {
		assert.NoError(t, sc.Close())
	})

	// The controller verifies the stored leader before electing one
	rpc.GetNode(s1).ExpectGetStatusRequest(t, shard)
	assert.EqualValues(t, 1, readTerm())

	rpc.GetNode(s1).NewTermResponse(1, 0, nil)
	rpc.GetNode(s1).BecomeLeaderResponse(nil)
	rpc.GetNode(s1).GetStatusResponse(1, proto.ServingStatus_FOLLOWER, 0, 0)
	rpc.GetNode(s1).ExpectBecomeLeaderRequest(t, shard, 2, 1)
	assert.Eventually(t, func() bool {
		return readTerm() == 2
	}, 10*time.Second, 10*time.Millisecond)

	// The term of a deleted shard is unknown
	require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, shard))
	assert.EqualValues(t, -1, readTerm())
}

// unknownAction is an action that the shard controller doesn't handle.
type unknownAction struct{}

func (*unknownAction) GetShard() int64 { return 5 }

func (*unknownAction) Done(any) {}

func (*unknownAction) Error(error) {}

func (*unknownAction) Wait(context.Context) (any, error) { return nil, errors.New("unknown action") }

// startElection starts a leader election of the shard, as its shard
// controller does, and returns the elected leader once the election ends.
func startElection(t *testing.T, metadata coordmetadata.Metadata, rpc coordrpc.ControllerRPCProvider, shard int64) <-chan *proto.DataServerIdentity {
	t.Helper()
	labels := metric.LabelsForShard(constant.DefaultNamespace, shard)
	s := &controller{
		namespace:       constant.DefaultNamespace,
		shard:           shard,
		metadataStore:   metadata,
		featureSupplier: feature.NoOpSupplier,
		rpc:             rpc,
		logger:          slog.Default(),
		leaderElectionLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_leader_election_latency",
			"The time it takes to elect a leader for the shard", labels),
		failedLeaderElectionsCounter: metric.NewCounter("oxia_coordinator_leader_election_failed",
			"The number of failed leader elections", "count", labels),
		newTermQuorumLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_new_term_quorum_latency",
			"The time it takes to take the ensemble of data servers to a new term", labels),
		becomeLeaderLatencyHistogram: metric.NewLatencyHistogram("oxia_coordinator_become_leader_latency",
			"The time it takes for the new elected leader to start", labels),
	}
	s.ctx, s.ctxCancel = context.WithCancel(context.Background())

	shardMeta, _ := testShardMetadata(metadata, constant.DefaultNamespace, shard)
	elected := make(chan *proto.DataServerIdentity, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		leader, _ := s.electLeader(shardMeta, nil, "")
		elected <- leader
	}()
	t.Cleanup(func() {
		s.ctxCancel()
		<-done
		s.currentElection.Cancel()
	})
	return elected
}

// requireElectionEnded waits for the election to end, and returns the leader
// it elected.
func requireElectionEnded(t *testing.T, elected <-chan *proto.DataServerIdentity) *proto.DataServerIdentity {
	t.Helper()
	select {
	case leader := <-elected:
		return leader
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the election did not end in time")
		return nil
	}
}

// electParentLeader completes an election of the parent shard of
// setupSplitTest that is fencing its ensemble: ps2 has the highest entry, and
// becomes the leader.
func electParentLeader(t *testing.T, rpc *rpctest.RpcProvider, elected <-chan *proto.DataServerIdentity) {
	t.Helper()
	rpc.GetNode(ps1).NewTermResponse(5, 100, nil)
	rpc.GetNode(ps2).NewTermResponse(5, 105, nil)
	rpc.GetNode(ps3).NewTermResponse(5, 100, nil)
	rpc.GetNode(ps2).BecomeLeaderResponse(nil)
	assert.Equal(t, ps2.GetPublic(), requireElectionEnded(t, elected).GetPublic())
}

// expectParentFenced waits for the election to fence each member of the
// parent's ensemble at the term.
func expectParentFenced(t *testing.T, rpc *rpctest.RpcProvider, term int64) {
	t.Helper()
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		rpc.GetNode(node).ExpectNewTermRequest(t, 0, term, true)
	}
}

// updateSplitParent applies an update of the split controller to the parent
// shard of setupSplitTest, and returns the updated split metadata.
func updateSplitParent(t *testing.T, metadata coordmetadata.Metadata, update func(parent *proto.ShardMetadata)) *proto.SplitMetadata {
	t.Helper()
	require.NoError(t, metadata.PatchNamespaceStatus(constant.DefaultNamespace, func(status *proto.NamespaceStatus) (bool, error) {
		shards := status.Shards
		update(shards[0])
		return true, nil
	}))
	return requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).GetSplit()
}

func testDataServer(id string) *proto.DataServerIdentity {
	return &proto.DataServerIdentity{Internal: id, Public: id}
}

// hookedMetadata calls the hook of each method that has one, and the embedded
// Metadata otherwise.
type hookedMetadata struct {
	coordmetadata.Metadata
	getDataServer           func(name string) (commonobject.Borrowed[*proto.DataServer], bool, error)
	getDataServerStatus     func(name string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error)
	getNamespaceStatus      func(namespace string) (commonobject.Borrowed[*proto.NamespaceStatus], bool, error)
	getShardStatus          func(namespace string, shard int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error)
	listNamespaceStatus     func() (map[string]commonobject.Borrowed[*proto.NamespaceStatus], error)
	getNamespaceTermOptions func(namespace string) (*proto.NewTermOptions, error)
	patchNamespaceStatus    func(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error
	patchShardStatus        func(namespace string, shard int64, modify func(*proto.ShardMetadata) (bool, error)) error
}

func (m *hookedMetadata) GetDataServerStatus(name string) (commonobject.Borrowed[*proto.DataServerStatus], bool, error) {
	if m.getDataServerStatus != nil {
		return m.getDataServerStatus(name)
	}
	return m.Metadata.GetDataServerStatus(name)
}

func (m *hookedMetadata) GetDataServer(name string) (commonobject.Borrowed[*proto.DataServer], bool, error) {
	if m.getDataServer != nil {
		return m.getDataServer(name)
	}
	return m.Metadata.GetDataServer(name)
}

func (m *hookedMetadata) GetNamespaceStatus(namespace string) (
	commonobject.Borrowed[*proto.NamespaceStatus], bool, error) {
	if m.getNamespaceStatus != nil {
		return m.getNamespaceStatus(namespace)
	}
	return m.Metadata.GetNamespaceStatus(namespace)
}

func (m *hookedMetadata) GetShardStatus(namespace string, shard int64) (
	commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
	if m.getShardStatus != nil {
		return m.getShardStatus(namespace, shard)
	}
	return m.Metadata.GetShardStatus(namespace, shard)
}

func (m *hookedMetadata) ListNamespaceStatus() (map[string]commonobject.Borrowed[*proto.NamespaceStatus], error) {
	if m.listNamespaceStatus != nil {
		return m.listNamespaceStatus()
	}
	return m.Metadata.ListNamespaceStatus()
}

func (m *hookedMetadata) GetNamespaceTermOptions(namespace string) (*proto.NewTermOptions, error) {
	if m.getNamespaceTermOptions != nil {
		return m.getNamespaceTermOptions(namespace)
	}
	return m.Metadata.GetNamespaceTermOptions(namespace)
}

func (m *hookedMetadata) PatchNamespaceStatus(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
	if m.patchNamespaceStatus != nil {
		return m.patchNamespaceStatus(namespace, modify)
	}
	return m.Metadata.PatchNamespaceStatus(namespace, modify)
}

func (m *hookedMetadata) PatchShardStatus(namespace string, shard int64,
	modify func(*proto.ShardMetadata) (bool, error)) error {
	if m.patchShardStatus != nil {
		return m.patchShardStatus(namespace, shard, modify)
	}
	return m.Metadata.PatchShardStatus(namespace, shard, modify)
}

// recordingBackOff is a backoff that records whether it was reset.
type recordingBackOff struct {
	backoff.ZeroBackOff
	reset bool
}

func (b *recordingBackOff) Reset() {
	b.reset = true
}

// fakeElection is an election that is already elected.
type fakeElection struct {
	quorumCaughtUp bool
	canceled       bool
}

func (*fakeElection) Tick() error {
	return nil
}

func (*fakeElection) Start() (*proto.DataServerIdentity, error) {
	return nil, errs.ErrFailedPrecondition
}

func (f *fakeElection) Cancel() {
	f.canceled = true
}

func (f *fakeElection) IsQuorumCaughtUp() bool {
	return f.quorumCaughtUp
}

// expectEnsembleCaughtUp answers the wait of the election in term for the
// followers of the ensemble, led by its first member at offset 10, and waits
// for the catch-up to be persisted.
func expectEnsembleCaughtUp(t *testing.T, metadata coordmetadata.Metadata, rpc *rpctest.RpcProvider, shard int64,
	term int64, ensemble ...*proto.DataServerIdentity) {
	t.Helper()
	for _, follower := range ensemble[1:] {
		rpc.GetNode(follower).GetStatusResponse(term, proto.ServingStatus_FOLLOWER, 10, 10)
	}
	require.Eventually(t, func() bool {
		return requireShardMetadata(t, metadata, constant.DefaultNamespace, shard).GetEnsembleCaughtUp()
	}, 10*time.Second, 10*time.Millisecond)
}

// unreachableRpcProvider never answers the status requests to a data server, until their context ends, as the
// connection to a pod that is gone hangs.
type unreachableRpcProvider struct {
	*rpctest.RpcProvider
	unreachable *proto.DataServerIdentity
}

func (p *unreachableRpcProvider) GetStatus(ctx context.Context, node *proto.DataServerIdentity,
	req *proto.GetStatusRequest) (*proto.GetStatusResponse, error) {
	if node.GetNameOrDefault() == p.unreachable.GetNameOrDefault() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return p.RpcProvider.GetStatus(ctx, node, req)
}
