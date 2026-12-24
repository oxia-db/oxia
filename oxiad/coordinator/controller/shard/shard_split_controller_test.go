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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"

	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	metadatacodec "github.com/oxia-db/oxia/oxiad/common/metadata/codec"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gproto "google.golang.org/protobuf/proto"

	commonobject "github.com/oxia-db/oxia/common/object"
	"github.com/oxia-db/oxia/oxiad/common/feature"
	coordmetadata "github.com/oxia-db/oxia/oxiad/coordinator/metadata"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/memory"
	coordoption "github.com/oxia-db/oxia/oxiad/coordinator/option"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc/rpctest"

	"github.com/oxia-db/oxia/common/constant"

	"github.com/oxia-db/oxia/common/proto"
)

// testSplit is the split metadata of the parent shard in setupSplitTest.
var testSplit = &proto.SplitMetadata{
	Phase:         proto.SplitPhaseBootstrap,
	ChildShardIds: []int64{1, 2},
	SplitPoint:    500,
}

type mockShardSplitEventListener struct {
	completions chan splitEvent
	aborts      chan splitEvent
	deletions   chan int64
}

type splitEvent struct {
	parentShard int64
	leftChild   int64
	rightChild  int64
}

func newMockShardSplitEventListener() *mockShardSplitEventListener {
	return &mockShardSplitEventListener{
		completions: make(chan splitEvent, 10),
		aborts:      make(chan splitEvent, 10),
		deletions:   make(chan int64, 10),
	}
}

func (m *mockShardSplitEventListener) SplitComplete(parentShard int64, leftChild int64, rightChild int64) {
	m.completions <- splitEvent{parentShard, leftChild, rightChild}
}

func (m *mockShardSplitEventListener) SplitAborted(parentShard int64, leftChild int64, rightChild int64) {
	m.aborts <- splitEvent{parentShard, leftChild, rightChild}
}

func (m *mockShardSplitEventListener) SplitDeleted(parentShard int64) {
	m.deletions <- parentShard
}

var (
	ps1 = &proto.DataServerIdentity{Public: "ps1:9091", Internal: "ps1:8191"}
	ps2 = &proto.DataServerIdentity{Public: "ps2:9091", Internal: "ps2:8191"}
	ps3 = &proto.DataServerIdentity{Public: "ps3:9091", Internal: "ps3:8191"}
	ls1 = &proto.DataServerIdentity{Public: "ls1:9091", Internal: "ls1:8191"}
	ls2 = &proto.DataServerIdentity{Public: "ls2:9091", Internal: "ls2:8191"}
	ls3 = &proto.DataServerIdentity{Public: "ls3:9091", Internal: "ls3:8191"}
	rs1 = &proto.DataServerIdentity{Public: "rs1:9091", Internal: "rs1:8191"}
	rs2 = &proto.DataServerIdentity{Public: "rs2:9091", Internal: "rs2:8191"}
	rs3 = &proto.DataServerIdentity{Public: "rs3:9091", Internal: "rs3:8191"}
)

// setupSplitTest creates a cluster status with a parent shard in SteadyState,
// two child shards ready for split, and returns the test resources. Optional
// nsMutators customize the namespace config (e.g. to disable notifications).
func setupSplitTest(t *testing.T, phase proto.SplitPhase, nsMutators ...func(*proto.Namespace)) (
	*rpctest.RpcProvider,
	coordmetadata.Metadata,
	*mockShardSplitEventListener,
) {
	t.Helper()

	rpcMock := rpctest.NewRpcProvider()
	metaProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	nsConfig := &proto.Namespace{
		Name:              constant.DefaultNamespace,
		InitialShardCount: 1,
		ReplicationFactor: 3,
	}
	for _, mutate := range nsMutators {
		mutate(nsConfig)
	}
	clusterConfig := &proto.ClusterConfiguration{
		Namespaces: []*proto.Namespace{nsConfig},
		Servers:    []*proto.DataServerIdentity{ps1, ps2, ps3},
	}
	dir := t.TempDir()
	snapshot, err := metaProvider.Load()
	require.NoError(t, err)
	statusData, err := metadatacodec.ClusterStatusCodec.MarshalYAML(snapshot.Value)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, coordoption.DefaultFileStatusName), statusData, 0o600))
	configData, err := metadatacodec.ClusterConfigCodec.MarshalYAML(clusterConfig)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, coordoption.DefaultFileConfigName), configData, 0o600))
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
	require.NoError(t, err)
	metadata := metadataFactory.CreateMetadata(t.Context())
	_, err = metadata.WaitToBecomeLeader()
	assert.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, metadata.Close())
		assert.NoError(t, metadataFactory.Close())
	})

	clusterStatus := &proto.ClusterStatus{
		Namespaces: map[string]*proto.NamespaceStatus{
			constant.DefaultNamespace: {
				ReplicationFactor: 3,
				Shards: map[int64]*proto.ShardMetadata{
					0: {
						Status:   proto.ShardStatusSteadyState,
						Term:     5,
						Leader:   ps1,
						Ensemble: []*proto.DataServerIdentity{ps1, ps2, ps3},
						Int32HashRange: &proto.HashRange{
							Min: 0,
							Max: 1000,
						},
						Split: &proto.SplitMetadata{
							Phase:         phase,
							ChildShardIds: []int64{1, 2},
							SplitPoint:    500,
						},
					},
					1: {
						Status:   proto.ShardStatusSteadyState,
						Term:     0,
						Ensemble: []*proto.DataServerIdentity{ls1, ls2, ls3},
						Int32HashRange: &proto.HashRange{
							Min: 0,
							Max: 500,
						},
						Split: &proto.SplitMetadata{
							Phase:         phase,
							ParentShardId: 0,
							SplitPoint:    500,
						},
					},
					2: {
						Status:   proto.ShardStatusSteadyState,
						Term:     0,
						Ensemble: []*proto.DataServerIdentity{rs1, rs2, rs3},
						Int32HashRange: &proto.HashRange{
							Min: 501,
							Max: 1000,
						},
						Split: &proto.SplitMetadata{
							Phase:         phase,
							ParentShardId: 0,
							SplitPoint:    500,
						},
					},
				},
			},
		},
		ShardIdGenerator: 3,
	}

	baseShardID, err := metadata.AllocateShardIDs(3)
	require.NoError(t, err)
	require.Equal(t, int64(0), baseShardID)
	require.NoError(t, metadata.CreateNamespaceStatus(constant.DefaultNamespace, clusterStatus.Namespaces[constant.DefaultNamespace]))
	listener := newMockShardSplitEventListener()

	return rpcMock, metadata, listener
}

func updateTestStatusShards(t *testing.T, metadata coordmetadata.Metadata, status *proto.ClusterStatus, shardIDs ...int64) {
	t.Helper()
	ns := status.Namespaces[constant.DefaultNamespace]
	for _, shardID := range shardIDs {
		require.NoError(t, metadata.UpdateShardStatus(constant.DefaultNamespace, shardID, ns.Shards[shardID]))
	}
}

func loadTestStatus(t *testing.T, metadata coordmetadata.Metadata) *proto.ClusterStatus {
	t.Helper()
	status := &proto.ClusterStatus{
		Namespaces: map[string]*proto.NamespaceStatus{},
	}
	namespaces, err := metadata.ListNamespaceStatus()
	require.NoError(t, err)
	for namespace, namespaceStatus := range namespaces {
		status.Namespaces[namespace] = gproto.Clone(namespaceStatus.UnsafeBorrow()).(*proto.NamespaceStatus)
	}
	return status
}

// queueChildResetResponses queues what Bootstrap needs to reset each fenced
// member of a child to an empty copy of the child: the deletion of its copy,
// and the fence that follows it.
func queueChildResetResponses(rpcMock *rpctest.RpcProvider, members ...*proto.DataServerIdentity) {
	for _, member := range members {
		rpcMock.GetNode(member).DeleteShardResponse(nil)
		rpcMock.GetNode(member).NewTermResponse(-1, -1, nil)
	}
}

// queueChildObserverResponses queues what Bootstrap needs to add every member
// of both children as an observer on the parent leader.
func queueChildObserverResponses(rpcMock *rpctest.RpcProvider, parentLeader *proto.DataServerIdentity) {
	for range 6 {
		rpcMock.GetNode(parentLeader).AddFollowerResponse(nil)
	}
}

// queueBootstrapResponses queues all responses needed for the bootstrap phase.
// The *1 nodes report a higher offset so pickLeader deterministically chooses them.
func queueBootstrapResponses(rpcMock *rpctest.RpcProvider) {
	// Fence left child ensemble: ls1 has highest offset -> becomes leader
	rpcMock.GetNode(ls1).NewTermResponse(0, 0, nil)
	rpcMock.GetNode(ls2).NewTermResponse(0, -1, nil)
	rpcMock.GetNode(ls3).NewTermResponse(0, -1, nil)
	queueChildResetResponses(rpcMock, ls1, ls2, ls3)

	// Fence right child ensemble: rs1 has highest offset -> becomes leader
	rpcMock.GetNode(rs1).NewTermResponse(0, 0, nil)
	rpcMock.GetNode(rs2).NewTermResponse(0, -1, nil)
	rpcMock.GetNode(rs3).NewTermResponse(0, -1, nil)
	queueChildResetResponses(rpcMock, rs1, rs2, rs3)

	// AddFollower on parent leader for each member of the children (observer)
	queueChildObserverResponses(rpcMock, ps1)
}

// queueChildrenAppliedResponses queues what CatchUp or Cutover need to see that
// a majority of each child applied the parent's entries up to offset: its
// leader, the *1 node, and one of its followers.
func queueChildrenAppliedResponses(rpcMock *rpctest.RpcProvider, offset int64) {
	for _, member := range []*proto.DataServerIdentity{ls1, ls2, rs1, rs2} {
		rpcMock.GetNode(member).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, offset, offset)
	}
}

// queueCatchUpResponses queues all responses needed for the catch-up phase.
func queueCatchUpResponses(rpcMock *rpctest.RpcProvider) {
	// Parent commitOffset as target
	rpcMock.GetNode(ps1).GetStatusResponse(5, proto.ServingStatus_LEADER, 105, 105)
	// Children commitOffset >= target
	queueChildrenAppliedResponses(rpcMock, 105)
}

// queueCutoverResponses queues all responses needed for the cutover phase.
func queueCutoverResponses(rpcMock *rpctest.RpcProvider) {
	// Freeze the parent leader: returns its frozen head offset (the target the
	// children must apply before the parent is fenced).
	rpcMock.GetNode(ps1).FreezeShardResponse(105, nil)

	// The children applied the frozen parent head, while still observing.
	queueChildrenAppliedResponses(rpcMock, 105)

	// Fence parent ensemble (point of no return, after children caught up)
	rpcMock.GetNode(ps1).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps2).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps3).NewTermResponse(5, 105, nil)

	// Re-elect children in clean term
	rpcMock.GetNode(ls1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(ls2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(ls3).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(rs2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 105, nil)

	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)
}

// queueCleanupResponses queues all responses needed for the cleanup phase.
func TestSplitController_FullLifecycle(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	// Wait for split completion
	select {
	case completion := <-listener.completions:
		assert.Equal(t, int64(0), completion.parentShard)
		assert.Equal(t, int64(1), completion.leftChild)
		assert.Equal(t, int64(2), completion.rightChild)
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	// Verify final state: parent is Deleting, children have no split metadata
	status := loadTestStatus(t, statusRes)
	ns := status.Namespaces[constant.DefaultNamespace]

	parentMeta, parentExists := ns.Shards[0]
	require.True(t, parentExists)
	assert.Equal(t, proto.ShardStatusDeleting, parentMeta.Status)
	assert.Nil(t, parentMeta.Split, "parent split metadata should be cleared")

	leftMeta, leftExists := ns.Shards[1]
	require.True(t, leftExists)
	assert.Nil(t, leftMeta.Split, "left child split metadata should be cleared")

	rightMeta, rightExists := ns.Shards[2]
	require.True(t, rightExists)
	assert.Nil(t, rightMeta.Split, "right child split metadata should be cleared")
}

// TestSplitController_ChildrenFencedAtParentTerm verifies that child shards
// are fenced at the parent's current term during Bootstrap. The observer
// cursors that stream parent data to the members of a child run at the
// parent's term, and the data server converts a member into an observer
// follower only when the cursor's term matches the child's term: any other
// term leaves the observer cursor retrying forever and the split stuck in
// CatchUp.
func TestSplitController_ChildrenFencedAtParentTerm(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	// The parent shard is at term 5 in setupSplitTest.
	const parentTerm = int64(5)

	expectNewTermAt := func(node *proto.DataServerIdentity, shard int64) {
		t.Helper()
		select {
		case r := <-rpcMock.GetNode(node).NewTermRequests:
			assert.Equal(t, shard, r.Shard)
			assert.Equal(t, parentTerm, r.Term)
		case <-time.After(10 * time.Second):
			t.Fatalf("did not receive NewTerm request for shard %d", shard)
		}
	}

	for _, node := range []*proto.DataServerIdentity{ls1, ls2, ls3} {
		expectNewTermAt(node, 1)
	}

	for _, node := range []*proto.DataServerIdentity{rs1, rs2, rs3} {
		expectNewTermAt(node, 2)
	}

	// Observers are added on the parent leader at the same term.
	for range 6 {
		rpcMock.GetNode(ps1).ExpectAddFollowerRequest(t, 0, parentTerm)
	}

	select {
	case <-listener.completions:
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
}

// TestSplitController_ObserversGetParentRange verifies that the members of the
// children are added as observers with the hash range of the parent along with
// their own: a child tells from them which of the notifications of the parent
// it delivers.
func TestSplitController_ObserversGetParentRange(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	childRanges := map[int64]*proto.Int32HashRange{
		1: {MinHashInclusive: 0, MaxHashInclusive: 500},
		2: {MinHashInclusive: 501, MaxHashInclusive: 1000},
	}
	for range 6 {
		r := rpcMock.GetNode(ps1).ExpectAddFollowerRequest(t, 0, 5)
		require.NotNil(t, r)
		childRange := childRanges[r.GetTargetShard()]
		require.NotNil(t, childRange, "target shard %d", r.GetTargetShard())
		assert.Equal(t, childRange.MinHashInclusive, r.GetSplitHashRange().GetMinHashInclusive())
		assert.Equal(t, childRange.MaxHashInclusive, r.GetSplitHashRange().GetMaxHashInclusive())
		assert.EqualValues(t, 0, r.GetSplitParentHashRange().GetMinHashInclusive())
		assert.EqualValues(t, 1000, r.GetSplitParentHashRange().GetMaxHashInclusive())
	}

	select {
	case <-listener.completions:
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
}

// drainNewTermRequests returns all NewTerm requests buffered for a node.
// Non-blocking: it stops once the channel is momentarily empty, so it must be
// called after the operation under test has finished sending.
func drainNewTermRequests(node *rpctest.PerNodeChannels) []*proto.NewTermRequest {
	var reqs []*proto.NewTermRequest
	for {
		select {
		case r := <-node.NewTermRequests:
			reqs = append(reqs, r)
		default:
			return reqs
		}
	}
}

// drainFreezeShardRequests returns all FreezeShard requests buffered for a
// node, like drainNewTermRequests.
func drainFreezeShardRequests(node *rpctest.PerNodeChannels) []*proto.FreezeShardRequest {
	var reqs []*proto.FreezeShardRequest
	for {
		select {
		case r := <-node.FreezeShardRequests:
			reqs = append(reqs, r)
		default:
			return reqs
		}
	}
}

// TestSplitController_ChildrenInheritNamespaceTermOptions verifies that child
// shards are fenced with the namespace's term options rather than the
// ToDbOption(nil) defaults. A namespace with notifications disabled (and a
// non-default key sorting) must not have those settings silently reset on its
// post-split children — every NewTerm sent to a child ensemble member, both at
// Bootstrap and at the Cutover re-election, must carry the namespace options.
func TestSplitController_ChildrenInheritNamespaceTermOptions(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap,
		func(ns *proto.Namespace) {
			ns.NotificationsEnabled = gproto.Bool(false)
			ns.SetKeySortingType(proto.KeySortingType_HIERARCHICAL)
		})

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	// The split has completed, so every NewTerm the controller sent is buffered
	// on the per-node channels. Each child ensemble member is fenced twice
	// (Bootstrap + Cutover re-election); every one must carry the namespace's
	// term options.
	for _, node := range []*proto.DataServerIdentity{ls1, ls2, ls3, rs1, rs2, rs3} {
		reqs := drainNewTermRequests(rpcMock.GetNode(node))
		require.NotEmpty(t, reqs, "expected NewTerm requests for child node %s", node.Internal)
		for _, r := range reqs {
			require.NotNil(t, r.Options, "child NewTerm must carry term options (node %s)", node.Internal)
			assert.False(t, r.Options.EnableNotifications,
				"child NewTerm should inherit notifications-disabled (node %s)", node.Internal)
			assert.Equal(t, proto.KeySortingType_HIERARCHICAL, r.Options.KeySorting,
				"child NewTerm should inherit namespace key sorting (node %s)", node.Internal)
		}
	}
}

func TestSplitController_ResumeFromBootstrap(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	select {
	case completion := <-listener.completions:
		assert.Equal(t, int64(0), completion.parentShard)
		assert.Equal(t, int64(1), completion.leftChild)
		assert.Equal(t, int64(2), completion.rightChild)
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
}

func TestSplitController_ResumeFromCatchUp(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// For CatchUp, we need child leaders to already be set (they were set during bootstrap)
	// Update child metadata to have leaders, and record the parent term Bootstrap ran at
	status := loadTestStatus(t, statusRes)
	cloned := gproto.Clone(status).(*proto.ClusterStatus)
	ns := cloned.Namespaces[constant.DefaultNamespace]
	leftMeta := ns.Shards[1]
	leftMeta.Leader = ls1
	leftMeta.Term = 1
	ns.Shards[1] = leftMeta
	rightMeta := ns.Shards[2]
	rightMeta.Leader = rs1
	rightMeta.Term = 1
	ns.Shards[2] = rightMeta
	ns.Shards[0].Split.ParentTermAtBootstrap = 5
	updateTestStatusShards(t, statusRes, cloned, 0, 1, 2)

	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	select {
	case completion := <-listener.completions:
		assert.Equal(t, int64(0), completion.parentShard)
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
}

func TestSplitController_PhaseTransitions(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
	})
	defer sc.Close()

	// Wait for completion
	select {
	case <-listener.completions:
		// Verify final state: parent marked Deleting, children elected
		status := loadTestStatus(t, statusRes)
		ns := status.Namespaces[constant.DefaultNamespace]

		parentMeta := ns.Shards[0]
		assert.Equal(t, proto.ShardStatusDeleting, parentMeta.Status)

		leftMeta := ns.Shards[1]
		assert.NotNil(t, leftMeta.Leader)
		assert.Equal(t, proto.ShardStatusSteadyState, leftMeta.Status)

		rightMeta := ns.Shards[2]
		assert.NotNil(t, rightMeta.Leader)
		assert.Equal(t, proto.ShardStatusSteadyState, rightMeta.Status)
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
}

// --- Abort / Timeout Tests ---

func TestSplitController_TimeoutDuringBootstrap(t *testing.T) {
	// Don't queue any RPC responses -- bootstrap will hang on fenceEnsemble.
	_, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpctest.NewRpcProvider(), // fresh mock, no responses queued
		EventListener: listener,
		SplitTimeout:  2 * time.Second,
	})
	defer sc.Close()

	// Wait for abort
	select {
	case evt := <-listener.aborts:
		assert.Equal(t, int64(0), evt.parentShard)
		assert.Equal(t, int64(1), evt.leftChild)
		assert.Equal(t, int64(2), evt.rightChild)
	case <-time.After(10 * time.Second):
		t.Fatal("Split was not aborted in time")
	}

	// Verify: parent.Split cleared, children deleted
	status := loadTestStatus(t, statusRes)
	ns := status.Namespaces[constant.DefaultNamespace]

	parentMeta, parentExists := ns.Shards[0]
	assert.True(t, parentExists, "parent should still exist")
	assert.Nil(t, parentMeta.Split, "parent split metadata should be cleared")

	_, leftExists := ns.Shards[1]
	assert.False(t, leftExists, "left child should be deleted")

	_, rightExists := ns.Shards[2]
	assert.False(t, rightExists, "right child should be deleted")
}

func TestSplitController_TimeoutDuringCatchUp(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Set child leaders (as if Bootstrap completed) and ParentTermAtBootstrap
	status := loadTestStatus(t, statusRes)
	cloned := gproto.Clone(status).(*proto.ClusterStatus)
	ns := cloned.Namespaces[constant.DefaultNamespace]

	leftMeta := ns.Shards[1]
	leftMeta.Term = 1
	leftMeta.Leader = ls1
	ns.Shards[1] = leftMeta

	rightMeta := ns.Shards[2]
	rightMeta.Term = 1
	rightMeta.Leader = rs1
	ns.Shards[2] = rightMeta

	parentMeta := ns.Shards[0]
	parentMeta.Split.ParentTermAtBootstrap = 5
	ns.Shards[0] = parentMeta

	updateTestStatusShards(t, statusRes, cloned, 0, 1, 2)

	// Queue RemoveObserver responses (abort will call these)
	for range 6 {
		rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
	}

	// Don't queue CatchUp responses -- it will hang and timeout

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  2 * time.Second,
	})
	defer sc.Close()

	// Wait for abort
	select {
	case evt := <-listener.aborts:
		assert.Equal(t, int64(0), evt.parentShard)
	case <-time.After(10 * time.Second):
		t.Fatal("Split was not aborted in time")
	}

	// Verify: parent restored, children deleted
	finalStatus := loadTestStatus(t, statusRes)
	finalNs := finalStatus.Namespaces[constant.DefaultNamespace]

	pm, exists := finalNs.Shards[0]
	assert.True(t, exists)
	assert.Nil(t, pm.Split)

	_, leftExists := finalNs.Shards[1]
	assert.False(t, leftExists)
}

// writeObservingMetadata calls afterWrite after every shard status write.
type writeObservingMetadata struct {
	coordmetadata.Metadata
	afterWrite func()
}

func (m *writeObservingMetadata) UpdateShardStatus(namespace string, shard int64, shardMetadata *proto.ShardMetadata) error {
	err := m.Metadata.UpdateShardStatus(namespace, shard, shardMetadata)
	m.afterWrite()
	return err
}

func (m *writeObservingMetadata) PatchNamespaceStatus(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
	err := m.Metadata.PatchNamespaceStatus(namespace, modify)
	m.afterWrite()
	return err
}

func (m *writeObservingMetadata) PatchShardStatus(namespace string, shard int64,
	modify func(*proto.ShardMetadata) (bool, error)) error {
	err := m.Metadata.PatchShardStatus(namespace, shard, modify)
	m.afterWrite()
	return err
}

func (m *writeObservingMetadata) DeleteShardStatus(namespace string, shard int64) error {
	err := m.Metadata.DeleteShardStatus(namespace, shard)
	m.afterWrite()
	return err
}

// A coordinator can stop right after any status write of an aborted split,
// e.g. when it crashes, and the next one resumes the split from the stored
// status. Each write must store either the whole split or none of it: a split
// resumed with a child missing can't complete.
func TestSplitController_AbortStoresWholeSplitOrNone(t *testing.T) {
	_, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	var writes atomic.Int64
	observing := &writeObservingMetadata{Metadata: metadata, afterWrite: func() {
		write := writes.Add(1)
		shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
		splitting := shards[0].GetSplit() != nil
		_, leftExists := shards[1]
		_, rightExists := shards[2]
		assert.True(t, leftExists == splitting && rightExists == splitting,
			"status write %d stored parent split=%v, left child=%v, right child=%v",
			write, splitting, leftExists, rightExists)
	}}

	// No data server responses: Bootstrap cannot fence the children, and the
	// split is aborted once it times out. The abort makes all the status writes.
	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      observing,
		RpcProvider:   rpctest.NewRpcProvider(),
		EventListener: listener,
		SplitTimeout:  time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.aborts:
	case <-time.After(10 * time.Second):
		t.Fatal("Split was not aborted in time")
	}

	assert.Positive(t, writes.Load())
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Nil(t, shards[0].GetSplit())
	assert.NotContains(t, shards, int64(1))
	assert.NotContains(t, shards, int64(2))
}

// --- Parent Leader Election Tests ---

func TestSplitController_ParentTermChangeDuringCatchUp(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Set child leaders and ParentTermAtBootstrap = 5
	status := loadTestStatus(t, statusRes)
	cloned := gproto.Clone(status).(*proto.ClusterStatus)
	ns := cloned.Namespaces[constant.DefaultNamespace]

	leftMeta := ns.Shards[1]
	leftMeta.Term = 1
	leftMeta.Leader = ls1
	ns.Shards[1] = leftMeta

	rightMeta := ns.Shards[2]
	rightMeta.Term = 1
	rightMeta.Leader = rs1
	ns.Shards[2] = rightMeta

	// Simulate parent leader election: term changed from 5 to 6
	parentMeta := ns.Shards[0]
	parentMeta.Term = 6 // Changed!
	parentMeta.Leader = ps2
	parentMeta.Split.ParentTermAtBootstrap = 5 // Was 5 during Bootstrap
	ns.Shards[0] = parentMeta

	updateTestStatusShards(t, statusRes, cloned, 0, 1, 2)

	// The controller should detect term change and reset to Bootstrap.
	// Queue Bootstrap responses -- note: parent leader is now ps2 (after election)
	// Child fencing: ls1/rs1 have higher offset -> deterministically become leader
	rpcMock.GetNode(ls1).NewTermResponse(1, 101, nil)
	rpcMock.GetNode(ls2).NewTermResponse(1, 100, nil)
	rpcMock.GetNode(ls3).NewTermResponse(1, 100, nil)
	queueChildResetResponses(rpcMock, ls1, ls2, ls3)

	rpcMock.GetNode(rs1).NewTermResponse(1, 101, nil)
	rpcMock.GetNode(rs2).NewTermResponse(1, 100, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 100, nil)
	queueChildResetResponses(rpcMock, rs1, rs2, rs3)

	// AddFollower on ps2 (new parent leader)
	queueChildObserverResponses(rpcMock, ps2)

	// CatchUp: parent on ps2, children caught up
	rpcMock.GetNode(ps2).GetStatusResponse(6, proto.ServingStatus_LEADER, 105, 105)
	queueChildrenAppliedResponses(rpcMock, 105)

	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	// Should complete successfully after re-bootstrap
	select {
	case <-listener.completions:
		// Success -- split recovered from parent election
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete after parent term change")
	}
}

// TestSplitController_ParentTermChangeFromFirstTerm verifies that a parent
// election is detected also when Bootstrap ran at the parent's first term, 0:
// the observer cursors are rebuilt on the new parent leader.
func TestSplitController_ParentTermChangeFromFirstTerm(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Bootstrap ran at term 0, then the parent leader moved to ps2 in term 1
	status := loadTestStatus(t, statusRes)
	ns := status.Namespaces[constant.DefaultNamespace]
	ns.Shards[0].Term = 1
	ns.Shards[0].Leader = ps2
	ns.Shards[0].Split.ParentTermAtBootstrap = 0
	ns.Shards[1].Leader = ls1
	ns.Shards[2].Leader = rs1
	updateTestStatusShards(t, statusRes, status, 0, 1, 2)

	// Bootstrap again: the children are fenced at term 1 (the *1 nodes have
	// the highest offset and stay leaders) and added as observers on ps2
	for _, child := range [][]*proto.DataServerIdentity{{ls1, ls2, ls3}, {rs1, rs2, rs3}} {
		rpcMock.GetNode(child[0]).NewTermResponse(0, 101, nil)
		rpcMock.GetNode(child[1]).NewTermResponse(0, 100, nil)
		rpcMock.GetNode(child[2]).NewTermResponse(0, 100, nil)
		queueChildResetResponses(rpcMock, child...)
	}
	queueChildObserverResponses(rpcMock, ps2)

	// CatchUp and Cutover on ps2
	rpcMock.GetNode(ps2).GetStatusResponse(1, proto.ServingStatus_LEADER, 105, 105)
	rpcMock.GetNode(ps2).FreezeShardResponse(105, nil)
	for range 2 {
		queueChildrenAppliedResponses(rpcMock, 105)
	}

	// Finalize
	queueNewTermResponses(rpcMock, ps1, ps2, ps3, ls1, ls2, ls3, rs1, rs2, rs3)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	for range 6 {
		rpcMock.GetNode(ps2).ExpectAddFollowerRequest(t, 0, 1)
	}

	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete after parent term change")
	}
}

// childCallsRecorder records, in order, the calls made to each data server for
// the children of the split.
type childCallsRecorder struct {
	*rpctest.RpcProvider
	mu    sync.Mutex
	calls map[string][]string
}

func newChildCallsRecorder(rpcMock *rpctest.RpcProvider) *childCallsRecorder {
	return &childCallsRecorder{RpcProvider: rpcMock, calls: make(map[string][]string)}
}

func (r *childCallsRecorder) record(node *proto.DataServerIdentity, call string, shard int64, term int64) {
	if shard == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[node.GetPublic()] = append(r.calls[node.GetPublic()], fmt.Sprintf("%s shard=%d term=%d", call, shard, term))
}

func (r *childCallsRecorder) callsTo(node *proto.DataServerIdentity) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls[node.GetPublic()])
}

func (r *childCallsRecorder) NewTerm(ctx context.Context, node *proto.DataServerIdentity,
	req *proto.NewTermRequest) (*proto.NewTermResponse, error) {
	r.record(node, "NewTerm", req.Shard, req.Term)
	return r.RpcProvider.NewTerm(ctx, node, req)
}

func (r *childCallsRecorder) DeleteShard(ctx context.Context, node *proto.DataServerIdentity,
	req *proto.DeleteShardRequest) (*proto.DeleteShardResponse, error) {
	r.record(node, "DeleteShard", req.Shard, req.Term)
	return r.RpcProvider.DeleteShard(ctx, node, req)
}

func (r *childCallsRecorder) BecomeLeader(ctx context.Context, node *proto.DataServerIdentity,
	req *proto.BecomeLeaderRequest) (*proto.BecomeLeaderResponse, error) {
	r.record(node, "BecomeLeader", req.Shard, req.Term)
	return r.RpcProvider.BecomeLeader(ctx, node, req)
}

// A leader election of the parent sends the split back to Bootstrap once the
// members of the children have data of the parent's earlier term. Bootstrap
// must delete their copy before adding them as observers again: the parent
// sends them a new snapshot, and until its installation wipes their data, they
// would report offsets that look caught up. The split could pass the point of
// no return in the meantime, and lose the data when fencing the parent aborts
// the installation.
func TestSplitController_BootstrapResetsChildMembersAfterParentElection(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Bootstrap fenced the children in the parent's term 5, and ps2 has been
	// elected as the parent's leader in term 6 since
	status := loadTestStatus(t, statusRes)
	ns := status.Namespaces[constant.DefaultNamespace]
	ns.Shards[0].Term = 6
	ns.Shards[0].Leader = ps2
	ns.Shards[0].Split.ParentTermAtBootstrap = 5
	ns.Shards[0].Split.ChildLeadersAtBootstrap = map[int64]string{1: ls1.Internal, 2: rs1.Internal}
	ns.Shards[1].Term = 5
	ns.Shards[1].Leader = ls1
	ns.Shards[2].Term = 5
	ns.Shards[2].Leader = rs1
	updateTestStatusShards(t, statusRes, status, 0, 1, 2)

	for _, child := range [][]*proto.DataServerIdentity{{ls1, ls2, ls3}, {rs1, rs2, rs3}} {
		rpcMock.GetNode(child[0]).NewTermResponse(5, 105, nil)
		rpcMock.GetNode(child[1]).NewTermResponse(5, 103, nil)
		rpcMock.GetNode(child[2]).NewTermResponse(5, 103, nil)
		queueChildResetResponses(rpcMock, child...)
	}
	queueChildObserverResponses(rpcMock, ps2)

	recorder := newChildCallsRecorder(rpcMock)
	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   recorder,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	for range 6 {
		rpcMock.GetNode(ps2).ExpectAddFollowerRequest(t, 0, 6)
	}
	for member, shard := range map[*proto.DataServerIdentity]int64{ls1: 1, ls2: 1, ls3: 1, rs1: 2, rs2: 2, rs3: 2} {
		assert.Equal(t, []string{
			fmt.Sprintf("NewTerm shard=%d term=6", shard),
			fmt.Sprintf("DeleteShard shard=%d term=6", shard),
			fmt.Sprintf("NewTerm shard=%d term=6", shard),
		}, recorder.callsTo(member), "calls to %s", member.GetPublic())
	}

	// Closing the split controller aborts the split, which removes the child
	// observers from the parent leader
	for range 6 {
		rpcMock.GetNode(ps2).RemoveObserverResponse(nil)
	}
}

// --- Child Failure Tests ---

func TestSplitController_ChildFencingPartialSuccess(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	// Left child: only 2/3 respond (quorum OK)
	// ls1 has higher offset -> deterministically becomes leader
	rpcMock.GetNode(ls1).NewTermResponse(1, 101, nil)
	rpcMock.GetNode(ls2).NewTermResponse(1, 100, nil)
	rpcMock.GetNode(ls3).NewTermResponse(0, 0, errors.New("connection refused"))
	queueChildResetResponses(rpcMock, ls1, ls2)

	// Right child: all 3 respond, rs1 has higher offset
	rpcMock.GetNode(rs1).NewTermResponse(1, 101, nil)
	rpcMock.GetNode(rs2).NewTermResponse(1, 100, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 100, nil)
	queueChildResetResponses(rpcMock, rs1, rs2, rs3)

	// AddFollower on parent for each member of the children
	queueChildObserverResponses(rpcMock, ps1)

	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
		// Success -- 2/3 quorum was sufficient
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete with partial child fencing")
	}
}

func TestSplitController_ParentFencingPartialFailure(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)

	// Cutover: parent fencing with 1/3 failure (still quorum)
	rpcMock.GetNode(ps1).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps2).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps3).NewTermResponse(0, 0, errors.New("connection refused"))

	// Children reach final offset
	queueChildrenAppliedResponses(rpcMock, 105)

	// Re-elect children in clean term
	rpcMock.GetNode(ls1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(ls2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(ls3).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(rs2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
		// Success -- parent fencing with 2/3 quorum was sufficient
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete with partial parent fencing")
	}
}

func TestSplitController_ChildQuorumCommitRetry(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	queueBootstrapResponses(rpcMock)
	queueCatchUpResponses(rpcMock)

	// Cutover
	rpcMock.GetNode(ps1).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps2).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps3).NewTermResponse(5, 105, nil)

	// First commit check: left child not caught up yet
	rpcMock.GetNode(ls1).GetStatusResponse(1, proto.ServingStatus_LEADER, 105, 50)

	// Second commit check: left child caught up
	rpcMock.GetNode(ls1).GetStatusResponse(1, proto.ServingStatus_LEADER, 105, 105)

	// Right child commits immediately
	rpcMock.GetNode(rs1).GetStatusResponse(1, proto.ServingStatus_LEADER, 105, 105)

	// A follower of each child commits too
	rpcMock.GetNode(ls2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(rs2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)

	// Re-elect children in clean term
	rpcMock.GetNode(ls1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(ls2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(ls3).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(rs2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
		// Success -- quorum commit retried and succeeded
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete after quorum commit retry")
	}
}

func TestSplitController_ChildLeaderDiesTimesOutAndAborts(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Set child leaders (as if Bootstrap completed) and ParentTermAtBootstrap
	status := loadTestStatus(t, statusRes)
	cloned := gproto.Clone(status).(*proto.ClusterStatus)
	ns := cloned.Namespaces[constant.DefaultNamespace]

	leftMeta := ns.Shards[1]
	leftMeta.Term = 1
	leftMeta.Leader = ls1
	ns.Shards[1] = leftMeta

	rightMeta := ns.Shards[2]
	rightMeta.Term = 1
	rightMeta.Leader = rs1
	ns.Shards[2] = rightMeta

	parentMeta := ns.Shards[0]
	parentMeta.Split.ParentTermAtBootstrap = 5
	ns.Shards[0] = parentMeta

	updateTestStatusShards(t, statusRes, cloned, 0, 1, 2)

	// Queue RemoveObserver responses (abort will call these)
	for range 6 {
		rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
	}

	// Simulate dead child leader: GetStatus returns errors
	rpcMock.GetNode(ps1).GetStatusResponse(5, proto.ServingStatus_LEADER, 100, 100) // parent OK
	rpcMock.GetNode(ls1).EnqueueGetStatusError(errors.New("connection refused"))    // child-L dead

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  2 * time.Second,
	})
	defer sc.Close()

	// Should time out and abort
	select {
	case evt := <-listener.aborts:
		assert.Equal(t, int64(0), evt.parentShard)
	case <-listener.completions:
		t.Fatal("Split should have been aborted, not completed")
	case <-time.After(10 * time.Second):
		t.Fatal("Split was not aborted in time")
	}

	// Verify: parent restored, children deleted
	finalStatus := loadTestStatus(t, statusRes)
	finalNs := finalStatus.Namespaces[constant.DefaultNamespace]

	pm, exists := finalNs.Shards[0]
	assert.True(t, exists)
	assert.Nil(t, pm.Split)

	_, leftExists := finalNs.Shards[1]
	assert.False(t, leftExists)
	_, rightExists := finalNs.Shards[2]
	assert.False(t, rightExists)
}

func TestSplitController_ChildFollowersDeadCommitStalls(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Set child leaders (as if Bootstrap completed) and ParentTermAtBootstrap
	status := loadTestStatus(t, statusRes)
	cloned := gproto.Clone(status).(*proto.ClusterStatus)
	ns := cloned.Namespaces[constant.DefaultNamespace]

	leftMeta := ns.Shards[1]
	leftMeta.Term = 1
	leftMeta.Leader = ls1
	ns.Shards[1] = leftMeta

	rightMeta := ns.Shards[2]
	rightMeta.Term = 1
	rightMeta.Leader = rs1
	ns.Shards[2] = rightMeta

	parentMeta := ns.Shards[0]
	parentMeta.Split.ParentTermAtBootstrap = 5
	ns.Shards[0] = parentMeta

	updateTestStatusShards(t, statusRes, cloned, 0, 1, 2)

	// Queue RemoveObserver responses (abort will call these)
	for range 6 {
		rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
	}

	// Parent status: commitOffset=100
	rpcMock.GetNode(ps1).GetStatusResponse(5, proto.ServingStatus_LEADER, 100, 100)

	// Child leaders are alive and applied the parent's entries, but both their
	// followers are dead: no majority of a child holds its data
	for i := 0; i < 10; i++ {
		rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 100, 100)
		rpcMock.GetNode(rs1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 100, 100)
	}
	for _, follower := range []*proto.DataServerIdentity{ls2, ls3, rs2, rs3} {
		rpcMock.FailNode(follower, errors.New("connection refused"))
	}

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  2 * time.Second,
	})
	defer sc.Close()

	// Should time out and abort because children can't reach quorum commit
	select {
	case evt := <-listener.aborts:
		assert.Equal(t, int64(0), evt.parentShard)
	case <-listener.completions:
		t.Fatal("Split should have been aborted, not completed")
	case <-time.After(10 * time.Second):
		t.Fatal("Split was not aborted in time")
	}

	// Verify: parent restored, children deleted
	finalStatus := loadTestStatus(t, statusRes)
	finalNs := finalStatus.Namespaces[constant.DefaultNamespace]

	pm, exists := finalNs.Shards[0]
	assert.True(t, exists)
	assert.Nil(t, pm.Split)

	_, leftExists := finalNs.Shards[1]
	assert.False(t, leftExists)
	_, rightExists := finalNs.Shards[2]
	assert.False(t, rightExists)
}

func TestSplitController_ChildLeaderChangeDuringCatchUp(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)

	// Set child leaders and ParentTermAtBootstrap as if Bootstrap completed.
	// Also set ChildLeadersAtBootstrap with the ORIGINAL leaders.
	status := loadTestStatus(t, statusRes)
	cloned := gproto.Clone(status).(*proto.ClusterStatus)
	ns := cloned.Namespaces[constant.DefaultNamespace]

	leftMeta := ns.Shards[1]
	leftMeta.Term = 2     // term=2 because the shard controller re-elected
	leftMeta.Leader = ls2 // NEW leader (was ls1 at bootstrap)
	ns.Shards[1] = leftMeta

	rightMeta := ns.Shards[2]
	rightMeta.Term = 1
	rightMeta.Leader = rs1
	ns.Shards[2] = rightMeta

	parentMeta := ns.Shards[0]
	parentMeta.Split.ParentTermAtBootstrap = 5
	parentMeta.Split.ChildLeadersAtBootstrap = map[int64]string{
		1: ls1.Internal, // OLD leader
		2: rs1.Internal,
	}
	ns.Shards[0] = parentMeta

	updateTestStatusShards(t, statusRes, cloned, 0, 1, 2)

	// CatchUp detects left child leader changed (ls1 -> ls2).
	// It RemoveObserver(old leader) on parent, then falls back to Bootstrap.
	rpcMock.GetNode(ps1).RemoveObserverResponse(nil) // RemoveObserver for stale observer

	// Bootstrap re-run: children are re-fenced at the parent's term, since
	// their terms diverged from the parent's after the leader change. The
	// nodes holding the data report the highest offset and stay leaders.
	rpcMock.GetNode(ls1).NewTermResponse(2, 105, nil)
	rpcMock.GetNode(ls2).NewTermResponse(2, 106, nil) // ls2 has the data -> stays leader
	rpcMock.GetNode(ls3).NewTermResponse(2, 105, nil)
	queueChildResetResponses(rpcMock, ls1, ls2, ls3)

	rpcMock.GetNode(rs1).NewTermResponse(1, 106, nil) // rs1 has the data -> stays leader
	rpcMock.GetNode(rs2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 105, nil)
	queueChildResetResponses(rpcMock, rs1, rs2, rs3)

	// Step 2: AddFollower for the members of the children.
	queueChildObserverResponses(rpcMock, ps1)

	// CatchUp (second attempt): parent and children caught up.
	rpcMock.GetNode(ps1).GetStatusResponse(5, proto.ServingStatus_LEADER, 105, 105)
	rpcMock.GetNode(ls2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105) // ls2 is now the leader
	rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(rs1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(rs2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)

	// Cutover: fence parent
	rpcMock.GetNode(ps1).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps2).NewTermResponse(5, 105, nil)
	rpcMock.GetNode(ps3).NewTermResponse(5, 105, nil)

	// Cutover: wait for children commit (using current leaders)
	rpcMock.GetNode(ls2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(rs1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(rs2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)

	// Cutover: re-elect children in clean term
	rpcMock.GetNode(ls1).NewTermResponse(2, 105, nil)
	rpcMock.GetNode(ls2).NewTermResponse(2, 106, nil) // ls2 has higher offset
	rpcMock.GetNode(ls3).NewTermResponse(2, 105, nil)
	rpcMock.GetNode(rs1).NewTermResponse(1, 106, nil)
	rpcMock.GetNode(rs2).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(rs3).NewTermResponse(1, 105, nil)
	rpcMock.GetNode(ls2).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
		// Success — split recovered from child leader change and completed
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	// Verify parent is Deleting and children are healthy
	finalStatus := loadTestStatus(t, statusRes)
	finalNs := finalStatus.Namespaces[constant.DefaultNamespace]

	pm := finalNs.Shards[0]
	assert.Equal(t, proto.ShardStatusDeleting, pm.Status)

	lm := finalNs.Shards[1]
	assert.Nil(t, lm.Split)
	assert.NotNil(t, lm.Leader)

	rm := finalNs.Shards[2]
	assert.Nil(t, rm.Split)
	assert.NotNil(t, rm.Leader)
}

func TestSplitController_ChildEnsembleMemberDiesDuringBootstrap(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	// Left child: 2/3 respond, 1 dead — quorum still met.
	// ls1 has higher offset so pickLeader deterministically chooses it.
	rpcMock.GetNode(ls1).NewTermResponse(0, 0, nil)
	rpcMock.GetNode(ls2).NewTermResponse(0, -1, nil)
	rpcMock.GetNode(ls3).NewTermResponse(0, 0, errors.New("connection refused"))
	queueChildResetResponses(rpcMock, ls1, ls2)

	// Right child: 2/3 respond, 1 dead.
	// rs1 has higher offset so pickLeader deterministically chooses it.
	rpcMock.GetNode(rs1).NewTermResponse(0, 0, nil)
	rpcMock.GetNode(rs2).NewTermResponse(0, 0, errors.New("connection refused"))
	rpcMock.GetNode(rs3).NewTermResponse(0, -1, nil)
	queueChildResetResponses(rpcMock, rs1, rs3)

	// AddFollower on parent for each member of the children
	queueChildObserverResponses(rpcMock, ps1)

	// Queue CatchUp and Cutover responses for completion. rs2 is dead: rs3
	// makes the majority of the right child.
	queueCatchUpResponses(rpcMock)
	queueCutoverResponses(rpcMock)
	rpcMock.FailNode(rs2, errors.New("connection refused"))
	for range 2 {
		rpcMock.GetNode(rs3).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	}

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
		// Success — split completed despite dead ensemble members
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
}

// supportedFeaturesExcept reports every data server as supporting the
// features of this binary, except for one data server that doesn't support
// the given feature.
func supportedFeaturesExcept(dataServer *proto.DataServerIdentity, unsupported proto.Feature) feature.Supplier {
	return func(dataServers []*proto.DataServerIdentity) map[string][]proto.Feature {
		features := make(map[string][]proto.Feature, len(dataServers))
		for _, server := range dataServers {
			supported := feature.SupportedFeatures()
			if server.GetNameOrDefault() == dataServer.GetNameOrDefault() {
				supported = slices.DeleteFunc(supported, func(f proto.Feature) bool { return f == unsupported })
			}
			features[server.GetNameOrDefault()] = supported
		}
		return features
	}
}

// A child inherits the features enabled on the parent, and its clean term
// must pin them once the split has passed its point of no return: the child
// leader refuses to lead otherwise, and the split can then neither complete
// nor abort, leaving the child's key range unavailable. A child whose ensemble
// has a member that doesn't support one of those features must stop the split
// before the parent is frozen or fenced, so that the split is aborted.
func TestSplitController_ChildEnsembleWithoutParentFeature(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)

	// Every feature is enabled on the parent, and rs3, a follower of the
	// right child, doesn't support ordered writes, e.g. during a rolling
	// upgrade
	rpcMock.GetNode(ps1).SetEnabledFeatures(feature.SupportedFeatures())
	supplier := supportedFeaturesExcept(rs3, proto.Feature_FEATURE_ORDERED_WRITES)

	queueBootstrapResponses(rpcMock)
	// Every Bootstrap attempt adds the members of the left child as observers
	// again
	for range 60 {
		rpcMock.GetNode(ps1).AddFollowerResponse(nil)
	}
	queueCatchUpResponses(rpcMock)
	// The abort removes the child observers from the parent leader
	for range 6 {
		rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
	}

	sc := NewSplitController(SplitControllerConfig{
		Namespace:                 constant.DefaultNamespace,
		ParentShardId:             0,
		Split:                     testSplit,
		Metadata:                  metadata,
		RpcProvider:               rpcMock,
		EventListener:             listener,
		SupportedFeaturesSupplier: supplier,
		SplitTimeout:              2 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.aborts:
	case <-listener.completions:
		t.Fatal("Split should have been aborted")
	case <-time.After(10 * time.Second):
		t.Fatal("Split was not aborted in time")
	}

	// The parent was never frozen, nor fenced: only the abort lifted a freeze
	for _, r := range drainFreezeShardRequests(rpcMock.GetNode(ps1)) {
		assert.False(t, r.Frozen, "the parent was frozen")
	}
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(node)), "NewTerm requests to %s", node.GetPublic())
	}

	// The parent leader checked the features that each child's ensemble
	// supports: all of them for the left child, the ones of rs3 for the right
	for range 3 {
		rpcMock.GetNode(ps1).ExpectAddFollowerRequestWithFeatures(t, 0, 5, feature.SupportedFeatures())
	}
	rpcMock.GetNode(ps1).ExpectAddFollowerRequestWithFeatures(t, 0, 5,
		supplier([]*proto.DataServerIdentity{rs3})[rs3.GetNameOrDefault()])

	// The parent is back without the split, and the children are gone
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Nil(t, shards[0].GetSplit())
	assert.Equal(t, proto.ShardStatusSteadyState, shards[0].GetStatusOrDefault())
	assert.EqualValues(t, 5, shards[0].GetTerm())
	assert.NotContains(t, shards, int64(1))
	assert.NotContains(t, shards, int64(2))
}

// TestSplitController_DetachChildrenIsAllOrNothing verifies that the children
// are detached, and the parent marked for deletion, in a single status update.
// With a child gone, none of the shards is updated: detaching the other child
// and deleting the parent would leave the hash range of the missing child
// without a shard.
func TestSplitController_DetachChildrenIsAllOrNothing(t *testing.T) {
	_, statusRes, _ := setupSplitTest(t, proto.SplitPhaseCutover)
	require.NoError(t, statusRes.DeleteShardStatus(constant.DefaultNamespace, 2))

	sc := &SplitController{
		namespace:     constant.DefaultNamespace,
		parentShardId: 0,
		leftChildId:   1,
		rightChildId:  2,
		metadata:      statusRes,
		logger:        slog.Default(),
	}
	require.Error(t, sc.detachChildren())

	ns := loadTestStatus(t, statusRes).Namespaces[constant.DefaultNamespace]
	assert.NotNil(t, ns.Shards[0].Split, "parent split metadata should be kept")
	assert.Equal(t, proto.ShardStatusSteadyState, ns.Shards[0].GetStatusOrDefault())
	assert.NotNil(t, ns.Shards[1].Split, "left child split metadata should be kept")
}

// A status load error is not taken for a completed split: Finalize, which is
// retried until the split completes, returns it.
func TestSplitController_FinalizeReturnsShardStatusLoadError(t *testing.T) {
	_, statusRes, _ := setupSplitTest(t, proto.SplitPhaseFinalize)
	metadata := &shardStatusFailingMetadata{Metadata: statusRes}
	metadata.failures.Store(2)

	sc := &SplitController{
		namespace:     constant.DefaultNamespace,
		parentShardId: 0,
		leftChildId:   1,
		rightChildId:  2,
		metadata:      metadata,
		logger:        slog.Default(),
	}
	_, _, err := sc.currentPhase()
	require.ErrorContains(t, err, "status unavailable")
	require.ErrorContains(t, sc.runFinalize(), "status unavailable")

	phase, exists, err := sc.currentPhase()
	require.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, proto.SplitPhaseFinalize, phase)
}

// An abort keeps the split until it can load the parent: it would otherwise
// remove the split without unfreezing the parent, which then keeps rejecting
// writes. The retried abort unfreezes the parent and removes the split.
func TestSplitController_AbortReturnsShardStatusLoadError(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	metadata := &shardStatusFailingMetadata{Metadata: statusRes}
	metadata.failures.Store(1)

	sc := &SplitController{
		namespace:     constant.DefaultNamespace,
		parentShardId: 0,
		leftChildId:   1,
		rightChildId:  2,
		metadata:      metadata,
		rpcProvider:   rpcMock,
		eventListener: listener,
		logger:        slog.Default(),
	}
	require.ErrorContains(t, sc.abort(), "status unavailable")
	assert.Empty(t, drainFreezeShardRequests(rpcMock.GetNode(ps1)))
	assert.NotNil(t, loadTestStatus(t, statusRes).Namespaces[constant.DefaultNamespace].Shards[0].GetSplit())

	require.NoError(t, sc.abort())
	requests := drainFreezeShardRequests(rpcMock.GetNode(ps1))
	require.Len(t, requests, 1)
	assert.False(t, requests[0].Frozen)

	shards := loadTestStatus(t, statusRes).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Nil(t, shards[0].GetSplit())
	assert.NotContains(t, shards, int64(1))
	assert.NotContains(t, shards, int64(2))
	select {
	case <-listener.aborts:
	default:
		t.Fatal("the split abort was not notified")
	}
}

// patchFailingMetadata fails the namespace status patches while failures is
// positive, each failed patch decrementing it.
type patchFailingMetadata struct {
	coordmetadata.Metadata
	failures atomic.Int32
}

func (m *patchFailingMetadata) PatchNamespaceStatus(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
	if m.failures.Add(-1) >= 0 {
		return errors.New("store unavailable")
	}
	return m.Metadata.PatchNamespaceStatus(namespace, modify)
}

// A failed status write of the split is retried with the step that made it,
// instead of stopping the split. A shard that is gone stops it.
func TestSplitController_RetriesFailedStatusWrite(t *testing.T) {
	_, statusRes, _ := setupSplitTest(t, proto.SplitPhaseBootstrap)
	metadata := &patchFailingMetadata{Metadata: statusRes}
	metadata.failures.Store(1)

	sc := &SplitController{
		namespace:     constant.DefaultNamespace,
		parentShardId: 0,
		leftChildId:   1,
		rightChildId:  2,
		metadata:      metadata,
		logger:        slog.Default(),
	}
	err := sc.updatePhase(proto.SplitPhaseCatchUp)
	require.ErrorContains(t, err, "store unavailable")
	var permanent *backoff.PermanentError
	assert.False(t, errors.As(err, &permanent), "a failed write stops the split")

	require.NoError(t, sc.updatePhase(proto.SplitPhaseCatchUp))
	phase, exists, err := sc.currentPhase()
	require.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, proto.SplitPhaseCatchUp, phase)

	require.NoError(t, statusRes.DeleteShardStatus(constant.DefaultNamespace, 2))
	err = sc.updateChildMeta(2, func(meta *proto.ShardMetadata) {})
	assert.True(t, errors.As(err, &permanent), "a missing shard doesn't stop the split")
}

// --- Point of no return ---

// setBootstrappedState records what Bootstrap leaves behind: the child leaders
// ls1 and rs1, elected at the parent's term 5.
func setBootstrappedState(t *testing.T, metadata coordmetadata.Metadata) {
	t.Helper()
	status := loadTestStatus(t, metadata)
	ns := status.Namespaces[constant.DefaultNamespace]
	ns.Shards[0].Split.ParentTermAtBootstrap = 5
	ns.Shards[0].Split.ChildLeadersAtBootstrap = map[int64]string{1: ls1.Internal, 2: rs1.Internal}
	ns.Shards[1].Term = 5
	ns.Shards[1].Leader = ls1
	ns.Shards[2].Term = 5
	ns.Shards[2].Leader = rs1
	updateTestStatusShards(t, metadata, status, 0, 1, 2)
}

// queueNewTermResponses queues a successful NewTerm response on each node.
func queueNewTermResponses(rpcMock *rpctest.RpcProvider, nodes ...*proto.DataServerIdentity) {
	for _, node := range nodes {
		rpcMock.GetNode(node).NewTermResponse(5, 105, nil)
	}
}

// queueCutoverDrainResponses queues the responses Cutover needs to reach the
// point of no return: the parent freeze, and both children reporting its tail.
func queueCutoverDrainResponses(rpcMock *rpctest.RpcProvider) {
	rpcMock.GetNode(ps1).FreezeShardResponse(105, nil)
	queueChildrenAppliedResponses(rpcMock, 105)
}

// assertSplitCompleted verifies the final status of a completed split: the
// parent is Deleting, and the children have their leaders in the given terms.
func assertSplitCompleted(t *testing.T, metadata coordmetadata.Metadata, leftTerm int64, rightTerm int64) {
	t.Helper()
	ns := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace]

	parentMeta := ns.Shards[0]
	assert.Equal(t, proto.ShardStatusDeleting, parentMeta.Status)
	assert.Nil(t, parentMeta.Split)
	assert.Nil(t, parentMeta.Leader)

	for childId, expected := range map[int64]struct {
		leader *proto.DataServerIdentity
		term   int64
	}{1: {ls1, leftTerm}, 2: {rs1, rightTerm}} {
		childMeta := ns.Shards[childId]
		assert.Nil(t, childMeta.Split, "child %d", childId)
		assert.Equal(t, expected.term, childMeta.Term, "child %d", childId)
		assert.True(t, gproto.Equal(expected.leader, childMeta.Leader), "child %d", childId)
	}
}

// TestSplitController_FinalizeRetriesAfterFailure verifies that a failure past
// the point of no return is retried: the split must complete, not fall back to
// Bootstrap (the parent term no longer matches the one Bootstrap recorded) and
// then get aborted, leaving the parent fenced and without a leader.
func TestSplitController_FinalizeRetriesAfterFailure(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, statusRes)
	queueCutoverDrainResponses(rpcMock)

	// First attempt: the left child leader fails to start leading
	queueNewTermResponses(rpcMock, ps1, ps2, ps3, ls1, ls2, ls3)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(errors.New("transient failure"))

	// Second attempt
	queueNewTermResponses(rpcMock, ps1, ps2, ps3, ls1, ls2, ls3, rs1, rs2, rs3)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	// Both attempts fenced the parent with the term of the point of no
	// return, and each one re-elected the left child in a new term
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		reqs := drainNewTermRequests(rpcMock.GetNode(node))
		require.Len(t, reqs, 2)
		for _, r := range reqs {
			assert.Equal(t, int64(6), r.Term)
		}
	}
	rpcMock.GetNode(ls1).ExpectBecomeLeaderRequest(t, 1, 6, 3)
	rpcMock.GetNode(ls1).ExpectBecomeLeaderRequest(t, 1, 7, 3)
	rpcMock.GetNode(rs1).ExpectBecomeLeaderRequest(t, 2, 6, 3)

	assertSplitCompleted(t, statusRes, 7, 6)
}

// TestSplitController_ResumeFromFinalize verifies that a split resumed past the
// point of no return, e.g. after a coordinator restart, completes: the parent is
// fenced with the term it got at the point of no return, and both children are
// re-elected in a new term, including the one already re-elected before.
func TestSplitController_ResumeFromFinalize(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	setBootstrappedState(t, statusRes)

	// The previous coordinator passed the point of no return, and re-elected
	// the left child in term 6
	status := loadTestStatus(t, statusRes)
	ns := status.Namespaces[constant.DefaultNamespace]
	ns.Shards[0].Term = 6
	ns.Shards[0].Leader = nil
	ns.Shards[0].Status = proto.ShardStatusElection
	ns.Shards[1].Term = 6
	updateTestStatusShards(t, statusRes, status, 0, 1)

	queueNewTermResponses(rpcMock, ps1, ps2, ps3, ls1, ls2, ls3, rs1, rs2, rs3)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		reqs := drainNewTermRequests(rpcMock.GetNode(node))
		require.Len(t, reqs, 1)
		assert.Equal(t, int64(6), reqs[0].Term)
	}
	rpcMock.GetNode(ls1).ExpectBecomeLeaderRequest(t, 1, 7, 3)
	rpcMock.GetNode(rs1).ExpectBecomeLeaderRequest(t, 2, 6, 3)

	assertSplitCompleted(t, statusRes, 7, 6)
}

// A split resumed past the point of no return, after a coordinator restart,
// while a member of a child ensemble is down: that member has not completed
// its handshake with this coordinator, so it counts as supporting no feature,
// and the features negotiated over the child's ensemble come out empty. The
// child inherited the features enabled on the parent, and its leader refuses
// to lead a term that doesn't pin them: the clean term must pin the features
// that the fenced members report as enabled, or the child's key range stays
// unavailable until the member is back.
func TestSplitController_FinalizePinsEnabledFeaturesWithUnknownMember(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	setBootstrappedState(t, statusRes)

	// The previous coordinator passed the point of no return
	status := loadTestStatus(t, statusRes)
	parent := status.Namespaces[constant.DefaultNamespace].Shards[0]
	parent.Term = 6
	parent.Leader = nil
	parent.Status = proto.ShardStatusElection
	updateTestStatusShards(t, statusRes, status, 0)

	// The children inherited the features enabled on the parent, every one
	// but ordered writes, and their leaders refuse to lead a term that doesn't
	// pin them
	enabled := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION}
	rpcMock.GetNode(ls1).SetEnabledFeatures(enabled)
	rpcMock.GetNode(rs1).SetEnabledFeatures(enabled)

	// rs3, a follower of the right child, is down, and its features are
	// unknown
	supplier := newTestFeaturesSupplier()
	for _, node := range []*proto.DataServerIdentity{ls1, ls2, ls3, rs1, rs2} {
		supplier.set(node, feature.SupportedFeatures()...)
	}
	rpcMock.FailNode(rs3, errors.New("data server is down"))

	// Each attempt fences the parent and re-elects both children. The first
	// one finds the features already enabled on the right child, and the
	// second one pins them.
	for range 2 {
		queueNewTermResponses(rpcMock, ps1, ps2, ps3)
		for _, node := range []*proto.DataServerIdentity{ls1, ls2, ls3, rs1, rs2} {
			rpcMock.GetNode(node).NewTermResponseWithFeatures(5, 105, enabled, nil)
		}
		rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	}
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:                 constant.DefaultNamespace,
		ParentShardId:             0,
		Split:                     testSplit,
		Metadata:                  statusRes,
		RpcProvider:               rpcMock,
		EventListener:             listener,
		SupportedFeaturesSupplier: supplier.supply,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	// The right child's leader was asked to lead only in the term that pins
	// the enabled features
	rpcMock.GetNode(rs1).ExpectNewTermRequestWithFeatures(t, 2, 6, nil)
	rpcMock.GetNode(rs1).ExpectNewTermRequestWithFeatures(t, 2, 7, enabled)
	rpcMock.GetNode(rs1).ExpectBecomeLeaderRequestWithFeatures(t, 2, 7, 3, enabled)

	assertSplitCompleted(t, statusRes, 7, 7)
}

// A member of a child ensemble that takes part in the child's clean term must
// support the features already enabled on the child, as in a leader election:
// a data server that predates the pinning of the term's features accepts a
// term that pins features it doesn't support, and would apply the child's
// entries with different semantics. The child must not get a leader then,
// even though the enabled features could be pinned without the member whose
// support is unknown.
func TestSplitController_FinalizeRejectsChildEnsembleMissingEnabledFeature(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	setBootstrappedState(t, statusRes)

	// The previous coordinator passed the point of no return
	status := loadTestStatus(t, statusRes)
	parent := status.Namespaces[constant.DefaultNamespace].Shards[0]
	parent.Term = 6
	parent.Leader = nil
	parent.Status = proto.ShardStatusElection
	updateTestStatusShards(t, statusRes, status, 0)

	enabled := feature.SupportedFeatures()
	rpcMock.GetNode(ls1).SetEnabledFeatures(enabled)
	rpcMock.GetNode(rs1).SetEnabledFeatures(enabled)

	// rs2 runs an old binary, without ordered writes, which accepts any term.
	// rs3 is down, and its features are unknown.
	oldFeatures := []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM, proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION}
	supplier := newTestFeaturesSupplier()
	for _, node := range []*proto.DataServerIdentity{ls1, ls2, ls3, rs1} {
		supplier.set(node, feature.SupportedFeatures()...)
	}
	supplier.set(rs2, oldFeatures...)
	rpcMock.FailNode(rs3, errors.New("data server is down"))

	for range 2 {
		queueNewTermResponses(rpcMock, ps1, ps2, ps3)
		for _, node := range []*proto.DataServerIdentity{ls1, ls2, ls3, rs1} {
			rpcMock.GetNode(node).NewTermResponseWithFeatures(5, 105, enabled, nil)
		}
		rpcMock.GetNode(rs2).NewTermResponseWithFeatures(5, 105, oldFeatures, nil)
		rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	}

	sc := NewSplitController(SplitControllerConfig{
		Namespace:                 constant.DefaultNamespace,
		ParentShardId:             0,
		Split:                     testSplit,
		Metadata:                  statusRes,
		RpcProvider:               rpcMock,
		EventListener:             listener,
		SupportedFeaturesSupplier: supplier.supply,
	})
	defer sc.Close()

	// Every attempt fails before asking the right child's leader to lead, and
	// the next one doesn't pin the enabled features either
	rpcMock.GetNode(rs1).ExpectNewTermRequestWithFeatures(t, 2, 6, nil)
	rpcMock.GetNode(rs1).ExpectNewTermRequestWithFeatures(t, 2, 7, nil)
	rpcMock.GetNode(rs1).ExpectNoBecomeLeaderRequest(t)

	select {
	case <-listener.completions:
		t.Fatal("Split should not have completed")
	default:
	}
}

// TestSplitController_FinalizeOutlivesSplitTimeout verifies that the split
// timeout, which aborts a split that has not passed the point of no return yet,
// does not stop Finalize: the split completes even though the timeout expires
// while Finalize is running.
func TestSplitController_FinalizeOutlivesSplitTimeout(t *testing.T) {
	rpcMock, statusRes, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, statusRes)
	queueCutoverDrainResponses(rpcMock)

	// ps3 does not answer the parent fence, which only completes, with the
	// quorum of ps1 and ps2, once its NewTerm times out: after the split timeout
	queueNewTermResponses(rpcMock, ps1, ps2, ls1, ls2, ls3, rs1, rs2, rs3)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      statusRes,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  2 * time.Second,
	})
	defer sc.Close()

	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	assertSplitCompleted(t, statusRes, 6, 6)
}

// A child applies the parent's entries with the split filter only while it
// observes the parent: once re-elected, it would apply the rest without it, and
// keep the records of the other child. Cutover must not pass the point of no
// return while a child received the tail of the parent, but did not apply it.
func TestSplitController_CutoverWaitsForChildrenToApplyTail(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)

	// The parent is frozen at 105: the left child received the whole tail, but
	// applied it only up to 100
	rpcMock.GetNode(ps1).FreezeShardResponse(105, nil)
	rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 100)
	rpcMock.GetNode(rs1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(rs2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      metadata,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	// Cutover polls the left child again, without passing the point of no return
	rpcMock.GetNode(ls1).ExpectGetStatusRequest(t, 1)
	rpcMock.GetNode(ls1).ExpectGetStatusRequest(t, 1)
	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.Equal(t, proto.SplitPhaseCutover, parent.GetSplit().GetPhaseOrDefault())
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(node)), "NewTerm requests to %s", node.GetPublic())
	}

	// Once the left child applied the tail too, the split completes
	rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	rpcMock.GetNode(ls2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	queueNewTermResponses(rpcMock, ps1, ps2, ps3)
	queueChildrenReelectionResponses(rpcMock)
	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
	assertSplitCompleted(t, metadata, 6, 6)
}

// Every member of a child's ensemble gets the parent's data as an observer of
// the parent, so that a majority of the child holds it before the split passes
// the point of no return. Bootstrap resets each fenced member to an empty
// copy, and doesn't elect the child: its members get their data from the
// parent until Finalize elects it.
func TestSplitController_BootstrapAddsEveryChildMemberAsObserver(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	queueBootstrapResponses(rpcMock)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      metadata,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})

	for child, members := range map[int64][]*proto.DataServerIdentity{1: {ls1, ls2, ls3}, 2: {rs1, rs2, rs3}} {
		for _, member := range members {
			rpcMock.GetNode(member).ExpectDeleteShardRequest(t, child, 5)
		}
	}
	observers := make(map[int64][]string)
	for range 6 {
		if r := rpcMock.GetNode(ps1).ExpectAddFollowerRequest(t, 0, 5); r != nil {
			assert.True(t, r.Observer)
			observers[r.GetTargetShard()] = append(observers[r.GetTargetShard()], r.FollowerName)
		}
	}
	assert.ElementsMatch(t, []string{ls1.Internal, ls2.Internal, ls3.Internal}, observers[1])
	assert.ElementsMatch(t, []string{rs1.Internal, rs2.Internal, rs3.Internal}, observers[2])
	rpcMock.GetNode(ls1).ExpectNoBecomeLeaderRequest(t)
	rpcMock.GetNode(rs1).ExpectNoBecomeLeaderRequest(t)

	// Closing the split controller aborts the split, which removes every
	// observer from the parent leader
	for range 6 {
		rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
	}
	sc.Close()
	removed := make(map[int64][]string)
	for range 6 {
		if r := rpcMock.GetNode(ps1).ExpectRemoveObserverRequest(t, 0, 5); r != nil {
			removed[r.TargetShard] = append(removed[r.TargetShard], r.FollowerName)
		}
	}
	assert.ElementsMatch(t, observers[1], removed[1])
	assert.ElementsMatch(t, observers[2], removed[2])
}

// The split must not pass the point of no return before a majority of each
// child holds the parent's data: past it, the parent gets deleted. The child
// leader must be part of that majority, as Finalize elects it again: its
// followers can't have entries that it doesn't have.
func TestSplitController_CutoverWaitsForChildMajority(t *testing.T) {
	for _, test := range []struct {
		name string
		// The offsets that the leader and the followers of the left child
		// applied, out of the 105 of the frozen parent
		leader, followers int64
	}{
		{name: "leader only", leader: 105, followers: 100},
		{name: "followers only", leader: 100, followers: 105},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
			setBootstrappedState(t, metadata)

			// The parent is frozen at 105, and the right child applied all of it
			rpcMock.GetNode(ps1).FreezeShardResponse(105, nil)
			rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, test.leader)
			rpcMock.GetNode(ls2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, test.followers)
			rpcMock.GetNode(ls3).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, test.followers)
			for _, member := range []*proto.DataServerIdentity{rs1, rs2} {
				rpcMock.GetNode(member).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
			}

			sc := NewSplitController(SplitControllerConfig{
				Namespace:     constant.DefaultNamespace,
				ParentShardId: 0,
				Split:         testSplit,
				Metadata:      metadata,
				RpcProvider:   rpcMock,
				EventListener: listener,
				SplitTimeout:  30 * time.Second,
			})
			defer sc.Close()

			// Cutover polls the left child again, without passing the point of
			// no return
			rpcMock.GetNode(ls1).ExpectGetStatusRequest(t, 1)
			rpcMock.GetNode(ls1).ExpectGetStatusRequest(t, 1)
			parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
			assert.Equal(t, proto.SplitPhaseCutover, parent.GetSplit().GetPhaseOrDefault())
			for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
				assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(node)), "NewTerm requests to %s", node.GetPublic())
			}

			// Once the leader and a follower applied the whole tail, the split
			// completes
			rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
			rpcMock.GetNode(ls2).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
			queueNewTermResponses(rpcMock, ps1, ps2, ps3)
			queueChildrenReelectionResponses(rpcMock)
			select {
			case <-listener.completions:
			case <-listener.aborts:
				t.Fatal("Split should not have been aborted")
			case <-time.After(30 * time.Second):
				t.Fatal("Split did not complete in time")
			}
			assertSplitCompleted(t, metadata, 6, 6)
		})
	}
}

// --- Parent Leader Elections Around the Point of No Return ---

// holdingMetadata holds the first shard status update made through it while
// hold returns true, until release is closed: held is closed once the update
// waits, and written once it is done.
type holdingMetadata struct {
	coordmetadata.Metadata
	hold    func() bool
	once    sync.Once
	held    chan struct{}
	release chan struct{}
	written chan struct{}
}

func newHoldingMetadata(metadata coordmetadata.Metadata, hold func() bool) *holdingMetadata {
	return &holdingMetadata{
		Metadata: metadata,
		hold:     hold,
		held:     make(chan struct{}),
		release:  make(chan struct{}),
		written:  make(chan struct{}),
	}
}

func (m *holdingMetadata) write(update func() error) error {
	holding := false
	if m.hold() {
		m.once.Do(func() { holding = true })
	}
	if !holding {
		return update()
	}
	close(m.held)
	<-m.release
	err := update()
	close(m.written)
	return err
}

func (m *holdingMetadata) UpdateShardStatus(namespace string, shard int64, shardMetadata *proto.ShardMetadata) error {
	return m.write(func() error { return m.Metadata.UpdateShardStatus(namespace, shard, shardMetadata) })
}

func (m *holdingMetadata) PatchNamespaceStatus(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
	return m.write(func() error { return m.Metadata.PatchNamespaceStatus(namespace, modify) })
}

func (m *holdingMetadata) PatchShardStatus(namespace string, shard int64,
	modify func(*proto.ShardMetadata) (bool, error)) error {
	return m.write(func() error { return m.Metadata.PatchShardStatus(namespace, shard, modify) })
}

// requireClosed waits for the channel to be closed.
func requireClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for "+what)
	}
}

// queueParentElectionResponses queues what an election of the parent needs to
// elect a leader, whichever member it picks.
func queueParentElectionResponses(rpcMock *rpctest.RpcProvider) {
	queueNewTermResponses(rpcMock, ps1, ps2, ps3)
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		rpcMock.GetNode(node).BecomeLeaderResponse(nil)
	}
}

// queueChildrenReelectionResponses queues what Finalize needs to re-elect the
// children in a clean term.
func queueChildrenReelectionResponses(rpcMock *rpctest.RpcProvider) {
	queueNewTermResponses(rpcMock, ls1, ls2, ls3, rs1, rs2, rs3)
	rpcMock.GetNode(ls1).BecomeLeaderResponse(nil)
	rpcMock.GetNode(rs1).BecomeLeaderResponse(nil)
}

// assertParentNotElected checks that the election of the parent stopped
// without electing a leader, that only Finalize fenced the parent, and that
// the split completed.
func assertParentNotElected(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata,
	elected <-chan *proto.DataServerIdentity) {
	t.Helper()
	assert.Nil(t, requireElectionEnded(t, elected), "the parent was elected")
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		reqs := drainNewTermRequests(rpcMock.GetNode(node))
		require.Len(t, reqs, 1, "NewTerm requests to %s", node.GetPublic())
		assert.EqualValues(t, 6, reqs[0].Term)
	}
	assertSplitCompleted(t, metadata, 6, 6)
}

// A leader election of the parent that starts right before the split passes
// the point of no return, e.g. because the parent's leader fails as the
// children receive the end of its tail, must not elect the parent once the
// split passed it. The children hold the parent's data only up to its frozen
// head: the writes a new leader accepted would be lost when the parent is
// deleted.
func TestSplitController_ParentElectionAfterPointOfNoReturn(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	queueCutoverDrainResponses(rpcMock)
	// Finalize fences the parent
	queueNewTermResponses(rpcMock, ps1, ps2, ps3)

	// The election reads the parent before the point of no return...
	holding := newHoldingMetadata(metadata, func() bool { return true })
	elected := startElection(t, holding, rpcMock, 0)
	requireClosed(t, holding.held, "the election to start")

	// ...and makes its first status update once Finalize fenced the parent
	split := newHoldingMetadata(metadata, func() bool {
		parent, _ := testShardMetadata(metadata, constant.DefaultNamespace, 0)
		return len(parent.GetSplit().GetChildShardIds()) > 0 &&
			parent.GetSplit().GetPhaseOrDefault() == proto.SplitPhaseFinalize
	})
	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      split,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()
	requireClosed(t, split.held, "Finalize to fence the parent")
	close(holding.release)
	requireClosed(t, holding.written, "the election's first status update")

	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.True(t, len(parent.GetSplit().GetChildShardIds()) > 0 &&
		parent.GetSplit().GetPhaseOrDefault() == proto.SplitPhaseFinalize, "split metadata: %v", parent.GetSplit())
	assert.Equal(t, proto.ShardStatusElection, parent.GetStatus())
	assert.EqualValues(t, 6, parent.GetTerm())

	queueParentElectionResponses(rpcMock)
	queueChildrenReelectionResponses(rpcMock)
	close(split.release)
	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}

	assertParentNotElected(t, rpcMock, metadata, elected)
}

// The same election must not bring the parent back either if its first status
// update lands once the split completed, and marked the parent for deletion.
func TestSplitController_ParentElectionAfterSplitCompleted(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	queueCutoverDrainResponses(rpcMock)
	queueNewTermResponses(rpcMock, ps1, ps2, ps3)
	queueChildrenReelectionResponses(rpcMock)

	holding := newHoldingMetadata(metadata, func() bool { return true })
	elected := startElection(t, holding, rpcMock, 0)
	requireClosed(t, holding.held, "the election to start")

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      metadata,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()
	select {
	case <-listener.completions:
	case <-listener.aborts:
		t.Fatal("Split should not have been aborted")
	case <-time.After(30 * time.Second):
		t.Fatal("Split did not complete in time")
	}
	close(holding.release)
	requireClosed(t, holding.written, "the election's first status update")

	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.Equal(t, proto.ShardStatusDeleting, parent.GetStatus())
	assert.Nil(t, parent.GetSplit())

	queueParentElectionResponses(rpcMock)
	assertParentNotElected(t, rpcMock, metadata, elected)
}

// A leader election of the parent that starts after the last check of the
// observer cursors, right before the split passes the point of no return,
// closes the observer cursors. The split must start over from Bootstrap
// instead of passing it: Finalize would fence the parent once the election had
// elected a leader, and the writes that leader accepted would be lost.
func TestSplitController_ParentElectionBeforePointOfNoReturn(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	queueCutoverDrainResponses(rpcMock)

	// The split is about to pass the point of no return...
	split := newHoldingMetadata(metadata, func() bool { return true })
	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      split,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()
	requireClosed(t, split.held, "the split to reach the point of no return")

	// ...when a leader election of the parent starts
	elected := startElection(t, metadata, rpcMock, 0)
	expectParentFenced(t, rpcMock, 6)
	close(split.release)
	requireClosed(t, split.written, "the split's status update")

	require.Eventually(t, func() bool {
		parent, _ := testShardMetadata(metadata, constant.DefaultNamespace, 0)
		return parent.GetSplit().GetPhaseOrDefault() == proto.SplitPhaseBootstrap
	}, 10*time.Second, 10*time.Millisecond, "the split did not start over from Bootstrap")
	electParentLeader(t, rpcMock, elected)

	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.Equal(t, proto.ShardStatusSteadyState, parent.GetStatus())
	assert.EqualValues(t, 6, parent.GetTerm())
	assert.Equal(t, ps2.GetPublic(), parent.GetLeader().GetPublic())
	for _, child := range []int64{1, 2} {
		assert.Equal(t, proto.SplitPhaseBootstrap,
			requireShardMetadata(t, metadata, constant.DefaultNamespace, child).GetSplit().GetPhaseOrDefault())
	}
	// Only the election fenced the parent
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(node)), "NewTerm requests to %s", node.GetPublic())
	}

	// Closing the split controller aborts the split, which removes the child
	// observers from the parent leader
	for range 6 {
		rpcMock.GetNode(ps2).RemoveObserverResponse(nil)
	}
}

// A leader election of the parent that completed before Cutover starts, e.g.
// while the coordinator restarts, closed the observer cursors. Cutover must
// notice it and start over from Bootstrap: it freezes the new leader, so the
// check of the point of no return compares the parent with the new leader and
// passes, and the children can report the new leader's frozen head while they
// hold the entries of the old one. Finalize would then complete the split
// without the writes that the new leader accepted.
func TestSplitController_ParentElectionBeforeCutover(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)

	// ps2 was elected in term 6 since Bootstrap
	status := loadTestStatus(t, metadata)
	status.Namespaces[constant.DefaultNamespace].Shards[0].Term = 6
	status.Namespaces[constant.DefaultNamespace].Shards[0].Leader = ps2
	updateTestStatusShards(t, metadata, status, 0)

	// The children already report the head that ps2 is frozen at
	rpcMock.GetNode(ps2).FreezeShardResponse(105, nil)
	queueChildrenAppliedResponses(rpcMock, 105)

	// Bootstrap again: the children are fenced at term 6 (the *1 nodes have the
	// highest offset and stay leaders) and added as observers on ps2
	for _, child := range [][]*proto.DataServerIdentity{{ls1, ls2, ls3}, {rs1, rs2, rs3}} {
		rpcMock.GetNode(child[0]).NewTermResponse(5, 106, nil)
		rpcMock.GetNode(child[1]).NewTermResponse(5, 105, nil)
		rpcMock.GetNode(child[2]).NewTermResponse(5, 105, nil)
		queueChildResetResponses(rpcMock, child...)
	}
	queueChildObserverResponses(rpcMock, ps2)

	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      metadata,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()

	for range 6 {
		rpcMock.GetNode(ps2).ExpectAddFollowerRequest(t, 0, 6)
	}

	// The split did not pass the point of no return: Finalize never fenced the
	// parent
	for _, node := range []*proto.DataServerIdentity{ps1, ps2, ps3} {
		assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(node)), "NewTerm requests to %s", node.GetPublic())
	}

	// Closing the split controller aborts the split, which removes the child
	// observers from the parent leader
	for range 6 {
		rpcMock.GetNode(ps2).RemoveObserverResponse(nil)
	}
}

// A leader election of the parent that completes while Bootstrap records the
// parent's term must be kept: the parent would go back to a leader that the
// election fenced, and the split would not notice that the election closed the
// observer cursors it just added. CatchUp notices the new term instead, and the
// split starts over.
func TestSplitController_BootstrapKeepsConcurrentParentElection(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	queueBootstrapResponses(rpcMock)

	// Bootstrap is about to record the parent's term, once both children have
	// a leader...
	split := newHoldingMetadata(metadata, func() bool {
		return shardLeader(metadata, constant.DefaultNamespace, 1) != nil &&
			shardLeader(metadata, constant.DefaultNamespace, 2) != nil
	})
	sc := NewSplitController(SplitControllerConfig{
		Namespace:     constant.DefaultNamespace,
		ParentShardId: 0,
		Split:         testSplit,
		Metadata:      split,
		RpcProvider:   rpcMock,
		EventListener: listener,
		SplitTimeout:  30 * time.Second,
	})
	defer sc.Close()
	requireClosed(t, split.held, "Bootstrap to record the parent's term")

	// ...when a leader election of the parent completes
	elected := startElection(t, metadata, rpcMock, 0)
	expectParentFenced(t, rpcMock, 6)
	electParentLeader(t, rpcMock, elected)
	close(split.release)
	requireClosed(t, split.written, "Bootstrap's status update")

	parent := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	assert.EqualValues(t, 5, parent.GetSplit().GetParentTermAtBootstrap())
	assert.Equal(t, proto.ShardStatusSteadyState, parent.GetStatus())
	assert.EqualValues(t, 6, parent.GetTerm())
	assert.Equal(t, ps2.GetPublic(), parent.GetLeader().GetPublic())

	// CatchUp notices the new term, and Bootstrap fences the children again at
	// it. The first Bootstrap fenced ls1 twice: with the child's ensemble, and
	// once more after deleting its copy.
	rpcMock.GetNode(ls1).ExpectNewTermRequest(t, 1, 5, true)
	rpcMock.GetNode(ls1).ExpectNewTermRequest(t, 1, 5, true)
	rpcMock.GetNode(ls1).ExpectNewTermRequest(t, 1, 6, true)

	// Closing the split controller aborts the split, which removes the child
	// observers from the parent leader
	for range 6 {
		rpcMock.GetNode(ps2).RemoveObserverResponse(nil)
	}
}

// A split controller is started only with both children of the split: without
// them, it has nothing to drive.
func TestNewSplitControllerWithoutChildrenDoesNotStart(t *testing.T) {
	for name, split := range map[string]*proto.SplitMetadata{
		"no split":  nil,
		"one child": {ChildShardIds: []int64{1}, SplitPoint: 500},
	} {
		t.Run(name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
			sc := NewSplitController(SplitControllerConfig{
				Namespace:     constant.DefaultNamespace,
				ParentShardId: 0,
				Split:         split,
				Metadata:      metadata,
				RpcProvider:   rpcMock,
				EventListener: listener,
			})
			sc.Close()

			assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ls1)))
			assert.Empty(t, listener.aborts)
			phase, exists, err := sc.currentPhase()
			require.NoError(t, err)
			assert.True(t, exists)
			assert.Equal(t, proto.SplitPhaseBootstrap, phase)
		})
	}
}

// A split whose metadata is gone, e.g. because another coordinator completed
// or aborted it, is neither driven nor aborted.
func TestSplitControllerRunStopsWhenSplitIsRemoved(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	status := loadTestStatus(t, metadata)
	status.Namespaces[constant.DefaultNamespace].Shards[0].Split = nil
	updateTestStatusShards(t, metadata, status, 0)

	newUnstartedSplitController(t, metadata, rpcMock, listener).run()

	assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ls1)))
	assert.Empty(t, listener.aborts)
	assert.Empty(t, listener.completions)
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Contains(t, shards, int64(1))
	assert.Contains(t, shards, int64(2))
}

// A split controller closed before it could load the split leaves it for the
// next coordinator, instead of aborting it.
func TestSplitControllerRunKeepsSplitWhenClosedBeforeLoadingIt(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	failing := &hookedMetadata{
		Metadata: metadata,
		getShardStatus: func(string, int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
			return commonobject.Borrowed[*proto.ShardMetadata]{}, false, errors.New("status unavailable")
		},
	}
	sc := newUnstartedSplitController(t, failing, rpcMock, listener)
	sc.ctxCancel()
	sc.finalizeCtxCancel()

	sc.run()

	assert.Empty(t, drainFreezeShardRequests(rpcMock.GetNode(ps1)))
	assert.Empty(t, listener.aborts)
	assert.Equal(t, proto.SplitPhaseCutover, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
		GetSplit().GetPhaseOrDefault())
}

// A child that is gone stops the split before the point of no return: it
// resumes from its persisted state after a restart, and is not aborted.
func TestSplitControllerRunStopsWhenChildIsRemoved(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	rpcMock.GetNode(ls1).NewTermResponse(0, 0, nil)
	rpcMock.GetNode(ls2).NewTermResponse(0, -1, nil)
	rpcMock.GetNode(ls3).NewTermResponse(0, -1, nil)
	queueChildResetResponses(rpcMock, ls1, ls2, ls3)
	removed := &hookedMetadata{Metadata: metadata, getShardStatus: removedShardStatusLoad(t, metadata, 1)}

	newUnstartedSplitController(t, removed, rpcMock, listener).run()

	assert.Empty(t, listener.aborts)
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Equal(t, proto.SplitPhaseBootstrap, shards[0].GetSplit().GetPhaseOrDefault())
	assert.Contains(t, shards, int64(2))
}

// A child that is gone stops the split past the point of no return as well:
// it resumes from its persisted state after a restart.
func TestSplitControllerRunStopsFinalizeWhenChildIsRemoved(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	setBootstrappedState(t, metadata)
	queueNewTermResponses(rpcMock, ps1, ps2, ps3)
	removed := &hookedMetadata{Metadata: metadata, getShardStatus: removedShardStatusLoad(t, metadata, 1)}

	newUnstartedSplitController(t, removed, rpcMock, listener).run()

	assert.Empty(t, listener.completions)
	assert.Len(t, drainNewTermRequests(rpcMock.GetNode(ps1)), 1)
	assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ls1)))
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Equal(t, proto.SplitPhaseFinalize, shards[0].GetSplit().GetPhaseOrDefault())
}

// A split whose namespace is deleted ends in any phase, without a request to the
// children. They stay in the status, for their shard controllers to delete them.
func TestSplitControllerRunEndsSplitOfDeletedNamespace(t *testing.T) {
	for _, phase := range []proto.SplitPhase{
		proto.SplitPhaseBootstrap, proto.SplitPhaseCatchUp, proto.SplitPhaseCutover, proto.SplitPhaseFinalize,
	} {
		t.Run(phase.String(), func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, phase)
			setBootstrappedState(t, metadata)
			for range 6 {
				rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
			}
			rpcMock.GetNode(ps1).FreezeShardResponse(0, nil)
			metadata.DeleteNamespaceStatus(constant.DefaultNamespace)

			newUnstartedSplitController(t, metadata, rpcMock, listener).run()

			assertSplitDeleted(t, metadata, listener, 0, 1, 2)
			for _, member := range []*proto.DataServerIdentity{ps1, ls1, rs1} {
				assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(member)))
			}
			if phase != proto.SplitPhaseFinalize {
				// The parent is still there: its leader stops sending its data
				// to the children, which would create them again
				rpcMock.GetNode(ps1).ExpectRemoveObserverRequest(t, 0, 5)
			}
		})
	}
	t.Run("parent removed", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
		setBootstrappedState(t, metadata)
		metadata.DeleteNamespaceStatus(constant.DefaultNamespace)
		require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, 0))

		newUnstartedSplitController(t, metadata, rpcMock, listener).run()

		assertSplitDeleted(t, metadata, listener, 1, 2)
	})
}

// A namespace can be deleted in the middle of a step of the split: the status
// writes of the step must not revert the deletion of the shards.
func TestSplitControllerRunKeepsShardsDeletingDuringStep(t *testing.T) {
	for _, test := range []struct {
		name  string
		phase proto.SplitPhase
		// write is the status write of the split that the deletion precedes
		write   int32
		prepare func(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata)
	}{
		{name: "fence of a child", phase: proto.SplitPhaseBootstrap, write: 2,
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, _ coordmetadata.Metadata) {
				queueNewTermResponses(rpcMock, ls1, ls2, ls3)
				queueChildResetResponses(rpcMock, ls1, ls2, ls3)
			}},
		{name: "point of no return", phase: proto.SplitPhaseCutover, write: 1,
			prepare: func(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) {
				t.Helper()
				setBootstrappedState(t, metadata)
				queueCutoverDrainResponses(rpcMock)
				for range 6 {
					rpcMock.GetNode(ps1).RemoveObserverResponse(nil)
				}
			}},
		{name: "detachment of the children", phase: proto.SplitPhaseFinalize, write: 3,
			prepare: func(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) {
				t.Helper()
				setBootstrappedState(t, metadata)
				queueNewTermResponses(rpcMock, ps1, ps2, ps3)
				queueChildrenReelectionResponses(rpcMock)
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, test.phase)
			test.prepare(t, rpcMock, metadata)
			rpcMock.GetNode(ps1).FreezeShardResponse(0, nil)
			var writes atomic.Int32
			deleting := &hookedMetadata{
				Metadata: metadata,
				patchNamespaceStatus: func(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
					if writes.Add(1) == test.write {
						metadata.DeleteNamespaceStatus(namespace)
					}
					return metadata.PatchNamespaceStatus(namespace, modify)
				},
			}

			newUnstartedSplitController(t, deleting, rpcMock, listener).run()

			// One more write ends the split
			assert.Equal(t, test.write+1, writes.Load())
			assertSplitDeleted(t, metadata, listener, 0, 1, 2)
			// The members of the child accept its deletion in the term that
			// they were fenced in
			assert.GreaterOrEqual(t, requireShardMetadata(t, metadata, constant.DefaultNamespace, 1).GetTerm(), int64(5))
		})
	}
}

// An abort that fails for good is logged, and leaves the split to resume from
// its persisted state after a restart.
func TestSplitControllerRunLogsAbortFailure(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
	setBootstrappedState(t, metadata)
	failing := &hookedMetadata{Metadata: metadata, getShardStatus: permanentlyFailingShardStatusLoad(metadata, 1)}
	logs := &bytes.Buffer{}
	sc := newUnstartedSplitController(t, failing, rpcMock, listener)
	sc.logger = slog.New(slog.NewTextHandler(logs, nil))
	sc.ctxCancel()

	sc.run()

	assert.Contains(t, logs.String(), "Failed to persist the split abort")
	assert.Empty(t, listener.aborts)
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Equal(t, proto.SplitPhaseCatchUp, shards[0].GetSplit().GetPhaseOrDefault())
	assert.Contains(t, shards, int64(1))
	assert.Contains(t, shards, int64(2))
}

func TestSplitControllerDriveStateMachineReturnsShardStatusLoadError(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	failing := &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 1)}

	err := newUnstartedSplitController(t, failing, rpcMock, listener).driveStateMachine()
	assert.ErrorContains(t, err, "status unavailable")
	assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ls1)))
}

// The phase of a split is moved along with its namespace status: without it,
// there is no split to move.
func TestSplitControllerUpdatePhaseReturnsNamespaceStatusLoadError(t *testing.T) {
	for _, test := range []struct {
		name               string
		getNamespaceStatus func(string) (commonobject.Borrowed[*proto.NamespaceStatus], bool, error)
		err                string
	}{
		{name: "load error", getNamespaceStatus: failingNamespaceStatusLoad, err: "namespace status unavailable"},
		{name: "missing", getNamespaceStatus: missingNamespaceStatusLoad},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
			hooked := &hookedMetadata{Metadata: metadata, getNamespaceStatus: test.getNamespaceStatus}
			sc := newUnstartedSplitController(t, hooked, rpcMock, listener)

			err := sc.updatePhase(proto.SplitPhaseCatchUp)
			if test.err != "" {
				assert.ErrorContains(t, err, test.err)
			} else {
				assert.NoError(t, err)
			}
			for _, shard := range []int64{0, 1, 2} {
				assert.Equal(t, proto.SplitPhaseBootstrap, requireShardMetadata(t, metadata, constant.DefaultNamespace,
					shard).GetSplit().GetPhaseOrDefault())
			}
		})
	}
}

// Bootstrap starts only from a parent in steady state: the children are fenced
// at the term of its leader.
func TestSplitControllerRunBootstrapRequiresSteadyParent(t *testing.T) {
	t.Run("load error", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
		failing := &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 1)}

		assert.ErrorContains(t, newUnstartedSplitController(t, failing, rpcMock, listener).runBootstrap(),
			"status unavailable")
		assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ls1)))
	})
	t.Run("election", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
		status := loadTestStatus(t, metadata)
		status.Namespaces[constant.DefaultNamespace].Shards[0].Status = proto.ShardStatusElection
		updateTestStatusShards(t, metadata, status, 0)

		assert.ErrorContains(t, newUnstartedSplitController(t, metadata, rpcMock, listener).runBootstrap(),
			"parent shard is not in steady state")
		assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ls1)))
	})
}

// Bootstrap moves to CatchUp only once it recorded the parent term and the
// child leaders that CatchUp checks the observer cursors against.
func TestSplitControllerRunBootstrapReturnsBootstrapRecordErrors(t *testing.T) {
	for _, test := range []struct {
		name     string
		metadata func(metadata coordmetadata.Metadata) coordmetadata.Metadata
		err      string
	}{
		{name: "child status load", err: "status unavailable",
			metadata: func(metadata coordmetadata.Metadata) coordmetadata.Metadata {
				// The third load of the child follows its fence and its observers
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 1, 3)}
			}},
		{name: "status write", err: "store unavailable",
			metadata: func(metadata coordmetadata.Metadata) coordmetadata.Metadata {
				failing := &patchFailingMetadata{Metadata: metadata}
				failing.failures.Store(1)
				return failing
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
			setBootstrappedState(t, metadata)
			queueChildObserverResponses(rpcMock, ps1)
			sc := newUnstartedSplitController(t, test.metadata(metadata), rpcMock, listener)

			assert.ErrorContains(t, sc.runBootstrap(), test.err)
			assert.Equal(t, proto.SplitPhaseBootstrap, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
				GetSplit().GetPhaseOrDefault())
		})
	}
}

// A child is recorded as fenced, with its leader, only once every step of its
// fence succeeded: Bootstrap fences it again otherwise. Its term is recorded
// before its data servers are fenced with it.
func TestSplitControllerFenceAndResetChildReturnsErrors(t *testing.T) {
	queueFence := func(rpcMock *rpctest.RpcProvider) {
		for _, member := range []*proto.DataServerIdentity{ls1, ls2, ls3} {
			rpcMock.GetNode(member).NewTermResponse(0, 0, nil)
		}
	}
	for _, test := range []struct {
		name    string
		prepare func(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata
		err     string
		term    int64
	}{
		{name: "status load", err: "status unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 1, 1)}
			}},
		{name: "missing child", err: "child shard 1 not found",
			prepare: func(t *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				t.Helper()
				require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, 1))
				return metadata
			}},
		{name: "term options", err: "options unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getNamespaceTermOptions: failingTermOptionsLoad(metadata, 1)}
			}},
		{name: "term write", err: "store unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				failing := &patchFailingMetadata{Metadata: metadata}
				failing.failures.Store(1)
				return failing
			}},
		{name: "fence", err: "failed to fence child shard 1", term: 5,
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				rpcMock.GetNode(ls1).NewTermResponse(0, 0, nil)
				rpcMock.FailNode(ls2, errors.New("node down"))
				rpcMock.FailNode(ls3, errors.New("node down"))
				return metadata
			}},
		{name: "member deletion", err: "failed to reset member", term: 5,
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				queueFence(rpcMock)
				for _, member := range []*proto.DataServerIdentity{ls1, ls2, ls3} {
					rpcMock.GetNode(member).DeleteShardResponse(errors.New("delete failed"))
				}
				return metadata
			}},
		{name: "member term options", err: "options unavailable", term: 5,
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				queueFence(rpcMock)
				for _, member := range []*proto.DataServerIdentity{ls1, ls2, ls3} {
					rpcMock.GetNode(member).DeleteShardResponse(nil)
				}
				return &hookedMetadata{Metadata: metadata, getNamespaceTermOptions: failingTermOptionsLoad(metadata, 2)}
			}},
		{name: "leader write", err: "store unavailable", term: 5,
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				queueFence(rpcMock)
				queueChildResetResponses(rpcMock, ls1, ls2, ls3)
				var patches atomic.Int32
				return &hookedMetadata{
					Metadata: metadata,
					patchNamespaceStatus: func(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
						if patches.Add(1) == 2 {
							return errors.New("store unavailable")
						}
						return metadata.PatchNamespaceStatus(namespace, modify)
					},
				}
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
			sc := newUnstartedSplitController(t, test.prepare(t, rpcMock, metadata), rpcMock, listener)

			assert.ErrorContains(t, sc.fenceAndResetChild(1, 5), test.err)
			if child, exists := testShardMetadata(metadata, constant.DefaultNamespace, 1); exists {
				assert.Nil(t, child.GetLeader())
				assert.Equal(t, test.term, child.GetTerm())
			}
		})
	}
}

// The members of a child are added as observers only once the child has a
// leader: CatchUp measures the progress of the child on it.
func TestSplitControllerAddChildObserversRequiresChildLeader(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	failing := &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 1, 1)}
	sc := newUnstartedSplitController(t, failing, rpcMock, listener)
	parentRange := &proto.HashRange{Min: 0, Max: 1000}

	assert.ErrorContains(t, sc.addChildObservers(1, ps1, 5, parentRange), "status unavailable")
	assert.ErrorContains(t, sc.addChildObservers(1, ps1, 5, parentRange), "child shard 1 has no leader")
}

// CatchUp checks the observer cursors against what Bootstrap recorded in the
// split of the parent: it can't go on without them.
func TestSplitControllerRunCatchUpRequiresSplitMetadata(t *testing.T) {
	t.Run("load error", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
		failing := &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 1)}

		assert.ErrorContains(t, newUnstartedSplitController(t, failing, rpcMock, listener).runCatchUp(),
			"status unavailable")
	})
	t.Run("split removed", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
		status := loadTestStatus(t, metadata)
		status.Namespaces[constant.DefaultNamespace].Shards[0].Split = nil
		updateTestStatusShards(t, metadata, status, 0)

		assert.ErrorContains(t, newUnstartedSplitController(t, metadata, rpcMock, listener).runCatchUp(),
			"parent or split metadata missing")
	})
	t.Run("namespace deleted", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
		metadata.DeleteNamespaceStatus(constant.DefaultNamespace)

		assert.ErrorIs(t, newUnstartedSplitController(t, metadata, rpcMock, listener).runCatchUp(), errNamespaceDeleted)
	})
}

// A child without a leader has no observer cursor to be stale: its leader is
// compared with the one of Bootstrap once it has one.
func TestSplitControllerRemoveStaleChildObserversSkipsChildWithoutLeader(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
	setBootstrappedState(t, metadata)
	status := loadTestStatus(t, metadata)
	status.Namespaces[constant.DefaultNamespace].Shards[1].Leader = nil
	updateTestStatusShards(t, metadata, status, 1)
	parentMeta := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)

	failing := &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 1, 1)}
	sc := newUnstartedSplitController(t, failing, rpcMock, listener)
	_, err := sc.removeStaleChildObservers(parentMeta)
	assert.ErrorContains(t, err, "status unavailable")

	removed, err := sc.removeStaleChildObservers(parentMeta)
	require.NoError(t, err)
	assert.False(t, removed)
}

func TestSplitControllerRemoveStaleChildObserversLogsRemovalFailure(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
	setBootstrappedState(t, metadata)
	status := loadTestStatus(t, metadata)
	status.Namespaces[constant.DefaultNamespace].Shards[1].Leader = ls2
	updateTestStatusShards(t, metadata, status, 1)
	parentMeta := requireShardMetadata(t, metadata, constant.DefaultNamespace, 0)
	rpcMock.FailNode(ps1, errors.New("node down"))
	logs := &bytes.Buffer{}
	sc := newUnstartedSplitController(t, metadata, rpcMock, listener)
	sc.logger = slog.New(slog.NewTextHandler(logs, nil))

	removed, err := sc.removeStaleChildObservers(parentMeta)
	require.NoError(t, err)
	assert.True(t, removed)
	assert.Contains(t, logs.String(), "Failed to remove the stale observer")
}

// A CatchUp round measures the progress of the children against the commit
// offset of the parent leader: it can't start without one.
func TestSplitControllerRunCatchUpRoundRequiresParentLeader(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
	status := loadTestStatus(t, metadata)
	status.Namespaces[constant.DefaultNamespace].Shards[0].Leader = nil
	updateTestStatusShards(t, metadata, status, 0)
	failing := &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 1)}
	sc := newUnstartedSplitController(t, failing, rpcMock, listener)

	_, err := sc.runCatchUpRound()
	assert.ErrorContains(t, err, "status unavailable")
	_, err = sc.runCatchUpRound()
	assert.ErrorContains(t, err, "parent has no leader")
}

// A child that can't be loaded for good fails the round before it times out.
func TestSplitControllerRunCatchUpRoundReturnsChildLoadError(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
	setBootstrappedState(t, metadata)
	rpcMock.GetNode(ps1).GetStatusResponse(5, proto.ServingStatus_LEADER, 105, 105)
	failing := &hookedMetadata{Metadata: metadata, getShardStatus: permanentlyFailingShardStatusLoad(metadata, 1)}
	sc := newUnstartedSplitController(t, failing, rpcMock, listener)

	done, err := sc.runCatchUpRound()
	assert.ErrorContains(t, err, "status unavailable")
	assert.False(t, done)
}

// A Cutover step that fails is retried from the start of Cutover, without
// passing the point of no return.
func TestSplitControllerRunCutoverReturnsErrors(t *testing.T) {
	for _, test := range []struct {
		name    string
		prepare func(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata
		err     string
	}{
		{name: "cursors check", err: "status unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 1)}
			}},
		{name: "parent load", err: "status unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 2)}
			}},
		{name: "parent leader", err: "parent shard has no leader",
			prepare: func(t *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				t.Helper()
				status := loadTestStatus(t, metadata)
				status.Namespaces[constant.DefaultNamespace].Shards[0].Leader = nil
				updateTestStatusShards(t, metadata, status, 0)
				return metadata
			}},
		{name: "freeze", err: "failed to freeze parent",
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				rpcMock.GetNode(ps1).FreezeShardResponse(0, errors.New("freeze failed"))
				return metadata
			}},
		{name: "cursors check after round", err: "status unavailable",
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				queueCutoverDrainResponses(rpcMock)
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 0, 3)}
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
			setBootstrappedState(t, metadata)
			sc := newUnstartedSplitController(t, test.prepare(t, rpcMock, metadata), rpcMock, listener)

			assert.ErrorContains(t, sc.runCutover(), test.err)
			assert.Equal(t, proto.SplitPhaseCutover, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
				GetSplit().GetPhaseOrDefault())
		})
	}
}

func TestSplitControllerRunCutoverStopsWhenClosed(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	sc := newUnstartedSplitController(t, metadata, rpcMock, listener)
	sc.ctxCancel()

	err := sc.runCutover()
	assert.ErrorIs(t, err, context.Canceled)
	var permanent *backoff.PermanentError
	assert.ErrorAs(t, err, &permanent)
	assert.Equal(t, proto.SplitPhaseCutover, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
		GetSplit().GetPhaseOrDefault())
}

// A leader election of the parent while the children drain its tail closes
// the observer cursors: Cutover unfreezes the parent, in the new term, and the
// split starts over from Bootstrap.
func TestSplitControllerRunCutoverResetsToBootstrapOnParentElection(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	queueCutoverDrainResponses(rpcMock)
	var parentLoads atomic.Int32
	elected := &hookedMetadata{
		Metadata: metadata,
		getShardStatus: func(namespace string, shard int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
			// The third load of the parent follows the first drain round
			if shard == 0 && parentLoads.Add(1) == 3 {
				status := loadTestStatus(t, metadata)
				status.Namespaces[constant.DefaultNamespace].Shards[0].Term = 6
				status.Namespaces[constant.DefaultNamespace].Shards[0].Leader = ps2
				updateTestStatusShards(t, metadata, status, 0)
			}
			return metadata.GetShardStatus(namespace, shard)
		},
	}

	require.NoError(t, newUnstartedSplitController(t, elected, rpcMock, listener).runCutover())

	assert.Equal(t, proto.SplitPhaseBootstrap, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
		GetSplit().GetPhaseOrDefault())
	frozen := drainFreezeShardRequests(rpcMock.GetNode(ps1))
	require.Len(t, frozen, 1)
	assert.True(t, frozen[0].Frozen)
	unfrozen := drainFreezeShardRequests(rpcMock.GetNode(ps2))
	require.Len(t, unfrozen, 1)
	assert.False(t, unfrozen[0].Frozen)
	assert.EqualValues(t, 6, unfrozen[0].Term)
}

// A Cutover round that expires before the children applied the parent's tail
// is retried, and the split passes the point of no return once they did.
func TestSplitControllerRunCutoverRetriesExpiredRound(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	setBootstrappedState(t, metadata)
	rpcMock.GetNode(ps1).FreezeShardResponse(105, nil)
	rpcMock.GetNode(ls1).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 100)
	queueChildrenAppliedResponses(rpcMock, 105)
	sc := newUnstartedSplitController(t, metadata, rpcMock, listener)
	sc.catchUpRoundTimeout = 10 * time.Millisecond

	require.NoError(t, sc.runCutover())

	assert.Equal(t, proto.SplitPhaseFinalize, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
		GetSplit().GetPhaseOrDefault())
	rpcMock.GetNode(ls1).ExpectGetStatusRequest(t, 1)
	rpcMock.GetNode(ls1).ExpectGetStatusRequest(t, 1)
}

func TestSplitControllerRunFinalizeSkipsCompletedSplit(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	status := loadTestStatus(t, metadata)
	status.Namespaces[constant.DefaultNamespace].Shards[0].Split = nil
	updateTestStatusShards(t, metadata, status, 0)

	require.NoError(t, newUnstartedSplitController(t, metadata, rpcMock, listener).runFinalize())
	assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ps1)))
	assert.Empty(t, listener.completions)
}

// Fencing a parent that is being deleted could create it again on a data server.
func TestSplitControllerRunFinalizeStopsWhenNamespaceIsDeleted(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	metadata.DeleteNamespaceStatus(constant.DefaultNamespace)

	assert.ErrorIs(t, newUnstartedSplitController(t, metadata, rpcMock, listener).runFinalize(), errNamespaceDeleted)
	assert.Empty(t, drainNewTermRequests(rpcMock.GetNode(ps1)))
	assert.Empty(t, listener.completions)
}

// The split completes only once its status records the children as
// independent shards: Finalize is retried otherwise.
func TestSplitControllerRunFinalizeReturnsDetachError(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
	setBootstrappedState(t, metadata)
	queueNewTermResponses(rpcMock, ps1, ps2, ps3)
	queueChildrenReelectionResponses(rpcMock)
	var patches atomic.Int32
	failing := &hookedMetadata{
		Metadata: metadata,
		patchNamespaceStatus: func(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
			// The children's new terms are written first, then their detachment
			if patches.Add(1) == 3 {
				return errors.New("store unavailable")
			}
			return metadata.PatchNamespaceStatus(namespace, modify)
		},
	}

	assert.ErrorContains(t, newUnstartedSplitController(t, failing, rpcMock, listener).runFinalize(),
		"store unavailable")
	assert.Empty(t, listener.completions)
	assert.Equal(t, proto.SplitPhaseFinalize, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).
		GetSplit().GetPhaseOrDefault())
}

// A child is re-elected in a clean term only once every step of its
// re-election succeeded: Finalize retries it otherwise.
func TestSplitControllerReelectChildReturnsErrors(t *testing.T) {
	for _, test := range []struct {
		name         string
		bootstrapped bool
		prepare      func(t *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata
		err          string
	}{
		{name: "status load", err: "status unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 1, 1)}
			}},
		{name: "missing child", err: "child shard 1 not found",
			prepare: func(t *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				t.Helper()
				require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, 1))
				return metadata
			}},
		{name: "no leader", err: "child shard 1 has no leader",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return metadata
			}},
		{name: "term write", bootstrapped: true, err: "store unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				failing := &patchFailingMetadata{Metadata: metadata}
				failing.failures.Store(1)
				return failing
			}},
		{name: "term options", bootstrapped: true, err: "options unavailable",
			prepare: func(_ *testing.T, _ *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getNamespaceTermOptions: failingTermOptionsLoad(metadata, 1)}
			}},
		{name: "fence", bootstrapped: true, err: "failed to reach quorum",
			prepare: func(_ *testing.T, rpcMock *rpctest.RpcProvider, metadata coordmetadata.Metadata) coordmetadata.Metadata {
				rpcMock.GetNode(ls1).NewTermResponse(5, 105, nil)
				rpcMock.FailNode(ls2, errors.New("node down"))
				rpcMock.FailNode(ls3, errors.New("node down"))
				return metadata
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseFinalize)
			if test.bootstrapped {
				setBootstrappedState(t, metadata)
			}
			sc := newUnstartedSplitController(t, test.prepare(t, rpcMock, metadata), rpcMock, listener)

			assert.ErrorContains(t, sc.reelectChild(t.Context(), 1), test.err)
		})
	}
}

// An abort removes the split even when it can't reach the parent leader: the
// unfreeze and the removal of the observers are best-effort.
func TestSplitControllerAbortRemovesSplitWithoutParentLeader(t *testing.T) {
	t.Run("parent removed", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
		require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, 0))

		require.NoError(t, newUnstartedSplitController(t, metadata, rpcMock, listener).abort())
		assert.Empty(t, drainFreezeShardRequests(rpcMock.GetNode(ps1)))
		assertSplitAborted(t, metadata, listener)
	})
	t.Run("parent leader unreachable", func(t *testing.T) {
		rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
		setBootstrappedState(t, metadata)
		rpcMock.FailNode(ps1, errors.New("node down"))

		require.NoError(t, newUnstartedSplitController(t, metadata, rpcMock, listener).abort())
		frozen := drainFreezeShardRequests(rpcMock.GetNode(ps1))
		require.Len(t, frozen, 1)
		assert.False(t, frozen[0].Frozen)
		assertSplitAborted(t, metadata, listener)
		assert.Nil(t, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).GetSplit())
	})
}

// The namespace can be deleted while the split is being aborted: the children
// are then kept for their shard controllers, which delete them.
func TestSplitControllerAbortKeepsDeletingChildren(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCutover)
	deleting := &hookedMetadata{
		Metadata: metadata,
		patchNamespaceStatus: func(namespace string, modify func(*proto.NamespaceStatus) (bool, error)) error {
			metadata.DeleteNamespaceStatus(namespace)
			return metadata.PatchNamespaceStatus(namespace, modify)
		},
	}
	rpcMock.GetNode(ps1).FreezeShardResponse(0, nil)

	require.NoError(t, newUnstartedSplitController(t, deleting, rpcMock, listener).abort())
	assertSplitDeleted(t, metadata, listener, 0, 1, 2)
}

// An abort keeps the split until it can load the children and store its
// removal: it is retried otherwise.
func TestSplitControllerAbortReturnsStatusErrors(t *testing.T) {
	for _, test := range []struct {
		name     string
		metadata func(metadata coordmetadata.Metadata) coordmetadata.Metadata
		err      string
	}{
		{name: "child status load", err: "status unavailable",
			metadata: func(metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getShardStatus: failingShardStatusLoad(metadata, 1, 1)}
			}},
		{name: "namespace status load", err: "namespace status unavailable",
			metadata: func(metadata coordmetadata.Metadata) coordmetadata.Metadata {
				return &hookedMetadata{Metadata: metadata, getNamespaceStatus: failingNamespaceStatusLoad}
			}},
		{name: "status write", err: "store unavailable",
			metadata: func(metadata coordmetadata.Metadata) coordmetadata.Metadata {
				failing := &patchFailingMetadata{Metadata: metadata}
				failing.failures.Store(1)
				return failing
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
			sc := newUnstartedSplitController(t, test.metadata(metadata), rpcMock, listener)

			assert.ErrorContains(t, sc.abort(), test.err)
			assert.Empty(t, listener.aborts)
			shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
			assert.NotNil(t, shards[0].GetSplit())
			assert.Contains(t, shards, int64(1))
			assert.Contains(t, shards, int64(2))
		})
	}
}

// A namespace whose status is gone, e.g. because it was deleted, has no split
// left to remove.
func TestSplitControllerRemoveSplitSkipsMissingNamespaceStatus(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	missing := &hookedMetadata{Metadata: metadata, getNamespaceStatus: missingNamespaceStatusLoad}

	deleting, err := newUnstartedSplitController(t, missing, rpcMock, listener).removeSplit()
	require.NoError(t, err)
	assert.False(t, deleting)
	assert.Contains(t, loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards(), int64(1))
}

// A child that is already gone doesn't keep the rest of the split in the status.
func TestSplitControllerRemoveSplitSkipsMissingChild(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
	require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, 1))

	deleting, err := newUnstartedSplitController(t, metadata, rpcMock, listener).removeSplit()
	require.NoError(t, err)
	assert.False(t, deleting)
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Len(t, shards, 1)
	assert.Nil(t, shards[0].GetSplit())
}

// The shards of a split are updated along with their namespace status: without
// it, there are no shards to update.
func TestSplitControllerUpdateShardsMetaIfReturnsNamespaceStatusLoadError(t *testing.T) {
	for _, test := range []struct {
		name               string
		getNamespaceStatus func(string) (commonobject.Borrowed[*proto.NamespaceStatus], bool, error)
		err                string
	}{
		{name: "load error", getNamespaceStatus: failingNamespaceStatusLoad, err: "namespace status unavailable"},
		{name: "missing", getNamespaceStatus: missingNamespaceStatusLoad},
	} {
		t.Run(test.name, func(t *testing.T) {
			rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseBootstrap)
			hooked := &hookedMetadata{Metadata: metadata, getNamespaceStatus: test.getNamespaceStatus}
			sc := newUnstartedSplitController(t, hooked, rpcMock, listener)

			applied, err := sc.updateShardsMetaIf(nil, map[int64]func(meta *proto.ShardMetadata){
				0: func(meta *proto.ShardMetadata) { meta.Term = 6 },
			})
			if test.err != "" {
				assert.ErrorContains(t, err, test.err)
			} else {
				assert.NoError(t, err)
			}
			assert.False(t, applied)
			assert.EqualValues(t, 5, requireShardMetadata(t, metadata, constant.DefaultNamespace, 0).GetTerm())
		})
	}
}

// The progress of a child is read from its leader: a child that can't be
// loaded, or has no leader yet, is waited for.
func TestSplitControllerWaitForChildCommitOffsetRetriesChildLoad(t *testing.T) {
	rpcMock, metadata, listener := setupSplitTest(t, proto.SplitPhaseCatchUp)
	setBootstrappedState(t, metadata)
	withoutLeader := requireShardMetadata(t, metadata, constant.DefaultNamespace, 1)
	withoutLeader.Leader = nil
	var loads atomic.Int32
	hooked := &hookedMetadata{
		Metadata: metadata,
		getShardStatus: func(namespace string, shard int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
			if shard == 1 {
				switch loads.Add(1) {
				case 1:
					return commonobject.Borrowed[*proto.ShardMetadata]{}, false, errors.New("status unavailable")
				case 2:
					return commonobject.Borrow(gproto.CloneOf(withoutLeader)), true, nil
				}
			}
			return metadata.GetShardStatus(namespace, shard)
		},
	}
	for _, member := range []*proto.DataServerIdentity{ls1, ls2} {
		rpcMock.GetNode(member).GetStatusResponse(5, proto.ServingStatus_FOLLOWER, 105, 105)
	}

	sc := newUnstartedSplitController(t, hooked, rpcMock, listener)
	require.NoError(t, sc.waitForChildCommitOffset(t.Context(), 1, 105))
	assert.EqualValues(t, 3, loads.Load())
}

// newUnstartedSplitController returns a split controller for the split of
// setupSplitTest, without starting it: the tests run its steps directly.
func newUnstartedSplitController(t *testing.T, metadata coordmetadata.Metadata, rpcMock *rpctest.RpcProvider,
	listener *mockShardSplitEventListener) *SplitController {
	t.Helper()
	sc := &SplitController{
		namespace:                 constant.DefaultNamespace,
		parentShardId:             0,
		leftChildId:               1,
		rightChildId:              2,
		splitPoint:                500,
		metadata:                  metadata,
		rpcProvider:               rpcMock,
		eventListener:             listener,
		supportedFeaturesSupplier: feature.NoOpSupplier,
		requiredFeatures:          make(map[int64][]proto.Feature),
		catchUpRoundTimeout:       DefaultCatchUpRoundTimeout,
		logger:                    slog.Default(),
	}
	sc.ctx, sc.ctxCancel = context.WithCancel(context.Background())
	sc.finalizeCtx, sc.finalizeCtxCancel = context.WithCancel(context.Background())
	t.Cleanup(func() {
		sc.ctxCancel()
		sc.finalizeCtxCancel()
	})
	return sc
}

// failingShardStatusLoad is a GetShardStatus hook that fails the nth load of a
// shard, counting from 1.
func failingShardStatusLoad(metadata coordmetadata.Metadata, shard int64, nth int32) func(string, int64) (
	commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
	var loads atomic.Int32
	return func(namespace string, id int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
		if id == shard && loads.Add(1) == nth {
			return commonobject.Borrowed[*proto.ShardMetadata]{}, false, errors.New("status unavailable")
		}
		return metadata.GetShardStatus(namespace, id)
	}
}

// permanentlyFailingShardStatusLoad is a GetShardStatus hook that fails every
// load of a shard with an error that is not retried.
func permanentlyFailingShardStatusLoad(metadata coordmetadata.Metadata, shard int64) func(string, int64) (
	commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
	return func(namespace string, id int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
		if id == shard {
			return commonobject.Borrowed[*proto.ShardMetadata]{}, false,
				backoff.Permanent(errors.New("status unavailable"))
		}
		return metadata.GetShardStatus(namespace, id)
	}
}

// removedShardStatusLoad removes a shard from the status, and returns a
// GetShardStatus hook that still loads it, as a load that raced with its
// removal.
func removedShardStatusLoad(t *testing.T, metadata coordmetadata.Metadata, shard int64) func(string, int64) (
	commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
	t.Helper()
	removed := requireShardMetadata(t, metadata, constant.DefaultNamespace, shard)
	require.NoError(t, metadata.DeleteShardStatus(constant.DefaultNamespace, shard))
	return func(namespace string, id int64) (commonobject.Borrowed[*proto.ShardMetadata], bool, error) {
		if id == shard {
			return commonobject.Borrow(gproto.CloneOf(removed)), true, nil
		}
		return metadata.GetShardStatus(namespace, id)
	}
}

// failingTermOptionsLoad is a GetNamespaceTermOptions hook that fails the nth
// load, counting from 1.
func failingTermOptionsLoad(metadata coordmetadata.Metadata, nth int32) func(string) (*proto.NewTermOptions, error) {
	var loads atomic.Int32
	return func(namespace string) (*proto.NewTermOptions, error) {
		if loads.Add(1) == nth {
			return nil, errors.New("options unavailable")
		}
		return metadata.GetNamespaceTermOptions(namespace)
	}
}

func failingNamespaceStatusLoad(string) (commonobject.Borrowed[*proto.NamespaceStatus], bool, error) {
	return commonobject.Borrowed[*proto.NamespaceStatus]{}, false, errors.New("namespace status unavailable")
}

func missingNamespaceStatusLoad(string) (commonobject.Borrowed[*proto.NamespaceStatus], bool, error) {
	return commonobject.Borrowed[*proto.NamespaceStatus]{}, false, nil
}

// assertSplitAborted checks that the children of the split were removed, and
// the abort notified.
func assertSplitAborted(t *testing.T, metadata coordmetadata.Metadata, listener *mockShardSplitEventListener) {
	t.Helper()
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.NotContains(t, shards, int64(1))
	assert.NotContains(t, shards, int64(2))
	select {
	case <-listener.aborts:
	default:
		assert.Fail(t, "the split abort was not notified")
	}
}

// assertSplitDeleted checks that the split ended because its namespace was
// deleted: the given shards are left Deleting, without their split metadata.
func assertSplitDeleted(t *testing.T, metadata coordmetadata.Metadata, listener *mockShardSplitEventListener,
	expected ...int64) {
	t.Helper()
	shards := loadTestStatus(t, metadata).Namespaces[constant.DefaultNamespace].GetShards()
	assert.Len(t, shards, len(expected))
	for _, shard := range expected {
		assert.Equal(t, proto.ShardStatusDeleting, shards[shard].GetStatusOrDefault(), "shard %d", shard)
		assert.Nil(t, shards[shard].GetSplit(), "shard %d", shard)
	}
	assert.Len(t, listener.deletions, 1)
	assert.Empty(t, listener.aborts)
	assert.Empty(t, listener.completions)
}
