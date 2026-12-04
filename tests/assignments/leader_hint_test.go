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

package assignments

import (
	"testing"
	"time"

	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	metadatacodec "github.com/oxia-db/oxia/oxiad/common/metadata/codec"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider"

	"github.com/stretchr/testify/assert"

	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/memory"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/proto"
	clientrpc "github.com/oxia-db/oxia/common/rpc"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc"
	"github.com/oxia-db/oxia/tests/mock"
)

func TestLeaderHintWithoutClient(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	assert.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	assert.Eventually(t, func() bool {
		shard := mock.StatusSnapshot(t, coordinatorInstance.Metadata()).Namespaces["default"].Shards[0]
		return shard.GetStatusOrDefault() == proto.ShardStatusSteadyState && shard.Leader != nil
	}, 20*time.Second, 100*time.Millisecond)

	target := sa1.Public
	status := mock.StatusSnapshot(t, coordinatorInstance.Metadata())
	shard := status.Namespaces["default"].Shards[0]
	if shard.Leader.GetNameOrDefault() == sa1.GetNameOrDefault() {
		target = sa2.Public
	}
	clientPool := clientrpc.NewClientPool(nil, nil)
	defer clientPool.Close()
	clientRpc, err := clientPool.GetClientRpc(target)
	assert.NoError(t, err)
	shardID := int64(0)

	// The assignment dispatcher on the non-leader may not have received
	// the shard assignments yet, so retry until the leader hint is present.
	assert.Eventually(t, func() bool {
		stream, err := clientRpc.Read(t.Context(), &proto.ReadRequest{Shard: &shardID})
		if err != nil {
			return false
		}
		_, err = stream.Recv()
		if err == nil {
			return false
		}
		_, metadata := constant.FromGrpcError(err)
		_, leader, ok := metadata.GetLeaderHint()
		if !ok {
			return false
		}
		assert.Equal(t, shard.Leader.Public, leader)
		return true
	}, 20*time.Second, 100*time.Millisecond)
}

func TestLeaderHintListWithoutClient(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	assert.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	assert.Eventually(t, func() bool {
		shard := mock.StatusSnapshot(t, coordinatorInstance.Metadata()).Namespaces["default"].Shards[0]
		return shard.GetStatusOrDefault() == proto.ShardStatusSteadyState && shard.Leader != nil
	}, 10*time.Second, 100*time.Millisecond)

	target := sa1.Public
	status := mock.StatusSnapshot(t, coordinatorInstance.Metadata())
	shard := status.Namespaces["default"].Shards[0]
	if shard.Leader.GetNameOrDefault() == sa1.GetNameOrDefault() {
		target = sa2.Public
	}
	clientPool := clientrpc.NewClientPool(nil, nil)
	defer clientPool.Close()
	clientRpc, err := clientPool.GetClientRpc(target)
	assert.NoError(t, err)
	shardID := int64(0)

	// The assignment dispatcher on the non-leader may not have received
	// the shard assignments yet, so retry until the leader hint is present.
	assert.Eventually(t, func() bool {
		stream, err := clientRpc.List(t.Context(), &proto.ListRequest{Shard: &shardID}) //nolint:staticcheck
		if err != nil {
			return false
		}
		_, err = stream.Recv()
		if err == nil {
			return false
		}
		_, metadata := constant.FromGrpcError(err)
		_, leader, ok := metadata.GetLeaderHint()
		if !ok {
			return false
		}
		assert.Equal(t, shard.Leader.Public, leader)
		return true
	}, 20*time.Second, 100*time.Millisecond)
}

func TestLeaderHintListWithClient(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	assert.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	assert.Eventually(t, func() bool {
		shard := mock.StatusSnapshot(t, coordinatorInstance.Metadata()).Namespaces["default"].Shards[0]
		return shard.GetStatusOrDefault() == proto.ShardStatusSteadyState && shard.Leader != nil
	}, 10*time.Second, 100*time.Millisecond)

	target := sa1.Public
	status := mock.StatusSnapshot(t, coordinatorInstance.Metadata())
	shard := status.Namespaces["default"].Shards[0]
	if shard.Leader.GetNameOrDefault() == sa1.GetNameOrDefault() {
		target = sa2.Public
	}

	client, err := oxia.NewSyncClient(target, oxia.WithNamespace("default"), oxia.WithFailureInjection([]oxia.Failure{oxia.DizzyShardManager}))
	assert.NoError(t, err)
	defer client.Close()

	_, _, err = client.Put(t.Context(), "/key1", []byte("value"))
	assert.NoError(t, err)

	_, _, err = client.Put(t.Context(), "/key2", []byte("value"))
	assert.NoError(t, err)

	keys, err := client.List(t.Context(), "/key1", "/key3") //nolint:staticcheck
	assert.NoError(t, err)
	assert.Contains(t, keys, "/key1")
	assert.Contains(t, keys, "/key2")
}

func TestLeaderHintRangeScanWithoutClient(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	assert.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	assert.Eventually(t, func() bool {
		shard := mock.StatusSnapshot(t, coordinatorInstance.Metadata()).Namespaces["default"].Shards[0]
		return shard.GetStatusOrDefault() == proto.ShardStatusSteadyState && shard.Leader != nil
	}, 10*time.Second, 100*time.Millisecond)

	target := sa1.Public
	status := mock.StatusSnapshot(t, coordinatorInstance.Metadata())
	shard := status.Namespaces["default"].Shards[0]
	if shard.Leader.GetNameOrDefault() == sa1.GetNameOrDefault() {
		target = sa2.Public
	}
	clientPool := clientrpc.NewClientPool(nil, nil)
	defer clientPool.Close()
	clientRpc, err := clientPool.GetClientRpc(target)
	assert.NoError(t, err)
	shardID := int64(0)

	// The assignment dispatcher on the non-leader may not have received
	// the shard assignments yet, so retry until the leader hint is present.
	assert.Eventually(t, func() bool {
		stream, err := clientRpc.RangeScan(t.Context(), &proto.RangeScanRequest{Shard: &shardID})
		if err != nil {
			return false
		}
		_, err = stream.Recv()
		if err == nil {
			return false
		}
		_, metadata := constant.FromGrpcError(err)
		_, leader, ok := metadata.GetLeaderHint()
		if !ok {
			return false
		}
		assert.Equal(t, shard.Leader.Public, leader)
		return true
	}, 20*time.Second, 100*time.Millisecond)
}

func TestLeaderHintRangeScanWithClient(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	assert.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	assert.Eventually(t, func() bool {
		shard := mock.StatusSnapshot(t, coordinatorInstance.Metadata()).Namespaces["default"].Shards[0]
		return shard.GetStatusOrDefault() == proto.ShardStatusSteadyState && shard.Leader != nil
	}, 10*time.Second, 100*time.Millisecond)

	target := sa1.Public
	status := mock.StatusSnapshot(t, coordinatorInstance.Metadata())
	shard := status.Namespaces["default"].Shards[0]
	if shard.Leader.GetNameOrDefault() == sa1.GetNameOrDefault() {
		target = sa2.Public
	}

	client, err := oxia.NewSyncClient(target, oxia.WithNamespace("default"), oxia.WithFailureInjection([]oxia.Failure{oxia.DizzyShardManager}))
	assert.NoError(t, err)
	defer client.Close()

	_, _, err = client.Put(t.Context(), "/key1", []byte("value1"))
	assert.NoError(t, err)

	_, _, err = client.Put(t.Context(), "/key2", []byte("value2"))
	assert.NoError(t, err)

	results := make([]oxia.GetResult, 0, 2)
	for result := range client.RangeScan(t.Context(), "/key1", "/key3") {
		results = append(results, result)
	}
	assert.Len(t, results, 2)
	for _, r := range results {
		assert.NoError(t, r.Err)
	}
}

func TestLeaderHintWithClient(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	assert.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	assert.Eventually(t, func() bool {
		shard := mock.StatusSnapshot(t, coordinatorInstance.Metadata()).Namespaces["default"].Shards[0]
		return shard.GetStatusOrDefault() == proto.ShardStatusSteadyState && shard.Leader != nil
	}, 20*time.Second, 100*time.Millisecond)

	target := sa1.Public
	status := mock.StatusSnapshot(t, coordinatorInstance.Metadata())
	shard := status.Namespaces["default"].Shards[0]
	if shard.Leader.GetNameOrDefault() == sa1.GetNameOrDefault() {
		target = sa2.Public
	}

	client, err := oxia.NewSyncClient(target, oxia.WithNamespace("default"), oxia.WithFailureInjection([]oxia.Failure{oxia.DizzyShardManager}))
	assert.NoError(t, err)
	defer client.Close()

	_, _, err = client.Put(t.Context(), "/key1", []byte("value"))
	assert.NoError(t, err)

	_, _, err = client.Put(t.Context(), "/key2", []byte("value"))
	assert.NoError(t, err)

	key, value, _, err := client.Get(t.Context(), "/key1")
	assert.NoError(t, err)
	assert.Equal(t, "/key1", key)
	assert.Equal(t, []byte("value"), value)

	key, value, _, err = client.Get(t.Context(), "/key2")
	assert.NoError(t, err)
	assert.Equal(t, "/key2", key)
	assert.Equal(t, []byte("value"), value)
}
