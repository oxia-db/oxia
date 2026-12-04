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

package control

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia/common/proto"
	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	metadatacodec "github.com/oxia-db/oxia/oxiad/common/metadata/codec"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/memory"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc"
	"github.com/oxia-db/oxia/oxiad/dataserver"
	"github.com/oxia-db/oxia/tests/mock"
)

// The notification records are not storage entries: without the feature, a
// delete range over them is rejected, on every replica where some are left.
// With it, a purge of the records applies, on the followers too, along with
// the entries after it.
func TestDeleteRangeNotificationRecords(t *testing.T) {
	s1, sa1 := mock.NewServer(t, "s1")
	s2, sa2 := mock.NewServer(t, "s2")
	s3, sa3 := mock.NewServer(t, "s3")
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	serverInstanceIndex := map[string]*dataserver.Server{
		sa1.GetNameOrDefault(): s1,
		sa2.GetNameOrDefault(): s2,
		sa3.GetNameOrDefault(): s3,
	}

	metadataProvider := memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, "")
	clusterConfig := newDefaultClusterConfig(sa1, sa2, sa3)
	configProvider := memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, "")
	_, err := configProvider.Store(provider.Versioned[*proto.ClusterConfiguration]{
		Value:   clusterConfig,
		Version: metadatacommon.NotExists,
	})
	require.NoError(t, err)
	coordinatorInstance := newCoordinatorInstance(
		t,
		metadataProvider,
		configProvider,
		rpc.NewControllerRPCProviderFactory(nil),
	)
	defer coordinatorInstance.Close()

	client, err := oxia.NewSyncClient(sa1.Public, oxia.WithNamespace("default"))
	require.NoError(t, err)
	defer client.Close()

	// All the data servers support the feature, so the coordinator enables it
	shardMetadata := waitForLeaderFeature(t, coordinatorInstance.Metadata(), serverInstanceIndex,
		proto.Feature_FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS)
	leader := shardMetadata.Leader
	lead, err := serverInstanceIndex[leader.GetNameOrDefault()].GetShardDirector().GetLeader(0)
	require.NoError(t, err)

	ctx := context.Background()
	for _, key := range []string{"a", "b", "c"} {
		_, _, err := client.Put(ctx, key, []byte("v"))
		require.NoError(t, err)
	}

	// With the default key sorting, hierarchical, the range covers all the
	// notification records: only the one of the delete range itself is left
	notificationsStart, notificationsEnd := "__oxia/notifications/", "__oxia/notifications//"
	require.NoError(t, client.DeleteRange(ctx, notificationsStart, notificationsEnd))
	records, err := client.List(ctx, notificationsStart, notificationsEnd, oxia.ShowInternalKeys(true)) //nolint:staticcheck
	require.NoError(t, err)
	assert.Len(t, records, 1)

	_, _, err = client.Put(ctx, "d", []byte("v"))
	require.NoError(t, err)

	// The followers apply the delete range and the put after it: the leader
	// advertises the commit offset to them, so they reach its checksum.
	assert.NotZero(t, lead.Checksum().Value())
	_, _, err = client.Put(ctx, "flush", []byte("v"))
	require.NoError(t, err)

	for _, dataServer := range shardMetadata.Ensemble {
		targetId := dataServer.GetNameOrDefault()
		if targetId == leader.GetNameOrDefault() {
			continue
		}
		assert.Eventually(t, func() bool {
			follow, err := serverInstanceIndex[targetId].GetShardDirector().GetFollower(0)
			return err == nil &&
				follow.IsFeatureEnabled(proto.Feature_FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS) &&
				follow.Checksum().Value() == lead.Checksum().Value()
		}, 10*time.Second, 100*time.Millisecond)
	}
}
