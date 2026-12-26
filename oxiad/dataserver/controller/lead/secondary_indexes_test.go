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

package lead

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "google.golang.org/protobuf/proto"

	"github.com/oxia-db/oxia/oxiad/dataserver/option"

	"github.com/oxia-db/oxia/common/compare"
	"github.com/oxia-db/oxia/common/rpc"
	time2 "github.com/oxia-db/oxia/common/time"
	"github.com/oxia-db/oxia/oxiad/common/crc"
	"github.com/oxia-db/oxia/oxiad/common/feature"
	"github.com/oxia-db/oxia/oxiad/dataserver/controller/statemachine"
	"github.com/oxia-db/oxia/oxiad/dataserver/database"
	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"

	"github.com/oxia-db/oxia/common/constant"

	"github.com/oxia-db/oxia/common/proto"
)

func TestSecondaryIndexNameValidation(t *testing.T) {
	tests := []struct {
		name              string
		validationEnabled bool
		secondaryIndexes  []*proto.SecondaryIndex
		expected          proto.Status
	}{
		{
			name: "validation disabled",
			secondaryIndexes: []*proto.SecondaryIndex{{
				IndexName: "tenant/users",
			}},
			expected: proto.Status_OK,
		},
		{name: "no indexes", validationEnabled: true, expected: proto.Status_OK},
		{
			name:              "valid index name",
			validationEnabled: true,
			secondaryIndexes: []*proto.SecondaryIndex{{
				IndexName:    "tenant",
				SecondaryKey: "users/email",
			}},
			expected: proto.Status_OK,
		},
		{
			name:              "invalid index name",
			validationEnabled: true,
			secondaryIndexes: []*proto.SecondaryIndex{{
				IndexName:    "tenant/users",
				SecondaryKey: "email",
			}},
			expected: proto.Status_INVALID_ARGUMENT,
		},
		{
			name:              "invalid later index name",
			validationEnabled: true,
			secondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "tenant", SecondaryKey: "email"},
				{IndexName: "tenant/users", SecondaryKey: "email"},
			},
			expected: proto.Status_INVALID_ARGUMENT,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := &proto.PutRequest{SecondaryIndexes: tt.secondaryIndexes}
			features := testFeatureChecker{secondaryIndexNameValidation: tt.validationEnabled}
			assert.Equal(t, tt.expected, WrapperUpdateOperationCallback.ValidatePut(request, features))
		})
	}
}

type testFeatureChecker struct {
	secondaryIndexNameValidation   bool
	ephemeralCleanupNaturalSorting bool
	secondaryIndexSkipUnchanged    bool
	ephemeralSecondaryIndexCleanup bool
	sessionShadowSkipSameSession   bool
}

func (f testFeatureChecker) IsFeatureEnabled(candidate proto.Feature) bool {
	switch candidate {
	case proto.Feature_FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP:
		return f.ephemeralSecondaryIndexCleanup
	case proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION:
		return f.secondaryIndexNameValidation
	case proto.Feature_FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING:
		return f.ephemeralCleanupNaturalSorting
	case proto.Feature_FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED:
		return f.secondaryIndexSkipUnchanged
	case proto.Feature_FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION:
		return f.sessionShadowSkipSameSession
	default:
		return false
	}
}

var _ feature.Checker = testFeatureChecker{}

func TestSecondaryIndices_List(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
		FollowerMaps:      nil,
	})

	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "0"}}},
			{Key: "/b", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "1"}}},
			{Key: "/c", Value: []byte("2"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "2"}}},
			{Key: "/d", Value: []byte("3"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "3"}}},
			{Key: "/e", Value: []byte("4"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "4"}}},
		},
	})
	assert.NoError(t, err)

	keys, err := lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "1",
		EndExclusive:       "3",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)

	assert.Equal(t, 2, len(keys))
	assert.Contains(t, keys, "/b")
	assert.Contains(t, keys, "/c")

	// Wrong index
	keys, err = lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "/a",
		EndExclusive:       "/d",
		SecondaryIndexName: pb.String("wrong-idx"),
	})
	assert.NoError(t, err)
	assert.Empty(t, keys)

	// Individual delete
	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard:   &shard,
		Deletes: []*proto.DeleteRequest{{Key: "/b"}},
	})
	assert.NoError(t, err)

	keys, err = lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "99999",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)
	assert.Equal(t, 4, len(keys))
	assert.Contains(t, keys, "/a")
	assert.Contains(t, keys, "/c")
	assert.Contains(t, keys, "/d")
	assert.Contains(t, keys, "/e")

	// Range delete
	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "/a",
			EndExclusive:   "/d",
		}},
	})
	assert.NoError(t, err)

	keys, err = lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "99999",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)

	assert.Equal(t, 2, len(keys))
	assert.Contains(t, keys, "/d")
	assert.Contains(t, keys, "/e")

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndices_RangeScan(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
		FollowerMaps:      nil,
	})

	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "0"}}},
			{Key: "/b", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "1"}}},
			{Key: "/c", Value: []byte("2"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "2"}}},
			{Key: "/d", Value: []byte("3"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "3"}}},
			{Key: "/e", Value: []byte("4"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "4"}}},
		},
	})
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	results, err := scanAll(ctx, lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "1",
		EndExclusive:       "3",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(results))
	assert.Equal(t, "/b", *results[0].Key)
	assert.Equal(t, "1", string(results[0].Value))
	assert.Equal(t, pb.String("1"), results[0].SecondaryIndexKey)
	assert.Equal(t, "/c", *results[1].Key)
	assert.Equal(t, "2", string(results[1].Value))
	assert.Equal(t, pb.String("2"), results[1].SecondaryIndexKey)

	// Wrong index
	results, err = scanAll(ctx, lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "/a",
		EndExclusive:       "/d",
		SecondaryIndexName: pb.String("wrong-idx"),
	})
	assert.NoError(t, err)
	assert.Empty(t, results)

	// Individual delete
	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard:   &shard,
		Deletes: []*proto.DeleteRequest{{Key: "/b"}},
	})
	assert.NoError(t, err)

	results, err = scanAll(ctx, lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "99999",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)
	assert.Equal(t, 4, len(results))
	assert.Equal(t, "/a", *results[0].Key)
	assert.Equal(t, "/c", *results[1].Key)
	assert.Equal(t, "/d", *results[2].Key)
	assert.Equal(t, "/e", *results[3].Key)

	// Range delete
	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		DeleteRanges: []*proto.DeleteRangeRequest{{
			StartInclusive: "/a",
			EndExclusive:   "/d",
		}},
	})
	assert.NoError(t, err)

	results, err = scanAll(ctx, lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "99999",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(results))
	assert.Equal(t, "/d", *results[0].Key)
	assert.Equal(t, "/e", *results[1].Key)

	cancel()
	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndexRangeScanWithoutValues(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
	})
	defer func() {
		assert.NoError(t, lc.Close())
		assert.NoError(t, kvFactory.Close())
		assert.NoError(t, walFactory.Close())
	}()

	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "1"}}},
			{Key: "/b", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "0"}}},
		},
	})
	require.NoError(t, err)

	results, err := scanAll(context.Background(), lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "2",
		SecondaryIndexName: pb.String("my-idx"),
		IncludeValues:      new(false),
	})
	require.NoError(t, err)
	require.Len(t, results, 2)
	assert.Equal(t, "/b", results[0].GetKey())
	assert.Equal(t, pb.String("0"), results[0].SecondaryIndexKey)
	assert.Nil(t, results[0].Value)
	assert.NotNil(t, results[0].Version)
	assert.Equal(t, "/a", results[1].GetKey())
	assert.Equal(t, pb.String("1"), results[1].SecondaryIndexKey)
	assert.Nil(t, results[1].Value)
	assert.NotNil(t, results[1].Version)
}

// An index range scan reads the records as they were when it started, like the
// entries of the index: a record deleted since, or moved to another secondary
// key, comes as it was, with its entry.
func TestSecondaryIndexRangeScanReturnsRecordsAsOfStart(t *testing.T) {
	var shard int64 = 1

	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := newTestWalFactory(t)

	lc, err := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(),
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	require.NoError(t, err)
	_, err = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
	})
	require.NoError(t, err)

	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "0"}}},
			{Key: "/b", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "1"}}},
			{Key: "/c", Value: []byte("2"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "2"}}},
			{Key: "/d", Value: []byte("3"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "3"}}},
			{Key: "/e", Value: []byte("4"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "4"}}},
		},
	})
	require.NoError(t, err)

	var keys []string
	err = lc.RangeScan(context.Background(), &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "9",
		SecondaryIndexName: pb.String("my-idx"),
	}, func(r *proto.GetResponse) error {
		if len(keys) == 0 {
			// Once the scan started
			_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
				Shard: &shard,
				Puts: []*proto.PutRequest{{Key: "/c", Value: []byte("8"),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "8"}}}},
				Deletes: []*proto.DeleteRequest{{Key: "/b"}, {Key: "/e"}},
			})
			require.NoError(t, err)
		}
		assert.Equal(t, proto.Status_OK, r.Status, r.GetKey())
		assert.Equal(t, r.GetSecondaryIndexKey(), string(r.Value), r.GetKey())
		keys = append(keys, r.GetKey())
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"/a", "/b", "/c", "/d", "/e"}, keys)

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// Without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, a session end deletes its
// ephemeral records but leaves their index entries behind, and no write deletes
// them later: an index range scan skips them too.
func TestSecondaryIndexRangeScanSkipsLeakedEntries(t *testing.T) {
	var shard int64 = 1

	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := newTestWalFactory(t)

	lc, err := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(),
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	require.NoError(t, err)
	_, err = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
	})
	require.NoError(t, err)
	sm := lc.(*leaderController).sessionManager

	createResp, err := sm.CreateSession(&proto.CreateSessionRequest{Shard: shard, SessionTimeoutMs: 5000})
	require.NoError(t, err)
	sessionId := createResp.SessionId
	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/ephemeral", Value: []byte("0"), SessionId: &sessionId,
				SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "0"}}},
			{Key: "/persistent", Value: []byte("1"),
				SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "1"}}},
		},
	})
	require.NoError(t, err)
	_, err = sm.CloseSession(&proto.CloseSessionRequest{Shard: shard, SessionId: sessionId})
	require.NoError(t, err)

	// The index still lists the record of the ended session
	keys, err := lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "9",
		SecondaryIndexName: pb.String("my-idx"),
	})
	require.NoError(t, err)
	require.Equal(t, []string{"/ephemeral", "/persistent"}, keys)

	results, err := scanAll(context.Background(), lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "0",
		EndExclusive:       "9",
		SecondaryIndexName: pb.String("my-idx"),
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, proto.Status_OK, results[0].Status)
	assert.Equal(t, "/persistent", results[0].GetKey())
	assert.Equal(t, "1", string(results[0].Value))

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndices_MultipleKeysForSameIdx(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
		FollowerMaps:      nil,
	})

	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "idx", SecondaryKey: "a"},
				{IndexName: "idx", SecondaryKey: "A"},
			}},
			{Key: "/b", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "idx", SecondaryKey: "b"},
				{IndexName: "idx", SecondaryKey: "B"},
			}},
			{Key: "/c", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "idx", SecondaryKey: "c"},
				{IndexName: "idx", SecondaryKey: "C"},
			}},
			{Key: "/d", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "idx", SecondaryKey: "d"},
				{IndexName: "idx", SecondaryKey: "D"},
			}},
			{Key: "/e", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "idx", SecondaryKey: "e"},
				{IndexName: "idx", SecondaryKey: "E"},
			}},
		},
	})
	assert.NoError(t, err)

	keys, err := lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "b",
		EndExclusive:       "d",
		SecondaryIndexName: pb.String("idx"),
	})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(keys))
	assert.Contains(t, keys, "/b")
	assert.Contains(t, keys, "/c")

	// using alternate values on same index
	keys, err = lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "B",
		EndExclusive:       "D",
		SecondaryIndexName: pb.String("idx"),
	})
	assert.NoError(t, err)

	assert.Equal(t, 2, len(keys))
	assert.Contains(t, keys, "/b")
	assert.Contains(t, keys, "/c")

	// Repeated primary keys when multiple indexes
	keys, err = lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "A",
		EndExclusive:       "z",
		SecondaryIndexName: pb.String("idx"),
	})
	assert.NoError(t, err)

	assert.Equal(t, 10, len(keys))
	assert.Contains(t, keys, "/a")
	assert.Contains(t, keys, "/b")
	assert.Contains(t, keys, "/c")
	assert.Contains(t, keys, "/d")
	assert.Contains(t, keys, "/e")
	assert.Contains(t, keys, "/a")
	assert.Contains(t, keys, "/b")
	assert.Contains(t, keys, "/c")
	assert.Contains(t, keys, "/d")
	assert.Contains(t, keys, "/e")

	// Delete
	_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard:   &shard,
		Deletes: []*proto.DeleteRequest{{Key: "/b"}},
	})
	assert.NoError(t, err)

	keys, err = lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "a",
		EndExclusive:       "z",
		SecondaryIndexName: pb.String("idx"),
	})
	assert.NoError(t, err)

	assert.Equal(t, 4, len(keys))
	assert.Contains(t, keys, "/a")
	assert.Contains(t, keys, "/c")
	assert.Contains(t, keys, "/d")
	assert.Contains(t, keys, "/e")

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndices_GetBoundedToRequestedIndex(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
		FollowerMaps:      nil,
	})

	// Three indexes whose regions are adjacent in the key space:
	// "id" < "md5" < "schemaId". The "md5" index only contains "m", so gets
	// around its edges must not return entries of the neighboring indexes.
	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/id-aa", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "id", SecondaryKey: "aa"}}},
			{Key: "/md5-m", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "md5", SecondaryKey: "m"}}},
			{Key: "/schema-zz", Value: []byte("2"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "schemaId", SecondaryKey: "zz"}}},
		},
	})
	assert.NoError(t, err)

	tests := []struct {
		name           string
		comparison     proto.KeyComparisonType
		index          string
		key            string
		expectedKey    string // "" means KEY_NOT_FOUND expected
		expectedSecKey string
	}{
		// Same-index matches around the "md5" entry.
		{"equal-match", proto.KeyComparisonType_EQUAL, "md5", "m", "/md5-m", "m"},
		{"ceiling-from-below", proto.KeyComparisonType_CEILING, "md5", "b", "/md5-m", "m"},
		{"higher-from-below", proto.KeyComparisonType_HIGHER, "md5", "b", "/md5-m", "m"},
		{"floor-from-above", proto.KeyComparisonType_FLOOR, "md5", "x", "/md5-m", "m"},
		{"lower-from-above", proto.KeyComparisonType_LOWER, "md5", "x", "/md5-m", "m"},

		// Below the lowest "md5" entry: must not return entries of the
		// preceding "id" index.
		{"floor-below-all", proto.KeyComparisonType_FLOOR, "md5", "b", "", ""},
		{"lower-below-all", proto.KeyComparisonType_LOWER, "md5", "b", "", ""},
		{"equal-of-preceding-index", proto.KeyComparisonType_EQUAL, "md5", "aa", "", ""},

		// Above the highest "md5" entry: must not return entries of the
		// following "schemaId" index.
		{"ceiling-above-all", proto.KeyComparisonType_CEILING, "md5", "x", "", ""},
		{"higher-above-all", proto.KeyComparisonType_HIGHER, "md5", "x", "", ""},
		{"higher-at-max", proto.KeyComparisonType_HIGHER, "md5", "m", "", ""},
		{"equal-of-following-index", proto.KeyComparisonType_EQUAL, "md5", "zz", "", ""},

		// Index with no entries at all: the neighboring indexes must stay
		// invisible.
		{"floor-missing-index", proto.KeyComparisonType_FLOOR, "missing", "x", "", ""},
		{"ceiling-missing-index", proto.KeyComparisonType_CEILING, "missing", "b", "", ""},
		{"lower-missing-index", proto.KeyComparisonType_LOWER, "missing", "x", "", ""},
		{"higher-missing-index", proto.KeyComparisonType_HIGHER, "missing", "b", "", ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
				Shard: &shard,
				Gets: []*proto.GetRequest{{
					Key:                tc.key,
					ComparisonType:     tc.comparison,
					SecondaryIndexName: pb.String(tc.index),
				}},
			})
			assert.NoError(t, err)
			assert.Equal(t, 1, len(resps))

			res := resps[0]
			if tc.expectedKey == "" {
				assert.Equal(t, proto.Status_KEY_NOT_FOUND, res.Status)
				assert.Nil(t, res.Key)
			} else {
				assert.Equal(t, proto.Status_OK, res.Status)
				assert.Equal(t, tc.expectedKey, *res.Key)
				assert.Equal(t, tc.expectedSecKey, *res.SecondaryIndexKey)
			}
		})
	}

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndices_GetFollowsKeySorting(t *testing.T) {
	var shard int64 = 1

	// Every record is indexed by its own key, so a get through the index has to
	// return the same record as the same get on the primary keys, in either key
	// sorting. The keys mix '/' with the bytes right below and above it, and "/"
	// right after the '/' that ends the index prefix makes a "//".
	//
	// The hierarchical sorting groups the entries of an index by level, and
	// other internal keys sort between the groups: here, the entries of a second
	// index, and the session shadow key of the ephemeral record.
	keys := []string{"a.c", "a0", "b/x", "a/y/z", "/"}
	ephemeralKey := "a0"
	queries := []string{"/", "a", "a.c", "a/", "a/y/y", "a/y/z", "a/z", "a0", "b", "b/x", "b/y", "c/d/e/f"}
	comparisons := []proto.KeyComparisonType{
		proto.KeyComparisonType_FLOOR,
		proto.KeyComparisonType_LOWER,
		proto.KeyComparisonType_CEILING,
		proto.KeyComparisonType_HIGHER,
	}

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			walFactory := newTestWalFactory(t)

			lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory,
				&proto.NewTermOptions{KeySorting: keySorting})
			_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
				FollowerMaps:      nil,
			})

			session, err := lc.CreateSession(&proto.CreateSessionRequest{Shard: shard, SessionTimeoutMs: 60_000})
			assert.NoError(t, err)

			var puts []*proto.PutRequest
			for _, key := range keys {
				put := &proto.PutRequest{
					Key:   key,
					Value: []byte(key),
					SecondaryIndexes: []*proto.SecondaryIndex{
						{IndexName: "idx", SecondaryKey: key},
						{IndexName: "other", SecondaryKey: key},
					},
				}
				if key == ephemeralKey {
					put.SessionId = &session.SessionId
				}
				puts = append(puts, put)
			}
			_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{Shard: &shard, Puts: puts})
			assert.NoError(t, err)

			for _, key := range keys {
				resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
					Shard: &shard,
					Gets: []*proto.GetRequest{{
						Key:                key,
						ComparisonType:     proto.KeyComparisonType_EQUAL,
						SecondaryIndexName: pb.String("idx"),
					}},
				})
				assert.NoError(t, err)
				assert.Equal(t, 1, len(resps))
				assert.Equal(t, proto.Status_OK, resps[0].Status, "EQUAL %q", key)
				assert.Equal(t, key, resps[0].GetKey(), "EQUAL %q", key)
			}

			for _, comparison := range comparisons {
				for _, query := range queries {
					resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
						Shard: &shard,
						Gets: []*proto.GetRequest{
							{Key: query, ComparisonType: comparison},
							{Key: query, ComparisonType: comparison, SecondaryIndexName: pb.String("idx")},
						},
					})
					assert.NoError(t, err)
					assert.Equal(t, 2, len(resps))

					primary, index := resps[0], resps[1]
					assert.Equal(t, primary.Status, index.Status, "%v %q", comparison, query)
					assert.Equal(t, primary.GetKey(), index.GetKey(), "%v %q", comparison, query)
					assert.Equal(t, primary.GetKey(), index.GetSecondaryIndexKey(), "%v %q", comparison, query)
				}
			}

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

// An index get reads the record of the entry it finds as it was when it found
// the entry: a record moved to another secondary key since comes as it was.
func TestSecondaryIndexGetReturnsRecordAsOfEntry(t *testing.T) {
	var shard int64 = 1

	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	walFactory := newTestWalFactory(t)

	lc, err := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(),
		walFactory, kvFactory, nil)
	require.NoError(t, err)
	_, err = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	require.NoError(t, err)
	_, err = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
	})
	require.NoError(t, err)

	put := func(secondaryKey string) {
		_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
			Shard: &shard,
			Puts: []*proto.PutRequest{{Key: "/a", Value: []byte(secondaryKey),
				SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: secondaryKey}}}},
		})
		require.NoError(t, err)
	}
	put("0")

	db := &hookedPrefixDB{DB: lc.(*leaderController).db, afterPrefixIterator: func() { put("1") }}
	res, err := secondaryIndexGet(&proto.GetRequest{
		Key:                "0",
		IncludeValue:       true,
		SecondaryIndexName: pb.String("my-idx"),
	}, db)
	require.NoError(t, err)
	assert.Equal(t, proto.Status_OK, res.Status)
	assert.Equal(t, "/a", res.GetKey())
	assert.Equal(t, "0", res.GetSecondaryIndexKey())
	assert.Equal(t, "0", string(res.Value))

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndexGetSkipsEntriesOfLongerSecondaryKeys(t *testing.T) {
	var shard int64 = 1

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			walFactory := newTestWalFactory(t)

			lc, err := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(),
				walFactory, kvFactory, &proto.NewTermOptions{KeySorting: keySorting})
			require.NoError(t, err)
			_, err = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			require.NoError(t, err)
			_, err = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
			})
			require.NoError(t, err)

			// The entries of "a\x01" sort before the one of "a", and the ones of
			// "a\x01x" after it
			var puts []*proto.PutRequest
			for primaryKey, secondaryKey := range map[string]string{
				"/a": "a",
				"/b": "a" + secondaryIdxSeparator,
				"/c": "a" + secondaryIdxSeparator + "x",
				"/d": "b" + secondaryIdxSeparator,
			} {
				puts = append(puts, &proto.PutRequest{Key: primaryKey, Value: []byte(primaryKey),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: secondaryKey}}})
			}
			_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{Shard: &shard, Puts: puts})
			require.NoError(t, err)

			for _, tc := range []struct {
				comparison  proto.KeyComparisonType
				key         string
				expectedKey string
			}{
				{proto.KeyComparisonType_EQUAL, "a", "/a"},
				{proto.KeyComparisonType_FLOOR, "a", "/a"},
				{proto.KeyComparisonType_CEILING, "a", "/a"},
				{proto.KeyComparisonType_EQUAL, "a" + secondaryIdxSeparator, "/b"},
				{proto.KeyComparisonType_EQUAL, "a" + secondaryIdxSeparator + "x", "/c"},
				// Without entries of the key, the get goes on from the search key
				{proto.KeyComparisonType_CEILING, "b", "/d"},
				{proto.KeyComparisonType_EQUAL, "b", ""},
				{proto.KeyComparisonType_EQUAL, "0", ""},
			} {
				resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
					Shard: &shard,
					Gets: []*proto.GetRequest{{
						Key:                tc.key,
						ComparisonType:     tc.comparison,
						SecondaryIndexName: pb.String("my-idx"),
					}},
				})
				require.NoError(t, err)
				require.Len(t, resps, 1)
				if tc.expectedKey == "" {
					assert.Equal(t, proto.Status_KEY_NOT_FOUND, resps[0].Status, "%v %q", tc.comparison, tc.key)
					continue
				}
				assert.Equal(t, proto.Status_OK, resps[0].Status, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, tc.expectedKey, resps[0].GetKey(), "%v %q", tc.comparison, tc.key)
			}

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

func TestSecondaryIndexGetSeeksPastTheEntriesOfLongerSecondaryKeys(t *testing.T) {
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	defer func() { assert.NoError(t, kvFactory.Close()) }()
	db, err := database.NewDB(constant.DefaultNamespace, 1, kvFactory, proto.KeySortingType_HIERARCHICAL,
		time.Hour, time2.SystemClock)
	require.NoError(t, err)
	defer func() { assert.NoError(t, db.Close()) }()

	write := &proto.WriteRequest{}
	add := func(key, secondaryKey string) {
		write.Puts = append(write.Puts, &proto.PutRequest{Key: key, Value: []byte(key),
			SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
	}
	add("/a", "a")
	for i := range 100 {
		// Two runs of entries before the one of "a", of the keys that extend it
		// with the separator, and with two of them
		add(fmt.Sprintf("/b%03d", i), "a"+secondaryIdxSeparator)
		add(fmt.Sprintf("/c%03d", i), "a"+secondaryIdxSeparator+secondaryIdxSeparator)
	}
	_, err = db.ProcessWrite(write, 0, 0, WrapperUpdateOperationCallback)
	require.NoError(t, err)

	for _, comparison := range []proto.KeyComparisonType{
		proto.KeyComparisonType_EQUAL,
		proto.KeyComparisonType_FLOOR,
		proto.KeyComparisonType_CEILING,
	} {
		hooked := &hookedPrefixDB{DB: db}
		res, err := secondaryIndexGet(&proto.GetRequest{
			Key: "a", ComparisonType: comparison, SecondaryIndexName: pb.String("idx"),
		}, hooked)
		require.NoError(t, err, comparison)
		assert.Equal(t, proto.Status_OK, res.Status, comparison)
		assert.Equal(t, "/a", res.GetKey(), comparison)
		// One seek per run of a longer key, and no step through their entries
		assert.Equal(t, 0, hooked.nextCalls, comparison)
	}
}

// A get finds the shorter keys that the requested key extends with the
// separator, whose entries can sort after its search key: the ones of "b\x01"
// ("b\x01\x01%2Fd") after the search key of "b\x01\x01" ("b\x01\x01\x01"), and
// the ones of "a" ("a\x01%2Fa") after the one of "a\x01" ("a\x01\x01").
func TestSecondaryIndexGetFindsKeysThatTheRequestedKeyExtends(t *testing.T) {
	sep := secondaryIdxSeparator
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			defer func() { assert.NoError(t, kvFactory.Close()) }()
			db, err := database.NewDB(constant.DefaultNamespace, 1, kvFactory, keySorting, time.Hour, time2.SystemClock)
			require.NoError(t, err)
			defer func() { assert.NoError(t, db.Close()) }()

			write := &proto.WriteRequest{}
			for primaryKey, secondaryKey := range map[string]string{
				"/a": "a",
				"/b": "a" + sep,
				"/c": "a" + sep + "x",
				"/d": "b" + sep,
				"/e": "c",
			} {
				write.Puts = append(write.Puts, &proto.PutRequest{Key: primaryKey, Value: []byte(primaryKey),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
			}
			_, err = db.ProcessWrite(write, 0, 0, WrapperUpdateOperationCallback)
			require.NoError(t, err)

			for _, tc := range []struct {
				comparison  proto.KeyComparisonType
				key         string
				expectedKey string
			}{
				// "b\x01" is the greatest key before "b\x01\x01", and "c" the least after
				{proto.KeyComparisonType_FLOOR, "b" + sep + sep, "/d"},
				{proto.KeyComparisonType_LOWER, "b" + sep + sep, "/d"},
				{proto.KeyComparisonType_CEILING, "b" + sep + sep, "/e"},
				{proto.KeyComparisonType_HIGHER, "b" + sep + sep, "/e"},
				// "b\x01\x01" has no entries: LOWER goes on with "b\x01"
				{proto.KeyComparisonType_LOWER, "b" + sep + sep + sep, "/d"},
				// No entry sorts before the search key of "a\x01": LOWER seeks the
				// last entry of "a", back over the ones of "a\x01x"
				{proto.KeyComparisonType_LOWER, "a" + sep, "/a"},
				// "a\x01x" sorts between "a" and "a\x01z"
				{proto.KeyComparisonType_LOWER, "a" + sep + "z", "/c"},
				// CEILING steps over the entries of "a\x01" and of "a"
				{proto.KeyComparisonType_CEILING, "a" + sep + sep, "/c"},
			} {
				res, err := secondaryIndexGet(&proto.GetRequest{
					Key: tc.key, ComparisonType: tc.comparison, SecondaryIndexName: pb.String("idx"),
				}, db)
				require.NoError(t, err, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, proto.Status_OK, res.Status, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, tc.expectedKey, res.GetKey(), "%v %q", tc.comparison, tc.key)
			}
		})
	}
}

// A get of a key that extends a stored secondary key with a NUL must answer in
// the order of the secondary keys, like "9" < "a" < "a\x00" < "b". The
// comparison with the entry cut down to the form of the search key puts the
// search key of "a\x00" ("a\x00\x01") before the entry of "a" ("a\x01"),
// because 0x00 < 0x01, so the raw order of the entries disagrees with the
// order of the secondary keys.
func TestSecondaryIndexGetFindsKeysThatTheRequestedKeyExtendsWithNul(t *testing.T) {
	nul := "\x00"
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			defer func() { assert.NoError(t, kvFactory.Close()) }()
			db, err := database.NewDB(constant.DefaultNamespace, 1, kvFactory, keySorting, time.Hour, time2.SystemClock)
			require.NoError(t, err)
			defer func() { assert.NoError(t, db.Close()) }()

			write := &proto.WriteRequest{}
			for primaryKey, secondaryKey := range map[string]string{
				"/y": "9",
				"/x": "a",
				"/z": "b",
				"/w": "c" + nul + "d",
			} {
				write.Puts = append(write.Puts, &proto.PutRequest{Key: primaryKey, Value: []byte(primaryKey),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
			}
			_, err = db.ProcessWrite(write, 0, 0, WrapperUpdateOperationCallback)
			require.NoError(t, err)

			for _, tc := range []struct {
				comparison  proto.KeyComparisonType
				key         string
				expectedKey string
			}{
				// "a" is the greatest key at or before "a\x00", and "b" the least after
				{proto.KeyComparisonType_FLOOR, "a" + nul, "/x"},
				{proto.KeyComparisonType_CEILING, "a" + nul, "/z"},
				{proto.KeyComparisonType_LOWER, "a" + nul, "/x"},
				{proto.KeyComparisonType_HIGHER, "a" + nul, "/z"},
				// The requested key can end with more NULs, or a key extend it with one
				{proto.KeyComparisonType_LOWER, "b" + nul + nul, "/z"},
				{proto.KeyComparisonType_FLOOR, "c" + nul + "d" + nul, "/w"},
				{proto.KeyComparisonType_CEILING, "c", "/w"},
				{proto.KeyComparisonType_HIGHER, "c", "/w"},
				{proto.KeyComparisonType_FLOOR, "c", "/z"},
				{proto.KeyComparisonType_LOWER, "c", "/z"},
			} {
				res, err := secondaryIndexGet(&proto.GetRequest{
					Key: tc.key, ComparisonType: tc.comparison, SecondaryIndexName: pb.String("idx"),
				}, db)
				require.NoError(t, err, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, proto.Status_OK, res.Status, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, tc.expectedKey, res.GetKey(), "%v %q", tc.comparison, tc.key)
			}
		})
	}
}

func TestSecondaryIndexCeilingPrefersTheExactKeyOverItsNulExtension(t *testing.T) {
	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			defer func() { assert.NoError(t, kvFactory.Close()) }()
			db, err := database.NewDB(constant.DefaultNamespace, 1, kvFactory, keySorting, time.Hour, time2.SystemClock)
			require.NoError(t, err)
			defer func() { assert.NoError(t, db.Close()) }()

			write := &proto.WriteRequest{}
			for primaryKey, secondaryKey := range map[string]string{"/x": "a", "/y": "a\x00b"} {
				write.Puts = append(write.Puts, &proto.PutRequest{Key: primaryKey, Value: []byte(primaryKey),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
			}
			_, err = db.ProcessWrite(write, 0, 0, WrapperUpdateOperationCallback)
			require.NoError(t, err)

			for _, tc := range []struct {
				comparison  proto.KeyComparisonType
				key         string
				expectedKey string
			}{
				{proto.KeyComparisonType_CEILING, "a", "/x"},
				{proto.KeyComparisonType_HIGHER, "a", "/y"},
				{proto.KeyComparisonType_FLOOR, "a\x00b", "/y"},
				{proto.KeyComparisonType_LOWER, "a\x00b", "/x"},
			} {
				res, err := secondaryIndexGet(&proto.GetRequest{
					Key: tc.key, ComparisonType: tc.comparison, SecondaryIndexName: pb.String("idx"),
				}, db)
				require.NoError(t, err, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, proto.Status_OK, res.Status, "%v %q", tc.comparison, tc.key)
				assert.Equal(t, tc.expectedKey, res.GetKey(), "%v %q", tc.comparison, tc.key)
			}
		})
	}
}

// On a split child, a get checks the entries of the shorter keys that the
// requested key extends, which can sort after the entries of the requested key,
// for a record that the child keeps.
func TestSecondaryIndexGetChecksTheKeysThatTheRequestedKeyExtendsOnSplitChild(t *testing.T) {
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	defer func() { assert.NoError(t, kvFactory.Close()) }()
	// The child keeps the record at "a", and not the one at "b"
	left, right := splitKeysWith("key-%d", splitTestChildRange, 1)
	write := &proto.WriteRequest{}
	for primaryKey, secondaryKey := range map[string]string{left[0]: "a", right[0]: "b"} {
		write.Puts = append(write.Puts, &proto.PutRequest{Key: primaryKey, Value: []byte(primaryKey),
			SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
	}
	child := newSplitChildDB(t, kvFactory, 2, write)
	defer func() { assert.NoError(t, child.Close()) }()

	for _, tc := range []struct {
		comparison  proto.KeyComparisonType
		key         string
		expectedKey string
	}{
		{proto.KeyComparisonType_FLOOR, "b" + secondaryIdxSeparator, left[0]},
		{proto.KeyComparisonType_LOWER, "b" + secondaryIdxSeparator, left[0]},
		{proto.KeyComparisonType_FLOOR, "b\x00", left[0]},
		{proto.KeyComparisonType_LOWER, "b\x00", left[0]},
		{proto.KeyComparisonType_CEILING, "a" + secondaryIdxSeparator, ""},
	} {
		res, err := secondaryIndexGet(&proto.GetRequest{
			Key: tc.key, ComparisonType: tc.comparison, SecondaryIndexName: pb.String("idx"),
		}, child)
		require.NoError(t, err, tc.comparison)
		if tc.expectedKey == "" {
			assert.Equal(t, proto.Status_KEY_NOT_FOUND, res.Status, tc.comparison)
			continue
		}
		assert.Equal(t, proto.Status_OK, res.Status, tc.comparison)
		assert.Equal(t, tc.expectedKey, res.GetKey(), tc.comparison)
	}
}

func TestSecondaryIndices_ListFollowsKeySorting(t *testing.T) {
	var shard int64 = 1

	// Every record is indexed by its own key, so a list or a range scan through
	// the index has to return the same records as on the primary keys, in either
	// key sorting.
	//
	// The hierarchical sorting groups the entries of an index by level, and other
	// internal keys sort between the groups: here, the entries of a second index,
	// and the session shadow key of the ephemeral record. Most ranges go from a
	// level to another, and some start or end on "/", or end on a key ending in
	// "//", like the ranges of the children of a key.
	keys := []string{"a", "b", "a/b", "b/c", "/", "/a", "/b", "/a/b", "a/b/c", "/a/b/c"}
	ephemeralKey := "b"
	ranges := []struct{ start, end string }{
		{"a", "b/d"},
		{"", "/a/b"},
		{"/c", "a/b/d"},
		{"c", "/"},
		{"/", "//"},
		{"/a/", "/a//"},
		{"a/", "c"},
		{"", "z"},
		{"b", "a"},
	}

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			walFactory := newTestWalFactory(t)

			lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(),
				walFactory, kvFactory, &proto.NewTermOptions{KeySorting: keySorting})
			_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
				FollowerMaps:      nil,
			})

			session, err := lc.CreateSession(&proto.CreateSessionRequest{Shard: shard, SessionTimeoutMs: 60_000})
			assert.NoError(t, err)

			var puts []*proto.PutRequest
			for _, key := range keys {
				put := &proto.PutRequest{
					Key:   key,
					Value: []byte(key),
					SecondaryIndexes: []*proto.SecondaryIndex{
						{IndexName: "idx", SecondaryKey: key},
						{IndexName: "other", SecondaryKey: key},
					},
				}
				if key == ephemeralKey {
					put.SessionId = &session.SessionId
				}
				puts = append(puts, put)
			}
			_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{Shard: &shard, Puts: puts})
			assert.NoError(t, err)

			list := func(start, end string, index *string) []string {
				listed, err := lc.ListBlock(context.Background(), &proto.ListRequest{
					Shard:              &shard,
					StartInclusive:     start,
					EndExclusive:       end,
					SecondaryIndexName: index,
				})
				assert.NoError(t, err)
				return listed
			}
			scan := func(start, end string, index *string) []string {
				results, err := scanAll(context.Background(), lc, &proto.RangeScanRequest{
					Shard:              &shard,
					StartInclusive:     start,
					EndExclusive:       end,
					SecondaryIndexName: index,
				})
				assert.NoError(t, err)
				var scanned []string
				for _, result := range results {
					// Each record has its key as value
					assert.Equal(t, result.GetKey(), string(result.Value))
					scanned = append(scanned, result.GetKey())
				}
				return scanned
			}

			for _, r := range ranges {
				assert.Equal(t, list(r.start, r.end, nil), list(r.start, r.end, pb.String("idx")),
					"List [%q, %q)", r.start, r.end)
				assert.Equal(t, scan(r.start, r.end, nil), scan(r.start, r.end, pb.String("idx")),
					"RangeScan [%q, %q)", r.start, r.end)
			}

			// As before, a range through an index ends before its first entry
			// when the end key is empty, while on the primary keys an empty end
			// key means no upper bound
			for _, start := range []string{"", "a", "/"} {
				assert.Empty(t, list(start, "", pb.String("idx")), "List [%q, \"\")", start)
				assert.Empty(t, scan(start, "", pb.String("idx")), "RangeScan [%q, \"\")", start)
			}

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

// A range through an index with an inclusive end returns the records of the
// range without its end, followed by the records whose secondary key is the
// end, unless the start is after the end. The secondary keys aren't unique, and
// many extend others: with a byte below '~', like "k-12" for "k-1", with the
// separator of the index entries, or with a byte below it. None of them may
// come with the records of the end, in either key sorting, nor may the entries
// of another index or the session shadow key of an ephemeral record, which the
// hierarchical sorting puts between the levels of the entries. On the primary
// keys, a range with an inclusive end returns the record of the end too.
func TestSecondaryIndexListAndRangeScanEndInclusive(t *testing.T) {
	var shard int64 = 1

	secondaryKeys := []string{
		"k-1", "k-12", "k-1:a", "k-1_b", "k-1~", "k-1\x00", "k-1\x01", "k-1\x01x", "k-0", "k-2",
		"", "/", "//", "a/b", "a/b/c", "a//", "/a", "/a//", "z",
	}
	bounds := append(slices.Clone(secondaryKeys), "k", "k-1~~", "a/", "~")

	// Two records for each secondary key. An index entry has the escaped
	// primary key, so the record with a '/' in its key comes first.
	type record struct{ key, secondaryKey string }
	var records []record
	for i, secondaryKey := range secondaryKeys {
		records = append(records,
			record{fmt.Sprintf("p-%02d", i), secondaryKey},
			record{fmt.Sprintf("p/%02d", i), secondaryKey})
	}
	ephemeralKey := records[0].key
	// Records without an index, with keys that end in "//" or extend others
	unindexedKeys := []string{"q/", "q//", "q-1", "q-1\x00"}
	primaryBounds := append(slices.Clone(unindexedKeys), "p-00", "p-05", "p/00", "p/05~", "p", "q", "r")

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			encoder := compare.EncoderNatural
			if keySorting == proto.KeySortingType_HIERARCHICAL {
				encoder = compare.EncoderHierarchical
			}
			compareKeys := func(a, b string) int {
				return bytes.Compare(encoder.Encode(a), encoder.Encode(b))
			}

			kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			walFactory := newTestWalFactory(t)

			lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(),
				walFactory, kvFactory, &proto.NewTermOptions{KeySorting: keySorting})
			_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
				FollowerMaps:      nil,
			})

			session, err := lc.CreateSession(&proto.CreateSessionRequest{Shard: shard, SessionTimeoutMs: 60_000})
			require.NoError(t, err)

			var puts []*proto.PutRequest
			for _, r := range records {
				put := &proto.PutRequest{
					Key:   r.key,
					Value: []byte(r.key),
					SecondaryIndexes: []*proto.SecondaryIndex{
						{IndexName: "idx", SecondaryKey: r.secondaryKey},
						{IndexName: "other", SecondaryKey: r.secondaryKey},
					},
				}
				if r.key == ephemeralKey {
					put.SessionId = &session.SessionId
				}
				puts = append(puts, put)
			}
			for _, key := range unindexedKeys {
				puts = append(puts, &proto.PutRequest{Key: key, Value: []byte(key)})
			}
			_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{Shard: &shard, Puts: puts})
			require.NoError(t, err)

			list := func(start, end string, index *string, endInclusive bool) []string {
				listed, err := lc.ListBlock(context.Background(), &proto.ListRequest{
					Shard:              &shard,
					StartInclusive:     start,
					EndExclusive:       end,
					SecondaryIndexName: index,
					EndInclusive:       endInclusive,
				})
				require.NoError(t, err)
				return listed
			}
			scan := func(start, end string, index *string, endInclusive bool) []record {
				results, err := scanAll(context.Background(), lc, &proto.RangeScanRequest{
					Shard:              &shard,
					StartInclusive:     start,
					EndExclusive:       end,
					SecondaryIndexName: index,
					EndInclusive:       endInclusive,
				})
				require.NoError(t, err)
				var scanned []record
				for _, result := range results {
					// Each record has its key as value
					assert.Equal(t, result.GetKey(), string(result.Value))
					scanned = append(scanned, record{result.GetKey(), result.GetSecondaryIndexKey()})
				}
				return scanned
			}

			// The records in the order of their entries in the index: for the
			// keys that no other key extends with a byte up to the separator, and
			// that don't end in "//", which the hierarchical sorting puts one
			// level after the key, it's the order of the secondary keys
			ordered := slices.Clone(records)
			slices.SortFunc(ordered, func(a, b record) int {
				if c := compareKeys(a.secondaryKey, b.secondaryKey); c != 0 {
					return c
				}
				return strings.Compare(url.PathEscape(a.key), url.PathEscape(b.key))
			})
			plain := func(key string) bool {
				return !strings.ContainsAny(key, "\x00\x01") && !strings.HasSuffix(key, "//")
			}

			idx := pb.String("idx")
			// The point lookup of the motivation: none of the keys that extend
			// "k-1" comes with it
			assert.Equal(t, []string{"p/00", "p-00"}, list("k-1", "k-1", idx, true))
			assert.Empty(t, list("k-1", "k-1", idx, false))

			for _, start := range bounds {
				for _, end := range bounds {
					expected := list(start, end, idx, false)
					expectedScan := scan(start, end, idx, false)
					if compareKeys(start, end) <= 0 {
						for _, r := range ordered {
							if r.secondaryKey == end {
								expected = append(expected, r.key)
								expectedScan = append(expectedScan, r)
							}
						}
					}
					listed := list(start, end, idx, true)
					assert.Equal(t, expected, listed, "List [%q, %q]", start, end)
					assert.Equal(t, expectedScan, scan(start, end, idx, true), "RangeScan [%q, %q]", start, end)

					if !plain(start) || !plain(end) {
						continue
					}
					// Through the plain keys, the range is the one of the key sorting
					var inRange []string
					for _, r := range ordered {
						if plain(r.secondaryKey) &&
							compareKeys(start, r.secondaryKey) <= 0 && compareKeys(r.secondaryKey, end) <= 0 {
							inRange = append(inRange, r.key)
						}
					}
					var listedPlain []string
					for _, key := range listed {
						i := slices.IndexFunc(records, func(r record) bool { return r.key == key })
						if plain(records[i].secondaryKey) {
							listedPlain = append(listedPlain, key)
						}
					}
					assert.Equal(t, inRange, listedPlain, "List [%q, %q] of the plain keys", start, end)
				}
			}

			// On the primary keys, the end is a key like any other
			stored := func(key string) bool {
				return slices.Contains(unindexedKeys, key) ||
					slices.ContainsFunc(records, func(r record) bool { return r.key == key })
			}
			for _, start := range primaryBounds {
				for _, end := range primaryBounds {
					expected := list(start, end, nil, false)
					expectedScan := scan(start, end, nil, false)
					if compareKeys(start, end) <= 0 && stored(end) {
						expected = append(expected, end)
						expectedScan = append(expectedScan, record{key: end})
					}
					assert.Equal(t, expected, list(start, end, nil, true), "List [%q, %q]", start, end)
					assert.Equal(t, expectedScan, scan(start, end, nil, true), "RangeScan [%q, %q]", start, end)
				}
			}
			// With an inclusive end, an empty end is the empty key, not an open end
			assert.Empty(t, list("", "", nil, true))
			assert.Empty(t, scan("", "", nil, true))

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

// With the hierarchical sorting, the entries of a key ending in "//" are one
// level after the end bound of the key. A range with an inclusive end seeks to
// them, rather than step through the rest of the level and the start of the
// next one, and stops after them, before the entries of the keys that extend
// the end key with the byte after the separator.
func TestSecondaryIndexListEndInclusiveSeeksToEndKey(t *testing.T) {
	kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	defer func() { assert.NoError(t, kvFactory.Close()) }()
	db, err := database.NewDB(constant.DefaultNamespace, 1, kvFactory, proto.KeySortingType_HIERARCHICAL,
		time.Hour, time2.SystemClock)
	require.NoError(t, err)
	defer func() { assert.NoError(t, db.Close()) }()

	write := &proto.WriteRequest{}
	add := func(key, secondaryKey string) {
		write.Puts = append(write.Puts, &proto.PutRequest{Key: key, Value: []byte(key),
			SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
	}
	add("p-a", "a//")
	for i := range 100 {
		// After the end bound of "a//", in its level
		add(fmt.Sprintf("p-b%03d", i), fmt.Sprintf("b/%03d", i))
		// In the next level, before the entries of "a//"
		add(fmt.Sprintf("p-c%03d", i), fmt.Sprintf("0/0/%03d", i))
		// After the entries of "a//"
		add(fmt.Sprintf("p-d%03d", i), fmt.Sprintf("a//\x02%03d", i))
	}
	_, err = db.ProcessWrite(write, 0, 0, WrapperUpdateOperationCallback)
	require.NoError(t, err)

	hooked := &hookedPrefixDB{DB: db}
	it, err := newSecondaryIndexListIterator(&proto.ListRequest{
		SecondaryIndexName: pb.String("idx"), StartInclusive: "a//", EndExclusive: "a//", EndInclusive: true,
	}, hooked)
	require.NoError(t, err)
	var listed []string
	for ; it.Valid(); it.Next() {
		listed = append(listed, it.Key())
	}
	require.NoError(t, it.Close())
	assert.Equal(t, []string{"p-a"}, listed)
	// The step from the entry of "a//" to the end of the range
	assert.Equal(t, 1, hooked.nextCalls)
}

func TestSecondaryIndices_SecondaryKeyWithSeparator(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
		FollowerMaps:      nil,
	})

	// The secondary key is stored as the client supplied it, so it can be empty
	// or carry the byte that separates it from the primary key. Neither may
	// change which record an index entry points back to.
	sneaky := "k1" + secondaryIdxSeparator + url.PathEscape("/not-a-real-key")
	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "my-idx", SecondaryKey: sneaky}}},
			{Key: "/b", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{
				{IndexName: "my-idx", SecondaryKey: ""}}},
		},
	})
	assert.NoError(t, err)

	keys, err := lc.ListBlock(context.Background(), &proto.ListRequest{
		Shard:              &shard,
		StartInclusive:     "",
		EndExclusive:       "\xff",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)
	assert.ElementsMatch(t, []string{"/a", "/b"}, keys)

	// A range scan returns the records with their secondary keys, the empty one
	// included.
	results, err := scanAll(context.Background(), lc, &proto.RangeScanRequest{
		Shard:              &shard,
		StartInclusive:     "",
		EndExclusive:       "\xff",
		SecondaryIndexName: pb.String("my-idx"),
	})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(results))
	assert.Equal(t, "/b", *results[0].Key)
	assert.Equal(t, pb.String(""), results[0].SecondaryIndexKey)
	assert.Equal(t, "/a", *results[1].Key)
	assert.Equal(t, pb.String(sneaky), results[1].SecondaryIndexKey)

	// The same keys have to come back through a get on the index.
	for _, tc := range []struct{ secondaryKey, expectedKey string }{
		{sneaky, "/a"},
		{"", "/b"},
	} {
		resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
			Shard: &shard,
			Gets: []*proto.GetRequest{{
				Key:                tc.secondaryKey,
				ComparisonType:     proto.KeyComparisonType_EQUAL,
				SecondaryIndexName: pb.String("my-idx"),
			}},
		})
		assert.NoError(t, err)
		assert.Equal(t, 1, len(resps))
		assert.Equal(t, proto.Status_OK, resps[0].Status)
		assert.Equal(t, tc.expectedKey, *resps[0].Key)
		assert.Equal(t, tc.secondaryKey, *resps[0].SecondaryIndexKey)
	}

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

// The ephemeral records deleted when their session ends must take their
// secondary index entries with them. Until the feature is enabled, the session
// end must be applied as by the servers that don't support it, which leave the
// entries behind: otherwise the replicas of a mixed ensemble would diverge.
func TestSecondaryIndices_SessionEnd(t *testing.T) {
	for _, tc := range []struct {
		name             string
		features         []proto.Feature
		expectedMyIdx    []string
		expectedOtherIdx []string
	}{{
		name:          "feature enabled",
		features:      []proto.Feature{proto.Feature_FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP},
		expectedMyIdx: []string{"/persistent"},
	}, {
		name:             "feature disabled",
		expectedMyIdx:    []string{"/ephemeral", "/persistent"},
		expectedOtherIdx: []string{"/ephemeral"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var shard int64 = 1

			kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			walFactory := newTestWalFactory(t)

			lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
			_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			_, err := lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
				FollowerMaps:      nil,
				FeaturesSupported: tc.features,
			})
			assert.NoError(t, err)
			sm := lc.(*leaderController).sessionManager

			createResp, err := sm.CreateSession(&proto.CreateSessionRequest{Shard: shard, SessionTimeoutMs: 5000})
			assert.NoError(t, err)
			sessionId := createResp.SessionId

			_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{
				Shard: &shard,
				Puts: []*proto.PutRequest{
					{Key: "/ephemeral", Value: []byte("0"), SessionId: &sessionId, SecondaryIndexes: []*proto.SecondaryIndex{
						{IndexName: "my-idx", SecondaryKey: "0"},
						{IndexName: "other-idx", SecondaryKey: "0"},
					}},
					{Key: "/persistent", Value: []byte("1"), SecondaryIndexes: []*proto.SecondaryIndex{
						{IndexName: "my-idx", SecondaryKey: "1"},
					}},
				},
			})
			assert.NoError(t, err)

			_, err = sm.CloseSession(&proto.CloseSessionRequest{Shard: shard, SessionId: sessionId})
			assert.NoError(t, err)
			assert.Empty(t, getData(t, lc.(*leaderController), "/ephemeral"))

			listIndex := func(indexName string) []string {
				keys, err := lc.ListBlock(context.Background(), &proto.ListRequest{
					Shard:              &shard,
					StartInclusive:     "",
					EndExclusive:       "\xff",
					SecondaryIndexName: pb.String(indexName),
				})
				assert.NoError(t, err)
				return keys
			}
			assert.Equal(t, tc.expectedMyIdx, listIndex("my-idx"))
			assert.Equal(t, tc.expectedOtherIdx, listIndex("other-idx"))

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

// With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, a put that overwrites a record
// deletes only the index entries of the indexes that it drops, and writes only
// the ones of the indexes that it adds. Without the feature, it deletes and
// writes again all the entries, as the servers that don't support the feature
// do. Either way, the record ends up with the entries of its new indexes.
func TestSecondaryIndices_OverwriteSkipsUnchangedEntries(t *testing.T) {
	a := &proto.SecondaryIndex{IndexName: "idx", SecondaryKey: "a"}
	b := &proto.SecondaryIndex{IndexName: "idx", SecondaryKey: "b"}
	c := &proto.SecondaryIndex{IndexName: "other-idx", SecondaryKey: "a"}
	// Index names could have a '/' before
	// FEATURE_SECONDARY_INDEX_NAME_VALIDATION: these two indexes give a record
	// the same entry
	slashInName := &proto.SecondaryIndex{IndexName: "x/y", SecondaryKey: "z"}
	slashInKey := &proto.SecondaryIndex{IndexName: "x", SecondaryKey: "y/z"}

	for _, tc := range []struct {
		name     string
		existing []*proto.SecondaryIndex
		updated  []*proto.SecondaryIndex
		// The write batch operations of the overwrite with the feature
		operations int
	}{
		{name: "same indexes", existing: []*proto.SecondaryIndex{a, c}, updated: []*proto.SecondaryIndex{a, c}},
		{name: "reordered", existing: []*proto.SecondaryIndex{a, c}, updated: []*proto.SecondaryIndex{c, a}},
		{name: "changed", existing: []*proto.SecondaryIndex{a, c}, updated: []*proto.SecondaryIndex{b, c}, operations: 2},
		{name: "dropped", existing: []*proto.SecondaryIndex{a, c}, updated: []*proto.SecondaryIndex{c}, operations: 1},
		{name: "added", existing: []*proto.SecondaryIndex{c}, updated: []*proto.SecondaryIndex{a, c}, operations: 1},
		{name: "all dropped", existing: []*proto.SecondaryIndex{a, c}, operations: 2},
		{name: "duplicate", existing: []*proto.SecondaryIndex{a, a}, updated: []*proto.SecondaryIndex{a}},
		{name: "same entry", existing: []*proto.SecondaryIndex{slashInName}, updated: []*proto.SecondaryIndex{slashInKey}},
		{
			name:     "same entry kept",
			existing: []*proto.SecondaryIndex{slashInName, slashInKey},
			updated:  []*proto.SecondaryIndex{slashInKey},
		},
	} {
		for _, skipUnchanged := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/feature=%v", tc.name, skipUnchanged), func(t *testing.T) {
				kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
				require.NoError(t, err)
				defer kvFactory.Close()
				kv, err := kvFactory.NewKV(constant.DefaultNamespace, 1, proto.KeySortingType_HIERARCHICAL)
				require.NoError(t, err)
				defer kv.Close()

				features := testFeatureChecker{secondaryIndexSkipUnchanged: skipUnchanged}
				put := func(existingEntry *proto.StorageEntry, indexes []*proto.SecondaryIndex) int {
					batch := kv.NewWriteBatch()
					defer batch.Close()
					request := &proto.PutRequest{Key: "/record", SecondaryIndexes: indexes}
					status, err := secondaryIndexesUpdateCallback.OnPut(batch, nil, request, existingEntry, features)
					require.NoError(t, err)
					require.Equal(t, proto.Status_OK, status)
					operations := batch.Count()
					require.NoError(t, batch.Commit())
					return operations
				}

				put(nil, tc.existing)
				operations := put(&proto.StorageEntry{SecondaryIndexes: tc.existing}, tc.updated)
				if skipUnchanged {
					assert.Equal(t, tc.operations, operations)
				} else {
					assert.Equal(t, len(tc.existing)+len(tc.updated), operations)
				}

				var expected []string
				for _, si := range tc.updated {
					expected = append(expected, "__oxia/idx/"+si.IndexName+"/"+si.SecondaryKey+"\x01%2Frecord")
				}
				it, err := kv.KeyPrefixIterator(secondaryIdxKeyPrefix+"/", "")
				require.NoError(t, err)
				var entries []string
				for it.SeekGE(secondaryIdxKeyPrefix + "/"); it.Valid(); it.Next() {
					entries = append(entries, it.Key())
				}
				require.NoError(t, it.Close())
				assert.ElementsMatch(t, expected, entries)
			})
		}
	}
}

func TestDoSecondaryGet_UnsupportedComparisonType(t *testing.T) {
	var shard int64 = 1

	kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	walFactory := newTestWalFactory(t)

	lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory, nil)
	_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
	_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
		Shard:             shard,
		Term:              1,
		ReplicationFactor: 1,
		FollowerMaps:      nil,
	})

	// Write data with a secondary index so the iterator has entries to iterate
	_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{
		Shard: &shard,
		Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("0"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "my-idx", SecondaryKey: "0"}}},
		},
	})
	assert.NoError(t, err)

	// Get with an unsupported ComparisonType to hit the default branch of doSecondaryGet
	db := lc.(*leaderController).db
	_, err = secondaryIndexGet(&proto.GetRequest{
		Key:                "0",
		SecondaryIndexName: pb.String("my-idx"),
		ComparisonType:     proto.KeyComparisonType(999),
	}, db)
	assert.ErrorContains(t, err, "unsupported comparison type")

	assert.NoError(t, lc.Close())
	assert.NoError(t, kvFactory.Close())
	assert.NoError(t, walFactory.Close())
}

func TestSecondaryIndexesUpdateCallbackOnPutFailsWhenBatchFails(t *testing.T) {
	batchErr := errors.New("batch failed")
	dropped := &proto.SecondaryIndex{IndexName: "idx", SecondaryKey: "old"}
	added := &proto.SecondaryIndex{IndexName: "idx", SecondaryKey: "new"}
	existing := &proto.StorageEntry{SecondaryIndexes: []*proto.SecondaryIndex{dropped}}
	request := &proto.PutRequest{Key: "a", SecondaryIndexes: []*proto.SecondaryIndex{added}}

	for _, tc := range []struct {
		name           string
		batch          mockWriteBatch
		existing       *proto.StorageEntry
		features       testFeatureChecker
		expectedStatus proto.Status
	}{{
		name:           "delete-all-entries",
		batch:          mockWriteBatch{secondaryIndexKey("a", dropped): batchErr},
		existing:       existing,
		expectedStatus: proto.Status_KEY_NOT_FOUND,
	}, {
		name:           "write-entries",
		batch:          mockWriteBatch{secondaryIndexKey("a", added): batchErr},
		expectedStatus: proto.Status_OK,
	}, {
		name:           "delete-dropped-entries",
		batch:          mockWriteBatch{secondaryIndexKey("a", dropped): batchErr},
		existing:       existing,
		features:       testFeatureChecker{secondaryIndexSkipUnchanged: true},
		expectedStatus: proto.Status_OK,
	}, {
		name:           "write-added-entries",
		batch:          mockWriteBatch{secondaryIndexKey("a", added): batchErr},
		existing:       existing,
		features:       testFeatureChecker{secondaryIndexSkipUnchanged: true},
		expectedStatus: proto.Status_OK,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			status, err := secondaryIndexesUpdateCallback.OnPut(tc.batch, nil, request, tc.existing, tc.features)
			assert.ErrorIs(t, err, batchErr)
			assert.Equal(t, tc.expectedStatus, status)
		})
	}
}

func TestWrapperUpdateCallbackValidatePutStopsAtSessionRejection(t *testing.T) {
	replaceSessionUpdateCallback(t, func(*proto.PutRequest) proto.Status { return proto.Status_SESSION_DOES_NOT_EXIST })

	status := WrapperUpdateOperationCallback.ValidatePut(&proto.PutRequest{Key: "a"}, testFeatureChecker{})
	assert.Equal(t, proto.Status_SESSION_DOES_NOT_EXIST, status)
}

var updateGolden = flag.Bool("update", false, "write the batches of testdata from the callback")

// The time of the first golden entry, in milliseconds: 2026-01-01T00:00:00Z.
const goldenTimestamp uint64 = 1_767_225_600_000

const goldenShard int64 = 1

// goldenSession is the session of the golden entries: the id of a session is
// the offset of the entry that creates it.
const goldenSession SessionId = 1

// goldenSortings are the key sortings of the golden batches.
var goldenSortings = []struct {
	keySorting proto.KeySortingType
	encoder    compare.Encoder
}{
	{proto.KeySortingType_HIERARCHICAL, compare.EncoderHierarchical},
	{proto.KeySortingType_NATURAL, compare.EncoderNatural},
}

// goldenFeatureSets are the features that the releases enable, with which the
// golden batches are written: none before 0.16, the DB checksum in 0.16 and
// 0.17, and all the features of this binary.
var goldenFeatureSets = []struct {
	name     string
	features []proto.Feature
}{
	{"none", nil},
	{"checksum", []proto.Feature{proto.Feature_FEATURE_DB_CHECKSUM}},
	{"all", feature.SupportedFeatures()},
}

// goldenFeaturesWithoutBatches are the features that change no batch of the
// golden entries: they change the batches of a split child only, or none.
var goldenFeaturesWithoutBatches = []proto.Feature{
	proto.Feature_FEATURE_SPLIT_DEFERRED_FILTER,
	proto.Feature_FEATURE_COMMIT_ADVERTISEMENT,
	proto.Feature_FEATURE_RANGE_END_INCLUSIVE,
}

// TestWrapperUpdateCallbackGolden checks the write batches that a replica
// commits as it applies the golden entries with the callback against the
// committed ones that the Rust port is tested with (crates/oxia-dataserver), so
// that they can't drift from what the Go code writes: the batches feed the DB
// checksum, which must be the same on every replica. There is a list of
// batches for each key sorting and each set of features that a release enables.
// Regenerate them with:
//
//	go test ./oxiad/dataserver/controller/lead -run TestWrapperUpdateCallbackGolden -update
func TestWrapperUpdateCallbackGolden(t *testing.T) {
	for _, sorting := range goldenSortings {
		for _, set := range goldenFeatureSets {
			lines := applyGoldenEntries(t, sorting.keySorting, sorting.encoder, set.features)
			batches := strings.Join(lines, "\n") + "\n"
			path := filepath.Join("testdata", fmt.Sprintf("%s-%s.batches", set.name, sorting.encoder.Name()))
			if *updateGolden {
				require.NoError(t, os.WriteFile(path, []byte(batches), 0o600))
			}
			committed, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, string(committed), batches, "%s: regenerate with -update", path)
		}
	}
}

// TestWrapperUpdateCallbackGoldenChangesWithEachFeature checks that the golden
// entries take the paths of the features: without each feature, but those that
// change no batch, a batch of the entries differs, with one key sorting at
// least. A new feature that changes the batches needs an entry that it changes.
func TestWrapperUpdateCallbackGoldenChangesWithEachFeature(t *testing.T) {
	all := feature.SupportedFeatures()
	// The first entry enables the features: the test compares the others
	withAll := make([][]string, len(goldenSortings))
	for i, sorting := range goldenSortings {
		withAll[i] = applyGoldenEntries(t, sorting.keySorting, sorting.encoder, all)[1:]
	}
	var changing []proto.Feature
	for _, f := range all {
		without := slices.DeleteFunc(slices.Clone(all), func(candidate proto.Feature) bool { return candidate == f })
		for i, sorting := range goldenSortings {
			if !slices.Equal(withAll[i], applyGoldenEntries(t, sorting.keySorting, sorting.encoder, without)[1:]) {
				changing = append(changing, f)
				break
			}
		}
	}
	expected := slices.DeleteFunc(slices.Clone(all), func(f proto.Feature) bool {
		return slices.Contains(goldenFeaturesWithoutBatches, f)
	})
	assert.Equal(t, expected, changing)
}

func TestSecondaryIndexListIteratorPanicsOnUnsupportedCalls(t *testing.T) {
	it := &secondaryIndexListIterator{key: "not-an-index-entry"}
	assert.Panics(t, func() { it.Key() })
	assert.Panics(t, func() { it.Prev() })
	assert.Panics(t, func() { it.SeekGE("a") })
	assert.Panics(t, func() { it.SeekLT("a") })
}

func TestSecondaryIndexRangeScanIteratorKeyIsPrimaryKey(t *testing.T) {
	db, _ := newReadErrorsTestDB(t)
	_, err := db.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key: "/a", Value: []byte("v"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: "s"}},
	}}}, 0, 0, WrapperUpdateOperationCallback)
	require.NoError(t, err)

	idx := "idx"
	scan, err := newSecondaryIndexRangeScanIterator(&proto.RangeScanRequest{
		SecondaryIndexName: &idx, StartInclusive: "a", EndExclusive: "z",
	}, db)
	require.NoError(t, err)
	rangeIt := scan.(*secondaryIndexRangeIterator)
	require.True(t, rangeIt.Valid())
	assert.Equal(t, "/a", rangeIt.Key())
	assert.False(t, rangeIt.Next())
	assert.NoError(t, rangeIt.listIt.Error())
	assert.NoError(t, scan.Close())
}

func TestSecondaryIndexQueriesFailWhenIteratorCreationFails(t *testing.T) {
	child, _ := newReadErrorsTestDB(t)
	iteratorErr := errors.New("iterator failed")
	db := &hookedPrefixDB{DB: child, prefixIteratorErr: iteratorErr}
	idx := "idx"

	_, err := newSecondaryIndexListIterator(&proto.ListRequest{SecondaryIndexName: &idx, EndExclusive: "z"}, db)
	assert.ErrorIs(t, err, iteratorErr)
	_, err = newSecondaryIndexRangeScanIterator(&proto.RangeScanRequest{SecondaryIndexName: &idx, EndExclusive: "z"},
		db)
	assert.ErrorIs(t, err, iteratorErr)
	_, err = secondaryIndexGet(&proto.GetRequest{Key: "a", SecondaryIndexName: &idx}, db)
	assert.ErrorIs(t, err, iteratorErr)
}

func TestSecondaryIndexRangeScanFailsWhenRecordReadFails(t *testing.T) {
	child, _ := newReadErrorsTestDB(t)
	_, err := child.ProcessWrite(&proto.WriteRequest{Puts: []*proto.PutRequest{{
		Key: "/a", Value: []byte("v"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: "s"}},
	}}}, 0, 0, WrapperUpdateOperationCallback)
	require.NoError(t, err)
	recordErr := errors.New("record read failed")
	db := &hookedPrefixDB{DB: child, recordErr: recordErr}

	idx := "idx"
	scan, err := newSecondaryIndexRangeScanIterator(&proto.RangeScanRequest{
		SecondaryIndexName: &idx, StartInclusive: "a", EndExclusive: "z",
	}, db)
	require.NoError(t, err)
	require.True(t, scan.Valid())
	res, err := scan.Value()
	assert.ErrorIs(t, err, recordErr)
	assert.Nil(t, res)
	assert.NoError(t, scan.Close())
}

// An index entry whose primary key isn't escaped right fails the get that
// finds it.
func TestSecondaryIndexGetFailsOnMalformedPrimaryKey(t *testing.T) {
	db, _ := newReadErrorsTestDB(t)
	putKeys(t, db.RawKV(), secondaryIdxKeyPrefix+"/idx/s"+secondaryIdxSeparator+"%zz")

	res, err := secondaryIndexGet(&proto.GetRequest{Key: "s", SecondaryIndexName: pb.String("idx")}, db)
	var escapeErr url.EscapeError
	assert.ErrorAs(t, err, &escapeErr)
	assert.Nil(t, res)
}

// A get that finds an index entry without a primary key finds no record, rather
// than fail.
func TestSecondaryIndexGetSkipsEntriesWithoutPrimaryKey(t *testing.T) {
	indexPrefix := secondaryIdxKeyPrefix + "/idx/"
	for _, tc := range []struct {
		comparison proto.KeyComparisonType
		key        string
		entry      string
	}{
		{comparison: proto.KeyComparisonType_LOWER, key: "", entry: indexPrefix},
		{comparison: proto.KeyComparisonType_CEILING, key: "a", entry: indexPrefix + "b"},
		{comparison: proto.KeyComparisonType_HIGHER, key: "", entry: indexPrefix + "a"},
	} {
		t.Run(tc.comparison.String(), func(t *testing.T) {
			db, _ := newReadErrorsTestDB(t)
			putKeys(t, db.RawKV(), tc.entry)

			res, err := secondaryIndexGet(&proto.GetRequest{
				Key: tc.key, SecondaryIndexName: pb.String("idx"), ComparisonType: tc.comparison,
			}, db)
			require.NoError(t, err)
			assert.Equal(t, proto.Status_KEY_NOT_FOUND, res.Status)
		})
	}
}

// replaceSessionUpdateCallback makes the update callback of the sessions
// validate the puts with validatePut, until the end of the test.
func replaceSessionUpdateCallback(t *testing.T, validatePut func(*proto.PutRequest) proto.Status) {
	t.Helper()
	original := sessionManagerUpdateOperationCallback
	sessionManagerUpdateOperationCallback = &hookUpdateCallback{
		UpdateOperationCallback: original,
		validatePut:             validatePut,
	}
	t.Cleanup(func() { sessionManagerUpdateOperationCallback = original })
}

type hookUpdateCallback struct {
	database.UpdateOperationCallback
	validatePut func(*proto.PutRequest) proto.Status
}

func (c *hookUpdateCallback) ValidatePut(req *proto.PutRequest, _ feature.Checker) proto.Status {
	return c.validatePut(req)
}

// applyGoldenEntries applies the golden entries with the callback, as a replica
// does, to a new database with the key sorting, whose keys encoder encodes,
// after an entry that enables the features, if any. It returns a line for each
// entry: the entry and the batch that it commits, in hexadecimal.
func applyGoldenEntries(t *testing.T, keySorting proto.KeySortingType, encoder compare.Encoder,
	features []proto.Feature) []string {
	t.Helper()
	pebbleFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
	require.NoError(t, err)
	var batches []string
	factory := &hookKVFactory{
		Factory: pebbleFactory,
		committed: func(batch kvstore.WriteBatch, writes []batchWrite) error {
			repr, err := pebbleBatchRepr(encoder, writes)
			if err != nil {
				return err
			}
			// The batch doesn't give its bytes: their size and checksum show
			// that they are those of the writes seen
			if len(repr) != batch.Size() || crc.Checksum(0).Update(repr) != batch.Checksum(0) {
				return errors.New("the writes seen are not those of the batch")
			}
			batches = append(batches, hex.EncodeToString(repr))
			return nil
		},
	}
	// At the time of the first entry, no notification is past the retention:
	// the trimming deletes none
	clock := &time2.MockedClock{}
	clock.Set(int64(goldenTimestamp))
	db, err := database.NewDB(constant.DefaultNamespace, goldenShard, factory, keySorting, time.Hour, clock)
	require.NoError(t, err)

	var lines []string
	apply := func(offset int64, value *proto.LogEntryValue) {
		encodedValue, err := value.MarshalVT()
		require.NoError(t, err)
		entry := &proto.LogEntry{Term: 1, Offset: offset, Value: encodedValue, Timestamp: goldenTimestamp + uint64(offset)}
		_, err = statemachine.ApplyLogEntry(db, entry, WrapperUpdateOperationCallback)
		require.NoError(t, err)
		require.Len(t, batches, 1, "the batches of the entry at offset %d", offset)
		encodedEntry, err := entry.MarshalVT()
		require.NoError(t, err)
		lines = append(lines, hex.EncodeToString(encodedEntry)+" "+batches[0])
		batches = batches[:0]
	}
	if len(features) > 0 {
		// A leader enables the features before any write of its term
		apply(0, &proto.LogEntryValue{Value: &proto.LogEntryValue_ControlRequest{ControlRequest: &proto.ControlRequest{
			Value: &proto.ControlRequest_FeatureEnable{FeatureEnable: &proto.FeatureEnableRequest{Features: features}},
		}}})
	}
	for i, write := range goldenWriteRequests(t) {
		apply(int64(i)+1, &proto.LogEntryValue{Value: &proto.LogEntryValue_Requests{
			Requests: &proto.WriteRequests{Writes: []*proto.WriteRequest{write}},
		}})
	}
	require.NoError(t, db.Close())
	require.NoError(t, pebbleFactory.Close())
	return lines
}

// goldenWriteRequests returns the write requests of the golden entries, from
// offset 1. They take the paths of the writes that the features change, which
// TestWrapperUpdateCallbackGoldenChangesWithEachFeature checks.
func goldenWriteRequests(t *testing.T) []*proto.WriteRequest {
	t.Helper()
	metadata, err := (&proto.SessionMetadata{TimeoutMs: 30_000, Identity: "client"}).MarshalVT()
	require.NoError(t, err)
	shard := pb.Int64(goldenShard)
	session := pb.Int64(int64(goldenSession))
	partition := pb.String("p")
	index := func(name, secondaryKey string) []*proto.SecondaryIndex {
		return []*proto.SecondaryIndex{{IndexName: name, SecondaryKey: secondaryKey}}
	}
	ranged := make([]*proto.PutRequest, database.DeleteRangeThreshold+1)
	for i := range ranged {
		ranged[i] = &proto.PutRequest{Key: fmt.Sprintf("/r/%03d", i), Value: []byte("r")}
	}
	return []*proto.WriteRequest{
		// The session, as the leader creates it
		{Shard: shard, Puts: []*proto.PutRequest{{Key: SessionKey(goldenSession), Value: metadata}}},
		{Shard: shard, Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("a-1"), ClientIdentity: pb.String("client"), PartitionKey: partition,
				SecondaryIndexes: index("idx", "a")},
			// FEATURE_SECONDARY_INDEX_NAME_VALIDATION rejects the name
			{Key: "/b", Value: []byte("b"), SecondaryIndexes: index("bad/name", "b")},
			// Ephemeral records. The shadow key of "e" sorts after the
			// separator: with the natural sorting, the end of the session
			// reads it with FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING only
			{Key: "/e", Value: []byte("e"), SessionId: session, SecondaryIndexes: index("idx", "e")},
			{Key: "e", Value: []byte("e"), SessionId: session},
			{Key: "/d", Value: []byte("d")},
			{Key: "/z", Value: []byte("z")},
			// Without FEATURE_SEQUENCE_LAST_KEY_SEPARATOR, the last key of the
			// sequence of "/seq"
			{Key: "/seq+x-00000000000000000007", Value: []byte("x")},
		}},
		{Shard: shard, Puts: []*proto.PutRequest{
			{Key: "/seq", Value: []byte("s"), PartitionKey: partition, SequenceKeyDelta: []uint64{1}},
			{Key: "/seq2", Value: []byte("s"), PartitionKey: partition, SequenceKeyDelta: []uint64{1, 1}},
		}},
		// Fewer deltas than the sequence has parts: without
		// FEATURE_SEQUENCE_KEY_VALIDATION, the request is rejected
		{Shard: shard, Puts: []*proto.PutRequest{
			{Key: "/seq2", Value: []byte("s"), PartitionKey: partition, SequenceKeyDelta: []uint64{1}},
		}},
		// The same index: FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED leaves its
		// entry as it is
		{Shard: shard, Puts: []*proto.PutRequest{
			{Key: "/a", Value: []byte("a-2"), ClientIdentity: pb.String("client"), PartitionKey: partition,
				SecondaryIndexes: index("idx", "a")},
		}},
		{Shard: shard, Puts: []*proto.PutRequest{
			{Key: "e", Value: []byte("e-2"), SessionId: session},
		}},
		// In the order of the op indexes, FEATURE_ORDERED_WRITES deletes "/o"
		// before the put
		{
			Shard:   shard,
			Puts:    []*proto.PutRequest{{Key: "/o", Value: []byte("o"), OpIndex: 1}},
			Deletes: []*proto.DeleteRequest{{Key: "/o"}, {Key: "/d", OpIndex: 2}},
		},
		// Records whose version id is the one that asserts that the record
		// does not exist
		{Shard: shard, Puts: []*proto.PutRequest{
			{Key: "/n", Value: []byte("n"), OverrideVersionId: pb.Int64(-1)},
			{Key: "/n2", Value: []byte("n"), OverrideVersionId: pb.Int64(-1)},
		}},
		// Without FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS, the records satisfy
		// the assertion that they are not there, so the put overwrites "/n"
		// and the delete removes "/n2"
		{
			Shard:   shard,
			Puts:    []*proto.PutRequest{{Key: "/n", Value: []byte("n-2"), ExpectedVersionId: pb.Int64(-1)}},
			Deletes: []*proto.DeleteRequest{{Key: "/n2", ExpectedVersionId: pb.Int64(-1)}},
		},
		// The end of the session, as the leader writes it, deletes its
		// ephemeral records, and their index entries with
		// FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP
		{Shard: shard, Deletes: []*proto.DeleteRequest{{Key: SessionKey(goldenSession)}}},
		{Shard: shard, Puts: ranged},
		// A range of more records than DeleteRangeThreshold, which a range
		// deletion deletes, and one of fewer, deleted one by one
		{Shard: shard, DeleteRanges: []*proto.DeleteRangeRequest{
			{StartInclusive: "/r/", EndExclusive: "/r/~"},
			{StartInclusive: "/seq", EndExclusive: "/seq~"},
		}},
		// A range without an end: FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS
		// stops it before the internal keys
		{Shard: shard, DeleteRanges: []*proto.DeleteRangeRequest{{StartInclusive: "/z"}}},
	}
}

// pebbleBatchRepr returns the bytes of a Pebble batch of the writes, whose
// keys encoder encodes, as a batch of the database holds them before its
// commit.
func pebbleBatchRepr(encoder compare.Encoder, writes []batchWrite) ([]byte, error) {
	batch := new(pebble.Batch)
	for _, write := range writes {
		var err error
		switch write.op {
		case batchPut:
			err = batch.Set(encoder.Encode(write.key), write.value, nil)
		case batchDelete:
			err = batch.Delete(encoder.Encode(write.key), nil)
		default: // batchDeleteRange
			err = batch.DeleteRange(encoder.Encode(write.key), encoder.Encode(write.end), nil)
		}
		if err != nil {
			return nil, err
		}
	}
	return batch.Repr(), nil
}

func TestSecondaryIndices_GetHigherSkipsSharedSecondaryKey(t *testing.T) {
	var shard int64 = 1

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, _ := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			walFactory := newTestWalFactory(t)

			lc, _ := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard, rpc.NewMockRpcClient(), walFactory, kvFactory,
				&proto.NewTermOptions{KeySorting: keySorting})
			_, _ = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			_, _ = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
				FollowerMaps:      nil,
			})

			// Many records share the secondary key "m", with one record on each
			// side of it
			puts := []*proto.PutRequest{
				{Key: "l", Value: []byte("l"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: "l"}}},
				{Key: "n", Value: []byte("n"), SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: "n"}}},
			}
			for i := range 50 {
				key := fmt.Sprintf("m-%02d", i)
				puts = append(puts, &proto.PutRequest{
					Key:              key,
					Value:            []byte(key),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: "m"}},
				})
			}
			_, err := lc.WriteBlock(context.Background(), &proto.WriteRequest{Shard: &shard, Puts: puts})
			assert.NoError(t, err)

			tests := []struct {
				key            string
				expectedKey    string
				expectedSecKey string
			}{
				{"l", "m-00", "m"},
				{"m", "n", "n"},
				{"n", "", ""},
			}
			for _, tc := range tests {
				resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
					Shard: &shard,
					Gets: []*proto.GetRequest{{
						Key:                tc.key,
						ComparisonType:     proto.KeyComparisonType_HIGHER,
						SecondaryIndexName: pb.String("idx"),
					}},
				})
				assert.NoError(t, err)
				assert.Equal(t, 1, len(resps))

				res := resps[0]
				if tc.expectedKey == "" {
					assert.Equal(t, proto.Status_KEY_NOT_FOUND, res.Status, "higher than %q", tc.key)
					continue
				}
				assert.Equal(t, proto.Status_OK, res.Status, "higher than %q", tc.key)
				assert.Equal(t, tc.expectedKey, res.GetKey(), "higher than %q", tc.key)
				assert.Equal(t, tc.expectedSecKey, res.GetSecondaryIndexKey(), "higher than %q", tc.key)
			}

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}

func TestSecondaryIndexGetHigherReturnsLongerKeyWithSeparator(t *testing.T) {
	var shard int64 = 1

	for _, keySorting := range []proto.KeySortingType{proto.KeySortingType_NATURAL, proto.KeySortingType_HIERARCHICAL} {
		t.Run(keySorting.String(), func(t *testing.T) {
			kvFactory, err := kvstore.NewPebbleKVFactory(kvstore.NewFactoryOptionsForTest(t))
			require.NoError(t, err)
			walFactory := newTestWalFactory(t)

			lc, err := NewLeaderController(&option.StorageOptions{}, constant.DefaultNamespace, shard,
				rpc.NewMockRpcClient(), walFactory, kvFactory, &proto.NewTermOptions{KeySorting: keySorting})
			require.NoError(t, err)
			_, err = lc.NewTerm(&proto.NewTermRequest{Shard: shard, Term: 1})
			require.NoError(t, err)
			_, err = lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
				Shard:             shard,
				Term:              1,
				ReplicationFactor: 1,
			})
			require.NoError(t, err)

			// The entry of "a\x01x" sorts between the one of "a" and the end of
			// the entries of "a", so the get can't skip to that end
			var puts []*proto.PutRequest
			for primaryKey, secondaryKey := range map[string]string{
				"/a": "a",
				"/c": "a" + secondaryIdxSeparator + "x",
				"/d": "b",
			} {
				puts = append(puts, &proto.PutRequest{Key: primaryKey, Value: []byte(primaryKey),
					SecondaryIndexes: []*proto.SecondaryIndex{{IndexName: "idx", SecondaryKey: secondaryKey}}})
			}
			_, err = lc.WriteBlock(context.Background(), &proto.WriteRequest{Shard: &shard, Puts: puts})
			require.NoError(t, err)

			resps, err := readAll(context.Background(), lc, &proto.ReadRequest{
				Shard: &shard,
				Gets: []*proto.GetRequest{{
					Key:                "a",
					ComparisonType:     proto.KeyComparisonType_HIGHER,
					SecondaryIndexName: pb.String("idx"),
				}},
			})
			require.NoError(t, err)
			require.Len(t, resps, 1)
			assert.Equal(t, proto.Status_OK, resps[0].Status)
			assert.Equal(t, "/c", resps[0].GetKey())
			assert.Equal(t, "a"+secondaryIdxSeparator+"x", resps[0].GetSecondaryIndexKey())

			assert.NoError(t, lc.Close())
			assert.NoError(t, kvFactory.Close())
			assert.NoError(t, walFactory.Close())
		})
	}
}
