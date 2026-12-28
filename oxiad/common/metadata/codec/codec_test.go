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

package codec

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	gproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonproto "github.com/oxia-db/oxia/common/proto"
)

func TestDecodeYAMLCompatibility(t *testing.T) {
	config, err := ClusterConfigCodec.UnmarshalYAML([]byte(`
namespaces:
  - name: default
    initialShardCount: 1
    replicationFactor: 3
  - name: analytics
    initialShardCount: 4
    replicationFactor: 2
    notificationsEnabled: false
    keySorting: natural
    antiAffinities:
      - labels: ["zone"]
        mode: strict
      - labels: ["rack"]
        mode: relaxed
servers:
  - name: node-1
    public: localhost:6648
    internal: localhost:6649
  - public: localhost:7658
    internal: localhost:7659
  - public: localhost:8658
    internal: localhost:8659
allowExtraAuthorities:
  - bootstrap:6648
serverMetadata:
  node-1:
    labels:
      zone: us-east-1
  localhost:7659:
    labels:
      zone: us-west-1
loadBalancer:
  scheduleInterval: 15s
  quarantineTime: 3m
`))
	require.NoError(t, err)
	require.NoError(t, config.Validate())

	require.Len(t, config.GetNamespaces(), 2)
	require.Equal(t, "default", config.GetNamespaces()[0].GetName())
	require.True(t, config.GetNamespaces()[0].NotificationsEnabledOrDefault())
	require.Nil(t, config.GetNamespaces()[0].NotificationsEnabled)

	require.Equal(t, "analytics", config.GetNamespaces()[1].GetName())
	require.False(t, config.GetNamespaces()[1].NotificationsEnabledOrDefault())
	require.Equal(t, "natural", config.GetNamespaces()[1].GetKeySorting())
	require.Len(t, config.GetNamespaces()[1].GetAntiAffinities(), 2)
	require.Equal(t, commonproto.AntiAffinityModeStrict,
		config.GetNamespaces()[1].GetAntiAffinities()[0].GetMode())
	require.Equal(t, commonproto.AntiAffinityModeRelaxed,
		config.GetNamespaces()[1].GetAntiAffinities()[1].GetMode())

	require.Len(t, config.GetServers(), 3)
	require.Equal(t, "node-1", config.GetServers()[0].GetNameOrDefault())
	require.Equal(t, "localhost:7659", config.GetServers()[1].GetNameOrDefault())
	require.Equal(t, map[string]string{"zone": "us-east-1"}, config.GetServerMetadata()["node-1"].GetLabels())
	require.Equal(t, map[string]string{"zone": "us-west-1"}, config.GetServerMetadata()["localhost:7659"].GetLabels())
	require.Equal(t, []string{"bootstrap:6648"}, config.GetAllowExtraAuthorities())
	require.Equal(t, "15s", config.GetLoadBalancer().GetScheduleInterval())
	require.Equal(t, "3m", config.GetLoadBalancer().GetQuarantineTime())
	require.Equal(t, 15*time.Second, config.GetLoadBalancer().GetScheduleIntervalDurationOrDefault())
	require.Equal(t, 3*time.Minute, config.GetLoadBalancer().GetQuarantineTimeDurationOrDefault())
}

func TestDecodeJSONCompatibility(t *testing.T) {
	config, err := ClusterConfigCodec.UnmarshalYAML([]byte(`{
  "namespaces": [
    {
      "name": "default",
      "initialShardCount": 2,
      "replicationFactor": 1,
      "keySorting": "hierarchical"
    }
  ],
  "servers": [
    {
      "name": "node-1",
      "public": "localhost:6648",
      "internal": "localhost:6649"
    }
  ],
  "serverMetadata": {
    "node-1": {
      "labels": {
        "rack": "rack-a"
      }
    }
  }
}`))
	require.NoError(t, err)
	require.NoError(t, config.Validate())
	require.Len(t, config.GetNamespaces(), 1)
	require.Equal(t, "hierarchical", config.GetNamespaces()[0].GetKeySorting())
	require.Equal(t, map[string]string{"rack": "rack-a"}, config.GetServerMetadata()["node-1"].GetLabels())
}

func TestDecodeClusterConfigurationJSONIgnoresUnknownFields(t *testing.T) {
	config, err := ClusterConfigCodec.UnmarshalJSON([]byte(`{
  "namespaces": [
    {
      "name": "default",
      "initialShardCount": 1,
      "replicationFactor": 1,
      "keySorting": "hierarchical",
      "unknownNamespaceField": "ignored"
    }
  ],
  "servers": [
    {
      "public": "localhost:6648",
      "internal": "localhost:6649",
      "unknownServerField": "ignored"
    }
  ],
  "unknownTopLevelField": {
    "nested": true
  }
}`))
	require.NoError(t, err)
	require.NoError(t, config.Validate())
	require.Len(t, config.GetNamespaces(), 1)
	require.Equal(t, "default", config.GetNamespaces()[0].GetName())
	require.Len(t, config.GetServers(), 1)
	require.Equal(t, "localhost:6649", config.GetServers()[0].GetInternal())
}

func TestDecodeClusterConfigurationYAMLIgnoresUnknownFields(t *testing.T) {
	config, err := ClusterConfigCodec.UnmarshalYAML([]byte(`
namespaces:
  - name: default
    initialShardCount: 1
    replicationFactor: 1
    keySorting: hierarchical
    unknownNamespaceField: ignored
servers:
  - public: localhost:6648
    internal: localhost:6649
    unknownServerField: ignored
unknownTopLevelField:
  nested: true
`))
	require.NoError(t, err)
	require.NoError(t, config.Validate())
	require.Len(t, config.GetNamespaces(), 1)
	require.Equal(t, "default", config.GetNamespaces()[0].GetName())
	require.Len(t, config.GetServers(), 1)
	require.Equal(t, "localhost:6649", config.GetServers()[0].GetInternal())
}

func TestDecodeYAMLOmittedKeySortingCompatibility(t *testing.T) {
	config, err := ClusterConfigCodec.UnmarshalYAML([]byte(`
namespaces:
  - name: default
    initialShardCount: 1
    replicationFactor: 1
servers:
  - public: localhost:6648
    internal: localhost:6649
`))
	require.NoError(t, err)
	require.NoError(t, config.Validate())
	require.Len(t, config.GetNamespaces(), 1)
	require.Empty(t, config.GetNamespaces()[0].GetKeySorting())
	keySorting, err := config.GetNamespaces()[0].GetKeySortingType()
	require.NoError(t, err)
	require.Equal(t, commonproto.KeySortingType_UNKNOWN, keySorting)
}

func TestValidateAllowsEmptyConfig(t *testing.T) {
	config := &commonproto.ClusterConfiguration{}
	require.NoError(t, config.Validate())
}

func TestEncodeYAMLRoundTrip(t *testing.T) {
	name := "node-1"
	notificationsEnabled := false
	config := &commonproto.ClusterConfiguration{
		Namespaces: []*commonproto.Namespace{
			{
				Name:                 "default",
				InitialShardCount:    1,
				ReplicationFactor:    3,
				KeySorting:           "hierarchical",
				NotificationsEnabled: &notificationsEnabled,
				AntiAffinities: []*commonproto.AntiAffinity{
					{
						Labels: []string{"zone"},
						Mode:   commonproto.AntiAffinityModeStrict,
					},
				},
			},
		},
		Servers: []*commonproto.DataServerIdentity{
			{
				Name:     &name,
				Public:   "localhost:6648",
				Internal: "localhost:6649",
			},
			{
				Public:   "localhost:7658",
				Internal: "localhost:7659",
			},
			{
				Public:   "localhost:8658",
				Internal: "localhost:8659",
			},
		},
		AllowExtraAuthorities: []string{"bootstrap:6648"},
		ServerMetadata: map[string]*commonproto.DataServerMetadata{
			"node-1": {
				Labels: map[string]string{"zone": "us-east-1"},
			},
		},
		LoadBalancer: &commonproto.LoadBalancer{
			ScheduleInterval: "30s",
			QuarantineTime:   "5m",
		},
		Coordinators: []*commonproto.Coordinator{
			{
				Name:          "coordinator-1",
				PublicAddress: "localhost:6650",
			},
		},
		AutoSplit: &commonproto.AutoSplitConfig{
			Enabled:               true,
			MaxShardSizeMb:        512,
			MaxThroughputOps:      5000,
			StabilizationPeriod:   "2m",
			CooldownPeriod:        "10m",
			MaxShardsPerNamespace: 128,
			CollectionInterval:    "15s",
		},
	}

	data, err := ClusterConfigCodec.MarshalYAML(config)
	require.NoError(t, err)
	require.Contains(t, string(data), "initialShardCount: 1")
	require.Contains(t, string(data), "replicationFactor: 3")
	require.Contains(t, string(data), "notificationsEnabled: false")
	require.Contains(t, string(data), "antiAffinities:")
	require.Contains(t, string(data), "allowExtraAuthorities:")
	require.Contains(t, string(data), "serverMetadata:")
	require.Contains(t, string(data), "loadBalancer:")
	require.Contains(t, string(data), "scheduleInterval: 30s")
	require.Contains(t, string(data), "coordinators:")
	require.Contains(t, string(data), "publicAddress: localhost:6650")
	require.Contains(t, string(data), "autoSplit:")
	require.Contains(t, string(data), "maxShardSizeMb: 512")
	require.Contains(t, string(data), "collectionInterval: 15s")
	require.NotContains(t, string(data), "name: null")
	require.NotContains(t, string(data), "initialshardcount:")
	require.NotContains(t, string(data), "allowextraauthorities:")
	require.NotContains(t, string(data), "servermetadata:")
	require.NotContains(t, string(data), "publicaddress:")
	require.NotContains(t, string(data), "autosplit:")
	require.NotContains(t, string(data), "collectioninterval:")

	decoded, err := ClusterConfigCodec.UnmarshalYAML(data)
	require.NoError(t, err)
	require.NoError(t, decoded.Validate())
	require.True(t, gproto.Equal(config, decoded))
}

func TestDecodeClusterStatusJSONCompatibility(t *testing.T) {
	status, err := ClusterStatusCodec.UnmarshalJSON([]byte(`{
  "namespaces": {
    "default": {
      "replicationFactor": 3,
      "shards": {
        "1": {
          "status": "SteadyState",
          "term": 12,
          "leader": {
            "name": "node-1",
            "public": "localhost:6648",
            "internal": "localhost:6649"
          },
          "ensemble": [
            {
              "name": "node-1",
              "public": "localhost:6648",
              "internal": "localhost:6649"
            },
            {
              "public": "localhost:7658",
              "internal": "localhost:7659"
            }
          ],
          "removedNodes": [],
          "pendingDeleteShardNodes": [],
          "int32HashRange": {
            "min": 0,
            "max": 4294967295
          },
          "split": {
            "phase": "Bootstrap",
            "parentShardId": 0,
            "childShardIds": [2, 3],
            "splitPoint": 123,
            "snapshotOffset": 456,
            "parentTermAtBootstrap": 789,
            "childLeadersAtBootstrap": {
              "2": "localhost:6649"
            }
          }
        }
      }
    }
  },
  "shardIdGenerator": 4,
  "serverIdx": 2,
  "instanceId": "instance-1"
}`))
	require.NoError(t, err)
	require.Equal(t, uint32(3), status.GetNamespaces()["default"].GetReplicationFactor())
	shard := status.GetNamespaces()["default"].GetShards()[1]
	require.Equal(t, commonproto.ShardStatusSteadyState, shard.GetStatusOrDefault())
	require.Equal(t, int64(12), shard.GetTerm())
	require.Equal(t, "node-1", shard.GetLeader().GetNameOrDefault())
	require.Equal(t, uint32(0), shard.GetInt32HashRange().GetMin())
	require.Equal(t, uint32(4294967295), shard.GetInt32HashRange().GetMax())
	require.NotNil(t, shard.GetSplit())
	require.Equal(t, commonproto.SplitPhaseBootstrap, shard.GetSplit().GetPhaseOrDefault())
	require.Equal(t, []int64{2, 3}, shard.GetSplit().GetChildShardIds())
	require.Equal(t, "instance-1", status.GetInstanceId())
}

func TestDecodeClusterStatusJSONIgnoresUnknownFields(t *testing.T) {
	status, err := ClusterStatusCodec.UnmarshalJSON([]byte(`{
  "namespaces": {
    "default": {
      "replicationFactor": 3,
      "unknownNamespaceField": "ignored",
      "shards": {
        "1": {
          "status": "SteadyState",
          "term": 12,
          "unknownShardField": {
            "nested": true
          },
          "int32HashRange": {
            "min": 0,
            "max": 4294967295,
            "unknownRangeField": 1
          }
        }
      }
    }
  },
  "instanceId": "instance-1",
  "unknownTopLevelField": 123
}`))
	require.NoError(t, err)
	require.Equal(t, "instance-1", status.GetInstanceId())
	require.Equal(t, uint32(3), status.GetNamespaces()["default"].GetReplicationFactor())
	shard := status.GetNamespaces()["default"].GetShards()[1]
	require.Equal(t, commonproto.ShardStatusSteadyState, shard.GetStatusOrDefault())
	require.Equal(t, int64(12), shard.GetTerm())
	require.Equal(t, uint32(0), shard.GetInt32HashRange().GetMin())
	require.Equal(t, uint32(4294967295), shard.GetInt32HashRange().GetMax())
}

func TestDecodeClusterStatusYAMLIgnoresUnknownFields(t *testing.T) {
	status, err := ClusterStatusCodec.UnmarshalYAML([]byte(`
namespaces:
  default:
    replicationFactor: 3
    unknownNamespaceField: ignored
    shards:
      1:
        status: SteadyState
        term: 12
        unknownShardField:
          nested: true
        int32HashRange:
          min: 0
          max: 4294967295
          unknownRangeField: 1
instanceId: instance-1
unknownTopLevelField: 123
`))
	require.NoError(t, err)
	require.Equal(t, "instance-1", status.GetInstanceId())
	require.Equal(t, uint32(3), status.GetNamespaces()["default"].GetReplicationFactor())
	shard := status.GetNamespaces()["default"].GetShards()[1]
	require.Equal(t, commonproto.ShardStatusSteadyState, shard.GetStatusOrDefault())
	require.Equal(t, int64(12), shard.GetTerm())
	require.Equal(t, uint32(0), shard.GetInt32HashRange().GetMin())
	require.Equal(t, uint32(4294967295), shard.GetInt32HashRange().GetMax())
}

func TestDecodeClusterStatusYAMLCompatibility(t *testing.T) {
	status, err := ClusterStatusCodec.UnmarshalYAML([]byte(`
namespaces:
  default:
    replicationFactor: 1
    shards:
      1:
        status: Election
        term: 7
        ensemble:
          - public: localhost:6648
            internal: localhost:6649
        removedNodes:
          - public: localhost:7658
            internal: localhost:7659
        ensembleChange:
          from:
            public: localhost:7658
            internal: localhost:7659
          to:
            public: localhost:6648
            internal: localhost:6649
        pendingDeleteShardNodes:
          - public: localhost:8658
            internal: localhost:8659
        int32HashRange:
          min: 1
          max: 2
shardIdGenerator: 2
serverIdx: 1
instanceId: instance-yaml
`))
	require.NoError(t, err)
	shard := status.GetNamespaces()["default"].GetShards()[1]
	require.Equal(t, commonproto.ShardStatusElection, shard.GetStatusOrDefault())
	require.Len(t, shard.GetEnsemble(), 1)
	require.Len(t, shard.GetRemovedNodes(), 1) //nolint:staticcheck // the deprecated field still parses
	require.Equal(t, "localhost:7658", shard.GetEnsembleChange().GetFrom().GetPublic())
	require.Equal(t, "localhost:6648", shard.GetEnsembleChange().GetTo().GetPublic())
	require.Len(t, shard.GetPendingDeleteShardNodes(), 1)
	require.Equal(t, uint32(1), shard.GetInt32HashRange().GetMin())
	require.Equal(t, uint32(2), shard.GetInt32HashRange().GetMax())
	require.Equal(t, "instance-yaml", status.GetInstanceId())
}

func TestDecodeClusterStatusYAMLV0163Compatibility(t *testing.T) {
	status, err := ClusterStatusCodec.UnmarshalYAML([]byte(`
namespaces:
  default:
    replicationFactor: 3
    shards:
      1:
        status: 1
        term: 12
        int32HashRange:
          min: 0
          max: 4294967295
        split:
          phase: 1
          parentShardId: 0
          childShardIds:
          - 2
          - 3
          splitPoint: 123
          snapshotOffset: 456
          parentTermAtBootstrap: 789
          childLeadersAtBootstrap:
            2: localhost:7659
shardIdGenerator: 4
serverIdx: 2
`))
	require.NoError(t, err)

	shard := status.GetNamespaces()["default"].GetShards()[1]
	require.Equal(t, commonproto.ShardStatusSteadyState, shard.GetStatusOrDefault())
	require.Equal(t, commonproto.SplitPhaseCatchUp, shard.GetSplit().GetPhaseOrDefault())
	require.Equal(t, "localhost:7659", shard.GetSplit().GetChildLeadersAtBootstrap()[2])
}

func TestEncodeClusterStatusYAMLRoundTrip(t *testing.T) {
	name := "node-1"
	status := &commonproto.ClusterStatus{
		Namespaces: map[string]*commonproto.NamespaceStatus{
			"default": {
				ReplicationFactor: 2,
				Shards: map[int64]*commonproto.ShardMetadata{
					1: {
						Status: commonproto.ShardStatusSteadyState,
						Term:   3,
						Leader: &commonproto.DataServerIdentity{
							Name:     &name,
							Public:   "localhost:6648",
							Internal: "localhost:6649",
						},
						Ensemble: []*commonproto.DataServerIdentity{
							{
								Name:     &name,
								Public:   "localhost:6648",
								Internal: "localhost:6649",
							},
							{
								Public:   "localhost:7658",
								Internal: "localhost:7659",
							},
						},
						Int32HashRange: &commonproto.HashRange{
							Min: 10,
							Max: 20,
						},
						Split: &commonproto.SplitMetadata{
							Phase:                   commonproto.SplitPhaseCatchUp,
							ParentShardId:           0,
							ChildShardIds:           []int64{2, 3},
							SplitPoint:              15,
							SnapshotOffset:          456,
							ParentTermAtBootstrap:   789,
							ChildLeadersAtBootstrap: map[int64]string{2: "localhost:7659"},
						},
					},
				},
			},
		},
		ShardIdGenerator: 4,
		ServerIdx:        1,
		InstanceId:       "instance-round-trip",
	}

	data, err := ClusterStatusCodec.MarshalYAML(status)
	require.NoError(t, err)
	require.Contains(t, string(data), "status: 1")
	require.Contains(t, string(data), "phase: 1")
	require.Regexp(t, `(?m)^\s+1:\s*$`, string(data))
	require.Contains(t, string(data), "term: 3")
	require.Contains(t, string(data), "shardIdGenerator: 4")
	require.Contains(t, string(data), "snapshotOffset: 456")
	require.Contains(t, string(data), "parentTermAtBootstrap: 789")
	require.Contains(t, string(data), "childLeadersAtBootstrap:")
	require.NotContains(t, string(data), "name: null")
	require.NotContains(t, string(data), `"1":`)
	require.NotContains(t, string(data), `"2":`)
	require.NotContains(t, string(data), `term: "3"`)
	require.NotContains(t, string(data), `shardIdGenerator: "4"`)
	require.NotContains(t, string(data), `snapshotOffset: "456"`)

	decoded, err := ClusterStatusCodec.UnmarshalYAML(data)
	require.NoError(t, err)
	require.True(t, gproto.Equal(status, decoded))
}

func TestEncodeClusterStatusYAMLOmitsUnsetFields(t *testing.T) {
	status := &commonproto.ClusterStatus{
		Namespaces: map[string]*commonproto.NamespaceStatus{
			"default": {
				ReplicationFactor: 1,
				Shards: map[int64]*commonproto.ShardMetadata{
					1: {
						Status: commonproto.ShardStatusSteadyState,
						Term:   3,
					},
				},
			},
		},
		ShardIdGenerator: 2,
		ServerIdx:        1,
	}

	data, err := ClusterStatusCodec.MarshalYAML(status)
	require.NoError(t, err)
	require.Regexp(t, `(?m)^\s+1:\s*$`, string(data))
	require.NotContains(t, string(data), "name: null")
	require.NotContains(t, string(data), "leader: null")
	require.NotContains(t, string(data), "ensemble: []")
	require.NotContains(t, string(data), "removedNodes: []")
	require.NotContains(t, string(data), "pendingDeleteShardNodes: []")
	require.NotContains(t, string(data), "int32HashRange: null")
	require.NotContains(t, string(data), "split: null")
	require.NotContains(t, string(data), "ensembleChange: null")

	decoded, err := ClusterStatusCodec.UnmarshalYAML(data)
	require.NoError(t, err)
	require.True(t, gproto.Equal(status, decoded))
}

func TestEncodeClusterStatusYAMLOmitsZeroTopLevelFields(t *testing.T) {
	status := &commonproto.ClusterStatus{
		InstanceId: "instance-only",
	}

	data, err := ClusterStatusCodec.MarshalYAML(status)
	require.NoError(t, err)
	require.Contains(t, string(data), "instanceId: instance-only")
	require.NotContains(t, string(data), "namespaces:")
	require.NotContains(t, string(data), "shardIdGenerator:")
	require.NotContains(t, string(data), "serverIdx:")

	decoded, err := ClusterStatusCodec.UnmarshalYAML(data)
	require.NoError(t, err)
	require.True(t, gproto.Equal(status, decoded))
}

func TestEncodeClusterStatusJSONCompatibility(t *testing.T) {
	status := &commonproto.ClusterStatus{
		Namespaces: map[string]*commonproto.NamespaceStatus{
			"default": {
				ReplicationFactor: 2,
				Shards: map[int64]*commonproto.ShardMetadata{
					1: {
						Status: commonproto.ShardStatusSteadyState,
						Split: &commonproto.SplitMetadata{
							Phase: commonproto.SplitPhaseCatchUp,
						},
					},
				},
			},
		},
	}

	data, err := ClusterStatusCodec.MarshalJSON(status)
	require.NoError(t, err)
	require.Contains(t, string(data), `"status":"SteadyState"`)
	require.Contains(t, string(data), `"phase":"CatchUp"`)

	decoded, err := ClusterStatusCodec.UnmarshalJSON(data)
	require.NoError(t, err)
	require.True(t, gproto.Equal(status, decoded))
}

var updateGolden = flag.Bool("update", false, "write the golden files of the documents")

// TestDocumentsGolden checks the documents as Go writes them, against the
// committed ones that the Rust port is tested with (oxia-metadata), so that the
// files can't drift from what the Go code does. The JSON beside each says what
// it holds. Regenerate them with:
//
//	go test ./oxiad/common/metadata/codec -run Golden -update
func TestDocumentsGolden(t *testing.T) {
	for _, document := range goldenDocuments() {
		t.Run(document.name, func(t *testing.T) {
			data, err := marshalYAML(document.message)
			require.NoError(t, err)
			checkGolden(t, document.name+".yaml", data)
			checkGolden(t, document.name+".json", stableJSON(t, document.message))

			decoded, err := unmarshalYAML(document.message, data)
			require.NoError(t, err)
			require.True(t, gproto.Equal(document.message, decoded))
		})
	}
}

// TestStringsGolden checks the same for the strings that need care, each in a
// document of its own, as a key and as a value.
func TestStringsGolden(t *testing.T) {
	texts := make([]goldenText, 0, len(goldenStrings)+len(goldenScalars))
	for _, text := range append(slices.Clone(goldenStrings), goldenScalars...) {
		data, err := ClusterConfigCodec.MarshalYAML(configWithText(text))
		require.NoError(t, err)
		decoded, err := ClusterConfigCodec.UnmarshalYAML(data)
		readBack := err == nil && gproto.Equal(configWithText(text), decoded)
		texts = append(texts, goldenText{Text: text, YAML: string(data), ReadBack: readBack})
	}
	checkGoldenJSON(t, "strings.json", texts)
}

// TestDocumentsFromRust reads the same documents as the Rust port writes them.
// Its own tests check that they are what it writes.
func TestDocumentsFromRust(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..",
		"crates", "oxia-coordination", "oxia-metadata", "testdata", "document")
	for _, document := range goldenDocuments() {
		data, err := os.ReadFile(filepath.Join(dir, document.name+".yaml"))
		require.NoError(t, err)
		decoded, err := unmarshalYAML(document.message, data)
		require.NoError(t, err, document.name)
		require.True(t, gproto.Equal(document.message, decoded), "%s: %v", document.name, decoded)
	}

	data, err := os.ReadFile(filepath.Join(dir, "strings.json"))
	require.NoError(t, err)
	var texts []goldenText
	require.NoError(t, json.Unmarshal(data, &texts))
	require.Len(t, texts, len(goldenStrings)+len(goldenScalars))
	for _, text := range texts {
		decoded, err := ClusterConfigCodec.UnmarshalYAML([]byte(text.YAML))
		require.NoError(t, err, "%q", text.Text)
		require.True(t, gproto.Equal(configWithText(text.Text), decoded), "%q: %v", text.Text, decoded)
	}
}

// TestDecodeGolden lists what Go reads from documents that a person may write.
// The Rust port is tested with it: it reads the same from those that Go accepts.
func TestDecodeGolden(t *testing.T) {
	type decoded struct {
		Document string `json:"document"`
		YAML     string `json:"yaml"`
		// Null for a document that Go refuses
		JSON json.RawMessage `json:"json"`
	}
	var all []decoded
	add := func(document string, message gproto.Message, yaml string) {
		result := decoded{Document: document, YAML: yaml, JSON: json.RawMessage("null")}
		if value, err := unmarshalYAML(message, []byte(yaml)); err == nil {
			result.JSON = stableJSON(t, value)
		}
		all = append(all, result)
	}
	config := func(yaml string) { add("configuration", &commonproto.ClusterConfiguration{}, yaml) }
	status := func(yaml string) { add("status", &commonproto.ClusterStatus{}, yaml) }

	for _, scalar := range goldenScalars {
		config("annotations: {a: " + scalar + "}")
		config("annotations: {" + scalar + ": a}")
		config("autoSplit: {enabled: " + scalar + "}")
		config("autoSplit: {maxShardSizeMb: " + scalar + "}")
		status("shardIdGenerator: " + scalar)
		status("namespaces: {default: {shards: {" + scalar + ": {term: 1}}}}")
		status("namespaces: {default: {shards: {1: {status: " + scalar + "}}}}")
	}
	for _, yaml := range []string{
		// No document, and empty ones
		"", "\n", "# only a comment\n", "---\n", "null", "~", "{}", "[]", "servers", "--- {}\n",
		// The first document only
		"--- {annotations: {a: b}}\n--- {annotations: {c: d}}\n", "---\n---\nannotations: {a: b}\n",
		// Either naming of the fields, but not both, and no other case
		"namespaces: [{name: a, initial_shard_count: 1, replicationFactor: 2, notifications_enabled: off}]",
		"namespaces: [{initial_shard_count: 1, initialShardCount: 2}]",
		"namespaces: [{Name: a, INITIALSHARDCOUNT: 1}]",
		// Fields that no version has
		"unknown: {a: [1, {b: .inf}]}\nservers: [{public: a, port: 1}]",
		"unknown: {a: [1, {b: c}]}\nservers: [{public: a, port: 1}]",
		// Values that aren't there
		"namespaces:\nservers:\nloadBalancer:\nautoSplit:\nserverMetadata:\nannotations:\n",
		"namespaces: [{name: , notificationsEnabled: , antiAffinities: }]\nautoSplit: {enabled: , maxShardSizeMb: }",
		"servers: [~]", "allowExtraAuthorities: [~]", "annotations: {a: ~}", "serverMetadata: {a: ~}",
		"loadBalancer: {}", "serverMetadata: {a: {}}", "servers: []",
		// Values of another kind
		"servers: {public: a}", "annotations: [a]", "loadBalancer: a", "allowExtraAuthorities: a",
		"allowExtraAuthorities: [[a]]", "annotations: {a: {b: c}}", "namespaces: {default: {}}",
		// The styles of the strings
		"annotations: {a: 'it''s', b: \"\\x41\\u00e9\\n\\t\\\\\", c: \"a\\\n  b\"}",
		"annotations:\n  a: |\n    one\n    two\n  b: |-\n    one\n\n    two\n  c: >\n    one\n    two\n\n    three\n",
		"annotations:\n  a: |+\n    one\n\n  b: >-\n    one\n    two\n  c: one\n    two\n\n    three\n",
		"annotations:\n  a: |2\n     one\n    two\n",
		// Keys
		"annotations: {'yes': a, \"012\": b, '~': c, ? d : e}", "annotations: {? [a, b] : c}",
		"annotations: {a: 1, a: b}", "annotations: {a: b, a: c}",
		// Anchors, aliases and merge keys
		"annotations: {a: &x b, c: *x}", "servers: [&x {public: a, internal: b}, *x]", "annotations: {a: *x}",
		"serverMetadata:\n  a: &a {labels: &l {zone: x, rack: r}}\n  b: *a\n  c: {labels: {<<: *l, zone: y}}\n",
		"serverMetadata:\n  a: {labels: &a {zone: x}}\n  b: {labels: &b {zone: y, rack: r}}\n" +
			"  c: {labels: {<<: [*a, *b], room: z}}\n  d: {labels: {zone: z, <<: *a}}\n",
		"annotations: {<<: a}", "annotations: {<<: [a]}", "annotations: {'<<': a}", "annotations: {<<: {a: b}}",
		// Tags
		"annotations: {a: !!str 12, b: !!str yes, c: !custom 12, d: !!str}", "autoSplit: {maxShardSizeMb: !!int \"12\"}",
		"autoSplit: {enabled: !!bool \"yes\"}", "annotations: {a: !!null \"\"}", "annotations: {a: !!binary aGk=}",
		"autoSplit: {maxShardSizeMb: !!float \"12\"}", "autoSplit: !!map {enabled: true}",
		"annotations: {a: !!timestamp 2001-01-01}",
		// Not YAML
		"servers: [unterminated", "servers: {a: b", "a: b: c", "\tservers: []", "a: 'b", "servers: @a", "- a\nb: c",
	} {
		config(yaml)
	}
	for _, yaml := range []string{
		"", "{}", "~",
		// Enums by name, by number, and those that this version doesn't have
		"namespaces: {a: {shards: {1: {status: Election, split: {phase: Cutover}}, 2: {status: 2, split: {phase: 3}}}}}",
		"namespaces: {a: {shards: {1: {status: Unheard}, 2: {status: 99}, 3: {status: -1}}}}",
		"dataServers: {a: {state: DATA_SERVER_STATE_DRAINING, supportedFeatures: [1, FEATURE_ORDERED_WRITES, Unheard, 99]}}",
		"dataServers: {a: {supportedFeatures: [~]}}",
		// The ids of the shards, and the largest integers
		"namespaces: {a: {shards: {'1': {term: 1}, 0x10: {term: '2'}, 010: {term: '3.0'}, -1: {term: 4}}}}",
		"namespaces: {a: {shards: {a: {}}}}", "namespaces: {a: {shards: {1.5: {}}}}",
		"namespaces: {a: {shards: {'9223372036854775807': {term: 9223372036854775807}}}}",
		"namespaces: {a: {shards: {-9223372036854775808: {term: -9223372036854775808}}}}",
		"namespaces: {a: {shards: {1: {term: 9223372036854775808}}}}",
		"namespaces: {a: {shards: {1: {int32HashRange: {min: 0, max: 4294967295}}}}}",
		"namespaces: {a: {shards: {1: {int32HashRange: {min: -1, max: 4294967296}}}}}",
		"namespaces: {a: {shards: {1: {split: {childShardIds: [1, '2', 0x3], childLeadersAtBootstrap: {2: a, '3': b}}}}}}",
		"namespaces: {a: {shards: {1: {ensembleCaughtUp: yes, ensemble_change: {from: {name: ''}, to: {}}}}}}",
	} {
		status(yaml)
	}

	checkGoldenJSON(t, "decoded.json", all)
}

// goldenScalars are the scalars that YAML 1.1 takes for something else than a
// string, or nearly.
var goldenScalars = []string{
	"''", "~", "null", "Null", "NULL", "nUll",
	"y", "Y", "yes", "Yes", "YES", "yEs", "on", "On", "ON", "oN", "true", "True", "TRUE", "tRUE",
	"n", "N", "no", "No", "NO", "nO", "off", "Off", "OFF", "oFF", "false", "False", "FALSE", "fALSE",
	"'yes'", "\"true\"", "'~'",
	"0", "1", "-1", "+1", "-0", "12", "012", "-012", "08", "0o12", "0O12", "0b101", "0B101", "-0b11", "0x1f", "0X1F",
	"-0x1", "1_000", "1__0", "1_", "_1", "0x_1", "0b", "0x", "0xg", "0b2", "0b-1", "00", "0_1",
	"'012'", "\"12\"", "'1.0'", "' 1'",
	"1.0", "1.5", "1.10", "-1.5", ".5", "-.5", "5.", "1e3", "1E3", "1e+3", "1.5e-7", "1e6", "100000.0", "1e21", ".5_0",
	"12e4567", "-12e4567", "1e-4567", ".", "-", "+", ".e1", "1e", "1.2.3", "1.5e3.2",
	"9223372036854775807", "9223372036854775808", "18446744073709551615", "18446744073709551616",
	"-9223372036854775808", "-9223372036854775809", "123456789012345678901234567890123456789012345",
	"0xffffffffffffffffff", "4294967295", "4294967296",
	".inf", ".Inf", "-.inf", "+.INF", ".nan", ".NaN", "inf", "nan", "-inf", "Infinity",
	"2001-01-01", "2001-1-1", "'2001-01-01'", "2001-12-14t21:59:43.10-05:00", "2001-01-01x", "1:30", "190:20:30.15",
	"=", "<", "a", "a b", "10.0.0.1:6648", "SteadyState", "Deleting", "é", "😀",
}

// goldenStrings are the strings that need care in YAML.
var goldenStrings = []string{
	"", " ", "  a", "a ", "\n", "a\n", "\na", "a\n\n", "a\nb", "a\n b\n", " a\nb", "a\n\nb\n", "a\tb", "\t", "\ta", "a\r\nb", "\r",
	"\x00", "\x01\x1f\x7f", "\u0080\u0085\u00a0", "\u2028\u2029", "\ufeffa", "a\ufeff", "é☃😀", "\ue000", "\uffff",
	"-", "- a", "-a", "?", "? a", ":", ": a", "a:", "a: b", "a:b", "a #b", "a#b", "#a", ",", "a, b", "[", "[a]", "]", "{", "{a: b}", "}",
	"&a", "*a", "!a", "!!str a", "|", "| a", ">", "%a", "@a", "`a", "'", "'a'", "it's", "\"", "\"a\"", "a\"b", "\\", "a\\nb",
	"---", "--- a", "...", "... a", "<<", "=", "a\\", "a: 'b' \"c\" #d",
	"a long text with spaces that goes past the width of a line, " +
		"which a writer may fold, and which has to be read back as a single line of text, with  two  spaces too",
	"line one is a long text with spaces that goes past the width of a line, which a writer may fold\nline two is short\n",
}

type goldenDocument struct {
	name    string
	message gproto.Message
}

// goldenText is a string that needs care, in a document.
type goldenText struct {
	Text string `json:"text"`
	YAML string `json:"yaml"`
	// Not all: Go writes some that it reads as something else
	ReadBack bool `json:"readBack,omitempty"`
}

func configWithText(text string) *commonproto.ClusterConfiguration {
	return &commonproto.ClusterConfiguration{
		AllowExtraAuthorities: []string{text},
		Annotations:           map[string]string{text: text},
	}
}

// goldenDocuments are the empty documents, and the two with a value in every
// field.
func goldenDocuments() []goldenDocument {
	configuration := &commonproto.ClusterConfiguration{}
	fillFields(configuration.ProtoReflect())
	status := &commonproto.ClusterStatus{}
	fillFields(status.ProtoReflect())
	return []goldenDocument{
		{"configuration", configuration},
		{"configuration_empty", &commonproto.ClusterConfiguration{}},
		{"status", status},
		{"status_empty", &commonproto.ClusterStatus{}},
	}
}

// fillFields gives every field of a message a value, and every list and map two
// of them, all distinct from their neighbors, so that a new field is in the
// golden files without a change here.
func fillFields(message protoreflect.Message) {
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		switch {
		case field.IsMap():
			entries := message.Mutable(field).Map()
			for n := range 2 {
				value := entries.NewValue()
				if field.MapValue().Message() != nil {
					fillFields(value.Message())
				} else {
					value = goldenValue(field.MapValue(), n)
				}
				entries.Set(goldenValue(field.MapKey(), n).MapKey(), value)
			}
		case field.IsList():
			list := message.Mutable(field).List()
			for n := range 2 {
				if field.Message() != nil {
					fillFields(list.AppendMutable().Message())
				} else {
					list.Append(goldenValue(field, n))
				}
			}
		case field.Message() != nil:
			fillFields(message.Mutable(field).Message())
		default:
			message.Set(field, goldenValue(field, 0))
		}
	}
}

func goldenValue(field protoreflect.FieldDescriptor, n int) protoreflect.Value {
	switch field.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(fmt.Sprintf("%s-%d", field.Name(), n))
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.Uint32Kind:
		return protoreflect.ValueOfUint32(math.MaxUint32 - uint32(field.Number()))
	case protoreflect.Int64Kind:
		if field.ContainingMessage().IsMapEntry() {
			// 9 and 10 are in the order of the numbers, not of the text
			return protoreflect.ValueOfInt64(int64(9 + n))
		}
		return protoreflect.ValueOfInt64(math.MaxInt64 - int64(field.Number()) - int64(n))
	case protoreflect.EnumKind:
		values := field.Enum().Values()
		return protoreflect.ValueOfEnum(values.Get(values.Len() - 1 - n).Number())
	default:
		panic("no golden value for " + string(field.FullName()))
	}
}

func marshalYAML(message gproto.Message) ([]byte, error) {
	if config, ok := message.(*commonproto.ClusterConfiguration); ok {
		return ClusterConfigCodec.MarshalYAML(config)
	}
	return ClusterStatusCodec.MarshalYAML(message.(*commonproto.ClusterStatus)) //nolint:revive
}

func unmarshalYAML(like gproto.Message, data []byte) (gproto.Message, error) {
	if _, ok := like.(*commonproto.ClusterConfiguration); ok {
		return ClusterConfigCodec.UnmarshalYAML(data)
	}
	return ClusterStatusCodec.UnmarshalYAML(data)
}

// stableJSON is protobuf's JSON of a message without its spacing, which varies
// from one build to another.
func stableJSON(t *testing.T, message gproto.Message) []byte {
	t.Helper()
	data, err := protojson.Marshal(message)
	require.NoError(t, err)
	var value any
	require.NoError(t, json.Unmarshal(data, &value))
	data, err = json.MarshalIndent(value, "", " ")
	require.NoError(t, err)
	return append(data, '\n')
}

func checkGoldenJSON(t *testing.T, name string, value any) {
	t.Helper()
	data, err := json.MarshalIndent(value, "", " ")
	require.NoError(t, err)
	checkGolden(t, name, append(data, '\n'))
}

func checkGolden(t *testing.T, name string, data []byte) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *updateGolden {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, data, 0o600))
	}
	committed, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, string(committed), string(data), "regenerate with -update")
}
