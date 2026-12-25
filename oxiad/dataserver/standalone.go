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
	"fmt"
	"log/slog"
	"path/filepath"

	"go.uber.org/multierr"
	"google.golang.org/grpc/health/grpc_health_v1"

	dataserveroption "github.com/oxia-db/oxia/oxiad/dataserver/option"

	"github.com/oxia-db/oxia/oxiad/common/metric"
	rpc2 "github.com/oxia-db/oxia/oxiad/common/rpc"

	"github.com/oxia-db/oxia/oxiad/dataserver/assignment"
	"github.com/oxia-db/oxia/oxiad/dataserver/controller"
	"github.com/oxia-db/oxia/oxiad/dataserver/controller/lead"
	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"
	dataserverrpc "github.com/oxia-db/oxia/oxiad/dataserver/rpc"

	"github.com/oxia-db/oxia/oxiad/dataserver/wal"

	"github.com/oxia-db/oxia/common/commonio"
	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/proto"
)

type StandaloneConfig struct {
	DataServerOptions dataserveroption.Options

	NumShards            uint32
	NotificationsEnabled bool
	KeySorting           proto.KeySortingType
}

type Standalone struct {
	config                    StandaloneConfig
	rpc                       *publicRpcServer
	kvFactory                 kvstore.Factory
	walFactory                wal.Factory
	shardsDirector            controller.ShardsDirector
	shardAssignmentDispatcher assignment.ShardAssignmentsDispatcher
	healthServer              rpc2.HealthServer

	metrics *metric.PrometheusMetrics
}

func NewTestConfig(dir string) StandaloneConfig {
	dataServerOption := dataserveroption.NewDefaultOptions()
	dataServerOption.Server.Public.BindAddress = "localhost:0"
	dataServerOption.Server.Internal.BindAddress = "localhost:0"
	dataServerOption.Observability.Metric.Enabled = &constant.FlagFalse
	dataServerOption.Storage.Database.Dir = filepath.Join(dir, "db")
	dataServerOption.Storage.WAL.Dir = filepath.Join(dir, "wal")
	return StandaloneConfig{
		DataServerOptions:    *dataServerOption,
		NumShards:            1,
		NotificationsEnabled: true,
	}
}

// NewStandalone starts a single-node server with the given configuration,
// with no replication and no coordinator. Unset data server options are
// filled with their defaults and validated before the server starts, and
// NumShards defaults to 1.
//
// Use ServiceAddr to obtain the address that Oxia clients should connect to.
func NewStandalone(config StandaloneConfig) (_ *Standalone, err error) {
	config.DataServerOptions.WithDefault()
	if err := config.DataServerOptions.Validate(); err != nil {
		return nil, err
	}
	if config.NumShards == 0 {
		config.NumShards = 1
	}

	slog.Info(
		"Starting Oxia standalone",
		slog.Any("config", config),
	)

	s := &Standalone{config: config}

	storageOptions := config.DataServerOptions.Storage
	kvOptions := kvstore.FactoryOptions{
		DataDir:     storageOptions.Database.Dir,
		UseWAL:      false, // WAL is kept outside the KV store
		SyncData:    false, // WAL is kept outside the KV store
		CacheSizeMB: storageOptions.Database.ReadCacheSizeMB,
	}
	s.walFactory = wal.NewWalFactory(&wal.FactoryOptions{
		BaseWalDir:  storageOptions.WAL.Dir,
		Retention:   storageOptions.WAL.Retention.ToDuration(),
		SegmentSize: wal.DefaultFactoryOptions.SegmentSize,
		SyncData:    storageOptions.WAL.IsSyncEnabled(),
	})
	if s.kvFactory, err = kvstore.NewPebbleKVFactory(&kvOptions); err != nil {
		return nil, err
	}
	defer func() {
		if err == nil {
			return
		}
		// Same order as Close
		if s.healthServer != nil {
			err = multierr.Append(err, s.healthServer.Close())
		}
		err = multierr.Append(err, commonio.CloseIfNotNil(s.shardsDirector))
		err = multierr.Append(err, commonio.CloseIfNotNil(s.shardAssignmentDispatcher))
		if s.rpc != nil {
			err = multierr.Append(err, s.rpc.Close())
		}
		err = multierr.Append(err, s.kvFactory.Close())
	}()

	s.shardsDirector = controller.NewShardsDirector(&storageOptions, s.walFactory, s.kvFactory, newNoOpReplicationRpcProvider())

	if err = s.initializeShards(config.NumShards); err != nil {
		return nil, err
	}

	s.shardAssignmentDispatcher = assignment.NewStandaloneShardAssignmentDispatcher(config.NumShards, config.KeySorting)
	s.healthServer = rpc2.NewClosableHealthServer(context.Background())
	s.healthServer.SetServingStatus(rpc2.ReadinessProbeService, grpc_health_v1.HealthCheckResponse_SERVING)

	publicServer := config.DataServerOptions.Server.Public
	serverTLS, err := publicServer.TLS.TryIntoServerTLSConf()
	if err != nil {
		return nil, err
	}
	s.rpc, err = newPublicRpcServer(rpc2.Default, publicServer.BindAddress, s.shardsDirector,
		s.shardAssignmentDispatcher, config.DataServerOptions.FeatureFlags.IsAuthorityValidationEnabled(),
		s.healthServer, serverTLS, &publicServer.Auth)
	if err != nil {
		return nil, err
	}

	metricOptions := config.DataServerOptions.Observability.Metric
	if metricOptions.IsEnabled() {
		metricTLS, err := metricOptions.TLS.TryIntoServerTLSConf()
		if err != nil {
			return nil, err
		}
		s.metrics, err = metric.Start(metricOptions.BindAddress, metricTLS)
		if err != nil {
			return nil, err
		}
	}

	return s, nil
}

func (s *Standalone) initializeShards(numShards uint32) error {
	var err error

	newTermOptions := &proto.NewTermOptions{
		EnableNotifications: s.config.NotificationsEnabled,
		KeySorting:          s.config.KeySorting,
	}

	for i := int64(0); i < int64(numShards); i++ {
		var lc lead.LeaderController
		if lc, err = s.shardsDirector.GetOrCreateLeader(constant.DefaultNamespace, i, newTermOptions); err != nil {
			return err
		}

		newTerm := lc.Term() + 1

		if _, err := lc.NewTerm(&proto.NewTermRequest{
			Shard:   i,
			Term:    newTerm,
			Options: newTermOptions,
		}); err != nil {
			return err
		}

		if _, err := lc.BecomeLeader(context.Background(), &proto.BecomeLeaderRequest{
			Shard:             i,
			Term:              newTerm,
			ReplicationFactor: 1,
			FollowerMaps:      make(map[string]*proto.EntryId),
			// Standalone has no coordinator to negotiate features. Enable the
			// locally safe features explicitly without also enabling
			// cluster-specific features such as DB checksums.
			FeaturesSupported: []proto.Feature{
				proto.Feature_FEATURE_SECONDARY_INDEX_NAME_VALIDATION,
				proto.Feature_FEATURE_ORDERED_WRITES,
				proto.Feature_FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
				proto.Feature_FEATURE_SEQUENCE_LAST_KEY_SEPARATOR,
				proto.Feature_FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
				proto.Feature_FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS,
				proto.Feature_FEATURE_SEQUENCE_KEY_VALIDATION,
				proto.Feature_FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
				proto.Feature_FEATURE_RANGE_END_INCLUSIVE,
				proto.Feature_FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION,
				proto.Feature_FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS,
			},
		}); err != nil {
			return err
		}
	}

	return nil
}

func (s *Standalone) ServiceAddr() string {
	return fmt.Sprintf("localhost:%d", s.rpc.Port())
}

func (s *Standalone) Close() error {
	var err error
	if s.metrics != nil {
		err = s.metrics.Close()
	}

	return multierr.Combine(
		err,
		s.healthServer.Close(),
		s.shardsDirector.Close(),
		s.shardAssignmentDispatcher.Close(),
		s.rpc.Close(),
		s.kvFactory.Close(),
	)
}

type noOpReplicationRpcProvider struct {
}

func (noOpReplicationRpcProvider) Close() error {
	return nil
}

func (noOpReplicationRpcProvider) GetReplicateStream(context.Context, string, string, int64, int64) (proto.OxiaLogReplication_ReplicateClient, error) {
	panic("not implemented")
}

func (noOpReplicationRpcProvider) SendSnapshot(context.Context, string, string, int64, int64) (proto.OxiaLogReplication_SendSnapshotClient, error) {
	panic("not implemented")
}

func (noOpReplicationRpcProvider) Truncate(string, *proto.TruncateRequest) (*proto.TruncateResponse, error) {
	panic("not implemented")
}

func newNoOpReplicationRpcProvider() dataserverrpc.ReplicationRpcProvider {
	return &noOpReplicationRpcProvider{}
}
