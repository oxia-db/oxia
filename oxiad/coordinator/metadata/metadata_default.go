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

package metadata

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/oxia-db/oxia/oxiad/common/errs"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	gproto "google.golang.org/protobuf/proto"

	commonobject "github.com/oxia-db/oxia/common/object"
	commonproto "github.com/oxia-db/oxia/common/proto"
	oxiatime "github.com/oxia-db/oxia/common/time"
	"github.com/oxia-db/oxia/oxiad/common/cache"
	"github.com/oxia-db/oxia/oxiad/common/dataserver"
	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	metadatacodec "github.com/oxia-db/oxia/oxiad/common/metadata/codec"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider"
)

type defaultMetadata struct {
	name   string
	logger *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	configProvider provider.Provider[*commonproto.ClusterConfiguration]
	configLock     sync.Mutex

	statusProvider provider.Provider[*commonproto.ClusterStatus]
	statusLock     sync.Mutex
	// leadershipLost is the channel WaitToBecomeLeader returned: closed once
	// this coordinator lost the leadership. Guarded by statusLock.
	leadershipLost <-chan struct{}
}

func newDefaultMetadata(
	ctx context.Context,
	statusProvider provider.Provider[*commonproto.ClusterStatus],
	configProvider provider.Provider[*commonproto.ClusterConfiguration],
	name string,
) Metadata {
	metadataCtx, cancel := context.WithCancel(ctx)
	m := &defaultMetadata{
		name:           name,
		logger:         slog.With(slog.String("component", "coordinator-metadata")),
		ctx:            metadataCtx,
		cancel:         cancel,
		configProvider: configProvider,
		statusProvider: statusProvider,
	}
	return m
}

func (m *defaultMetadata) computeStatus(fn func(*commonproto.ClusterStatus, metadatacommon.Version) (*commonproto.ClusterStatus, bool, error)) error {
	m.statusLock.Lock()
	defer m.statusLock.Unlock()

	current, err := m.statusProvider.Load()
	if err != nil {
		return err
	}
	next, changed, err := fn(metadatacodec.ClusterStatusCodec.Clone(current.Value), current.Version)
	if err != nil || !changed {
		return err
	}

	_, err = m.statusProvider.Store(provider.Versioned[*commonproto.ClusterStatus]{
		Value:   next,
		Version: current.Version,
	})
	if errors.Is(err, errs.ErrMetaBadVersion) {
		// Another coordinator wrote the status. The version check refused
		// this write, so nothing is lost: the write fails, and its caller
		// retries over the fresh state, or stops once this coordinator learns
		// that it lost the leadership. A new leader can write before that
		// happens, during a handover.
		if !m.stoppedLeadingLocked() {
			m.logger.Error("Cluster status written by another coordinator while this one leads",
				slog.Any("error", err))
		}
		return fmt.Errorf("cluster status written by another coordinator: %w", err)
	}
	return err
}

// stoppedLeadingLocked reports whether this coordinator lost the leadership or
// is closing. The caller holds statusLock.
func (m *defaultMetadata) stoppedLeadingLocked() bool {
	if m.ctx.Err() != nil {
		return true
	}
	if m.leadershipLost == nil {
		return false
	}
	select {
	case <-m.leadershipLost:
		return true
	default:
		return false
	}
}

func (m *defaultMetadata) computeConfig(fn func(*commonproto.ClusterConfiguration, metadatacommon.Version) (*commonproto.ClusterConfiguration, error)) error {
	m.configLock.Lock()
	defer m.configLock.Unlock()

	current, err := m.configProvider.Load()
	if err != nil {
		return err
	}
	next, err := fn(metadatacodec.ClusterConfigCodec.Clone(current.Value), current.Version)
	if err != nil {
		return err
	}

	if err := next.Validate(); err != nil {
		return err
	}

	_, err = m.configProvider.Store(provider.Versioned[*commonproto.ClusterConfiguration]{
		Value:   next,
		Version: current.Version,
	})
	return err
}

func (m *defaultMetadata) Close() error {
	m.cancel()
	m.wg.Wait()
	return nil
}

func (m *defaultMetadata) GetInstanceID() (string, error) {
	status, err := m.statusProvider.Load()
	if err != nil {
		return "", err
	}
	return status.Value.GetInstanceId(), nil
}

func (m *defaultMetadata) GetSelf() (*commonproto.Coordinator, error) {
	config, err := m.configProvider.Load()
	if err != nil {
		return nil, err
	}
	coordinator, ok := config.Value.GetCoordinator(m.name)
	if !ok {
		return nil, fmt.Errorf("coordinator %q not found in cluster configuration", m.name)
	}
	return coordinator.CloneVT(), nil
}

func (m *defaultMetadata) GetLeader() (*commonproto.Coordinator, error) {
	name, err := m.statusProvider.GetLeaderName()
	if err != nil {
		return nil, err
	}
	config, err := m.configProvider.Load()
	if err != nil {
		return nil, err
	}
	coordinator, ok := config.Value.GetCoordinator(name)
	if !ok {
		return nil, fmt.Errorf("coordinator %q not found in cluster configuration", name)
	}
	return coordinator.CloneVT(), nil
}

func (m *defaultMetadata) WaitToBecomeLeader() (<-chan struct{}, error) {
	m.logger.Info("Waiting to become leader")
	leadershipLost, err := m.statusProvider.WaitToBecomeLeader()
	if err != nil {
		return nil, fmt.Errorf("failed to wait in becoming leader: %w", err)
	}
	m.logger.Info("This coordinator is now leader")
	// The snapshots were loaded before the leadership, and the previous
	// leader may have changed them since.
	if err := m.statusProvider.Reload(); err != nil {
		return nil, fmt.Errorf("failed to reload the cluster status: %w", err)
	}
	if err := m.configProvider.Reload(); err != nil {
		return nil, fmt.Errorf("failed to reload the cluster configuration: %w", err)
	}
	// A coordinator that lost the leadership while reloading must not write.
	select {
	case <-leadershipLost:
		return nil, errors.New("lost the leadership while reloading the metadata")
	default:
	}
	if err := m.checkConfigNotDeleted(); err != nil {
		return nil, err
	}
	m.statusLock.Lock()
	m.leadershipLost = leadershipLost
	m.statusLock.Unlock()
	// Initialize the instance id of a new cluster. The reloads just succeeded,
	// so a failed write fails the takeover rather than being retried.
	if err := m.computeStatus(func(status *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		if status.GetInstanceId() != "" {
			return status, false, nil
		}
		status.InstanceId = uuid.NewString()
		return status, true, nil
	}); err != nil {
		return nil, fmt.Errorf("failed to initialize the instance id: %w", err)
	}
	return leadershipLost, nil
}

// checkConfigNotDeleted fails if the configuration is missing while the status
// has namespaces. The status only gets a namespace from a configuration, so
// this one was deleted: reconciling it as empty would drain every data server
// and delete every namespace. Unlike what a provider remembers of the
// documents it read, the status survives a restart.
func (m *defaultMetadata) checkConfigNotDeleted() error {
	config, err := m.configProvider.Load()
	if err != nil {
		return err
	}
	if config.Version != metadatacommon.NotExists {
		return nil
	}
	status, err := m.statusProvider.Load()
	if err != nil {
		return err
	}
	if len(status.Value.GetNamespaces()) > 0 {
		return errors.New("the cluster configuration is missing, but the cluster status has namespaces: " +
			"restore the configuration")
	}
	return nil
}

func (m *defaultMetadata) AllocateShardIDs(count uint32) (int64, error) {
	var base int64
	if err := m.computeStatus(func(status *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		base = status.GetShardIdGenerator()
		status.ShardIdGenerator += int64(count)
		return status, true, nil
	}); err != nil {
		return 0, err
	}
	return base, nil
}

func (m *defaultMetadata) CreateNamespaceStatus(namespace string, status *commonproto.NamespaceStatus) error {
	return m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		if clusterStatus.Namespaces == nil {
			clusterStatus.Namespaces = map[string]*commonproto.NamespaceStatus{}
		}
		if _, exists := clusterStatus.Namespaces[namespace]; exists {
			return clusterStatus, false, fmt.Errorf("%w: namespace %q", errs.ErrAlreadyExists, namespace)
		}
		clusterStatus.Namespaces[namespace] = status
		return clusterStatus, true, nil
	})
}

func (m *defaultMetadata) ListNamespaceStatus() (map[string]commonobject.Borrowed[*commonproto.NamespaceStatus], error) {
	status, err := m.statusProvider.Load()
	if err != nil {
		return nil, err
	}
	namespaces := make(map[string]commonobject.Borrowed[*commonproto.NamespaceStatus], len(status.Value.GetNamespaces()))
	for name, status := range status.Value.GetNamespaces() {
		namespaces[name] = commonobject.Borrow(status)
	}
	return namespaces, nil
}

func (m *defaultMetadata) GetNamespaceStatus(namespace string) (commonobject.Borrowed[*commonproto.NamespaceStatus], bool, error) {
	status, err := m.statusProvider.Load()
	if err != nil {
		return commonobject.Borrowed[*commonproto.NamespaceStatus]{}, false, err
	}
	namespaceStatus, exists := status.Value.GetNamespaces()[namespace]
	if !exists {
		return commonobject.Borrowed[*commonproto.NamespaceStatus]{}, false, nil
	}
	return commonobject.Borrow(namespaceStatus), true, nil
}

func (m *defaultMetadata) PatchNamespaceStatus(
	namespace string,
	modify func(status *commonproto.NamespaceStatus) (bool, error),
) error {
	namespaceExists := true
	if err := m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		ns, exist := clusterStatus.Namespaces[namespace]
		namespaceExists = exist
		if !exist {
			return clusterStatus, false, nil
		}
		updated, err := modify(ns)
		if err != nil || !updated {
			return clusterStatus, false, err
		}
		if len(ns.Shards) == 0 {
			delete(clusterStatus.Namespaces, namespace)
		}
		return clusterStatus, true, nil
	}); err != nil {
		return err
	}
	if !namespaceExists {
		return fmt.Errorf("%w: namespace %q", errs.ErrNotFound, namespace)
	}
	return nil
}

func (m *defaultMetadata) DeleteNamespaceStatus(namespace string) commonobject.Borrowed[*commonproto.NamespaceStatus] {
	var namespaceStatus *commonproto.NamespaceStatus
	changed := false
	err := backoff.RetryNotify(func() error {
		return m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
			ns, exists := clusterStatus.Namespaces[namespace]
			if !exists {
				return clusterStatus, false, nil
			}
			namespaceStatus = ns
			for shardID, shardMetadata := range ns.Shards {
				if shardMetadata.Status != commonproto.ShardStatusDeleting {
					shardMetadata.Status = commonproto.ShardStatusDeleting
					ns.Shards[shardID] = shardMetadata
					changed = true
				}
			}
			return clusterStatus, changed, nil
		})
	}, oxiatime.NewBackOff(m.ctx), func(err error, duration time.Duration) {
		m.logger.Warn(
			"failed to mark namespace deleting",
			slog.Any("error", err),
			slog.Duration("retry-after", duration),
		)
	})
	if err != nil {
		return commonobject.Borrowed[*commonproto.NamespaceStatus]{}
	}
	return commonobject.Borrow(namespaceStatus)
}

func (m *defaultMetadata) GetShardStatus(namespace string, shard int64) (commonobject.Borrowed[*commonproto.ShardMetadata], bool, error) {
	status, err := m.statusProvider.Load()
	if err != nil {
		return commonobject.Borrowed[*commonproto.ShardMetadata]{}, false, err
	}
	namespaceStatus, exists := status.Value.GetNamespaces()[namespace]
	if !exists {
		return commonobject.Borrowed[*commonproto.ShardMetadata]{}, false, nil
	}
	shardStatus, exists := namespaceStatus.GetShards()[shard]
	if !exists {
		return commonobject.Borrowed[*commonproto.ShardMetadata]{}, false, nil
	}
	return commonobject.Borrow(shardStatus), true, nil
}

func (m *defaultMetadata) PatchShardStatus(namespace string, shard int64,
	modify func(shardMetadata *commonproto.ShardMetadata) (bool, error)) error {
	return m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		current, exists := clusterStatus.Namespaces[namespace].GetShards()[shard]
		if !exists {
			return clusterStatus, false, fmt.Errorf("%w: shard %d of namespace %q", errs.ErrNotFound, shard, namespace)
		}
		updated, err := modify(current)
		return clusterStatus, updated, err
	})
}

func (m *defaultMetadata) UpdateShardStatus(namespace string, shard int64, shardMetadata *commonproto.ShardMetadata) error {
	if shardMetadata != nil {
		shardMetadata = gproto.Clone(shardMetadata).(*commonproto.ShardMetadata) //nolint:revive
	}
	shardExists := true
	if err := m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		ns, exist := clusterStatus.Namespaces[namespace]
		if !exist {
			shardExists = false
			return clusterStatus, false, nil
		}
		if _, exist = ns.Shards[shard]; !exist {
			shardExists = false
			return clusterStatus, false, nil
		}
		ns.Shards[shard] = shardMetadata
		return clusterStatus, true, nil
	}); err != nil {
		return err
	}
	if !shardExists {
		return fmt.Errorf("%w: shard %d of namespace %q", errs.ErrNotFound, shard, namespace)
	}
	return nil
}

func (m *defaultMetadata) DeleteShardStatus(namespace string, shard int64) error {
	return m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		ns, exist := clusterStatus.Namespaces[namespace]
		if !exist {
			return clusterStatus, false, nil
		}
		if _, exists := ns.Shards[shard]; !exists {
			return clusterStatus, false, nil
		}
		delete(ns.Shards, shard)
		if len(ns.Shards) == 0 {
			delete(clusterStatus.Namespaces, namespace)
		}
		return clusterStatus, true, nil
	})
}

func (m *defaultMetadata) ListDataServerStatus() (map[string]commonobject.Borrowed[*commonproto.DataServerStatus], error) {
	status, err := m.statusProvider.Load()
	if err != nil {
		return nil, err
	}
	dataServers := make(map[string]commonobject.Borrowed[*commonproto.DataServerStatus], len(status.Value.GetDataServers()))
	for name, dataServerStatus := range status.Value.GetDataServers() {
		dataServers[name] = commonobject.Borrow(dataServerStatus)
	}
	return dataServers, nil
}

func (m *defaultMetadata) GetDataServerStatus(name string) (commonobject.Borrowed[*commonproto.DataServerStatus], bool, error) {
	status, err := m.statusProvider.Load()
	if err != nil {
		return commonobject.Borrowed[*commonproto.DataServerStatus]{}, false, err
	}
	dataServerStatus, exists := status.Value.GetDataServers()[name]
	if !exists {
		return commonobject.Borrowed[*commonproto.DataServerStatus]{}, false, nil
	}
	return commonobject.Borrow(dataServerStatus), true, nil
}

func (m *defaultMetadata) PatchDataServerStatus(name string,
	modify func(status *commonproto.DataServerStatus) (bool, error)) error {
	return m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		status, exists := clusterStatus.GetDataServers()[name]
		if !exists {
			status = &commonproto.DataServerStatus{}
		}
		updated, err := modify(status)
		if err != nil || !updated {
			return clusterStatus, false, err
		}
		if clusterStatus.DataServers == nil {
			clusterStatus.DataServers = map[string]*commonproto.DataServerStatus{}
		}
		clusterStatus.DataServers[name] = status
		return clusterStatus, true, nil
	})
}

func (m *defaultMetadata) DeleteDrainedDataServerStatus(name string) error {
	return m.computeStatus(func(clusterStatus *commonproto.ClusterStatus, _ metadatacommon.Version) (*commonproto.ClusterStatus, bool, error) {
		status, found := clusterStatus.GetDataServers()[name]
		if !found {
			return nil, false, fmt.Errorf("%w: data server %q", errs.ErrNotFound, name)
		}
		if state := status.GetState(); state != commonproto.DataServerState_DATA_SERVER_STATE_DRAINED {
			return nil, false, fmt.Errorf("%w: data server %q is %s", errs.ErrFailedPrecondition, name, state)
		}
		for _, namespace := range clusterStatus.GetNamespaces() {
			for _, shard := range namespace.GetShards() {
				shard.PendingDeleteShardNodes = slices.DeleteFunc(shard.PendingDeleteShardNodes,
					func(server *commonproto.DataServerIdentity) bool { return server.GetNameOrDefault() == name })
			}
		}
		delete(clusterStatus.DataServers, name)
		return clusterStatus, true, nil
	})
}

func (m *defaultMetadata) GetConfig() (commonobject.Borrowed[*commonproto.ClusterConfiguration], error) {
	config, err := m.configProvider.Load()
	if err != nil {
		return commonobject.Borrowed[*commonproto.ClusterConfiguration]{}, err
	}
	return commonobject.Borrow(config.Value), nil
}

func (m *defaultMetadata) SubscribeConfig() *cache.Subscription[provider.Versioned[*commonproto.ClusterConfiguration]] {
	return m.configProvider.Subscribe()
}

// checkReplicationFactor returns an error if config has too few data servers
// for a namespace. One that left the cluster, DRAINING or DRAINED, takes no
// shard, also when the configuration has its name again.
func (m *defaultMetadata) checkReplicationFactor(config *commonproto.ClusterConfiguration, namespace string,
	replicationFactor uint32) error {
	statuses, err := m.ListDataServerStatus()
	if err != nil {
		return err
	}
	available := 0
	for _, server := range config.GetServers() {
		if !dataserver.IsRemoved(statuses[server.GetNameOrDefault()].UnsafeBorrow().GetState()) {
			available++
		}
	}
	if uint64(replicationFactor) > uint64(available) {
		return fmt.Errorf("%w: namespace %q has replicationFactor=%d but only %d of the %d configured servers take shards",
			errs.ErrFailedPrecondition, namespace, replicationFactor, available, len(config.GetServers()))
	}
	return nil
}

func (m *defaultMetadata) CreateNamespace(namespace *commonproto.Namespace) error {
	name := namespace.GetName()

	return m.computeConfig(func(config *commonproto.ClusterConfiguration, _ metadatacommon.Version) (*commonproto.ClusterConfiguration, error) {
		for _, existing := range config.GetNamespaces() {
			if existing.GetName() == name {
				return nil, fmt.Errorf("%w: namespace %q", errs.ErrAlreadyExists, name)
			}
		}
		if err := m.checkReplicationFactor(config, name, namespace.GetReplicationFactor()); err != nil {
			return nil, err
		}

		config.Namespaces = append(config.Namespaces, namespace)
		return config, nil
	})
}

func (m *defaultMetadata) PatchNamespace(desiredNamespace *commonproto.Namespace) (*commonproto.Namespace, error) {
	var updated *commonproto.Namespace
	if err := m.computeConfig(func(config *commonproto.ClusterConfiguration, _ metadatacommon.Version) (*commonproto.ClusterConfiguration, error) {
		for _, namespace := range config.GetNamespaces() {
			if namespace.GetName() != desiredNamespace.GetName() {
				continue
			}
			if replicationFactor := desiredNamespace.GetReplicationFactor(); replicationFactor != 0 {
				if err := m.checkReplicationFactor(config, namespace.GetName(), replicationFactor); err != nil {
					return nil, err
				}
				namespace.ReplicationFactor = replicationFactor
			}
			if desiredNamespace.NotificationsEnabled != nil {
				notificationsEnabled := desiredNamespace.GetNotificationsEnabled()
				namespace.NotificationsEnabled = &notificationsEnabled
			}

			updated = namespace
			return config, nil
		}
		return nil, fmt.Errorf("%w: namespace %q", errs.ErrNotFound, desiredNamespace.GetName())
	}); err != nil {
		return nil, err
	}

	return updated, nil
}

func (m *defaultMetadata) DeleteNamespace(name string) (*commonproto.Namespace, error) {
	var deleted *commonproto.Namespace
	if err := m.computeConfig(func(config *commonproto.ClusterConfiguration, _ metadatacommon.Version) (*commonproto.ClusterConfiguration, error) {
		for i, namespace := range config.GetNamespaces() {
			if namespace.GetName() != name {
				continue
			}

			deleted = namespace
			config.Namespaces = append(config.Namespaces[:i], config.Namespaces[i+1:]...)
			return config, nil
		}
		return nil, fmt.Errorf("%w: namespace %q", errs.ErrNotFound, name)
	}); err != nil {
		return nil, err
	}

	return deleted, nil
}

func (m *defaultMetadata) CreateDataServer(dataServer *commonproto.DataServer) error {
	name := dataServer.GetIdentity().GetNameOrDefault()

	// The name of a data server that left stays taken: shards could otherwise
	// take it into their ensembles while it drains, or once it is reported
	// drained
	status, _, err := m.GetDataServerStatus(name)
	if err != nil {
		return err
	}
	if state := status.UnsafeBorrow().GetState(); dataserver.IsRemoved(state) {
		return fmt.Errorf("%w: data server %q is %s", errs.ErrAlreadyExists, name, state)
	}

	return m.computeConfig(func(config *commonproto.ClusterConfiguration, _ metadatacommon.Version) (*commonproto.ClusterConfiguration, error) {
		if _, exists := config.GetDataServer(name); exists {
			return nil, fmt.Errorf("%w: data server %q", errs.ErrAlreadyExists, name)
		}

		config.Servers = append(config.Servers, dataServer.GetIdentity())
		config.RemoveConfirmedDrainedDataServer(name)
		if metadata := dataServer.GetMetadata(); metadata != nil {
			if config.ServerMetadata == nil {
				config.ServerMetadata = map[string]*commonproto.DataServerMetadata{}
			}
			config.ServerMetadata[name] = metadata
		}

		return config, nil
	})
}

func (m *defaultMetadata) PatchDataServer(desireDataServer *commonproto.DataServer) (*commonproto.DataServer, error) {
	var updated *commonproto.DataServer
	if err := m.computeConfig(func(config *commonproto.ClusterConfiguration, _ metadatacommon.Version) (*commonproto.ClusterConfiguration, error) {
		for _, existID := range config.GetServers() {
			if existID.GetNameOrDefault() != desireDataServer.GetNameOrDefault() {
				continue
			}
			if public := desireDataServer.GetIdentity().GetPublic(); public != "" {
				existID.Public = public
			}
			if internal := desireDataServer.GetIdentity().GetInternal(); internal != "" && internal != existID.GetInternal() {
				if existID.Name == nil {
					return nil, fmt.Errorf("%w: data server %q has no name: set one in the configuration before changing its internal address",
						errs.ErrFailedPrecondition, existID.GetInternal())
				}
				existID.Internal = internal
			}
			if config.ServerMetadata == nil {
				config.ServerMetadata = map[string]*commonproto.DataServerMetadata{}
			}
			var dsMeta *commonproto.DataServerMetadata
			var ok bool
			if dsMeta, ok = config.ServerMetadata[existID.GetNameOrDefault()]; !ok {
				dsMeta = &commonproto.DataServerMetadata{}
			}
			if desireDataServer.Metadata != nil {
				if desireDataServer.Metadata.Labels != nil {
					dsMeta.Labels = desireDataServer.Metadata.Labels
				}
				config.ServerMetadata[existID.GetNameOrDefault()] = dsMeta
			}
			updated = &commonproto.DataServer{
				Identity: existID,
				Metadata: dsMeta,
			}
			return config, nil
		}
		return nil, fmt.Errorf("%w: data server %q", errs.ErrNotFound, desireDataServer.GetNameOrDefault())
	}); err != nil {
		return nil, err
	}

	return updated, nil
}

func (m *defaultMetadata) DeleteDataServer(name string) (*commonproto.DataServer, error) {
	var deleted *commonproto.DataServer
	if err := m.computeConfig(func(config *commonproto.ClusterConfiguration, _ metadatacommon.Version) (*commonproto.ClusterConfiguration, error) {
		for i, identity := range config.GetServers() {
			if identity.GetNameOrDefault() != name {
				continue
			}

			dataServer, _ := config.GetDataServer(name)
			deleted = dataServer
			config.Servers = append(config.Servers[:i], config.Servers[i+1:]...)
			remainingServerCount := len(config.GetServers())
			for _, namespace := range config.GetNamespaces() {
				if uint64(namespace.GetReplicationFactor()) > uint64(remainingServerCount) {
					return nil, fmt.Errorf("%w: cannot delete data server %q because namespace %q replicationFactor=%d exceeds remaining data servers=%d",
						errs.ErrFailedPrecondition,
						name,
						namespace.GetName(),
						namespace.GetReplicationFactor(),
						remainingServerCount)
				}
			}
			if config.ServerMetadata != nil {
				delete(config.ServerMetadata, name)
			}
			config.RemoveConfirmedDrainedDataServer(name)
			return config, nil
		}
		return nil, fmt.Errorf("%w: data server %q", errs.ErrNotFound, name)
	}); err != nil {
		if !errors.Is(err, errs.ErrNotFound) {
			return nil, err
		}
		status, found, statusErr := m.GetDataServerStatus(name)
		if statusErr != nil {
			return nil, statusErr
		}
		if !found {
			return nil, err
		}
		return &commonproto.DataServer{
			Identity: &commonproto.DataServerIdentity{Name: &name},
			Metadata: status.UnsafeBorrow().GetMetadata().CloneVT(),
		}, nil
	}

	return deleted, nil
}

func (m *defaultMetadata) ListDataServer() (map[string]commonobject.Borrowed[*commonproto.DataServer], error) {
	loaded, err := m.configProvider.Load()
	if err != nil {
		return nil, err
	}
	config := loaded.Value
	dataServers := make(map[string]commonobject.Borrowed[*commonproto.DataServer], len(config.GetServers()))
	for _, server := range config.GetServers() {
		name := server.GetNameOrDefault()
		identity := server
		if server.GetName() == "" {
			identity = &commonproto.DataServerIdentity{
				Name:     &name,
				Public:   server.GetPublic(),
				Internal: server.GetInternal(),
			}
		}
		dataServer := &commonproto.DataServer{
			Identity: identity,
			Metadata: &commonproto.DataServerMetadata{},
		}
		if value, found := config.GetServerMetadata()[name]; found {
			dataServer.Metadata = value
		}
		dataServers[name] = commonobject.Borrow(dataServer)
	}
	return dataServers, nil
}

func (m *defaultMetadata) GetNamespace(name string) (commonobject.Borrowed[*commonproto.Namespace], bool, error) {
	config, err := m.configProvider.Load()
	if err != nil {
		return commonobject.Borrowed[*commonproto.Namespace]{}, false, err
	}
	for _, ns := range config.Value.GetNamespaces() {
		if ns.GetName() == name {
			return commonobject.Borrow(ns), true, nil
		}
	}
	return commonobject.Borrowed[*commonproto.Namespace]{}, false, nil
}

func (m *defaultMetadata) GetNamespaceTermOptions(name string) (*commonproto.NewTermOptions, error) {
	termOptions := &commonproto.NewTermOptions{
		EnableNotifications: true,
		KeySorting:          commonproto.KeySortingType_UNKNOWN,
	}
	borrowedNamespace, exists, err := m.GetNamespace(name)
	if err != nil {
		return nil, err
	}
	if exists {
		ns := borrowedNamespace.UnsafeBorrow()
		termOptions.EnableNotifications = ns.NotificationsEnabledOrDefault()
		termOptions.KeySorting, _ = ns.GetKeySortingType()
	}
	return termOptions, nil
}

func (m *defaultMetadata) ListNamespace() (map[string]commonobject.Borrowed[*commonproto.Namespace], error) {
	config, err := m.configProvider.Load()
	if err != nil {
		return nil, err
	}
	configNamespaces := config.Value.GetNamespaces()
	namespaces := make(map[string]commonobject.Borrowed[*commonproto.Namespace], len(configNamespaces))
	for _, namespace := range configNamespaces {
		namespaces[namespace.GetName()] = commonobject.Borrow(namespace)
	}
	return namespaces, nil
}

func (m *defaultMetadata) GetDataServer(name string) (commonobject.Borrowed[*commonproto.DataServer], bool, error) {
	config, err := m.configProvider.Load()
	if err != nil {
		return commonobject.Borrowed[*commonproto.DataServer]{}, false, err
	}
	value, ok := config.Value.GetDataServer(name)
	if !ok {
		return commonobject.Borrowed[*commonproto.DataServer]{}, false, nil
	}
	return commonobject.Borrow(value), true, nil
}
