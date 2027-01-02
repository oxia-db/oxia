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

package scheduler

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonobject "github.com/oxia-db/oxia/common/object"
	"github.com/oxia-db/oxia/common/proto"
	"github.com/oxia-db/oxia/oxiad/common/cache"
	"github.com/oxia-db/oxia/oxiad/coordinator/action"
	coordmetadata "github.com/oxia-db/oxia/oxiad/coordinator/metadata"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/collector"
)

func TestSchedulerDrainsARemovedDataServer(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms"}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
	s := start(t, metadata)

	change := (<-s.GetActions()).(*action.ChangeEnsembleAction)
	assert.Equal(t, "r", change.From.GetNameOrDefault())

	// The metadata shows the op once it is done: the next round finds nothing
	// to do
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities(change.To.GetInternal(), "n0")}})
	change.Done(nil)
	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, time.Second, 10*time.Millisecond)
}

func TestSchedulerRunsARoundOnAChangeOfTheConfiguration(t *testing.T) {
	metadata := newFakeMetadata(t)
	s := start(t, metadata)
	require.Eventually(t, metadata.subscribed, 5*time.Second, time.Millisecond)

	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
	metadata.changeConfig(t)

	<-s.GetActions()
}

func TestSchedulerRunsARoundEveryInterval(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms"}
	s := start(t, metadata)

	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})

	<-s.GetActions()
}

func TestSchedulerKeepsRunningWhenTheMetadataCloses(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "1h"}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
	s := start(t, metadata)
	// The first round fails, so the next one waits the interval
	(<-s.GetActions()).Error(errors.New("not ready"))
	require.True(t, metadata.subscribed())

	require.NoError(t, metadata.configCache.Close())

	select {
	case ac := <-s.GetActions():
		assert.Equal(t, int64(1), ac.GetShard())
	case <-time.After(5 * time.Second):
		assert.Fail(t, "the scheduler stopped when the metadata closed")
	}
}

func TestSchedulerSkipsARoundOnAFailedRead(t *testing.T) {
	for name, fail := range map[string]func(*fakeMetadata){
		"policy":       func(m *fakeMetadata) { m.getConfigErr = errors.New("unavailable") },
		"data servers": func(m *fakeMetadata) { m.listDataServerErr = errors.New("unavailable") },
		"namespaces":   func(m *fakeMetadata) { m.listNamespaceErr = errors.New("unavailable") },
		"statuses":     func(m *fakeMetadata) { m.listNamespaceStatusErr = errors.New("unavailable") },
	} {
		t.Run(name, func(t *testing.T) {
			metadata := newFakeMetadata(t)
			fail(metadata)
			metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
			s := start(t, metadata)

			assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
		})
	}
}

func TestSchedulerWaitsForTheOpsOfARound(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms"}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
	s := start(t, metadata)
	change := <-s.GetActions()

	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	// A failed op is planned again in the next round
	change.Error(errors.New("not ready"))
	again := (<-s.GetActions()).(*action.ChangeEnsembleAction)
	assert.Equal(t, int64(1), again.Shard)
}

func TestSchedulerRunsTheNextRoundRightAwayAfterItsActionsSucceed(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "1h"}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
	s := start(t, metadata)
	change := (<-s.GetActions()).(*action.ChangeEnsembleAction)

	metadata.setShards("a", map[int64]*proto.ShardMetadata{
		1: {Ensemble: identities(change.To.GetInternal(), "n0")},
		2: {Ensemble: identities("r", "n0")},
	})
	change.Done(nil)

	select {
	case ac := <-s.GetActions():
		assert.Equal(t, int64(2), ac.GetShard())
	case <-time.After(5 * time.Second):
		assert.Fail(t, "the next round waits the interval")
	}
}

func TestSchedulerWaitsTheIntervalAfterAFailedAction(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "1h"}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r", "n0")}})
	s := start(t, metadata)

	(<-s.GetActions()).Error(errors.New("not ready"))

	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
}

func TestSchedulerHoldsTheSplitsDuringTheCooldownOfASplit(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms"}
	metadata.config.AutoSplit = &proto.AutoSplitConfig{Enabled: true, MaxShardSizeMb: 1, StabilizationPeriod: "0s",
		CooldownPeriod: "1h", CollectionInterval: "10ms"}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Status: proto.ShardStatusSteadyState,
		Ensemble: identities("n0", "n1", "n2"), Leader: identities("n0")[0],
		Int32HashRange: &proto.HashRange{Max: math.MaxUint32}}})
	s := New(t.Context(), metadata, running, &fakeProvider{stats: &proto.ShardStats{DbSizeBytes: 2 << 20}})
	t.Cleanup(func() { assert.NoError(t, s.Close()) })

	split := (<-s.GetActions()).(*action.SplitAction)
	assert.Equal(t, int64(1), split.GetShard())

	// The shard is still over its threshold, but the cooldown holds it
	split.Done(nil)
	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
}

func TestSchedulerLogsBlockedReplicas(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: {Ensemble: identities("r")}})
	s := start(t, metadata)

	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)
}

func TestSchedulerPlansAroundADataServerDown(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms"}
	// Two replicas to drain from r, while n1 is down: the plan moves them onto
	// the data servers that are running
	metadata.setShards("a", map[int64]*proto.ShardMetadata{
		1: {Ensemble: identities("r", "n0")},
		2: {Ensemble: identities("r", "n2")},
	})
	s := New(t.Context(), metadata, func(name string) (bool, time.Time) { return name != "n1", time.Time{} }, nil)
	t.Cleanup(func() { assert.NoError(t, s.Close()) })

	targets := map[int64]string{}
	for range 2 {
		select {
		case ac := <-s.GetActions():
			targets[ac.GetShard()] = ac.(*action.ChangeEnsembleAction).To.GetInternal()
		case <-time.After(5 * time.Second):
			require.Fail(t, "a data server down holds the plan")
		}
	}
	assert.Equal(t, map[int64]string{1: "n2", 2: "n0"}, targets)
}

// The leaders of a data server that failed don't go back to it as soon as it
// answers again, however uneven they are: only once it stayed up.
func TestSchedulerKeepsTheLeadersOffARecoveringDataServer(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms"}
	shards := make(map[int64]*proto.ShardMetadata)
	for id := range int64(6) {
		// n2 failed, and n0 and n1 lead its shards
		shards[id] = &proto.ShardMetadata{Ensemble: identities("n0", "n1", "n2"), Leader: identities("n0", "n1")[id%2],
			EnsembleCaughtUp: true}
	}
	metadata.setShards("a", shards)
	var since atomic.Value
	since.Store(time.Now())
	s := New(t.Context(), metadata, func(name string) (bool, time.Time) {
		if name == "n2" {
			return true, since.Load().(time.Time)
		}
		return true, time.Time{}
	}, nil)
	t.Cleanup(func() { assert.NoError(t, s.Close()) })

	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	since.Store(time.Now().Add(-collector.StableTime))
	election := (<-s.GetActions()).(*action.ElectionAction)
	assert.Equal(t, "n2", election.PreferredLeader)
}

// A transfer that failed isn't planned again in the next rounds, each of which
// would elect again: another shard moves its leader, and the shard only once
// the quarantine time passed. A transfer that elected another member failed.
func TestSchedulerQuarantinesAShardWhoseTransferFailed(t *testing.T) {
	for name, fail := range map[string]func(*action.ElectionAction){
		"an error":       func(ac *action.ElectionAction) { ac.Error(errors.New("no quorum")) },
		"another leader": func(ac *action.ElectionAction) { ac.Done("n0") },
	} {
		t.Run(name, func(t *testing.T) {
			metadata := newFakeMetadata(t)
			metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms", QuarantineTime: "1s"}
			shard := func() *proto.ShardMetadata {
				return &proto.ShardMetadata{Ensemble: identities("n0", "n1", "n2"), Leader: identities("n0")[0],
					EnsembleCaughtUp: true}
			}
			metadata.setShards("a", map[int64]*proto.ShardMetadata{1: shard(), 2: shard()})
			s := start(t, metadata)

			failed := time.Now()
			first := (<-s.GetActions()).(*action.ElectionAction)
			fail(first)
			second := (<-s.GetActions()).(*action.ElectionAction)
			fail(second)
			assert.ElementsMatch(t, []int64{1, 2}, []int64{first.GetShard(), second.GetShard()})

			assert.Equal(t, first.GetShard(), (<-s.GetActions()).GetShard())
			assert.GreaterOrEqual(t, time.Since(failed), time.Second)
		})
	}
}

// The leader of a shard stays while a member catches up after an action of the
// scheduler: the election of a transfer would stop the copy to it. The leader
// of one that no action touched moves, though its status says the same.
func TestSchedulerKeepsTheLeaderWhileAMemberCatchesUp(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms", QuarantineTime: "10ms"}
	shard := func(caughtUp bool) *proto.ShardMetadata {
		return &proto.ShardMetadata{Ensemble: identities("n0", "n1", "n2"), Leader: identities("n0")[0],
			EnsembleCaughtUp: caughtUp}
	}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: shard(false), 2: shard(false)})
	s := start(t, metadata)
	// Each one is elected once, and elects its leader again
	elected := make([]int64, 0, 2)
	for range 2 {
		election := (<-s.GetActions()).(*action.ElectionAction)
		election.Done("n0")
		elected = append(elected, election.GetShard())
	}
	assert.ElementsMatch(t, []int64{1, 2}, elected)
	assert.Never(t, func() bool { return len(s.GetActions()) > 0 }, 200*time.Millisecond, 10*time.Millisecond)

	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: shard(true), 2: shard(true)})
	assert.IsType(t, &action.ElectionAction{}, <-s.GetActions())
}

// A transfer that is never sent runs no election, so its shard moves its leader
// in a later round: it isn't quarantined, and waits for no member to catch up,
// which a child of a split only reports after its first election.
func TestSchedulerRetriesATransferThatWasNotSent(t *testing.T) {
	metadata := newFakeMetadata(t)
	metadata.config.LoadBalancer = &proto.LoadBalancer{ScheduleInterval: "10ms", QuarantineTime: "1h"}
	shard := func() *proto.ShardMetadata {
		return &proto.ShardMetadata{Ensemble: identities("n0", "n1", "n2"), Leader: identities("n0")[0]}
	}
	metadata.setShards("a", map[int64]*proto.ShardMetadata{1: shard(), 2: shard()})
	// n0 runs in the first snapshot, and is down when its action is checked
	var checks atomic.Int32
	s := New(t.Context(), metadata, func(name string) (bool, time.Time) {
		return name != "n0" || checks.Add(1) != 2, time.Time{}
	}, nil)
	t.Cleanup(func() { assert.NoError(t, s.Close()) })

	elected := make([]int64, 0, 2)
	for range 2 {
		select {
		case ac := <-s.GetActions():
			ac.(*action.ElectionAction).Done("n0")
			elected = append(elected, ac.GetShard())
		case <-time.After(5 * time.Second):
			require.Fail(t, "a shard doesn't move its leader", "elected only %v", elected)
		}
	}
	assert.ElementsMatch(t, []int64{1, 2}, elected)
}

func start(t *testing.T, metadata *fakeMetadata) Scheduler {
	t.Helper()
	s := New(t.Context(), metadata, running, nil)
	t.Cleanup(func() { assert.NoError(t, s.Close()) })
	return s
}

// running reports every data server running, since it joined.
func running(string) (bool, time.Time) {
	return true, time.Time{}
}

func identities(names ...string) []*proto.DataServerIdentity {
	ids := make([]*proto.DataServerIdentity, 0, len(names))
	for _, name := range names {
		ids = append(ids, &proto.DataServerIdentity{Internal: name})
	}
	return ids
}

// fakeMetadata serves the reads of the scheduler, and notifies the changes of
// the configuration; the other methods of the interface panic.
type fakeMetadata struct {
	coordmetadata.Metadata

	mu            sync.Mutex
	config        *proto.ClusterConfiguration
	dataServers   map[string]*proto.DataServer
	namespaces    map[string]*proto.Namespace
	shards        map[string]map[int64]*proto.ShardMetadata
	subscriptions int
	configCache   *cache.Cache[provider.Versioned[*proto.ClusterConfiguration]]

	getConfigErr           error
	listDataServerErr      error
	listNamespaceErr       error
	listNamespaceStatusErr error
}

// newFakeMetadata has the data servers n0 to n2 in its configuration.
func newFakeMetadata(t *testing.T) *fakeMetadata {
	t.Helper()
	m := &fakeMetadata{config: &proto.ClusterConfiguration{}, dataServers: make(map[string]*proto.DataServer),
		namespaces: make(map[string]*proto.Namespace), shards: make(map[string]map[int64]*proto.ShardMetadata)}
	for _, id := range identities("n0", "n1", "n2") {
		m.dataServers[id.GetInternal()] = &proto.DataServer{Identity: id}
	}
	m.configCache = cache.New(t.Context(),
		func(context.Context) (*provider.Versioned[*proto.ClusterConfiguration], error) {
			m.mu.Lock()
			defer m.mu.Unlock()
			return &provider.Versioned[*proto.ClusterConfiguration]{Value: m.config}, nil
		}, nil)
	t.Cleanup(func() { _ = m.configCache.Close() })
	return m
}

func (m *fakeMetadata) setShards(namespace string, shards map[int64]*proto.ShardMetadata) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shards[namespace] = shards
}

func (m *fakeMetadata) changeConfig(t *testing.T) {
	t.Helper()
	require.NoError(t, m.configCache.Reload())
}

func (m *fakeMetadata) subscribed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.subscriptions > 0
}

func (m *fakeMetadata) SubscribeConfig() *cache.Subscription[provider.Versioned[*proto.ClusterConfiguration]] {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscriptions++
	return m.configCache.Subscribe()
}

func (m *fakeMetadata) GetConfig() (commonobject.Borrowed[*proto.ClusterConfiguration], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return commonobject.Borrow(m.config), m.getConfigErr
}

func (m *fakeMetadata) ListDataServer() (map[string]commonobject.Borrowed[*proto.DataServer], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make(map[string]commonobject.Borrowed[*proto.DataServer], len(m.dataServers))
	for name, dataServer := range m.dataServers {
		result[name] = commonobject.Borrow(dataServer)
	}
	return result, m.listDataServerErr
}

func (*fakeMetadata) ListDataServerStatus() (map[string]commonobject.Borrowed[*proto.DataServerStatus], error) {
	return map[string]commonobject.Borrowed[*proto.DataServerStatus]{}, nil
}

func (m *fakeMetadata) ListNamespace() (map[string]commonobject.Borrowed[*proto.Namespace], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make(map[string]commonobject.Borrowed[*proto.Namespace], len(m.namespaces))
	for name, namespace := range m.namespaces {
		result[name] = commonobject.Borrow(namespace)
	}
	return result, m.listNamespaceErr
}

func (m *fakeMetadata) ListNamespaceStatus() (map[string]commonobject.Borrowed[*proto.NamespaceStatus], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make(map[string]commonobject.Borrowed[*proto.NamespaceStatus], len(m.shards))
	for name, shards := range m.shards {
		result[name] = commonobject.Borrow(&proto.NamespaceStatus{Shards: shards})
	}
	return result, m.listNamespaceStatusErr
}

// fakeProvider answers GetStatus with stats for every shard; the other methods
// of the interface panic.
type fakeProvider struct {
	rpc.ControllerRPCProvider

	stats *proto.ShardStats
}

func (p *fakeProvider) GetStatus(context.Context, *proto.DataServerIdentity,
	*proto.GetStatusRequest) (*proto.GetStatusResponse, error) {
	return &proto.GetStatusResponse{ShardStats: p.stats}, nil
}
