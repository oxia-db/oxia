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

package internal

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia/common/concurrent"
	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/process"
	time2 "github.com/oxia-db/oxia/common/time"

	"github.com/oxia-db/oxia/common/proto"
)

type ShardManager interface {
	io.Closer
	Get(key string) int64
	GetAll() []int64
	Leader(shardId int64) string
	Exists(shardId int64) bool

	// GetSuccessors returns the shards that replaced a shard when it was
	// removed from the shard map, after a split. It returns nil if the shard
	// was never removed.
	GetSuccessors(shardId int64) []int64

	// GetSuccessor returns the shard that took over the key, among the ones
	// that replaced a shard removed from the shard map.
	GetSuccessor(shardId int64, key string) (int64, bool)

	// Changed returns a channel that is closed when the shard map changes.
	Changed() <-chan struct{}

	// KeySorting returns the order of the keys in the shards of the namespace,
	// or KEY_SORTING_UNKNOWN when the server does not report it.
	KeySorting() proto.KeySorting
}

// ShardsReplacedListener is invoked with the shards removed from the shard map
// and the shards that replaced each of them, while the shard map is locked:
// before any operation can be routed with the new shard map. It must not call
// the ShardManager.
type ShardsReplacedListener func(replaced map[int64][]int64)

type shardManagerImpl struct {
	sync.RWMutex
	updatedWg concurrent.WaitGroup

	shardStrategy ShardStrategy
	rpcProvider   RpcProvider
	namespace     string
	// assignments are the shards of the last assignments, and the addresses to ask for the next ones. Guarded by the
	// lock.
	assignments      *shardsAssignmentContainer
	keySorting       proto.KeySorting
	changed          chan struct{}
	initialized      bool
	onShardsReplaced ShardsReplacedListener
	ctx              context.Context
	cancel           context.CancelFunc
	logger           *slog.Logger
	requestTimeout   time.Duration
}

func NewShardManager(shardStrategy ShardStrategy, rpcProvider RpcProvider, serviceAddress string, namespace string,
	requestTimeout time.Duration, onShardsReplaced ShardsReplacedListener) (ShardManager, error) {
	sm := &shardManagerImpl{
		namespace:        namespace,
		shardStrategy:    shardStrategy,
		rpcProvider:      rpcProvider,
		assignments:      newShardsAssignmentContainer(serviceAddress),
		changed:          make(chan struct{}),
		onShardsReplaced: onShardsReplaced,
		requestTimeout:   requestTimeout,
		logger: slog.With(
			slog.String("component", "shardManager"),
		),
	}

	sm.updatedWg = concurrent.NewWaitGroup(1)
	sm.ctx, sm.cancel = context.WithCancel(context.Background())

	if err := sm.start(); err != nil {
		_ = sm.Close()
		return nil, errors.Wrap(err, "oxia: failed to retrieve the initial list of shard assignments")
	}

	return sm, nil
}

func (s *shardManagerImpl) Close() error {
	s.cancel()
	return nil
}

func (s *shardManagerImpl) start() error {
	s.Lock()

	go process.DoWithLabels(
		s.ctx,
		map[string]string{
			"oxia": "receive-shard-updates",
		},
		s.receiveWithRecovery,
	)

	ctx, cancel := context.WithTimeout(s.ctx, s.requestTimeout)
	defer cancel()

	s.Unlock()
	return s.updatedWg.Wait(ctx)
}

func (s *shardManagerImpl) Get(key string) int64 {
	s.RLock()
	defer s.RUnlock()

	if shard, ok := s.assignments.get(s.shardStrategy.Get(key)); ok {
		return shard.Id
	}
	panic("shard not found")
}

func (s *shardManagerImpl) GetAll() []int64 {
	s.RLock()
	defer s.RUnlock()

	return s.assignments.ids()
}

func (s *shardManagerImpl) Leader(shardId int64) string {
	s.RLock()
	defer s.RUnlock()

	return s.assignments.leader(shardId)
}

func (s *shardManagerImpl) Exists(shardId int64) bool {
	s.RLock()
	defer s.RUnlock()
	return s.assignments.exists(shardId)
}

func (s *shardManagerImpl) GetSuccessors(shardId int64) []int64 {
	s.RLock()
	defer s.RUnlock()

	successors, ok := s.assignments.successorsOf(shardId)
	if !ok {
		return nil
	}
	ids := make([]int64, len(successors))
	for i, shard := range successors {
		ids[i] = shard.Id
	}
	return ids
}

func (s *shardManagerImpl) GetSuccessor(shardId int64, key string) (int64, bool) {
	s.RLock()
	defer s.RUnlock()

	successors, _ := s.assignments.successorsOf(shardId)
	predicate := s.shardStrategy.Get(key)
	for _, shard := range successors {
		if predicate(shard) {
			return shard.Id, true
		}
	}
	return 0, false
}

func (s *shardManagerImpl) Changed() <-chan struct{} {
	s.RLock()
	defer s.RUnlock()
	return s.changed
}

func (s *shardManagerImpl) KeySorting() proto.KeySorting {
	s.RLock()
	defer s.RUnlock()
	return s.keySorting
}

func (s *shardManagerImpl) isClosed() bool {
	return s.ctx.Err() != nil
}

func (s *shardManagerImpl) receiveWithRecovery() {
	backOff := time2.NewBackOff(s.ctx)
	err := backoff.RetryNotify(
		func() error {
			// A round asks each bootstrap address in turn, without waiting in between: the service can keep routing to
			// a data server that went away, while the leaders of the last assignments can answer. The backoff applies
			// between the rounds that fail, and once a stream that delivered assignments breaks.
			for {
				address, roundDone := s.nextBootstrapAddress()
				received, err := s.receive(address, backOff)
				if s.isClosed() {
					s.logger.Debug(
						"Closed",
						slog.Any("error", err),
					)
					return nil
				}

				// These errors fail NewShardManager right away. Once the initial
				// assignments are received, there is no caller to report them to,
				// and they are retried like the others: they can be transient, e.g.
				// until the authentication token is renewed.
				code := status.Code(err)
				if !s.initialized && (errors.Is(err, constant.ErrNamespaceNotFound) ||
					code == codes.Unauthenticated || code == codes.PermissionDenied) {
					return backoff.Permanent(err)
				}
				if received || roundDone {
					return err
				}
				s.logger.Warn(
					"Failed receiving shard assignments, asking the next server",
					slog.String("address", address),
					slog.Any("error", err),
				)
			}
		},
		backOff,
		func(err error, duration time.Duration) {
			if status.Code(err) != codes.Canceled {
				s.logger.Warn(
					"Failed receiving shard assignments, retrying later",
					slog.Any("error", err),
					slog.Duration("retry-after", duration),
				)
			}
		},
	)
	// Closing the shard manager also interrupts the wait before a retry, which
	// is not a failure. The retries only return the context error once the
	// context is canceled, so this check cannot miss a Close that stopped them.
	if err != nil && !s.isClosed() {
		s.logger.Error(
			"Failed receiving shard assignments",
			slog.Any("error", err),
		)
		s.updatedWg.Fail(err)
	}
}

// receive asks the address for the assignments and applies them until the stream breaks. received reports whether the
// stream delivered any assignments.
func (s *shardManagerImpl) receive(address string, backOff backoff.BackOff) (received bool, err error) {
	request := proto.ShardAssignmentsRequest{Namespace: s.namespace}

	stream, err := s.rpcProvider.GetShardAssignments(s.ctx, address, &request)
	if err != nil {
		return false, err
	}

	for {
		response, err := stream.Recv()
		if err != nil {
			return received, err
		}

		assignments, ok := response.Namespaces[s.namespace]
		if !ok {
			return received, errors.New("namespace not found in shards assignments")
		}

		shards := make([]Shard, len(assignments.Assignments))
		for i, assignment := range assignments.Assignments {
			shard, err := toShard(assignment)
			if err != nil {
				return received, err
			}
			shards[i] = shard
		}
		s.Lock()
		s.keySorting = assignments.KeySorting
		s.Unlock()
		s.update(shards)
		received = true
		backOff.Reset()
	}
}

func (s *shardManagerImpl) nextBootstrapAddress() (string, bool) {
	s.Lock()
	defer s.Unlock()
	return s.assignments.nextBootstrapAddress()
}

func (s *shardManagerImpl) update(updates []Shard) {
	s.Lock()
	defer s.Unlock()

	// The listener runs under the lock, before any operation can be routed with the new shard map
	if replaced := s.assignments.apply(updates, s.logger); replaced != nil && s.onShardsReplaced != nil {
		s.onShardsReplaced(replaced)
	}

	close(s.changed)
	s.changed = make(chan struct{})
	s.initialized = true
	s.updatedWg.Done()
}
