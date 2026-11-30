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
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
)

type shardsAssignmentContainer struct {
	logger         *slog.Logger
	serviceAddress string
	shards         map[int64]Shard
	successors     map[int64][]Shard

	assignmentsAddresses []string
	nextAssignmentsIndex int
}

func newShardsAssignmentContainer(logger *slog.Logger, serviceAddress string) *shardsAssignmentContainer {
	return &shardsAssignmentContainer{
		logger:               logger,
		serviceAddress:       serviceAddress,
		shards:               make(map[int64]Shard),
		successors:           make(map[int64][]Shard),
		assignmentsAddresses: []string{serviceAddress},
	}
}

func (c *shardsAssignmentContainer) apply(updates []Shard) map[int64][]int64 {
	var removed []Shard
	for _, update := range updates {
		if _, ok := c.shards[update.Id]; !ok {
			for shardId, existing := range c.shards {
				if IsOverlap(update.HashRange, existing.HashRange) {
					c.logger.Info(
						"Deleting shard as it overlaps",
						slog.Any("Existing", existing),
						slog.Any("Update", update),
					)
					delete(c.shards, shardId)
					removed = append(removed, existing)
				}
			}
		}
		c.shards[update.Id] = update
	}

	c.resetAssignmentsAddresses()

	if len(removed) == 0 {
		return nil
	}
	return c.recordSuccessors(removed)
}

func (c *shardsAssignmentContainer) recordSuccessors(removed []Shard) map[int64][]int64 {
	replaced := make(map[int64][]int64, len(removed))
	for _, removedShard := range removed {
		var successors []Shard
		var ids []int64
		for _, shard := range c.shards {
			if IsOverlap(shard.HashRange, removedShard.HashRange) {
				successors = append(successors, shard)
				ids = append(ids, shard.Id)
			}
		}
		c.successors[removedShard.Id] = successors
		replaced[removedShard.Id] = ids
	}
	return replaced
}

func (c *shardsAssignmentContainer) resetAssignmentsAddresses() {
	leaders := map[string]struct{}{}
	for _, shard := range c.shards {
		if shard.Leader != "" && shard.Leader != c.serviceAddress {
			leaders[shard.Leader] = struct{}{}
		}
	}
	shuffled := slices.Collect(maps.Keys(leaders))
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] }) //nolint:gosec

	c.assignmentsAddresses = append([]string{c.serviceAddress}, shuffled...)
	c.nextAssignmentsIndex = 0
}

func (c *shardsAssignmentContainer) nextAssignmentsAddress() string {
	address := c.assignmentsAddresses[c.nextAssignmentsIndex]
	c.nextAssignmentsIndex = (c.nextAssignmentsIndex + 1) % len(c.assignmentsAddresses)
	return address
}

func (c *shardsAssignmentContainer) get(predicate func(Shard) bool) (Shard, bool) {
	for _, shard := range c.shards {
		if predicate(shard) {
			return shard, true
		}
	}
	return Shard{}, false
}

func (c *shardsAssignmentContainer) ids() []int64 {
	return slices.Collect(maps.Keys(c.shards))
}

func (c *shardsAssignmentContainer) GetLeader(shardId int64) string {
	if shard, ok := c.shards[shardId]; ok {
		return shard.Leader
	}
	return c.serviceAddress
}

func (c *shardsAssignmentContainer) exists(shardId int64) bool {
	_, ok := c.shards[shardId]
	return ok
}

func (c *shardsAssignmentContainer) successorsOf(shardId int64) ([]Shard, bool) {
	successors, ok := c.successors[shardId]
	return successors, ok
}

func IsOverlap(a HashRange, b HashRange) bool {
	return a.MinInclusive <= b.MaxInclusive && a.MaxInclusive >= b.MinInclusive
}
