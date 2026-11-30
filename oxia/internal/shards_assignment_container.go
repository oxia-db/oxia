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

// shardsAssignmentContainer holds the shards of the last assignments that the client received, and the addresses to
// ask for the next ones. It is not safe for concurrent use: the shard manager guards it with its lock.
type shardsAssignmentContainer struct {
	serviceAddress string
	shards         map[int64]Shard
	// successors are the shards that replaced each shard removed from the map
	successors map[int64][]Shard

	// bootstrapAddresses are the addresses to ask for the assignments, in order: the service address, then the leaders
	// of the shards, shuffled so that the clients don't all ask the same server first
	bootstrapAddresses []string
	// nextBootstrap is the index in bootstrapAddresses of the next address to ask
	nextBootstrap int
}

func newShardsAssignmentContainer(serviceAddress string) *shardsAssignmentContainer {
	return &shardsAssignmentContainer{
		serviceAddress:     serviceAddress,
		shards:             make(map[int64]Shard),
		successors:         make(map[int64][]Shard),
		bootstrapAddresses: []string{serviceAddress},
	}
}

// apply merges the updated shards into the map. A new shard removes the shards whose hash range it overlaps, and the
// shards that replace each removed one are recorded as its successors. It returns them by removed shard, or nil if no
// shard was removed.
//
// It also restarts the bootstrap addresses from the service address, followed by the leaders of the new map.
func (c *shardsAssignmentContainer) apply(updates []Shard, logger *slog.Logger) map[int64][]int64 {
	var removed []Shard
	for _, update := range updates {
		if _, ok := c.shards[update.Id]; !ok {
			for shardId, existing := range c.shards {
				if overlap(update.HashRange, existing.HashRange) {
					logger.Info(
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

	c.resetBootstrapAddresses()

	if len(removed) == 0 {
		return nil
	}
	return c.recordSuccessors(removed)
}

// recordSuccessors records the shards that replaced each removed shard: the operations still pending on a removed
// shard are rerouted to them.
func (c *shardsAssignmentContainer) recordSuccessors(removed []Shard) map[int64][]int64 {
	replaced := make(map[int64][]int64, len(removed))
	for _, removedShard := range removed {
		var successors []Shard
		var ids []int64
		for _, shard := range c.shards {
			if overlap(shard.HashRange, removedShard.HashRange) {
				successors = append(successors, shard)
				ids = append(ids, shard.Id)
			}
		}
		c.successors[removedShard.Id] = successors
		replaced[removedShard.Id] = ids
	}
	return replaced
}

func (c *shardsAssignmentContainer) resetBootstrapAddresses() {
	leaders := map[string]struct{}{}
	for _, shard := range c.shards {
		if shard.Leader != "" && shard.Leader != c.serviceAddress {
			leaders[shard.Leader] = struct{}{}
		}
	}
	shuffled := slices.Collect(maps.Keys(leaders))
	// The order only spreads the load of the clients, it needs no secure randomness
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] }) //nolint:gosec

	c.bootstrapAddresses = append([]string{c.serviceAddress}, shuffled...)
	c.nextBootstrap = 0
}

// nextBootstrapAddress returns the next address to ask for the assignments: the service address first, then each
// leader of the last assignments. When the service routes to a data server that went away, or that lost the
// coordinator, the leaders that the client already knows can still answer.
//
// roundDone is true for the last address of the round: every address has been asked since the last assignments
// arrived or the last round ended, and the next call starts again from the service address.
func (c *shardsAssignmentContainer) nextBootstrapAddress() (address string, roundDone bool) {
	address = c.bootstrapAddresses[c.nextBootstrap]
	c.nextBootstrap++
	if c.nextBootstrap == len(c.bootstrapAddresses) {
		c.nextBootstrap = 0
		return address, true
	}
	return address, false
}

// get returns the shard that matches the predicate.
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

// leader returns the leader of the shard, or the service address if the shard is unknown.
func (c *shardsAssignmentContainer) leader(shardId int64) string {
	if shard, ok := c.shards[shardId]; ok {
		return shard.Leader
	}
	return c.serviceAddress
}

func (c *shardsAssignmentContainer) exists(shardId int64) bool {
	_, ok := c.shards[shardId]
	return ok
}

// successorsOf returns the shards that replaced a removed shard, or nil if it was never removed.
func (c *shardsAssignmentContainer) successorsOf(shardId int64) ([]Shard, bool) {
	successors, ok := c.successors[shardId]
	return successors, ok
}

func overlap(a HashRange, b HashRange) bool {
	return a.MinInclusive <= b.MaxInclusive && a.MaxInclusive >= b.MinInclusive
}
