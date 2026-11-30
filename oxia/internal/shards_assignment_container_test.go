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
	"testing"

	"github.com/stretchr/testify/assert"
)

// nextRound returns the addresses of one round of nextBootstrapAddress, and fails if the round doesn't end after limit.
func nextRound(t *testing.T, c *shardsAssignmentContainer, limit int) []string {
	t.Helper()
	var round []string
	for range limit {
		address, roundDone := c.nextBootstrapAddress()
		round = append(round, address)
		if roundDone {
			return round
		}
	}
	assert.FailNow(t, "the round did not end", "addresses %v", round)
	return nil
}

// Before the first assignments, the client knows no other server: every round is the service address alone.
func TestShardsAssignmentContainerBootstrapsFromTheServiceAddress(t *testing.T) {
	c := newShardsAssignmentContainer("service:6648")
	for range 3 {
		assert.Equal(t, []string{"service:6648"}, nextRound(t, c, 1))
	}
}

// A round asks the service address, then each leader of the last assignments once.
func TestShardsAssignmentContainerRoundAsksTheServiceThenTheLeaders(t *testing.T) {
	c := newShardsAssignmentContainer("service:6648")
	c.apply([]Shard{
		{Id: 0, Leader: "leader-1:6648", HashRange: hashRange(0, 9)},
		{Id: 1, Leader: "leader-2:6648", HashRange: hashRange(10, 19)},
		{Id: 2, Leader: "leader-1:6648", HashRange: hashRange(20, 29)},
		// Neither the service address nor a missing leader is asked twice
		{Id: 3, Leader: "service:6648", HashRange: hashRange(30, 39)},
		{Id: 4, HashRange: hashRange(40, 49)},
	}, slog.Default())

	for range 2 {
		round := nextRound(t, c, 10)
		assert.Equal(t, "service:6648", round[0])
		assert.ElementsMatch(t, []string{"leader-1:6648", "leader-2:6648"}, round[1:])
	}
}

// New assignments restart the round from the service address, with the leaders they name.
func TestShardsAssignmentContainerApplyRestartsTheRound(t *testing.T) {
	c := newShardsAssignmentContainer("service:6648")
	c.apply([]Shard{{Id: 0, Leader: "leader-1:6648", HashRange: hashRange(0, 99)}}, slog.Default())
	address, roundDone := c.nextBootstrapAddress()
	assert.Equal(t, "service:6648", address)
	assert.False(t, roundDone)

	c.apply([]Shard{{Id: 0, Leader: "leader-2:6648", HashRange: hashRange(0, 99)}}, slog.Default())
	assert.Equal(t, []string{"service:6648", "leader-2:6648"}, nextRound(t, c, 10))
}

// The clients don't all ask the same leader first when the service address fails.
func TestShardsAssignmentContainerShufflesTheLeaders(t *testing.T) {
	shards := []Shard{
		{Id: 0, Leader: "leader-1:6648", HashRange: hashRange(0, 9)},
		{Id: 1, Leader: "leader-2:6648", HashRange: hashRange(10, 19)},
		{Id: 2, Leader: "leader-3:6648", HashRange: hashRange(20, 29)},
	}
	first := map[string]struct{}{}
	for range 100 {
		c := newShardsAssignmentContainer("service:6648")
		c.apply(shards, slog.Default())
		first[nextRound(t, c, 10)[1]] = struct{}{}
	}
	assert.Len(t, first, 3)
}

// A shard split removes the shard it replaces, records the new shards as its successors, and returns them.
func TestShardsAssignmentContainerApplyRecordsTheSuccessors(t *testing.T) {
	c := newShardsAssignmentContainer("service:6648")
	assert.Nil(t, c.apply([]Shard{
		{Id: 0, Leader: "leader-1:6648", HashRange: hashRange(0, 99)},
		{Id: 1, Leader: "leader-1:6648", HashRange: hashRange(100, 199)},
	}, slog.Default()))

	replaced := c.apply([]Shard{
		{Id: 2, Leader: "leader-2:6648", HashRange: hashRange(0, 49)},
		{Id: 3, Leader: "leader-3:6648", HashRange: hashRange(50, 99)},
	}, slog.Default())
	assert.ElementsMatch(t, []int64{2, 3}, replaced[0])
	assert.ElementsMatch(t, []int64{1, 2, 3}, c.ids())
	assert.False(t, c.exists(0))
	successors, ok := c.successorsOf(0)
	assert.True(t, ok)
	assert.Len(t, successors, 2)
	_, ok = c.successorsOf(1)
	assert.False(t, ok)

	assert.Equal(t, "leader-2:6648", c.leader(2))
	assert.Equal(t, "service:6648", c.leader(0))
	assert.ElementsMatch(t, []string{"leader-1:6648", "leader-2:6648", "leader-3:6648"}, nextRound(t, c, 10)[1:])
}
