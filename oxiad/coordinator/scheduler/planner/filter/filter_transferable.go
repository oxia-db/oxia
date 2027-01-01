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

package filter

import (
	"fmt"

	"github.com/oxia-db/oxia/oxiad/common/errs"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/model"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/model/stats"
)

// Transferable rejects the transfer of a leader that would likely fail. A
// transfer is an election, which only elects a member that has every entry of
// the leader, and which stops the copy to a member that doesn't: the copy then
// starts over. So the leader stays until every member has caught up. It also
// stays for a while after a transfer failed, or each round would elect again.
type Transferable struct{}

func (Transferable) GetName() string {
	return "transferable"
}

func (Transferable) Filter(s *stats.ClusterStats, op model.Candidate) error {
	if op.Kind != model.TransferLeader {
		return nil
	}
	switch _, shard := op.GetShard(s); {
	case shard.CatchingUp:
		return fmt.Errorf("%w: a member of shard %d is catching up", errs.ErrFailedPrecondition, op.Shard)
	case shard.Quarantined:
		return fmt.Errorf("%w: the last transfer of shard %d failed", errs.ErrFailedPrecondition, op.Shard)
	default:
		return nil
	}
}
