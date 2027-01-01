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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/oxia-db/oxia/oxiad/common/errs"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/model"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/model/stats"
)

func TestTransferableName(t *testing.T) {
	assert.Equal(t, "transferable", Transferable{}.GetName())
}

func TestTransferableRejectsATransferThatWouldFail(t *testing.T) {
	transfer := model.Candidate{Kind: model.TransferLeader, Namespace: "a", Shard: 1, From: "n0", To: "n1"}
	assert.NoError(t, Transferable{}.Filter(newStats(), transfer))

	for name, set := range map[string]func(shard *stats.ShardStats){
		"catching up": func(shard *stats.ShardStats) { shard.CatchingUp = true },
		"quarantined": func(shard *stats.ShardStats) { shard.Quarantined = true },
	} {
		t.Run(name, func(t *testing.T) {
			s := newStats()
			set(s.GetShard(1))

			assert.ErrorIs(t, Transferable{}.Filter(s, transfer), errs.ErrFailedPrecondition)
			assert.NoError(t, Transferable{}.Filter(s, move("n0", "n2")), "its replicas still move")
			assert.NoError(t, Transferable{}.Filter(s, split))
		})
	}
}
