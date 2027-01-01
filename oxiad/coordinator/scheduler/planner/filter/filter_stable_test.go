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
)

func TestStableName(t *testing.T) {
	assert.Equal(t, "stable", Stable{}.GetName())
}

func TestStableRejectsALeaderForARecoveringDataServer(t *testing.T) {
	s := newStats()
	transfer := model.Candidate{Kind: model.TransferLeader, Namespace: "a", Shard: 1, From: "n0", To: "n1"}
	assert.NoError(t, Stable{}.Filter(s, transfer))

	s.DataServers["n1"].Recovering = true
	assert.ErrorIs(t, Stable{}.Filter(s, transfer), errs.ErrUnavailable)
	assert.NoError(t, Stable{}.Filter(s, move("n0", "n1")), "it takes replicas")
	assert.NoError(t, Stable{}.Filter(s, split))

	s.DataServers["n1"].Recovering, s.DataServers["n0"].Recovering = false, true
	assert.NoError(t, Stable{}.Filter(s, transfer), "it gives leaders")
}
