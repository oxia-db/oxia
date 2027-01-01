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

// Stable rejects the transfer of a leader to a data server that was down until
// recently. One that failed its health checks under load would get that load
// back with its leaders, fail again, and turn one failure into a loop of
// elections. It keeps the leaders that it has, and takes replicas: only the
// balance of the leaders waits.
type Stable struct{}

func (Stable) GetName() string {
	return "stable"
}

func (Stable) Filter(s *stats.ClusterStats, op model.Candidate) error {
	if op.Kind == model.TransferLeader && s.DataServers[op.To].Recovering {
		return fmt.Errorf("%w: data server %q was down until recently", errs.ErrUnavailable, op.To)
	}
	return nil
}
