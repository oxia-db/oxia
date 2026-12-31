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

package stats

type ShardStats struct {
	Ensemble  []string
	Leader    string
	Changing  bool
	Splitting bool
	// CatchingUp is set from an election until every member of the ensemble has
	// the entries of the leader: one can still be copying them.
	CatchingUp bool
	// Quarantined is set for a while after a transfer of the leader failed.
	Quarantined bool
	Splittable  bool
	Overshoot   float64
}
