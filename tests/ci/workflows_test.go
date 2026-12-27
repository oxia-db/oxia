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

// Package ci checks the GitHub workflows of the repository.
package ci

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

type workflow struct {
	Jobs map[string]job
}

type job struct {
	If    string
	Steps []step
}

type step struct {
	Uses string
	With map[string]string
}

// A pull request restores its own caches and those of its base branch. A copy
// that it saves is of no use to the others, and a cache that no push to main
// saves is missing from the first run of each.
func TestWorkflowsSaveRustCachesOnMainOnly(t *testing.T) {
	for _, file := range []string{"go.yaml", "rust.yaml"} {
		t.Run(file, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", file))
			require.NoError(t, err)
			var w workflow
			require.NoError(t, yaml.Unmarshal(data, &w))

			savedOnMain := map[string]bool{}
			restoredOnPullRequests := map[string]string{}
			for id, job := range w.Jobs {
				for _, step := range job.Steps {
					if !strings.HasPrefix(step.Uses, "Swatinem/rust-cache@") {
						continue
					}
					assert.Equal(t, "${{ github.event_name == 'push' }}", step.With["save-if"], "save-if of the job %s", id)

					// The action's key has the id of the job, unless it is given a shared-key
					key := step.With["shared-key"]
					if key == "" {
						key = step.With["key"] + "-" + id
					}
					if !strings.Contains(job.If, "github.event_name == 'pull_request'") {
						savedOnMain[key] = true
					}
					if !strings.Contains(job.If, "github.event_name == 'push'") {
						restoredOnPullRequests[id] = key
					}
				}
			}
			for id, key := range restoredOnPullRequests {
				assert.True(t, savedOnMain[key], "no push to main saves the cache %q, which the job %s restores", key, id)
			}
		})
	}
}
