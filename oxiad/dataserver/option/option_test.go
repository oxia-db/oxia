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

package option

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWALOptionsIsSyncEnabled(t *testing.T) {
	// Unset, the WAL syncs its writes
	assert.True(t, (&WALOptions{}).IsSyncEnabled())

	disabled := false
	assert.False(t, (&WALOptions{Sync: &disabled}).IsSyncEnabled())

	enabled := true
	assert.True(t, (&WALOptions{Sync: &enabled}).IsSyncEnabled())
}

func TestWALOptionsCacheSizeMB(t *testing.T) {
	// Unset, it is the default; the Go data server accepts it, and ignores it
	options := WALOptions{}
	options.WithDefault()
	assert.Equal(t, DefaultWALCacheSizeMB, options.CacheSizeMB)
	assert.NoError(t, options.Validate())

	options = WALOptions{CacheSizeMB: 64}
	options.WithDefault()
	assert.Equal(t, int64(64), options.CacheSizeMB)
	assert.NoError(t, options.Validate())

	assert.Error(t, (&WALOptions{CacheSizeMB: -1}).Validate())
}

func TestFeatureFlagsOptionsIsAuthorityValidationEnabled(t *testing.T) {
	// Unset, the authority is validated
	assert.True(t, (&FeatureFlagsOptions{}).IsAuthorityValidationEnabled())

	disabled := false
	assert.False(t, (&FeatureFlagsOptions{AuthorityValidation: &disabled}).IsAuthorityValidationEnabled())

	enabled := true
	assert.True(t, (&FeatureFlagsOptions{AuthorityValidation: &enabled}).IsAuthorityValidationEnabled())
}

func TestStorageOptionsRejectsSameWalAndDataDir(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	require.NoError(t, os.Symlink(dir, link))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "wal"), 0755))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "db"), 0755))
	// Symlinks to directories that do not exist yet
	require.NoError(t, os.Symlink("new-db", filepath.Join(dir, "new-wal")))
	require.NoError(t, os.Symlink("other", filepath.Join(dir, "other-wal")))

	for _, tt := range []struct {
		name    string
		walDir  string
		dataDir string
		same    bool
	}{
		{name: "same path", walDir: dir, dataDir: dir, same: true},
		{name: "same path spelled differently", walDir: dir + "/./", dataDir: dir, same: true},
		{name: "relative and absolute path", walDir: ".", dataDir: dir, same: true},
		{name: "symlink to the data dir", walDir: link, dataDir: dir, same: true},
		{name: "symlink to the data dir before it is created", walDir: filepath.Join(dir, "new-wal"),
			dataDir: filepath.Join(dir, "new-db"), same: true},
		{name: "symlink to another dir before it is created", walDir: filepath.Join(dir, "other-wal"),
			dataDir: filepath.Join(dir, "new-db")},
		{name: "different dirs", walDir: filepath.Join(dir, "wal"), dataDir: filepath.Join(dir, "db")},
		{name: "wal dir inside the data dir", walDir: filepath.Join(dir, "wal"), dataDir: dir},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(dir)
			options := StorageOptions{}
			options.WithDefault()
			options.WAL.Dir = tt.walDir
			options.Database.Dir = tt.dataDir

			err := options.Validate()
			if tt.same {
				assert.ErrorContains(t, err, "are the same directory")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestStorageOptionsValidateUnresolvableDir(t *testing.T) {
	dir := t.TempDir()
	cwd := filepath.Join(dir, "unsearchable")
	require.NoError(t, os.Mkdir(cwd, 0755))
	t.Chdir(cwd)
	require.NoError(t, os.Chmod(cwd, 0))
	t.Cleanup(func() { require.NoError(t, os.Chmod(cwd, 0755)) })

	for _, tt := range []struct {
		name    string
		walDir  string
		dataDir string
	}{
		{name: "relative wal dir", walDir: "wal", dataDir: dir},
		{name: "relative data dir", walDir: dir, dataDir: "db"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			options := StorageOptions{}
			options.WithDefault()
			options.WAL.Dir = tt.walDir
			options.Database.Dir = tt.dataDir

			assert.ErrorIs(t, options.Validate(), os.ErrPermission)
		})
	}
}
