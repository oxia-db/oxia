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
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/pkg/errors"
	"go.uber.org/multierr"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/security"
	"github.com/oxia-db/oxia/oxiad/common/option"
	"github.com/oxia-db/oxia/oxiad/common/rpc/auth"
)

type PublicServerOptions struct {
	BindAddress string              `yaml:"bindAddress" json:"bindAddress" jsonschema:"description=Bind address for the public API server,example=0.0.0.0:6648,format=hostname"`
	Auth        auth.Options        `yaml:"auth,omitempty" json:"auth,omitempty" jsonschema:"description=Authentication configuration for the public API"`
	TLS         security.TLSOptions `yaml:"tls,omitempty" json:"tls,omitempty" jsonschema:"description=TLS configuration for securing public API connections"`
}

func (pso *PublicServerOptions) WithDefault() {
	if pso.BindAddress == "" {
		pso.BindAddress = fmt.Sprintf("0.0.0.0:%d", constant.DefaultPublicPort)
	}
	pso.Auth.WithDefault()
	pso.TLS.WithDefault()
}

func (pso *PublicServerOptions) Validate() error {
	return multierr.Combine(
		pso.Auth.Validate(),
		pso.TLS.Validate(),
	)
}

type InternalServerOptions struct {
	BindAddress string              `yaml:"bindAddress" json:"bindAddress" jsonschema:"description=Bind address for internal server-to-server communication,example=0.0.0.0:6649,format=hostname"`
	Auth        auth.Options        `yaml:"auth,omitempty" json:"auth,omitempty" jsonschema:"description=Authentication configuration for internal server-to-server communication"`
	TLS         security.TLSOptions `yaml:"tls,omitempty" json:"tls,omitempty" jsonschema:"description=TLS configuration for securing internal cluster communication"`
}

func (iso *InternalServerOptions) WithDefault() {
	if iso.BindAddress == "" {
		iso.BindAddress = fmt.Sprintf("0.0.0.0:%d", constant.DefaultInternalPort)
	}
	iso.Auth.WithDefault()
	iso.TLS.WithDefault()
}

func (iso *InternalServerOptions) Validate() error {
	return multierr.Combine(
		iso.Auth.Validate(),
		iso.TLS.Validate(),
	)
}

type ServerOptions struct {
	Public   PublicServerOptions   `yaml:"public" json:"public" jsonschema:"description=Public server configuration for client-facing API endpoints"`
	Internal InternalServerOptions `yaml:"internal" json:"internal" jsonschema:"description=Internal server configuration for cluster communication"`
}

func (so *ServerOptions) WithDefault() {
	so.Public.WithDefault()
	so.Internal.WithDefault()
}

func (so *ServerOptions) Validate() error {
	return multierr.Combine(
		so.Public.Validate(),
		so.Internal.Validate(),
	)
}

type ReplicationOptions struct {
	TLS security.TLSOptions `yaml:"tls,omitempty" json:"tls,omitempty" jsonschema:"description=TLS configuration for securing replication traffic between data servers"`
}

func (ro *ReplicationOptions) WithDefault() {
	ro.TLS.WithDefault()
}

func (ro *ReplicationOptions) Validate() error {
	return ro.TLS.Validate()
}

// DefaultWALCacheSizeMB is the memory, in megabytes, that the WAL of the Rust
// data server caches its entries in by default.
const DefaultWALCacheSizeMB int64 = 256

type WALOptions struct {
	Dir       string          `yaml:"dir" json:"dir" jsonschema:"description=Directory path for storing WAL files,example=./data/wal"`
	Sync      *bool           `yaml:"sync,omitempty" json:"sync,omitempty" jsonschema:"description=Enable synchronous WAL writes for durability,default=true"`
	Retention option.Duration `yaml:"retention" json:"retention" jsonschema:"description=Duration to retain WAL entries before cleanup,example=1h,format=duration"`
	// CacheSizeMB is read by the Rust data server only, whose WAL caches its
	// entries in memory: the Go data server accepts it and ignores it, so that
	// one configuration file works for both.
	CacheSizeMB int64 `yaml:"cacheSizeMB,omitempty" json:"cacheSizeMB,omitempty" jsonschema:"description=Memory in megabytes that the WAL caches its entries in (Rust data server only; ignored by the Go data server),default=256,minimum=1"`
}

func (wo *WALOptions) IsSyncEnabled() bool {
	if wo.Sync == nil {
		return true
	}
	return *wo.Sync
}

func (wo *WALOptions) WithDefault() {
	if wo.Dir == "" {
		wo.Dir = "./data/wal"
	}
	if wo.Sync == nil {
		wo.Sync = &constant.FlagTrue
	}

	if wo.Retention == 0 {
		wo.Retention = option.Duration(time.Hour * 1)
	}
	if wo.CacheSizeMB == 0 {
		wo.CacheSizeMB = DefaultWALCacheSizeMB
	}
}

func (wo *WALOptions) Validate() error {
	if wo.CacheSizeMB < 0 {
		return errors.Errorf("wal cacheSizeMB must be positive, got %d", wo.CacheSizeMB)
	}
	return nil
}

type DatabaseOptions struct {
	Dir             string `yaml:"dir" json:"dir" jsonschema:"description=Directory path for storing database files,example=./data/db"`
	ReadCacheSizeMB int64  `yaml:"readCacheSizeMB,omitempty" json:"readCacheSizeMB,omitempty" jsonschema:"description=Size of read cache in megabytes for performance optimization,default=100,minimum=1"`
}

func (do *DatabaseOptions) WithDefault() {
	if do.Dir == "" {
		do.Dir = "./data/db"
	}
	if do.ReadCacheSizeMB == 0 {
		do.ReadCacheSizeMB = 100
	}
}
func (*DatabaseOptions) Validate() error {
	return nil
}

type NotificationOptions struct {
	Retention option.Duration `yaml:"retention" json:"retention" jsonschema:"description=Duration to retain notifications before cleanup,example=1h,format=duration"`
}

func (no *NotificationOptions) WithDefault() {
	if no.Retention == 0 {
		no.Retention = option.Duration(time.Hour * 1)
	}
}
func (*NotificationOptions) Validate() error {
	return nil
}

type StorageOptions struct {
	WAL          WALOptions          `yaml:"wal" json:"wal" jsonschema:"description=Write-Ahead Log configuration for durability and recovery"`
	Database     DatabaseOptions     `yaml:"database" json:"database" jsonschema:"description=Database storage configuration for persistent data"`
	Notification NotificationOptions `yaml:"notification" json:"notification" jsonschema:"description=Notification system configuration for change events"`
}

func (so *StorageOptions) WithDefault() {
	so.WAL.WithDefault()
	so.Database.WithDefault()
	so.Notification.WithDefault()
}

func (so *StorageOptions) Validate() error {
	return multierr.Combine(
		so.WAL.Validate(),
		so.Database.Validate(),
		so.Notification.Validate(),
		so.validateDirs(),
	)
}

// validateDirs rejects a WAL dir that is the database dir. The WAL and the
// database both keep each shard in <dir>/<namespace>/shard-<id>, and each of
// them manages that directory as its own: they would delete each other's files.
func (so *StorageOptions) validateDirs() error {
	walDir, err := resolveDir(so.WAL.Dir)
	if err != nil {
		return err
	}
	dbDir, err := resolveDir(so.Database.Dir)
	if err != nil {
		return err
	}
	same := walDir == dbDir
	if !same {
		// Different paths can still name the same directory, e.g. through a
		// symlink in a parent directory or on a case-insensitive file system
		walInfo, walErr := os.Stat(walDir)
		dbInfo, dbErr := os.Stat(dbDir)
		same = walErr == nil && dbErr == nil && os.SameFile(walInfo, dbInfo)
	}
	if same {
		return errors.Errorf("wal dir %q and data dir %q are the same directory, which the WAL and the database "+
			"cannot share: use another wal dir, and to keep the data of an existing node, move the WAL segment files "+
			"(*.txnx, *.idxx, *.txn, *.idx) of each <namespace>/shard-<id> directory into the same path under it",
			so.WAL.Dir, so.Database.Dir)
	}
	return nil
}

// resolveDir returns the absolute path of dir or, when dir is a symlink, of
// its target. The target might not exist yet, and still be the other
// directory once the data server creates it.
func resolveDir(dir string) (string, error) {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if target, err := os.Readlink(absDir); err == nil {
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(absDir), target)
		}
		return filepath.Clean(target), nil
	}
	// Not a symlink
	return absDir, nil
}

type ChecksumSchedulerOptions struct {
	Interval option.Duration `yaml:"interval,omitempty" json:"interval,omitempty" jsonschema:"description=Interval for periodic DB checksum recording. Set to 0s or a negative value to disable.,example=5m,format=duration"`
}

func (co *ChecksumSchedulerOptions) WithDefault() {
	if co.Interval == 0 {
		co.Interval = option.Duration(5 * time.Minute)
	}
}

func (*ChecksumSchedulerOptions) Validate() error {
	return nil
}

type SchedulerOptions struct {
	Checksum ChecksumSchedulerOptions `yaml:"checksum" json:"checksum" jsonschema:"description=Checksum scheduler configuration for periodic DB integrity checks"`
}

func (so *SchedulerOptions) WithDefault() {
	so.Checksum.WithDefault()
}

func (so *SchedulerOptions) Validate() error {
	return so.Checksum.Validate()
}

type FeatureFlagsOptions struct {
	AuthorityValidation *bool `yaml:"authorityValidation,omitempty" json:"authorityValidation,omitempty" jsonschema:"description=Enable public RPC authority validation against shard assignments,default=true"`
}

func (fo *FeatureFlagsOptions) IsAuthorityValidationEnabled() bool {
	if fo.AuthorityValidation == nil {
		return true
	}
	return *fo.AuthorityValidation
}

func (fo *FeatureFlagsOptions) WithDefault() {
	if fo.AuthorityValidation == nil {
		fo.AuthorityValidation = new(bool)
		*fo.AuthorityValidation = true
	}
}

func (*FeatureFlagsOptions) Validate() error {
	return nil
}

type Options struct {
	Server        ServerOptions               `yaml:"server" json:"server" jsonschema:"description=Server configuration for public and internal endpoints"`
	Replication   ReplicationOptions          `yaml:"replication,omitempty" json:"replication,omitempty" jsonschema:"description=Replication configuration for data consistency"`
	Storage       StorageOptions              `yaml:"storage" json:"storage" jsonschema:"description=Storage configuration for WAL, database, and notifications"`
	Scheduler     SchedulerOptions            `yaml:"scheduler" json:"scheduler" jsonschema:"description=Scheduler configuration for periodic tasks"`
	FeatureFlags  FeatureFlagsOptions         `yaml:"featureFlags,omitempty" json:"featureFlags,omitempty" jsonschema:"description=Feature flags for rollout-sensitive dataserver behavior"`
	Observability option.ObservabilityOptions `yaml:"observability" json:"observability" jsonschema:"description=Observability configuration for metrics and tracing"`
}

func (op *Options) WithDefault() {
	op.Server.WithDefault()
	op.Replication.WithDefault()
	op.Storage.WithDefault()
	op.Scheduler.WithDefault()
	op.FeatureFlags.WithDefault()
	op.Observability.WithDefault()
}

func (op *Options) Validate() error {
	return multierr.Combine(
		op.Server.Validate(),
		op.Replication.Validate(),
		op.Storage.Validate(),
		op.Scheduler.Validate(),
		op.FeatureFlags.Validate(),
		op.Observability.Validate(),
	)
}

func NewDefaultOptions() *Options {
	options := Options{}
	options.WithDefault()
	return &options
}
