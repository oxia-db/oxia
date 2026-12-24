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

package standalone

import (
	"fmt"
	"io"
	"time"

	"github.com/spf13/cobra"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/proto"
	oxiadcommonoption "github.com/oxia-db/oxia/oxiad/common/option"

	"github.com/oxia-db/oxia/oxiad/dataserver/database/kvstore"

	"github.com/oxia-db/oxia/cmd/common/banner"
	"github.com/oxia-db/oxia/cmd/common/version"
	"github.com/oxia-db/oxia/common/process"
	"github.com/oxia-db/oxia/oxiad/dataserver"
	dataserveroption "github.com/oxia-db/oxia/oxiad/dataserver/option"
)

var (
	conf = dataserver.StandaloneConfig{}

	Cmd = &cobra.Command{
		Use:   "standalone",
		Short: "Start a single-process Oxia service",
		Long: `Start Oxia as a single process, which serves the clients without a coordinator.

Use it for development and tests: it doesn't replicate the data.`,
		Example: `  # Start a standalone service on localhost:6648
  oxia standalone

  # Start a standalone service with 4 shards, and its data under /var/lib/oxia
  oxia standalone --shards 4 --data-dir /var/lib/oxia/db --wal-dir /var/lib/oxia/wal`,
		Args: cobra.NoArgs,
		RunE: exec,
	}
)

func init() {
	dataServerOptions := &conf.DataServerOptions
	keySorting := "hierarchical"
	Cmd.Flags().StringVarP(&dataServerOptions.Server.Public.BindAddress, "public-addr", "p", fmt.Sprintf("0.0.0.0:%d", constant.DefaultPublicPort), "Public service bind address")
	observability := &dataServerOptions.Observability
	Cmd.Flags().StringVarP(&observability.Metric.BindAddress, "metrics-addr", "m", fmt.Sprintf("0.0.0.0:%d", oxiadcommonoption.DefaultMetricsPort), "Metrics service bind address")

	Cmd.Flags().BoolVar(&conf.NotificationsEnabled, "notifications-enabled", true, "Whether notifications are enabled")
	Cmd.Flags().StringVar(&keySorting, "key-sorting", keySorting, `Key sorting. allowed: "hierarchical", "natural". Default: "hierarchical"`)
	_ = Cmd.RegisterFlagCompletionFunc("key-sorting", keySortingCompletion)

	Cmd.Flags().Uint32VarP(&conf.NumShards, "shards", "s", 1, "Number of shards")

	storageOptions := &dataServerOptions.Storage
	storageOptions.WAL.Sync = &constant.FlagTrue

	var walRetention = 1 * time.Hour
	var notificationRetention = 1 * time.Hour

	Cmd.Flags().StringVar(&storageOptions.WAL.Dir, "wal-dir", "./data/wal", "Directory for write-ahead-logs, different from --data-dir")
	Cmd.Flags().DurationVar(&walRetention, "wal-retention-time", 1*time.Hour, "Retention time for the entries in the write-ahead-log")
	Cmd.Flags().Int64Var(&storageOptions.WAL.CacheSizeMB, "wal-cache-size-mb", dataserveroption.DefaultWALCacheSizeMB,
		"Memory in MB that the write-ahead-logs cache their entries in (Rust data server only; ignored here)")
	Cmd.Flags().BoolVar(storageOptions.WAL.Sync, "wal-sync-data", true, "Whether to sync data in write-ahead-logs")

	Cmd.Flags().DurationVar(&notificationRetention, "notifications-retention-time", 1*time.Hour, "Retention time for the db notifications to clients")

	Cmd.Flags().StringVar(&storageOptions.Database.Dir, "data-dir", "./data/db", "Directory where to store data")
	Cmd.Flags().Int64Var(&storageOptions.Database.ReadCacheSizeMB, "db-cache-size-mb", kvstore.DefaultFactoryOptions.CacheSizeMB,
		"Max size of the shared DB cache")

	// Convert time.Duration to option.Duration after flag parsing
	Cmd.PreRunE = func(*cobra.Command, []string) error {
		storageOptions.WAL.Retention = oxiadcommonoption.Duration(walRetention)
		storageOptions.Notification.Retention = oxiadcommonoption.Duration(notificationRetention)
		keySortingType, err := proto.ParseKeySortingType(keySorting)
		if err != nil {
			return err
		}
		conf.KeySorting = keySortingType
		return nil
	}
}

func exec(cmd *cobra.Command, _ []string) error {
	version.RegisterMetric(version.Get(cmd.Root().Version))
	return process.RunProcess(cmd.Context(), "STANDALONE", func() (io.Closer, error) {
		options := &conf.DataServerOptions
		banner.Print(cmd.OutOrStdout(), cmd.Root().Version,
			banner.Field{Name: "Component", Value: "STANDALONE"},
			banner.Field{Name: "Public Endpoint", Value: options.Server.Public.BindAddress},
			banner.MetricsField(&options.Observability.Metric),
			banner.PprofField(),
			banner.Field{Name: "WAL Dir", Value: options.Storage.WAL.Dir},
			banner.Field{Name: "Data Dir", Value: options.Storage.Database.Dir})
		return dataserver.NewStandalone(conf)
	})
}

func keySortingCompletion(_ *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
	return []string{
		"hierarchical\tUse file-system like hierarchical sorting based on `/`",
		"natural\tUse natural, byte-wise sorting",
	}, cobra.ShellCompDirectiveDefault
}
