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

package client

import (
	"fmt"

	"github.com/oxia-db/oxia/cmd/client/sequenceupdates"
	oxiacommon "github.com/oxia-db/oxia/common/constant"

	"github.com/spf13/cobra"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia/cmd/client/common"
	"github.com/oxia-db/oxia/cmd/client/del"
	"github.com/oxia-db/oxia/cmd/client/deleterange"
	"github.com/oxia-db/oxia/cmd/client/get"
	"github.com/oxia-db/oxia/cmd/client/list"
	"github.com/oxia-db/oxia/cmd/client/notifications"
	"github.com/oxia-db/oxia/cmd/client/put"
	"github.com/oxia-db/oxia/cmd/client/rangescan"
)

var (
	Cmd = &cobra.Command{
		Use:   "client",
		Short: "Read and write records",
		Long:  `Operations to get, create, delete, and modify key-value records in an oxia cluster`,
	}
)

func init() {
	defaultServiceAddress := fmt.Sprintf("localhost:%d", oxiacommon.DefaultPublicPort)
	Cmd.PersistentFlags().StringVarP(&common.Config.ServiceAddr, "service-address", "a", defaultServiceAddress, "Service address")
	Cmd.PersistentFlags().StringVarP(&common.Config.Namespace, "namespace", "n", oxia.DefaultNamespace, "The Oxia namespace to use")
	Cmd.PersistentFlags().DurationVar(&common.Config.RequestTimeout, "request-timeout", oxia.DefaultRequestTimeout, "Requests timeout")
	Cmd.PersistentFlags().StringVar(&common.Config.Auth.Token, "auth-token", "", "Bearer token for authenticated requests")
	Cmd.PersistentFlags().StringVar(&common.Config.Auth.TokenFile, "auth-token-file", "", "Path to bearer token file for authenticated requests")

	Cmd.AddCommand(put.Cmd)
	Cmd.AddCommand(del.Cmd)
	Cmd.AddCommand(get.Cmd)
	Cmd.AddCommand(list.Cmd)
	Cmd.AddCommand(rangescan.Cmd)
	Cmd.AddCommand(deleterange.Cmd)
	Cmd.AddCommand(notifications.Cmd)
	Cmd.AddCommand(sequenceupdates.Cmd)
}
