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

//nolint:revive // delete is a Go keyword, so this package keeps the command suffix.
package deletecmd

import (
	"strings"

	"github.com/spf13/cobra"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia/cmd/admin/commons"
	namespacecli "github.com/oxia-db/oxia/cmd/admin/namespace/cli"
	"github.com/oxia-db/oxia/common/validation"
)

var Cmd = &cobra.Command{
	Use:          "delete <namespace>",
	Short:        "Delete a namespace",
	Long:         `Delete a namespace`,
	Args:         cobra.ExactArgs(1),
	RunE:         exec,
	SilenceUsage: true,
}

func exec(cmd *cobra.Command, args []string) error {
	outputFormat, err := cmd.Flags().GetString("output")
	if err != nil {
		return err
	}
	if err := commons.ValidateOutputFormat(outputFormat); err != nil {
		return err
	}

	name := strings.TrimSpace(args[0])
	if err := validation.ValidateNamespace(name); err != nil {
		return err
	}

	client, err := commons.AdminConfig.NewAdminClient()
	if err != nil {
		return err
	}
	defer func(client oxia.AdminClient) {
		_ = client.Close()
	}(client)

	deleted, err := client.DeleteNamespace(cmd.Context(), name)
	if err != nil {
		return err
	}

	return namespacecli.WriteNamespace(cmd.OutOrStdout(), outputFormat, deleted)
}
