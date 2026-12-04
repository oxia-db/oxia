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

package create

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/oxia-db/oxia-client-go/proto"
	"github.com/oxia-db/oxia/cmd/admin/commons"
	namespacecli "github.com/oxia-db/oxia/cmd/admin/namespace/cli"
	"github.com/oxia-db/oxia/cmd/common/clientauth"
)

func runCmd(cmd *cobra.Command, args ...string) (string, error) {
	actual := new(bytes.Buffer)
	root := &cobra.Command{Use: "admin"}
	root.PersistentFlags().StringP("output", "o", "", "Output format. One of: json|yaml|table")
	root.AddCommand(cmd)
	root.SetOut(actual)
	root.SetErr(actual)
	root.SetArgs(append([]string{"create"}, args...))
	err := root.Execute()
	fields.Reset()
	return strings.TrimSpace(actual.String()), err
}

func Test_cmd_createNamespace(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	notificationsEnabled := false
	expected := &proto.Namespace{
		Name:                 "ns-1",
		InitialShardCount:    4,
		ReplicationFactor:    3,
		NotificationsEnabled: &notificationsEnabled,
		KeySorting:           "natural",
	}

	commons.MockedAdminClient.On("Close").Return(nil)
	commons.MockedAdminClient.On("CreateNamespace", mock.MatchedBy(func(namespace *proto.Namespace) bool {
		return namespace.GetName() == "ns-1" &&
			namespace.GetInitialShardCount() == 4 &&
			namespace.GetReplicationFactor() == 3 &&
			namespace.GetNotificationsEnabled() == notificationsEnabled &&
			namespace.GetKeySorting() == "natural" &&
			len(namespace.GetAntiAffinities()) == 0
	})).Return(expected, nil)

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd)
	_ = cmd.MarkFlagRequired(namespacecli.InitialShardsFlagName)
	_ = cmd.MarkFlagRequired(namespacecli.ReplicationFactorFlagName)
	out, err := runCmd(cmd, "ns-1", "--initial-shards", "4", "--replication-factor", "3",
		"--notifications=false", "--key-sorting", "natural", "-o", "json")

	require.NoError(t, err)
	var namespace proto.Namespace
	require.NoError(t, json.Unmarshal([]byte(out), &namespace))
	assert.Equal(t, "ns-1", namespace.GetName())
	assert.EqualValues(t, 4, namespace.GetInitialShardCount())
	assert.EqualValues(t, 3, namespace.GetReplicationFactor())
	assert.False(t, namespace.NotificationsEnabledOrDefault())
	assert.Equal(t, "natural", namespace.GetKeySorting())
	assert.Empty(t, namespace.GetAntiAffinities())
}

func Test_cmd_createNamespace_DefaultTable(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	commons.MockedAdminClient.On("Close").Return(nil)
	commons.MockedAdminClient.On("CreateNamespace", mock.Anything).Return(&proto.Namespace{
		Name:              "ns-1",
		InitialShardCount: 4,
		ReplicationFactor: 3,
		KeySorting:        "hierarchical",
	}, nil)

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd)
	_ = cmd.MarkFlagRequired(namespacecli.InitialShardsFlagName)
	_ = cmd.MarkFlagRequired(namespacecli.ReplicationFactorFlagName)
	out, err := runCmd(cmd, "ns-1", "--initial-shards", "4", "--replication-factor", "3")

	require.NoError(t, err)
	assert.Contains(t, out, "NAME")
	assert.Contains(t, out, "INITIAL_SHARDS")
	assert.Contains(t, out, "REPLICATION_FACTOR")
	assert.NotContains(t, out, "NOTIFICATIONS")
	assert.NotContains(t, out, "KEY_SORTING")
	assert.Contains(t, out, "ns-1")
	assert.Contains(t, out, "4")
	assert.Contains(t, out, "3")
}

func Test_cmd_createNamespace_RejectsNameOutput(t *testing.T) {
	commons.MockedAdminClient = nil
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd)
	_ = cmd.MarkFlagRequired(namespacecli.InitialShardsFlagName)
	_ = cmd.MarkFlagRequired(namespacecli.ReplicationFactorFlagName)
	out, err := runCmd(cmd, "ns-1", "--initial-shards", "4", "--replication-factor", "3", "-o", "name")

	require.Error(t, err)
	assert.Contains(t, err.Error(), `unsupported output format "name"`)
	assert.Contains(t, out, `unsupported output format "name"`)
}

func Test_cmd_createNamespace_RejectsInvalidName(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd)
	_ = cmd.MarkFlagRequired(namespacecli.InitialShardsFlagName)
	_ = cmd.MarkFlagRequired(namespacecli.ReplicationFactorFlagName)
	out, err := runCmd(cmd, "../ns", "--initial-shards", "4", "--replication-factor", "3")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid path traversal sequence")
	assert.Contains(t, out, "invalid path traversal sequence")
}

func Test_cmd_createNamespace_RejectsInvalidKeySorting(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd)
	_ = cmd.MarkFlagRequired(namespacecli.InitialShardsFlagName)
	_ = cmd.MarkFlagRequired(namespacecli.ReplicationFactorFlagName)
	out, err := runCmd(cmd, "ns-1", "--initial-shards", "4", "--replication-factor", "3", "--key-sorting", "unknown")

	require.Error(t, err)
	assert.Contains(t, err.Error(), `key sorting must be one of "natural" or "hierarchical"`)
	assert.Contains(t, out, `key sorting must be one of "natural" or "hierarchical"`)
}

func TestExecRejectsMissingOutputFlag(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	cmd := newCreateCmd()
	cmd.SetOut(new(bytes.Buffer))
	cmd.SetErr(new(bytes.Buffer))
	cmd.SetArgs([]string{"ns-1", "--initial-shards", "4", "--replication-factor", "3"})
	err := cmd.Execute()
	fields.Reset()

	require.ErrorContains(t, err, "flag accessed but not defined: output")
	commons.MockedAdminClient.AssertNotCalled(t, "CreateNamespace", mock.Anything)
}

func TestExecRejectsZeroInitialShards(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newCreateCmd(), "ns-1", "--initial-shards", "0", "--replication-factor", "3")

	require.EqualError(t, err, "namespace initial shard count must be greater than 0")
	commons.MockedAdminClient.AssertNotCalled(t, "CreateNamespace", mock.Anything)
}

func TestExecRejectsZeroReplicationFactor(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newCreateCmd(), "ns-1", "--initial-shards", "4", "--replication-factor", "0")

	require.EqualError(t, err, "namespace replication factor must be greater than 0")
	commons.MockedAdminClient.AssertNotCalled(t, "CreateNamespace", mock.Anything)
}

func TestExecRejectsUnparsableKeySorting(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newCreateCmd(), "ns-1", "--initial-shards", "4", "--replication-factor", "3",
		"--key-sorting", "random")

	require.EqualError(t, err, `must be one of "natural" or "hierarchical"`)
	commons.MockedAdminClient.AssertNotCalled(t, "CreateNamespace", mock.Anything)
}

func TestExecReturnsAdminClientError(t *testing.T) {
	commons.MockedAdminClient = nil
	commons.AdminConfig.Auth = clientauth.Config{Token: "token", TokenFile: "token-file"}
	t.Cleanup(func() { commons.AdminConfig.Auth = clientauth.Config{} })

	_, err := runCmd(newCreateCmd(), "ns-1", "--initial-shards", "4", "--replication-factor", "3")

	require.ErrorIs(t, err, clientauth.ErrAuthTokenConflict)
}

func TestExecReturnsCreateError(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })
	commons.MockedAdminClient.On("Close").Return(nil)
	// Without a namespace to return, the mock fails the call
	commons.MockedAdminClient.On("CreateNamespace", mock.Anything).Return(nil, nil)

	_, err := runCmd(newCreateCmd(), "ns-1", "--initial-shards", "4", "--replication-factor", "3")

	require.EqualError(t, err, "failed to create namespace")
	commons.MockedAdminClient.AssertExpectations(t)
}

func newCreateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd)
	_ = cmd.MarkFlagRequired(namespacecli.InitialShardsFlagName)
	_ = cmd.MarkFlagRequired(namespacecli.ReplicationFactorFlagName)
	return cmd
}
