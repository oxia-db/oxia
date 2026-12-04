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
	dataservercli "github.com/oxia-db/oxia/cmd/admin/dataserver/cli"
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

func Test_cmd_createDataServer(t *testing.T) {
	serverName := "server-1"
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	expected := &proto.DataServer{
		Identity: &proto.DataServerIdentity{
			Name:     &serverName,
			Public:   "public1",
			Internal: "internal1",
		},
		Metadata: &proto.DataServerMetadata{
			Labels: map[string]string{"rack": "rack-1"},
		},
	}

	commons.MockedAdminClient.On("Close").Return(nil)
	commons.MockedAdminClient.On("CreateDataServer", mock.MatchedBy(func(ds *proto.DataServer) bool {
		return ds.GetNameOrDefault() == serverName &&
			ds.GetIdentity().GetPublic() == "public1" &&
			ds.GetIdentity().GetInternal() == "internal1" &&
			ds.GetMetadata().GetLabels()["rack"] == "rack-1"
	})).Return(expected, nil)

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd.Flags())
	_ = cmd.MarkFlagRequired(dataservercli.PublicFlagName)
	_ = cmd.MarkFlagRequired(dataservercli.InternalFlagName)
	out, err := runCmd(cmd, serverName, "--public", "public1", "--internal", "internal1", "--label", "rack=rack-1", "-o", "json")

	assert.NoError(t, err)
	var dataServer proto.DataServer
	assert.NoError(t, json.Unmarshal([]byte(out), &dataServer))
	require.NotNil(t, dataServer.Identity)
	require.NotNil(t, dataServer.Identity.Name)
	assert.Equal(t, serverName, *dataServer.Identity.Name)
	assert.Equal(t, "public1", dataServer.Identity.GetPublic())
	assert.Equal(t, "internal1", dataServer.Identity.GetInternal())
	assert.Equal(t, map[string]string{"rack": "rack-1"}, dataServer.GetMetadata().GetLabels())
}

func Test_cmd_createDataServer_DefaultTable(t *testing.T) {
	serverName := "server-1"
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	commons.MockedAdminClient.On("Close").Return(nil)
	commons.MockedAdminClient.On("CreateDataServer", mock.Anything).Return(&proto.DataServer{
		Identity: &proto.DataServerIdentity{
			Name:     &serverName,
			Public:   "public1",
			Internal: "internal1",
		},
		Metadata: &proto.DataServerMetadata{
			Labels: map[string]string{"rack": "rack-1"},
		},
	}, nil)

	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd.Flags())
	_ = cmd.MarkFlagRequired(dataservercli.PublicFlagName)
	_ = cmd.MarkFlagRequired(dataservercli.InternalFlagName)
	out, err := runCmd(cmd, serverName, "--public", "public1", "--internal", "internal1")

	assert.NoError(t, err)
	assert.Contains(t, out, "NAME")
	assert.Contains(t, out, "PUBLIC")
	assert.Contains(t, out, "INTERNAL")
	assert.Contains(t, out, "LABELS")
	assert.Contains(t, out, "server-1")
	assert.Contains(t, out, "public1")
	assert.Contains(t, out, "internal1")
}

func Test_cmd_createDataServer_RejectsNameOutput(t *testing.T) {
	serverName := "server-1"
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
	fields.AddFlags(cmd.Flags())
	_ = cmd.MarkFlagRequired(dataservercli.PublicFlagName)
	_ = cmd.MarkFlagRequired(dataservercli.InternalFlagName)
	out, err := runCmd(cmd, serverName, "--public", "public1", "--internal", "internal1", "-o", "name")

	require.Error(t, err)
	assert.Contains(t, err.Error(), `unsupported output format "name"`)
	assert.Contains(t, out, `unsupported output format "name"`)
}

func Test_cmd_createDataServer_InvalidLabel(t *testing.T) {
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
	fields.AddFlags(cmd.Flags())
	_ = cmd.MarkFlagRequired(dataservercli.PublicFlagName)
	_ = cmd.MarkFlagRequired(dataservercli.InternalFlagName)
	out, err := runCmd(cmd, "server-1", "--public", "public1", "--internal", "internal1", "--label", "rack")

	assert.Error(t, err)
	assert.Contains(t, err.Error(), `invalid entry "rack", expected key=value`)
	assert.Contains(t, out, `invalid entry "rack", expected key=value`)
}

func Test_cmd_createDataServer_RejectsEmptyName(t *testing.T) {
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
	fields.AddFlags(cmd.Flags())
	_ = cmd.MarkFlagRequired(dataservercli.PublicFlagName)
	_ = cmd.MarkFlagRequired(dataservercli.InternalFlagName)
	out, err := runCmd(cmd, "   ", "--public", "public1", "--internal", "internal1")

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "data server name must not be empty")
	assert.Contains(t, out, "data server name must not be empty")
}

func TestExecRejectsMissingOutputFlag(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	cmd := newCreateCmd()
	cmd.SetOut(new(bytes.Buffer))
	cmd.SetErr(new(bytes.Buffer))
	cmd.SetArgs([]string{"server-1", "--public", "public1", "--internal", "internal1"})
	err := cmd.Execute()
	fields.Reset()

	require.ErrorContains(t, err, "flag accessed but not defined: output")
	commons.MockedAdminClient.AssertNotCalled(t, "CreateDataServer", mock.Anything)
}

func TestExecRejectsEmptyPublicAddress(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newCreateCmd(), "server-1", "--public", "  ", "--internal", "internal1")

	require.EqualError(t, err, "data server public address must not be empty")
	commons.MockedAdminClient.AssertNotCalled(t, "CreateDataServer", mock.Anything)
}

func TestExecRejectsEmptyInternalAddress(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newCreateCmd(), "server-1", "--public", "public1", "--internal", "  ")

	require.EqualError(t, err, "data server internal address must not be empty")
	commons.MockedAdminClient.AssertNotCalled(t, "CreateDataServer", mock.Anything)
}

func TestExecReturnsAdminClientError(t *testing.T) {
	commons.MockedAdminClient = nil
	commons.AdminConfig.Auth = clientauth.Config{Token: "token", TokenFile: "token-file"}
	t.Cleanup(func() { commons.AdminConfig.Auth = clientauth.Config{} })

	_, err := runCmd(newCreateCmd(), "server-1", "--public", "public1", "--internal", "internal1")

	require.ErrorIs(t, err, clientauth.ErrAuthTokenConflict)
}

func TestExecReturnsCreateError(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })
	commons.MockedAdminClient.On("Close").Return(nil)
	// Without a data server to return, the mock fails the call
	commons.MockedAdminClient.On("CreateDataServer", mock.Anything).Return(nil, nil)

	out, err := runCmd(newCreateCmd(), "server-1", "--public", "public1", "--internal", "internal1")

	require.EqualError(t, err, "failed to create data server")
	assert.Contains(t, out, "failed to create data server")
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
	fields.AddFlags(cmd.Flags())
	_ = cmd.MarkFlagRequired(dataservercli.PublicFlagName)
	_ = cmd.MarkFlagRequired(dataservercli.InternalFlagName)
	return cmd
}
