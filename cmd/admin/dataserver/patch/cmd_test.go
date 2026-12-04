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

package patch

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
	"github.com/oxia-db/oxia/cmd/common/clientauth"
)

func runCmd(cmd *cobra.Command, args ...string) (string, error) {
	actual := new(bytes.Buffer)
	root := &cobra.Command{Use: "admin"}
	root.PersistentFlags().StringP("output", "o", "", "Output format. One of: json|yaml|table")
	root.AddCommand(cmd)
	root.SetOut(actual)
	root.SetErr(actual)
	root.SetArgs(append([]string{"patch"}, args...))
	err := root.Execute()
	fields.Reset()
	return strings.TrimSpace(actual.String()), err
}

func Test_cmd_patchDataServer(t *testing.T) {
	serverName := "server-1"
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	commons.MockedAdminClient.On("Close").Return(nil)
	commons.MockedAdminClient.On("PatchDataServer", mock.MatchedBy(func(ds *proto.DataServer) bool {
		return ds.GetNameOrDefault() == serverName &&
			ds.GetIdentity().GetPublic() == "public2" &&
			ds.GetIdentity().GetInternal() == "" &&
			ds.GetMetadata().GetLabels()["rack"] == "rack-2"
	})).Return(&proto.DataServer{
		Identity: &proto.DataServerIdentity{
			Name:     &serverName,
			Public:   "public2",
			Internal: "internal1",
		},
		Metadata: &proto.DataServerMetadata{
			Labels: map[string]string{"rack": "rack-2"},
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

	out, err := runCmd(cmd, serverName, "--public", "public2", "--label", "rack=rack-2", "-o", "json")
	require.NoError(t, err)

	var dataServer proto.DataServer
	require.NoError(t, json.Unmarshal([]byte(out), &dataServer))
	require.NotNil(t, dataServer.Identity)
	require.NotNil(t, dataServer.Identity.Name)
	assert.Equal(t, serverName, *dataServer.Identity.Name)
	assert.Equal(t, "public2", dataServer.Identity.GetPublic())
	assert.Equal(t, "internal1", dataServer.Identity.GetInternal())
	assert.Equal(t, map[string]string{"rack": "rack-2"}, dataServer.GetMetadata().GetLabels())
}

func Test_cmd_patchDataServer_RejectsNoChanges(t *testing.T) {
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

	out, err := runCmd(cmd, "server-1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must specify at least one field to patch")
	assert.Contains(t, out, "must specify at least one field to patch")
}

func TestExecRejectsMissingOutputFlag(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	cmd := newPatchCmd()
	cmd.SetOut(new(bytes.Buffer))
	cmd.SetErr(new(bytes.Buffer))
	cmd.SetArgs([]string{"server-1", "--public", "public1"})
	err := cmd.Execute()
	fields.Reset()

	require.ErrorContains(t, err, "flag accessed but not defined: output")
	commons.MockedAdminClient.AssertNotCalled(t, "PatchDataServer", mock.Anything)
}

func TestExecRejectsUnsupportedOutput(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newPatchCmd(), "server-1", "--public", "public1", "-o", "xml")

	require.ErrorContains(t, err, `unsupported output format "xml"`)
	commons.MockedAdminClient.AssertNotCalled(t, "PatchDataServer", mock.Anything)
}

func TestExecRejectsEmptyName(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newPatchCmd(), "  ", "--public", "public1")

	require.EqualError(t, err, "data server name must not be empty")
	commons.MockedAdminClient.AssertNotCalled(t, "PatchDataServer", mock.Anything)
}

func TestExecRejectsEmptyPublicAddress(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newPatchCmd(), "server-1", "--public", "  ")

	require.EqualError(t, err, "data server public address must not be empty")
	commons.MockedAdminClient.AssertNotCalled(t, "PatchDataServer", mock.Anything)
}

func TestExecRejectsEmptyInternalAddress(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newPatchCmd(), "server-1", "--internal", "  ")

	require.EqualError(t, err, "data server internal address must not be empty")
	commons.MockedAdminClient.AssertNotCalled(t, "PatchDataServer", mock.Anything)
}

func TestExecRejectsInvalidLabel(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })

	_, err := runCmd(newPatchCmd(), "server-1", "--label", "rack")

	require.EqualError(t, err, `invalid entry "rack", expected key=value`)
	commons.MockedAdminClient.AssertNotCalled(t, "PatchDataServer", mock.Anything)
}

func TestExecPatchesInternalAddressOnly(t *testing.T) {
	serverName := "server-1"
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })
	commons.MockedAdminClient.On("Close").Return(nil)
	commons.MockedAdminClient.On("PatchDataServer", mock.MatchedBy(func(ds *proto.DataServer) bool {
		return ds.GetNameOrDefault() == serverName &&
			ds.GetIdentity().GetPublic() == "" &&
			ds.GetIdentity().GetInternal() == "internal2" &&
			ds.GetMetadata() == nil
	})).Return(&proto.DataServer{
		Identity: &proto.DataServerIdentity{Name: &serverName, Public: "public1", Internal: "internal2"},
	}, nil)

	out, err := runCmd(newPatchCmd(), serverName, "--internal", " internal2 ")

	require.NoError(t, err)
	assert.Contains(t, out, "internal2")
	commons.MockedAdminClient.AssertExpectations(t)
}

func TestExecReturnsAdminClientError(t *testing.T) {
	commons.MockedAdminClient = nil
	commons.AdminConfig.Auth = clientauth.Config{Token: "token", TokenFile: "token-file"}
	t.Cleanup(func() { commons.AdminConfig.Auth = clientauth.Config{} })

	_, err := runCmd(newPatchCmd(), "server-1", "--public", "public1")

	require.ErrorIs(t, err, clientauth.ErrAuthTokenConflict)
}

func TestExecReturnsPatchError(t *testing.T) {
	commons.MockedAdminClient = commons.NewMockAdminClient()
	t.Cleanup(func() { commons.MockedAdminClient = nil })
	commons.MockedAdminClient.On("Close").Return(nil)
	// Without a data server to return, the mock fails the call
	commons.MockedAdminClient.On("PatchDataServer", mock.Anything).Return(nil, nil)

	_, err := runCmd(newPatchCmd(), "server-1", "--public", "public1")

	require.EqualError(t, err, "failed to patch data server")
	commons.MockedAdminClient.AssertExpectations(t)
}

func newPatchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:          Cmd.Use,
		Short:        Cmd.Short,
		Long:         Cmd.Long,
		Args:         Cmd.Args,
		RunE:         Cmd.RunE,
		SilenceUsage: Cmd.SilenceUsage,
	}
	fields.AddFlags(cmd.Flags())
	return cmd
}
