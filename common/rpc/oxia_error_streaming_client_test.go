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

package rpc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/proto"
)

func TestOxiaErrorServerStreamingClientRecvConvertsTheError(t *testing.T) {
	client := OxiaErrorServerStreamingClient[proto.ReadResponse]{&failingStream{
		err: constant.IntoGrpcStatusError(constant.ErrNamespaceNotFound),
	}}
	_, err := client.Recv()
	assert.ErrorIs(t, err, constant.ErrNamespaceNotFound)
}

type failingStream struct {
	grpc.ServerStreamingClient[proto.ReadResponse]
	err error
}

func (s *failingStream) Recv() (*proto.ReadResponse, error) { return nil, s.err }
