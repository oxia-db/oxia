// Copyright 2026 The Oxia Authors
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

//! The writes of the clients of a shard: its [`ShardWriter`].

use futures_util::Stream;
use futures_util::stream::LocalBoxStream;
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{Promise, Shard, ShardWriter};

/// They go to the state that the shard has now, and go on with it while the shard changes.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for Shard<F, R> {
    async fn write(&self, request: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        self.current()?.write(request).await
    }

    async fn write_stream<'requests, E: From<ShardError> + 'requests>(
        &self,
        requests: impl Stream<Item = Result<WriteRequest, E>> + 'requests,
    ) -> Result<LocalBoxStream<'requests, Result<WriteResponse, E>>, ShardError> {
        self.current()?.write_stream(requests).await
    }
}
