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

use oxia_dsdp::controller::term::TermConfig;
use oxia_proto::replication::KeySortingType;
use oxia_rt::Runtime;
use roble::FileFs;

use crate::option::Options;
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};
use oxia_dsdp::controller::shard_director::ShardController;

use super::core_parts::{
    Assignments, CloseShared, CoreParts, Factory, InstanceId, Lead, new_director,
};
use super::error::StartError;
use super::server::{Server, start_threads};

/// The shards of a standalone server, which its cores lead from the start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StandaloneShards {
    /// How many shards, from shard 0.
    pub(crate) count: u32,
    /// How their keys sort, which their assignments tell the clients.
    pub(crate) key_sorting: KeySortingType,
}

/// The shard of a standalone server.
pub(crate) type StandaloneShard = ShardController<FileFs, ReplicationRpcProvider>;

impl Server {
    /// Starts a standalone server with `options`, as Go's `NewStandalone`: it
    /// serves no internal port and keeps no `MANIFEST`, and leads the shards of
    /// `shards` itself, in a term with `term_config`, each on the core that
    /// the table places it on, before any core serves its public port.
    pub(crate) fn try_new_standalone(
        mut options: Options,
        shards: StandaloneShards,
        term_config: TermConfig,
    ) -> Result<Server, StartError> {
        options.fill_defaults();
        options.validate()?;
        let storage = options.storage.clone();
        let cores = options.server.cores().get();
        let factories = (0..cores).map(|_| {
            let storage = storage.clone();
            let config = term_config.clone();
            Box::new(
                move |runtime: &Runtime, _: &InstanceId, assignments: &Assignments| {
                    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
                    let director =
                        new_director(runtime, &FileFs, &storage, cores, &rpc, assignments);
                    let lead: Lead<StandaloneShard> = Box::new(move |shard| {
                        Box::pin(crate::standalone::lead_shard(shard, config.clone()))
                    });
                    let close: CloseShared =
                        Box::new(move || Box::pin(async move { rpc.close().await }));
                    CoreParts {
                        new_shard: Box::new(move |shard, entry| {
                            director.new_shard(shard, Box::new(entry))
                        }),
                        close: Some(close),
                        lead: Some(lead),
                    }
                },
            ) as Factory<StandaloneShard>
        });
        start_threads(options, false, Some(shards), factories.collect())
    }
}
