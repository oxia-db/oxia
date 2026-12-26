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

//! What the stores run on, and how one opens.

use std::future::Future;
use std::path::PathBuf;

use oxia_key::compare::Encoder;
use oxia_key::validation::validate_namespace;
use oxia_metrics::{
    Unit, labels_for_shard, new_bytes_histogram, new_count_histogram, new_counter,
    new_latency_histogram,
};
use oxia_rt::Runtime;
use roble::{Fs, Options};

use super::formats;
use super::kv::Kv;
use crate::{DbError, Factory};

const L0_COMPACTION_THRESHOLD: u64 = 2;

/// What the stores of a slot run on: a filesystem, and the slot's runtime,
/// which runs their tasks, such as their flushes and compactions.
#[derive(Clone, Debug)]
pub(crate) struct StoreEnv<F: Fs> {
    pub(crate) fs: F,
    pub(crate) runtime: Runtime,
}

impl<F: Fs> roble::Env for StoreEnv<F> {
    type Fs = F;

    fn fs(&self) -> &F {
        &self.fs
    }

    fn spawn(&self, task: impl Future<Output = ()> + 'static) {
        self.runtime.spawn(task).detach();
    }
}

impl<F: Fs> Factory<F> {
    /// Opens the store of a shard, which it creates if there is none, with the
    /// key encoding `key_sorting`, or the hierarchical one when that is `None`. A
    /// store that exists keeps its own.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::UnknownKeyEncoding`]: the marker of the store names no
    ///   encoding.
    /// - [`DbError::LegacyEncoding`]: the store has no marker.
    /// - [`DbError::Open`]: the marker or the store couldn't be opened.
    pub(crate) async fn new_kv(
        &self,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Kv<F>, DbError> {
        validate_namespace(namespace)?;
        let dir = self.dir(namespace, shard);
        let encoder = formats::key_encoder(&self.env.fs, &dir, key_sorting).await?;
        let marked = formats::create_marker(&self.env.fs, &dir, encoder).await;
        marked.map_err(|source| DbError::Open {
            dir: dir.clone(),
            source,
        })?;
        let options = Options::new().create_if_missing(true);
        self.open_kv(namespace, shard, dir, encoder, options).await
    }

    /// Opens the store in `dir`, for `shard` of `namespace`, whose keys `encoder`
    /// encoded, with `options` and those that all the stores have.
    async fn open_kv(
        &self,
        namespace: &str,
        shard: i64,
        dir: PathBuf,
        encoder: Encoder,
        options: Options<F>,
    ) -> Result<Kv<F>, DbError> {
        let options = options
            .caches(self.caches.clone())
            .wal(self.wal)
            .l0_compaction_threshold(L0_COMPACTION_THRESHOLD);
        let labels = labels_for_shard(namespace, shard);
        match roble::open_with(&self.env, &dir, options).await {
            Ok(db) => Ok(Kv {
                db,
                encoder,
                batch_commit_latency: new_latency_histogram(
                    "oxia_server_kv_batch_commit_latency",
                    "The latency for committing a batch into the database",
                    &labels,
                ),
                read_latency: new_latency_histogram(
                    "oxia_server_kv_read_latency",
                    "The latency for reading a value from the database",
                    &labels,
                ),
                write_bytes: new_counter(
                    "oxia_server_kv_write",
                    "The amount of bytes written into the database",
                    Unit::BYTES,
                    &labels,
                ),
                write_count: new_counter(
                    "oxia_server_kv_write_ops_count",
                    "The amount of write operations",
                    Unit::NONE,
                    &labels,
                ),
                read_bytes: new_counter(
                    "oxia_server_kv_read",
                    "The amount of bytes read from the database",
                    Unit::BYTES,
                    &labels,
                ),
                read_count: new_counter(
                    "oxia_server_kv_read_ops_count",
                    "The amount of read operations",
                    Unit::NONE,
                    &labels,
                ),
                write_errors: new_counter(
                    "oxia_server_kv_write_errors_count",
                    "The count of write operations errors",
                    Unit::NONE,
                    &labels,
                ),
                read_errors: new_counter(
                    "oxia_server_kv_read_errors_count",
                    "The count of read operations errors",
                    Unit::NONE,
                    &labels,
                ),
                batch_size_histo: new_bytes_histogram(
                    "oxia_server_kv_batch_size",
                    "The size in bytes for a given batch",
                    &labels,
                ),
                batch_count_histo: new_count_histogram(
                    "oxia_server_kv_batch_count",
                    "The number of operations in a given batch",
                    &labels,
                ),
            }),
            Err(source) => Err(DbError::Open { dir, source }),
        }
    }
}
