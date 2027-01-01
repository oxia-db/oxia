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

use std::cell::RefCell;
use std::collections::HashMap;
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use buffa::{EnumValue, Message};
use bytes::Bytes;
use http::HeaderMap;
use oxia_backoff::backoff::new_back_off;
use oxia_error::{Code, Status};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::{
    DeleteShardRequest, Feature, FreezeShardRequest, FreezeShardResponse, GetStatusRequest,
    GetStatusResponse, HandshakeRequest, HandshakeResponse, NewTermOptions, NewTermRequest,
    NewTermResponse,
};
use oxia_rpc::client::ClientPool;
use oxia_rpc::headers::METADATA_INSTANCE_ID;

use super::cluster::Cluster;
use super::join::join_all;

/// The instance of the coordinators that a test scripts from the start.
pub(super) const INSTANCE: &str = "simulation";

const RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// How long, in simulated time, the helpers of a test try again what fails: longer than any scenario needs. What never
/// goes through then fails its seed, with the last error. Without a limit, the simulated time goes on for hours of real
/// time, and nothing tells the seed.
pub(super) const RETRY_LIMIT: Duration = Duration::from_secs(600);

/// The calls of a coordinator to the servers of a [`Cluster`], for one shard of
/// the default namespace, on connections of its own.
pub(super) struct Calls<'c> {
    cluster: &'c Cluster,
    shard: i64,
    instance: String,
    pool: ClientPool,
    /// The features that each server supports, as its last handshake told.
    features: RefCell<HashMap<usize, Vec<EnumValue<Feature>>>>,
}

impl<'c> Calls<'c> {
    pub(super) fn new(cluster: &'c Cluster, shard: i64, instance: &str) -> Self {
        let instance = instance.to_owned();
        let header = instance.clone();
        let headers = Rc::new(move || vec![(METADATA_INSTANCE_ID, header.clone())]);
        let pool = ClientPool::new(None, Some(headers));
        Calls {
            cluster,
            shard,
            instance,
            pool,
            features: RefCell::default(),
        }
    }

    pub(super) fn shard(&self) -> i64 {
        self.shard
    }

    /// Fences server `i` in `term`, with `options` if any, once it is bound to
    /// this coordinator, and returns where its log ends.
    pub(super) async fn new_term(
        &self,
        i: usize,
        term: i64,
        options: Option<NewTermOptions>,
    ) -> Result<NewTermResponse, Status> {
        self.handshake(i).await?;
        let request = NewTermRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: self.shard,
            term,
            options: options.into(),
            ..NewTermRequest::default()
        };
        decode(&self.call(i, "NewTerm", &request).await?)
    }

    /// Fences every server in `term`, as [`new_term`](Self::new_term), and waits
    /// for each to answer or to fail, as Go's `fenceEnsemble` of a split.
    /// Returns those that are fenced, a majority at least.
    pub(super) async fn fence_ensemble(
        &self,
        term: i64,
        options: Option<&NewTermOptions>,
    ) -> Result<Vec<(usize, NewTermResponse)>, Status> {
        let count = self.cluster.len();
        let fences = (0..count).map(|i| -> Pin<Box<dyn Future<Output = _>>> {
            Box::pin(self.new_term(i, term, options.cloned()))
        });
        let fenced = join_all(fences.collect()).await;
        let fenced: Vec<_> = fenced
            .into_iter()
            .enumerate()
            .filter_map(|(i, fenced)| Some((i, fenced.ok()?)))
            .collect();
        if fenced.len() < count / 2 + 1 {
            let message = format!("quorum not reached: {} of {count}", fenced.len());
            return Err(Status::new(Code::Unavailable, message));
        }
        Ok(fenced)
    }

    /// Deletes the shard on server `i`, which must not have a later term.
    pub(super) async fn delete_shard(&self, i: usize, term: i64) -> Result<(), Status> {
        let request = DeleteShardRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: self.shard,
            term,
            ..DeleteShardRequest::default()
        };
        self.call(i, "DeleteShard", &request).await.map(drop)
    }

    /// Has `leader`, which leads `term`, refuse the writes from then on, and
    /// returns the offset of its last entry.
    pub(super) async fn freeze_shard(&self, leader: usize, term: i64) -> Result<i64, Status> {
        let request = FreezeShardRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: self.shard,
            term,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let response = self.call(leader, "FreezeShard", &request).await?;
        Ok(decode::<FreezeShardResponse>(&response)?.head_offset)
    }

    pub(super) async fn status(&self, i: usize) -> Result<GetStatusResponse, Status> {
        let request = GetStatusRequest {
            shard: self.shard,
            ..GetStatusRequest::default()
        };
        decode(&self.call(i, "GetStatus", &request).await?)
    }

    /// Binds server `i` to this coordinator, which its internal port needs
    /// before any other call of the coordinator's.
    async fn handshake(&self, i: usize) -> Result<(), Status> {
        let handshake = HandshakeRequest {
            instance_id: self.instance.clone().into(),
            ..HandshakeRequest::default()
        };
        let response: HandshakeResponse = decode(&self.call(i, "Handshake", &handshake).await?)?;
        self.features
            .borrow_mut()
            .insert(i, response.features_supported);
        Ok(())
    }

    /// The features that server `i` supports, none before its first handshake.
    pub(super) fn supported_features(&self, i: usize) -> Vec<EnumValue<Feature>> {
        self.features.borrow().get(&i).cloned().unwrap_or_default()
    }

    /// The features that every server supports, as their last handshakes tell,
    /// none while one has made none.
    pub(super) async fn negotiate_features(&self) -> Vec<EnumValue<Feature>> {
        for i in 0..self.cluster.len() {
            if !self.features.borrow().contains_key(&i) {
                let _ = self.handshake(i).await;
            }
        }
        let features = self.features.borrow();
        let Some(all) = (0..self.cluster.len())
            .map(|i| features.get(&i))
            .collect::<Option<Vec<_>>>()
        else {
            return Vec::new();
        };
        let mut negotiated: Vec<_> = all
            .first()
            .into_iter()
            .flat_map(|supported| supported.iter())
            .filter(|feature| all.iter().all(|supported| supported.contains(feature)))
            .copied()
            .collect();
        negotiated.sort_by_key(EnumValue::to_i32);
        negotiated.dedup();
        negotiated
    }

    /// Pushes the assignments of `leader` to server `i` until one push goes
    /// through, as Go's `sendAssignmentsDispatchWithRetries` does, with the
    /// backoff of `NewBackOff`: a server refuses every client until it has its
    /// assignments. Each attempt binds the server first, as Go pushes only to
    /// a server that its health checks, which bind it, find available
    /// (`openAssignmentsStream`).
    pub(super) async fn push_assignments_with_retries(&self, i: usize, leader: usize) {
        retry(async || {
            self.handshake(i).await?;
            self.push_assignments(i, leader).await
        })
        .await;
    }

    async fn push_assignments(&self, i: usize, leader: usize) -> Result<(), Status> {
        let assignment = ShardAssignment {
            shard: self.shard,
            leader: self.cluster.public_address(leader).into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![assignment],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            allowed_authorities: (0..self.cluster.len())
                .map(|i| self.cluster.public_address(i).into_bytes())
                .collect(),
            ..ShardAssignments::default()
        };
        let client = self.pool.client(&self.cluster.internal_address(i))?;
        let method = "/replication.OxiaCoordination/PushShardAssignments";
        let timeout = Some(RPC_TIMEOUT);
        let stream = client.open(method, HeaderMap::new(), timeout);
        let stream = stream.await?;
        stream
            .send_last_message(assignments.encode_to_bytes())
            .await?;
        while stream.message().await?.is_some() {}
        Ok(())
    }

    pub(super) async fn call(
        &self,
        i: usize,
        method: &str,
        request: &impl Message,
    ) -> Result<Bytes, Status> {
        self.call_within(Some(RPC_TIMEOUT), i, method, request)
            .await
    }

    /// Makes a call that ends within `timeout`, if any.
    pub(super) async fn call_within(
        &self,
        timeout: Option<Duration>,
        i: usize,
        method: &str,
        request: &impl Message,
    ) -> Result<Bytes, Status> {
        let client = self.pool.client(&self.cluster.internal_address(i))?;
        let method = format!("/replication.OxiaCoordination/{method}");
        let request = request.encode_to_bytes();
        client
            .invoke(&method, request, HeaderMap::new(), timeout)
            .await
    }
}

/// Makes `step` until it goes through, with the waits of Go's `NewBackOff`
/// between two tries.
///
/// # Panics
///
/// If it doesn't within [`RETRY_LIMIT`], with the last error.
pub(super) async fn retry<T>(step: impl AsyncFn() -> Result<T, Status>) -> T {
    let start = Instant::now();
    let mut back_off = new_back_off();
    loop {
        match step().await {
            Ok(done) => return done,
            Err(status) if start.elapsed() >= RETRY_LIMIT => {
                panic!("a call still fails after {RETRY_LIMIT:?}: {status}");
            }
            Err(_) => {
                let wait = back_off.next().expect("the backoff never ends");
                oxia_rt::sleep(wait).await;
            }
        }
    }
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| Status::new(Code::Internal, error.to_string()))
}
