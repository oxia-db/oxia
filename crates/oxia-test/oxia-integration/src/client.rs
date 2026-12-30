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

use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use compio_sim::fs::{DiskOp, OpFilter};
use http::HeaderMap;
use oxia_ds_shard::DEFAULT_SEGMENT_SIZE;
use oxia_error::{Code, Status};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, CreateSessionResponse, GetRequest, GetResponse,
    ListRequest, ListResponse, NotificationsRequest, PutRequest, PutResponse, RangeScanRequest,
    RangeScanResponse, ReadRequest, ReadResponse, SessionHeartbeat, Status as KvStatus,
    WriteRequest, WriteResponse,
};
use oxia_rpc::client::{self, ClientPool, ClientStream, build_endpoint};

use super::checks::wait_until;
use super::cluster::{Cluster, WAL_DIR};
use super::coordinator::SHARD;
use super::history::History;

#[cfg(test)]
#[path = "test/client.rs"]
mod tests;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

const MIB: usize = 1024 * 1024;

/// The writes of a MiB that fill a segment of the log, and a few more.
const OUTGROWN_MIB: usize = DEFAULT_SEGMENT_SIZE as usize / MIB + 6;

/// How long a leader that filled a segment takes at most to trim it, with a short retention.
const TRIMS_WITHIN: Duration = Duration::from_secs(60);

/// The start of the keys of the sessions, which their id ends, in 16 hexadecimal digits.
const SESSIONS: &str = "__oxia/session/";

/// A client of a shard, outside the machines of the cluster, which calls the
/// public port of the server it is told is the leader.
pub struct Client<'c> {
    cluster: &'c Cluster,
    shard: i64,
    pool: ClientPool,
}

impl<'c> Client<'c> {
    /// A client of the shard that a [`Coordinator`](super::Coordinator) of
    /// `cluster` drives.
    #[must_use]
    pub fn new(cluster: &'c Cluster) -> Self {
        Client::of_shard(cluster, SHARD)
    }

    /// A client of `shard`, such as a child of a [`Split`](super::Split).
    #[must_use]
    pub fn of_shard(cluster: &'c Cluster, shard: i64) -> Self {
        let pool = ClientPool::new(None, None);
        Client {
            cluster,
            shard,
            pool,
        }
    }

    /// Puts `value` in `key` through server `i`, and returns the status of the
    /// put.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: whether the put was applied is
    /// then unknown.
    pub async fn put(&self, i: usize, key: &str, value: &[u8]) -> Result<KvStatus, Status> {
        let put = self.write(i, key, value).await?;
        Ok(put.status.as_known().unwrap_or_default())
    }

    /// Puts `value` in `key`, on server `i`, and returns the response of the
    /// put, with the version that the put made.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: the put may or may not be
    /// applied.
    pub async fn write(&self, i: usize, key: &str, value: &[u8]) -> Result<PutResponse, Status> {
        let put = PutRequest {
            key: key.into(),
            value: value.to_vec(),
            ..PutRequest::default()
        };
        self.write_record(i, put).await
    }

    /// Makes `put` on server `i`, as [`write`](Self::write) does, e.g. of the
    /// record of a session.
    ///
    /// # Errors
    ///
    /// As [`write`](Self::write).
    pub async fn write_record(&self, i: usize, put: PutRequest) -> Result<PutResponse, Status> {
        let request = WriteRequest {
            shard: Some(self.shard),
            puts: vec![put],
            ..WriteRequest::default()
        };
        let response = self.call(i, "Write", &request).await?;
        let response = decode::<WriteResponse>(&response)?;
        Ok(response.puts.into_iter().next().unwrap_or_default())
    }

    /// The value of `key` that server `i` reads, if any.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn get(&self, i: usize, key: &str) -> Result<Option<Vec<u8>>, Status> {
        let get = self.read(i, key).await?;
        Ok(get
            .filter(|get| get.status == KvStatus::OK)
            .and_then(|get| get.value))
    }

    /// The record of `key` that server `i` reads, with its version, if it has
    /// one: a read of a test's checks, once its faults are healed.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn check_get(&self, i: usize, key: &str) -> Result<Option<GetResponse>, Status> {
        let get = self.read(i, key).await?;
        Ok(get.filter(|get| get.status == KvStatus::OK))
    }

    async fn read(&self, i: usize, key: &str) -> Result<Option<GetResponse>, Status> {
        let request = ReadRequest {
            shard: Some(self.shard),
            gets: vec![GetRequest {
                key: key.into(),
                include_value: true,
                ..GetRequest::default()
            }],
            ..ReadRequest::default()
        };
        let response = self.call(i, "Read", &request).await?;
        let response = decode::<ReadResponse>(&response)?;
        Ok(response.gets.into_iter().next())
    }

    /// The records of the shard that server `i` reads, in the order of their
    /// keys.
    ///
    /// # Errors
    ///
    /// The status that the call ended with.
    pub async fn scan(&self, i: usize) -> Result<Vec<GetResponse>, Status> {
        let client = self.pooled(i)?;
        let stream = self.open_scan(&client, Some(REQUEST_TIMEOUT));
        read_scan(&stream.await?).await
    }

    /// Opens a scan of the shard on server `i`, which the client doesn't read:
    /// the server sends no more than the windows of HTTP/2 take, 64 KiB, and
    /// stays in the middle of a scan of 10 MiB. It has a connection of its own, as
    /// a stream that waits holds back the others of its connection, the checks of a
    /// pool among them, and no deadline.
    ///
    /// # Errors
    ///
    /// The status that opening the call failed with.
    pub async fn stall_scan(&self, i: usize) -> Result<StalledScan, Status> {
        let client = self.connect(i)?;
        let stream = self.open_scan(&client, None).await?;
        Ok(StalledScan {
            stream,
            _client: client,
        })
    }

    /// Opens a call of each method that reads the shard, on server `i`, which the client doesn't
    /// read, as [`stall_scan`](Self::stall_scan) does: `Read`, of the records of `keys`, `List`,
    /// `RangeScan` and `GetNotifications`.
    ///
    /// # Errors
    ///
    /// The status that opening a call failed with.
    pub async fn stall_reads(&self, i: usize, keys: &[String]) -> Result<Vec<StalledRead>, Status> {
        let gets = keys.iter().map(|key| GetRequest {
            key: key.as_str().into(),
            include_value: true,
            ..GetRequest::default()
        });
        let read = ReadRequest {
            shard: Some(self.shard),
            gets: gets.collect(),
            ..ReadRequest::default()
        };
        let list = ListRequest {
            shard: Some(self.shard),
            ..ListRequest::default()
        };
        let scan = RangeScanRequest {
            shard: Some(self.shard),
            ..RangeScanRequest::default()
        };
        let notifications = NotificationsRequest {
            shard: self.shard,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let mut stalled = Vec::new();
        for (method, request) in [
            ("Read", read.encode_to_bytes()),
            ("List", list.encode_to_bytes()),
            ("RangeScan", scan.encode_to_bytes()),
            ("GetNotifications", notifications.encode_to_bytes()),
        ] {
            let client = self.connect(i)?;
            let stream = self.open_encoded(&client, method, request, None).await?;
            stalled.push(StalledRead {
                method,
                stream,
                _client: client,
            });
        }
        Ok(stalled)
    }

    /// Creates a session on server `i`, which ends once `timeout` passes
    /// without a keep-alive, and returns its id.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: the session may exist.
    pub async fn create_session(&self, i: usize, timeout: Duration) -> Result<i64, Status> {
        let request = CreateSessionRequest {
            shard: self.shard,
            session_timeout_ms: u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX),
            client_identity: b"client".to_vec(),
            ..CreateSessionRequest::default()
        };
        let response = self.call(i, "CreateSession", &request).await?;
        Ok(decode::<CreateSessionResponse>(&response)?.session_id)
    }

    /// Keeps the session `session_id` alive, on server `i`.
    ///
    /// # Errors
    ///
    /// The status that the call failed with.
    pub async fn keep_alive(&self, i: usize, session_id: i64) -> Result<(), Status> {
        let request = SessionHeartbeat {
            shard: self.shard,
            session_id,
            ..SessionHeartbeat::default()
        };
        self.call(i, "KeepAlive", &request).await.map(drop)
    }

    /// Closes the session `session_id`, on server `i`, which deletes its records.
    ///
    /// # Errors
    ///
    /// The status that the call failed with: the session may be closed.
    pub async fn close_session(&self, i: usize, session_id: i64) -> Result<(), Status> {
        let request = CloseSessionRequest {
            shard: self.shard,
            session_id,
            ..CloseSessionRequest::default()
        };
        self.call(i, "CloseSession", &request).await.map(drop)
    }

    /// The ids of the sessions that the database of server `i` holds, in their order:
    /// also those whose client is gone, until they expire.
    ///
    /// # Errors
    ///
    /// The status that the call ended with.
    pub async fn sessions(&self, i: usize) -> Result<Vec<i64>, Status> {
        let request = ListRequest {
            shard: Some(self.shard),
            start_inclusive: SESSIONS.into(),
            end_exclusive: format!("{SESSIONS}~").into(),
            include_internal_keys: true,
            ..ListRequest::default()
        };
        let client = self.pooled(i)?;
        let stream = self.open(&client, "List", &request, Some(REQUEST_TIMEOUT));
        let stream = stream.await?;
        let mut sessions = Vec::new();
        while let Some(message) = stream.message().await? {
            let keys = decode::<ListResponse>(&message)?.keys;
            // Not the keys of their records, which can be in the range too
            sessions.extend(keys.iter().filter_map(|key| session_id(key)));
        }
        Ok(sessions)
    }

    /// Writes more than a segment of the log through `leader`, a MiB at a time, and
    /// waits until it trimmed the first one: a follower that misses these entries then
    /// needs a snapshot. The others trim their logs a few seconds before or after it.
    ///
    /// # Panics
    ///
    /// If the leader doesn't trim its log, as in a cluster without a
    /// [short retention](Cluster::with_short_retention), or trimmed that one before.
    pub async fn outgrow_segment(&self, leader: usize, history: &mut History) {
        let disk = self.cluster.disk(leader);
        let log = format!("{WAL_DIR}/{DEFAULT_NAMESPACE}/shard-{}", self.shard);
        let first = OpFilter::any().under(format!("{log}/0.txnx"));
        let removal = first.kinds([DiskOp::Unlink]);
        let before = disk.ops(&removal);
        let value = vec![b'b'; MIB];
        for n in 0..OUTGROWN_MIB {
            let key = format!("big-{n}");
            let written = self.write(leader, &key, &value).await;
            history.record(&key, &value, &written);
        }
        let trimmed = async || disk.ops(&removal) > before;
        let trimmed = wait_until(TRIMS_WITHIN, "the trim of the log", trimmed).await;
        trimmed.expect("the leader trims its log");
    }

    async fn call(&self, i: usize, method: &str, request: &impl Message) -> Result<Bytes, Status> {
        let client = self.pooled(i)?;
        let stream = self.open(&client, method, request, Some(REQUEST_TIMEOUT));
        let response = stream.await?.message().await?;
        response.ok_or_else(|| Status::new(Code::Internal, "no response"))
    }

    /// The client of server `i` on the connection of the pool.
    fn pooled(&self, i: usize) -> Result<client::Client, Status> {
        self.pool.client(&self.cluster.public_address(i))
    }

    /// A client of server `i` on a connection of its own, which nothing checks.
    fn connect(&self, i: usize) -> Result<client::Client, Status> {
        let endpoint = build_endpoint(&self.cluster.public_address(i), None)?;
        Ok(client::Client::new(endpoint.connect_lazy()))
    }

    async fn open_scan(
        &self,
        client: &client::Client,
        timeout: Option<Duration>,
    ) -> Result<ClientStream, Status> {
        let request = RangeScanRequest {
            shard: Some(self.shard),
            ..RangeScanRequest::default()
        };
        self.open(client, "RangeScan", &request, timeout).await
    }

    async fn open(
        &self,
        client: &client::Client,
        method: &str,
        request: &impl Message,
        timeout: Option<Duration>,
    ) -> Result<ClientStream, Status> {
        let request = request.encode_to_bytes();
        self.open_encoded(client, method, request, timeout).await
    }

    async fn open_encoded(
        &self,
        client: &client::Client,
        method: &str,
        request: Bytes,
        timeout: Option<Duration>,
    ) -> Result<ClientStream, Status> {
        let method = format!("/io.oxia.proto.v1.OxiaClient/{method}");
        let stream = client.open(&method, HeaderMap::new(), timeout).await?;
        stream.send_last_message(request).await?;
        Ok(stream)
    }
}

impl std::fmt::Debug for Client<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

/// A scan that its client doesn't read, from [`Client::stall_scan`]. Dropped, it
/// cancels the call.
#[derive(Debug)]
pub struct StalledScan {
    stream: ClientStream,
    /// Its connection, which closes with it.
    _client: client::Client,
}

impl StalledScan {
    /// Reads the scan to its end, and returns its records.
    ///
    /// # Errors
    ///
    /// The status that the call ended with.
    pub async fn read_on(self) -> Result<Vec<GetResponse>, Status> {
        read_scan(&self.stream).await
    }
}

/// A read that its client doesn't take, from [`Client::stall_reads`]. Dropped, it cancels the call.
#[derive(Debug)]
pub struct StalledRead {
    /// The method of the call.
    pub method: &'static str,
    stream: ClientStream,
    /// Its connection, which closes with it.
    _client: client::Client,
}

impl StalledRead {
    /// Takes the read to its end, and returns how many results it gave: records, keys, or batches of
    /// notifications.
    ///
    /// # Errors
    ///
    /// The status that the call ended with.
    pub async fn read_on(self) -> Result<usize, Status> {
        let mut results = 0;
        while let Some(message) = self.stream.message().await? {
            results += match self.method {
                "Read" => decode::<ReadResponse>(&message)?.gets.len(),
                "List" => decode::<ListResponse>(&message)?.keys.len(),
                "RangeScan" => decode::<RangeScanResponse>(&message)?.records.len(),
                _ => 1,
            };
        }
        Ok(results)
    }
}

/// The id of the session whose key is `key`, if it is one.
fn session_id(key: &[u8]) -> Option<i64> {
    let id = key.strip_prefix(SESSIONS.as_bytes())?;
    i64::from_str_radix(std::str::from_utf8(id).ok()?, 16).ok()
}

async fn read_scan(stream: &ClientStream) -> Result<Vec<GetResponse>, Status> {
    let mut records = Vec::new();
    while let Some(message) = stream.message().await? {
        records.extend(decode::<RangeScanResponse>(&message)?.records);
    }
    Ok(records)
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| Status::new(Code::Internal, error.to_string()))
}
