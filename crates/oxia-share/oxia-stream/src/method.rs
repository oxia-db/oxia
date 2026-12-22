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

//! The methods that each port of a data server serves, as the Go server
//! registers them, and where the shard of a call to each is
//! ([routing](../../../../../docs/rust/3-routing.md) §3).

use buffa::{DecodeError, Message, MessageName};
use oxia_error::{Code, Status};
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthListRequest};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, GetSequenceUpdatesRequest, ListRequest,
    NotificationsRequest, RangeScanRequest, ReadRequest, SessionHeartbeat, ShardAssignments,
    ShardAssignmentsRequest, WriteRequest,
};
use oxia_proto::replication::{
    AddFollowerRequest, Append, BecomeLeaderRequest, DeleteShardRequest, FreezeShardRequest,
    GetInfoRequest, GetStatusRequest, HandshakeRequest, NewTermRequest, RemoveObserverRequest,
    SnapshotChunk, TruncateRequest,
};

/// A port of a data server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Port {
    /// The port of the clients.
    Public,
    /// The port of the coordinator, and of the leaders of the shards.
    Internal,
}

/// How the messages of a method stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A request message, and a response message.
    Unary,
    /// A request message, and a stream of response messages.
    ServerStreaming,
    /// A stream of request messages, and a response message.
    ClientStreaming,
    /// A stream of request messages, and one of response messages.
    BidiStreaming,
}

impl Kind {
    /// Whether the request is a stream of messages, which may come late, or
    /// never: a call to such a method is routed from its headers.
    #[must_use]
    pub fn client_streaming(self) -> bool {
        matches!(self, Kind::ClientStreaming | Kind::BidiStreaming)
    }
}

/// Where the shard of a call to a method is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardIn {
    /// Nowhere: the call is for no shard.
    None,
    /// In an `int64` field of the request message.
    Field {
        /// The number of the field.
        number: u32,
        /// Whether the field is `optional`, which tells a call that leaves
        /// it out from one for shard 0.
        optional: bool,
    },
    /// In the `shard-id` header of the stream.
    Header,
}

/// How the Go server's handler of a method finds the shard of a call in its
/// shards director, which decides what the call gets when the core doesn't
/// run the shard ([routing](../../../../../docs/rust/3-routing.md) §7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    /// None: the method is for no shard.
    None,
    /// `GetLeader`: a shard that the core doesn't run gets
    /// `ErrNodeIsNotLeader`, with, on the public port, the leader that the
    /// assignments name, as `resolveLeader` gives it.
    Leader,
    /// `GetFollower`, then `GetLeader`, as `GetStatus` does:
    /// `ErrNodeIsNotMember`.
    Member,
    /// `GetOrCreateLeader`, `GetOrCreateFollower`, or `DeleteShard`: the call
    /// opens the shard.
    Open,
}

/// A method that a port serves.
#[derive(Debug)]
pub struct Method {
    /// The full name of its service, as `io.oxia.proto.v1.OxiaClient`.
    pub service: &'static str,
    /// Its name, as `WriteStream`.
    pub name: &'static str,
    /// How its messages stream.
    pub kind: Kind,
    /// Where the shard of a call to it is.
    pub shard: ShardIn,
    /// What a call to it gets when the core doesn't run its shard.
    pub lookup: Lookup,
    /// The full name of its request message, as
    /// `io.oxia.proto.v1.WriteRequest`.
    pub request: &'static str,
    decode: fn(&[u8]) -> Result<(), DecodeError>,
}

impl PartialEq for Method {
    /// By the name: there is one method of each.
    fn eq(&self, other: &Self) -> bool {
        (self.service, self.name) == (other.service, other.name)
    }
}

impl Method {
    const fn new<M: Message + MessageName>(
        service: &'static str,
        name: &'static str,
        kind: Kind,
        shard: ShardIn,
        lookup: Lookup,
    ) -> Self {
        Method {
            service,
            name,
            kind,
            shard,
            lookup,
            request: M::FULL_NAME,
            decode: decode::<M>,
        }
    }

    /// Checks that `message` is a request message of the method, as grpc-go
    /// decodes one before the handler: `Internal` if it isn't.
    pub fn decode(&self, message: &[u8]) -> Result<(), Status> {
        (self.decode)(message).map_err(decode_status)
    }
}

/// The status of a request message that doesn't decode, which grpc-go answers
/// as `Internal`.
#[must_use]
pub fn decode_status(error: DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
}

fn decode<M: Message>(mut message: &[u8]) -> Result<(), DecodeError> {
    M::decode(&mut message).map(drop)
}

/// The method that a call to `port` names with `path`, as grpc-go finds it,
/// or the status that grpc-go answers a call to no method with: past its
/// leading slash, the path is the full name of the service and the name of
/// the method, split at the last slash.
pub fn find(port: Port, path: &str) -> Result<&'static Method, Status> {
    let Some((service, name)) = path
        .strip_prefix('/')
        .and_then(|full_name| full_name.rsplit_once('/'))
    else {
        return Err(unimplemented(format!("malformed method name: {path:?}")));
    };
    let mut methods = all(port)
        .filter(|method| method.service == service)
        .peekable();
    if methods.peek().is_none() {
        return Err(unimplemented(format!("unknown service {service}")));
    }
    methods
        .find(|method| method.name == name)
        .ok_or_else(|| unimplemented(format!("unknown method {name} for service {service}")))
}

/// The methods that `port` serves, with the health service's.
pub fn all(port: Port) -> impl Iterator<Item = &'static Method> {
    let tables: [&'static [Method]; 3] = match port {
        Port::Public => [&CLIENT, &FORMER_CLIENT, &HEALTH],
        Port::Internal => [&INTERNAL, &[], &HEALTH],
    };
    tables.into_iter().flatten()
}

fn unimplemented(message: String) -> Status {
    Status::new(Code::Unimplemented, message)
}

/// The full name of `OxiaClient`.
const CLIENT_SERVICE: &str = "io.oxia.proto.v1.OxiaClient";

/// The former full name of `OxiaClient`, which the Go server still serves,
/// with the same handlers, for the clients that predate the current one.
const FORMER_CLIENT_SERVICE: &str = "io.streamnative.oxia.proto.OxiaClient";

/// The methods of `OxiaClient`, which the public port serves.
static CLIENT: [Method; 10] = client(CLIENT_SERVICE);

/// The methods of `OxiaClient` under its former name, which the public port
/// serves too.
static FORMER_CLIENT: [Method; 11] = former_client(FORMER_CLIENT_SERVICE);

const OPTIONAL_FIELD_1: ShardIn = ShardIn::Field {
    number: 1,
    optional: true,
};

/// The methods of `OxiaClient`, under the name `service`.
const fn client(service: &'static str) -> [Method; 10] {
    use Kind::*;
    use Lookup::Leader;
    const FIELD_1: ShardIn = ShardIn::Field {
        number: 1,
        optional: false,
    };
    [
        Method::new::<ShardAssignmentsRequest>(
            service,
            "GetShardAssignments",
            ServerStreaming,
            ShardIn::None,
            Lookup::None,
        ),
        Method::new::<WriteRequest>(
            service,
            "WriteStream",
            BidiStreaming,
            ShardIn::Header,
            Leader,
        ),
        Method::new::<ReadRequest>(service, "Read", ServerStreaming, OPTIONAL_FIELD_1, Leader),
        Method::new::<ListRequest>(service, "List", ServerStreaming, OPTIONAL_FIELD_1, Leader),
        Method::new::<RangeScanRequest>(
            service,
            "RangeScan",
            ServerStreaming,
            OPTIONAL_FIELD_1,
            Leader,
        ),
        Method::new::<GetSequenceUpdatesRequest>(
            service,
            "GetSequenceUpdates",
            ServerStreaming,
            FIELD_1,
            Leader,
        ),
        Method::new::<NotificationsRequest>(
            service,
            "GetNotifications",
            ServerStreaming,
            FIELD_1,
            Leader,
        ),
        Method::new::<CreateSessionRequest>(service, "CreateSession", Unary, FIELD_1, Leader),
        Method::new::<SessionHeartbeat>(service, "KeepAlive", Unary, FIELD_1, Leader),
        Method::new::<CloseSessionRequest>(service, "CloseSession", Unary, FIELD_1, Leader),
    ]
}

/// The methods of `OxiaClient` under the former name `service`: those of
/// [`client`], and the unary `Write` of the clients that predate
/// `WriteStream`, which only this name still has.
const fn former_client(service: &'static str) -> [Method; 11] {
    let [
        get_shard_assignments,
        write_stream,
        read,
        list,
        range_scan,
        get_sequence_updates,
        get_notifications,
        create_session,
        keep_alive,
        close_session,
    ] = client(service);
    [
        get_shard_assignments,
        Method::new::<WriteRequest>(
            service,
            "Write",
            Kind::Unary,
            OPTIONAL_FIELD_1,
            Lookup::Leader,
        ),
        write_stream,
        read,
        list,
        range_scan,
        get_sequence_updates,
        get_notifications,
        create_session,
        keep_alive,
        close_session,
    ]
}

/// The methods of the internal port: those of `OxiaCoordination`, which the
/// coordinator calls, and of `OxiaLogReplication`, which the leaders call.
static INTERNAL: [Method; 13] = {
    use Kind::*;
    use Lookup::{Leader, Member, Open};
    const COORDINATION: &str = "replication.OxiaCoordination";
    const REPLICATION: &str = "replication.OxiaLogReplication";
    const FIELD_1: ShardIn = ShardIn::Field {
        number: 1,
        optional: false,
    };
    const FIELD_2: ShardIn = ShardIn::Field {
        number: 2,
        optional: false,
    };
    [
        Method::new::<ShardAssignments>(
            COORDINATION,
            "PushShardAssignments",
            ClientStreaming,
            ShardIn::None,
            Lookup::None,
        ),
        Method::new::<NewTermRequest>(COORDINATION, "NewTerm", Unary, FIELD_2, Open),
        Method::new::<BecomeLeaderRequest>(COORDINATION, "BecomeLeader", Unary, FIELD_2, Open),
        Method::new::<AddFollowerRequest>(COORDINATION, "AddFollower", Unary, FIELD_2, Leader),
        Method::new::<GetStatusRequest>(COORDINATION, "GetStatus", Unary, FIELD_1, Member),
        Method::new::<DeleteShardRequest>(COORDINATION, "DeleteShard", Unary, FIELD_2, Open),
        Method::new::<HandshakeRequest>(
            COORDINATION,
            "Handshake",
            Unary,
            ShardIn::None,
            Lookup::None,
        ),
        Method::new::<GetInfoRequest>(COORDINATION, "GetInfo", Unary, ShardIn::None, Lookup::None),
        Method::new::<RemoveObserverRequest>(
            COORDINATION,
            "RemoveObserver",
            Unary,
            FIELD_2,
            Leader,
        ),
        Method::new::<FreezeShardRequest>(COORDINATION, "FreezeShard", Unary, FIELD_2, Leader),
        Method::new::<TruncateRequest>(REPLICATION, "Truncate", Unary, FIELD_2, Open),
        Method::new::<Append>(
            REPLICATION,
            "Replicate",
            BidiStreaming,
            ShardIn::Header,
            Open,
        ),
        Method::new::<SnapshotChunk>(
            REPLICATION,
            "SendSnapshot",
            ClientStreaming,
            ShardIn::Header,
            Open,
        ),
    ]
};

/// The full name of the health service.
pub const HEALTH_SERVICE: &str = "grpc.health.v1.Health";

/// The methods of the health service, which both ports serve.
static HEALTH: [Method; 3] = [
    Method::new::<HealthCheckRequest>(
        HEALTH_SERVICE,
        "Check",
        Kind::Unary,
        ShardIn::None,
        Lookup::None,
    ),
    Method::new::<HealthListRequest>(
        HEALTH_SERVICE,
        "List",
        Kind::Unary,
        ShardIn::None,
        Lookup::None,
    ),
    Method::new::<HealthCheckRequest>(
        HEALTH_SERVICE,
        "Watch",
        Kind::ServerStreaming,
        ShardIn::None,
        Lookup::None,
    ),
];

#[cfg(test)]
#[path = "test/method.rs"]
mod tests;
