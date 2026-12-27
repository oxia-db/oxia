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

//! Where each method has its shard, for the clients and the coordinator of today: most of their
//! requests name it only in the message, each in a field of its own. So the slot that accepts a call
//! reads it from there, before anything decodes the call, with the table of the [`ShardMethod`]s.
//!
//! TODO: delete this file once all of them name the shard of every request in the `shard-id` header, as
//! the streams do. The server takes the header already, from whoever sends it. `route` then has the key
//! from the header alone, and reads no message: a call to `OxiaCoordination` without the header is for
//! the whole server, and crosses the bridge. `instance` asks the header too whether a call is for a
//! shard.

use buffa::DecodeError;
use buffa::encoding::{Tag, WireType, check_wire_type, skip_field};
use buffa::types::decode_int64;
use http::HeaderMap;
use oxia_rpc::headers::{METADATA_SHARD_ID, read_header_int64};

use super::route::COORDINATION;

/// Where the shard of a call to a method is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShardIn {
    /// In an `int64` field of the request message.
    Field {
        /// The number of the field.
        number: u32,
        /// Whether the field is `optional`, which tells a call that leaves
        /// it out, and is refused, from one for shard 0.
        optional: bool,
    },
    /// In the `shard-id` header of the stream.
    Header,
}

/// A method that is for one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShardMethod {
    /// The full name of its service, as `io.oxia.proto.v1.OxiaClient`.
    pub(crate) service: &'static str,
    /// Its name, as `Write`.
    pub(crate) name: &'static str,
    /// Where the shard of a call to it is.
    pub(crate) shard: ShardIn,
}

impl ShardMethod {
    /// The shard of a call to the method, or None if the call doesn't say, and
    /// its handler refuses it: from the call's `headers`, or from the
    /// `message` of its request.
    pub(crate) fn find_shard(&self, headers: &HeaderMap, message: &[u8]) -> Option<i64> {
        match self.shard {
            ShardIn::Header => read_header_int64(headers, METADATA_SHARD_ID).ok(),
            ShardIn::Field { number, optional } => match read_int64_field(message, number) {
                Ok(None) if !optional => Some(0),
                Ok(shard) => shard,
                Err(_) => None,
            },
        }
    }
}

/// The method of a shard that a call names with `path`, if it is one.
pub(crate) fn find_method(path: &str) -> Option<ShardMethod> {
    let (service, name) = path.strip_prefix('/')?.rsplit_once('/')?;
    // The clients that know `OxiaClient` by its former name
    let service = match service {
        "io.streamnative.oxia.proto.OxiaClient" => CLIENT,
        service => service,
    };
    let mut methods = METHODS.iter();
    let method = methods.find(|method| (method.0, method.1) == (service, name));
    method.map(|&(service, name, shard)| ShardMethod {
        service,
        name,
        shard,
    })
}

/// The value of the `int64` field `number` of `message`, or None if the
/// message leaves it out.
///
/// The fields of the message are read as its decode reads them, with buffa's
/// own functions, but for the content of the others, which are skipped: it
/// takes the last value of the field, as the decode does, from a message that
/// has it more than once.
fn read_int64_field(mut message: &[u8], number: u32) -> Result<Option<i64>, DecodeError> {
    let mut value = None;
    while !message.is_empty() {
        let tag = Tag::decode(&mut message)?;
        if tag.field_number() == number {
            check_wire_type(tag, WireType::Varint)?;
            value = Some(decode_int64(&mut message)?);
        } else {
            skip_field(tag, &mut message)?;
        }
    }
    Ok(value)
}

const CLIENT: &str = "io.oxia.proto.v1.OxiaClient";
const REPLICATION: &str = "replication.OxiaLogReplication";

const OPTIONAL_FIELD_1: ShardIn = ShardIn::Field {
    number: 1,
    optional: true,
};
const FIELD_1: ShardIn = ShardIn::Field {
    number: 1,
    optional: false,
};
const FIELD_2: ShardIn = ShardIn::Field {
    number: 2,
    optional: false,
};

/// The fields of each [`ShardMethod`], in their order.
static METHODS: [(&str, &str, ShardIn); 20] = [
    (CLIENT, "Write", OPTIONAL_FIELD_1),
    (CLIENT, "WriteStream", ShardIn::Header),
    (CLIENT, "Read", OPTIONAL_FIELD_1),
    (CLIENT, "List", OPTIONAL_FIELD_1),
    (CLIENT, "RangeScan", OPTIONAL_FIELD_1),
    (CLIENT, "GetSequenceUpdates", FIELD_1),
    (CLIENT, "GetNotifications", FIELD_1),
    (CLIENT, "CreateSession", FIELD_1),
    (CLIENT, "KeepAlive", FIELD_1),
    (CLIENT, "CloseSession", FIELD_1),
    (COORDINATION, "NewTerm", FIELD_2),
    (COORDINATION, "BecomeLeader", FIELD_2),
    (COORDINATION, "DeleteShard", FIELD_2),
    (COORDINATION, "AddFollower", FIELD_2),
    (COORDINATION, "RemoveObserver", FIELD_2),
    (COORDINATION, "FreezeShard", FIELD_2),
    (COORDINATION, "GetStatus", FIELD_1),
    (REPLICATION, "Truncate", FIELD_2),
    (REPLICATION, "Replicate", ShardIn::Header),
    (REPLICATION, "SendSnapshot", ShardIn::Header),
];

#[cfg(test)]
#[path = "../test/route/nasty_method.rs"]
mod tests;
