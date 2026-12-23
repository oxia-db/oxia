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

//! The methods that are for one shard, and where a call says which one
//! ([routing](../../../../docs/rust/3-routing.md) §3): the slot that accepts a
//! call finds its shard here, before anything decodes the call.

use buffa::DecodeError;
use buffa::encoding::{Tag, WireType, check_wire_type, skip_field};
use buffa::types::decode_int64;
use http::HeaderMap;

use crate::headers::{METADATA_SHARD_ID, read_header_int64};

/// Where the shard of a call to a method is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardIn {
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
#[derive(Debug, PartialEq, Eq)]
pub struct ShardMethod {
    /// The full name of its service, as `io.oxia.proto.v1.OxiaClient`.
    pub service: &'static str,
    /// Its name, as `Write`.
    pub name: &'static str,
    /// Where the shard of a call to it is.
    pub shard: ShardIn,
    /// Whether a call to it opens the shard, if no slot runs it.
    pub opens: bool,
}

impl ShardMethod {
    /// The shard of a call to the method, or None if the call doesn't say, and
    /// its handler refuses it: from the call's `headers`, or from the
    /// `message` of its request.
    #[must_use]
    pub fn find_shard(&self, headers: &HeaderMap, message: &[u8]) -> Option<i64> {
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
#[must_use]
pub fn find_method(path: &str) -> Option<&'static ShardMethod> {
    let (service, name) = path.strip_prefix('/')?.rsplit_once('/')?;
    // The clients that know `OxiaClient` by its former name
    let service = match service {
        "io.streamnative.oxia.proto.OxiaClient" => CLIENT,
        service => service,
    };
    let mut methods = METHODS.iter();
    methods.find(|method| method.name == name && method.service == service)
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
const COORDINATION: &str = "replication.OxiaCoordination";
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

/// A method for a shard that a slot must run already.
const fn on(service: &'static str, name: &'static str, shard: ShardIn) -> ShardMethod {
    ShardMethod {
        service,
        name,
        shard,
        opens: false,
    }
}

/// A method that opens its shard.
const fn opening(service: &'static str, name: &'static str, shard: ShardIn) -> ShardMethod {
    ShardMethod {
        service,
        name,
        shard,
        opens: true,
    }
}

static METHODS: [ShardMethod; 20] = [
    on(CLIENT, "Write", OPTIONAL_FIELD_1),
    on(CLIENT, "WriteStream", ShardIn::Header),
    on(CLIENT, "Read", OPTIONAL_FIELD_1),
    on(CLIENT, "List", OPTIONAL_FIELD_1),
    on(CLIENT, "RangeScan", OPTIONAL_FIELD_1),
    on(CLIENT, "GetSequenceUpdates", FIELD_1),
    on(CLIENT, "GetNotifications", FIELD_1),
    on(CLIENT, "CreateSession", FIELD_1),
    on(CLIENT, "KeepAlive", FIELD_1),
    on(CLIENT, "CloseSession", FIELD_1),
    opening(COORDINATION, "NewTerm", FIELD_2),
    opening(COORDINATION, "BecomeLeader", FIELD_2),
    opening(COORDINATION, "DeleteShard", FIELD_2),
    on(COORDINATION, "AddFollower", FIELD_2),
    on(COORDINATION, "RemoveObserver", FIELD_2),
    on(COORDINATION, "FreezeShard", FIELD_2),
    on(COORDINATION, "GetStatus", FIELD_1),
    opening(REPLICATION, "Truncate", FIELD_2),
    opening(REPLICATION, "Replicate", ShardIn::Header),
    opening(REPLICATION, "SendSnapshot", ShardIn::Header),
];

#[cfg(test)]
#[path = "test/method.rs"]
mod tests;
