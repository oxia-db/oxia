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

//! The document of the `MANIFEST`: how it is read, and its bytes, which are those that Go
//! writes.

use std::fmt;

use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};

/// The field of the instance id.
const INSTANCE_ID: &str = "instance_id";

/// The instance id of the bytes of a `MANIFEST`, as Go's `json.Unmarshal` reads
/// them into its document: `None` for an empty file, `null`, or an id that is
/// missing or empty.
///
/// It refuses two things that Go reads:
/// - A field that Go takes for `instance_id` in another case, where Go binds
///   the server to its value: read as unbound, the server could be bound to
///   another cluster.
/// - A string that isn't UTF-8, or has the escape of a lone surrogate, which Go
///   reads with U+FFFD in place of the bad bytes or the escape. Go never writes
///   either.
pub(super) fn decode(json: &[u8]) -> Result<Option<String>, serde_json::Error> {
    if json.is_empty() {
        return Ok(None);
    }
    let document = serde_json::from_slice::<Option<Document>>(json)?;
    Ok(document
        .and_then(|document| document.0)
        .filter(|id| !id.is_empty()))
}

/// The document of a `MANIFEST`, as Go's decoder reads its fields, in their
/// order: of an `instance_id` that comes more than once, the last string wins,
/// a `null` leaves it as it was, and any other value fails; the fields it
/// doesn't know are skipped, whatever their values.
struct Document(Option<String>);

impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(DocumentVisitor)
    }
}

struct DocumentVisitor;

impl<'de> Visitor<'de> for DocumentVisitor {
    type Value = Document;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<Document, A::Error> {
        let mut instance_id = None;
        while let Some(name) = fields.next_key::<String>()? {
            if name == INSTANCE_ID {
                if let Some(id) = fields.next_value::<Option<String>>()? {
                    instance_id = Some(id);
                }
            } else if folds_to_instance_id(&name) {
                return Err(de::Error::custom(format!(
                    "the field {name:?} is {INSTANCE_ID:?} in another case, which Go reads as it"
                )));
            } else {
                fields.next_value::<IgnoredAny>()?;
            }
        }
        Ok(Document(instance_id))
    }
}

/// Whether Go's decoder takes the field `name` for `instance_id`: it matches
/// the names of fields by Unicode's simple case folding, which for this name is
/// any case of its letters, and 'ſ' (U+017F) for its 's'.
fn folds_to_instance_id(name: &str) -> bool {
    name.chars().count() == INSTANCE_ID.len()
        && name
            .chars()
            .zip(INSTANCE_ID.chars())
            .all(|(n, c)| n.eq_ignore_ascii_case(&c) || (n == 'ſ' && c == 's'))
}

/// The bytes of the `MANIFEST` of `instance_id`, as Go's `json.Marshal` writes
/// its document: `{}` before a cluster binds the server, as the field is
/// `omitempty`.
pub(super) fn encode(instance_id: Option<&str>) -> Vec<u8> {
    let Some(id) = instance_id else {
        return b"{}".to_vec();
    };
    let mut json = Vec::with_capacity(id.len() + 18);
    json.extend_from_slice(b"{\"instance_id\":\"");
    escape(id, &mut json);
    json.extend_from_slice(b"\"}");
    json
}

/// Appends `s` to `json` as Go's encoder writes a string: with the escapes that
/// JSON requires, and also with `<`, `>`, `&`, U+2028 and U+2029 escaped, which
/// Go escapes for HTML and JavaScript.
fn escape(s: &str, json: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut utf8 = [0; 4];
    for c in s.chars() {
        match c {
            '"' => json.extend_from_slice(b"\\\""),
            '\\' => json.extend_from_slice(b"\\\\"),
            '\u{8}' => json.extend_from_slice(b"\\b"),
            '\u{c}' => json.extend_from_slice(b"\\f"),
            '\n' => json.extend_from_slice(b"\\n"),
            '\r' => json.extend_from_slice(b"\\r"),
            '\t' => json.extend_from_slice(b"\\t"),
            '\0'..='\u{1f}' | '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                let c = c as usize;
                json.extend_from_slice(&[
                    b'\\',
                    b'u',
                    HEX[c >> 12],
                    HEX[(c >> 8) & 0xf],
                    HEX[(c >> 4) & 0xf],
                    HEX[c & 0xf],
                ]);
            }
            c => json.extend_from_slice(c.encode_utf8(&mut utf8).as_bytes()),
        }
    }
}

#[cfg(test)]
#[path = "../../test/ctl/manifest/json.rs"]
mod tests;
