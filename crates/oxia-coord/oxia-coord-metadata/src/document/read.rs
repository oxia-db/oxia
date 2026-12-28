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

//! Reading a document as Go does: the YAML 1.1 of sigs.k8s.io/yaml, which makes JSON of it, then
//! protobuf's JSON mapping.
//!
//! The scalars are resolved here, by Go's rules, from the events of the parser of serde-saphyr. Its own
//! rules are close, but not the same, and Go relies on its own to leave a string without quotes: the
//! label `12e4567` is a string in Go, being too large for a float, and an infinite float there.

use std::collections::HashMap;

use serde_json::{Map, Number, Value};
use serde_saphyr::granit_parser::{Event, Parser, ScalarStyle, StrInput, Tag};

#[cfg(test)]
#[path = "../test/document/read.rs"]
mod tests;

/// What the aliases of a document may copy at most, in bytes of JSON: a document of a few lines could
/// otherwise take all the memory.
const MAX_ALIASED_BYTES: usize = 16 << 20;

/// The first document of `yaml`, as JSON, as Go's `YAMLToJSON`.
///
/// # Errors
///
/// What is wrong with the YAML, and where; or that it isn't a mapping, as when it is empty.
pub(super) fn yaml_to_json(yaml: &str) -> Result<Map<String, Value>, String> {
    let mut reader = Reader {
        events: Parser::new_from_str(yaml),
        anchors: HashMap::new(),
        aliased_bytes: 0,
    };
    let document = loop {
        match reader.next_event()? {
            Event::StreamStart { .. } | Event::DocumentStart { .. } => {}
            Event::StreamEnd { .. } => break Value::Null,
            node => break reader.read_node(node)?,
        }
    };
    match document {
        Value::Object(fields) => Ok(fields),
        Value::Null => Err("the document is empty".to_owned()),
        _ => Err("the document isn't a mapping".to_owned()),
    }
}

struct Reader<'a> {
    /// It limits how deep the nodes are, and with them the calls here.
    events: Parser<'a, StrInput<'a>>,
    /// The nodes that aliases can copy, once they are read whole.
    anchors: HashMap<usize, Value>,
    aliased_bytes: usize,
}

impl<'a> Reader<'a> {
    fn next_event(&mut self) -> Result<Event<'a>, String> {
        match self.events.next() {
            Some(Ok((event, _))) => Ok(event),
            Some(Err(error)) => Err(error.to_string()),
            // coverage-ignore: the parser ends with StreamEnd, and nothing reads past it
            None => Err("the document isn't complete".to_owned()),
        }
    }

    /// The node that starts with `event`.
    fn read_node(&mut self, event: Event<'a>) -> Result<Value, String> {
        let (anchor_id, node) = match event {
            Event::Scalar {
                value,
                style,
                anchor_id,
                tag,
                ..
            } => (anchor_id, to_scalar(&value, style, tag.as_deref())?),
            Event::SequenceStart { anchor_id, .. } => {
                let mut items = Vec::new();
                loop {
                    match self.next_event()? {
                        Event::SequenceEnd { .. } => break (anchor_id, Value::Array(items)),
                        item => items.push(self.read_node(item)?),
                    }
                }
            }
            Event::MappingStart { anchor_id, .. } => {
                let mut fields = Map::new();
                loop {
                    match self.next_event()? {
                        Event::MappingEnd { .. } => break (anchor_id, Value::Object(fields)),
                        key => self.read_field(key, &mut fields)?,
                    }
                }
            }
            Event::Alias { anchor_id, .. } => {
                let node = self.anchors.get(&anchor_id);
                let node = node.ok_or("an anchor contains an alias of itself")?;
                self.aliased_bytes += node.to_string().len();
                if self.aliased_bytes > MAX_ALIASED_BYTES {
                    return Err("the aliases copy too much".to_owned());
                }
                return Ok(node.clone());
            }
            // coverage-ignore: a node starts with one of the events above
            event => return Err(format!("{event:?} isn't a node")),
        };
        if anchor_id != 0 {
            self.anchors.insert(anchor_id, node.clone());
        }
        Ok(node)
    }

    /// Adds the field whose key starts with `key` to those of its mapping, in place of one of the same
    /// name. The fields that a merge key, `<<`, brings are added the same way.
    fn read_field(
        &mut self,
        key: Event<'a>,
        fields: &mut Map<String, Value>,
    ) -> Result<(), String> {
        let is_merge = matches!(&key, Event::Scalar { value, style, tag: None, .. }
            if value == "<<" && style.is_plain());
        let key = self.read_node(key)?;
        let value = self.next_event()?;
        let value = self.read_node(value)?;
        if !is_merge {
            fields.insert(to_key(key)?, value);
            return Ok(());
        }
        let merged = match value {
            Value::Array(items) => items,
            item => vec![item],
        };
        // The first one wins
        for item in merged.into_iter().rev() {
            let Value::Object(item) = item else {
                return Err("a merge key takes a mapping, or a sequence of them".to_owned());
            };
            fields.extend(item);
        }
        Ok(())
    }
}

fn to_scalar(text: &str, style: ScalarStyle, tag: Option<&Tag>) -> Result<Value, String> {
    match tag {
        None if style.is_plain() => Ok(resolve(text)),
        Some(tag) if tag.suffix() == "binary" => {
            Err("the bytes of a !!binary aren't text".to_owned())
        }
        Some(tag) if matches!(tag.core_suffix(), Some("bool" | "float" | "int" | "null")) => {
            Ok(resolve(text))
        }
        _ => Ok(text.into()),
    }
}

/// What a scalar without quotes is, as Go's `resolve`.
fn resolve(text: &str) -> Value {
    match text {
        "" | "~" | "null" | "Null" | "NULL" => Value::Null,
        "y" | "Y" | "yes" | "Yes" | "YES" | "true" | "True" | "TRUE" | "on" | "On" | "ON" => {
            Value::Bool(true)
        }
        "n" | "N" | "no" | "No" | "NO" | "false" | "False" | "FALSE" | "off" | "Off" | "OFF" => {
            Value::Bool(false)
        }
        _ => parse_number(text).map_or_else(|| text.into(), Value::Number),
    }
}

/// A number as Go reads it: with underscores anywhere, and in octal if it starts with a 0, unless only a
/// decimal can be written so, as `08`. One that is too large for a float isn't a number.
fn parse_number(text: &str) -> Option<Number> {
    if !text.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '+' | '-' | '.')) {
        return None;
    }
    let text = text.replace('_', "");
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(&text);
    let (radix, digits) = match unsigned.get(..2) {
        Some("0x" | "0X") => (16, &unsigned[2..]),
        Some("0o" | "0O") => (8, &unsigned[2..]),
        Some("0b" | "0B") => (2, &unsigned[2..]),
        Some(prefix) if prefix.starts_with('0') => (8, &unsigned[1..]),
        _ => (10, unsigned),
    };
    if digits.starts_with(|c: char| c.is_digit(radix))
        && let Ok(integer) = i128::from_str_radix(digits, radix)
    {
        let sign = if text.starts_with('-') { -1 } else { 1 };
        if let Some(number) = Number::from_i128(sign * integer) {
            return Some(number);
        }
    }
    // Not the words that Rust takes too, such as `-inf`
    let is_decimal = |c: char| c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E');
    if !unsigned.chars().all(is_decimal) {
        return None;
    }
    Number::from_f64(text.parse().ok()?)
}

/// The key of a field: the text of a scalar, once it is resolved, so `012` is `10`.
fn to_key(key: Value) -> Result<String, String> {
    match key {
        Value::String(key) => Ok(key),
        Value::Bool(key) => Ok(key.to_string()),
        Value::Number(key) => Ok(match key.as_f64() {
            Some(float) if key.is_f64() => format_float(float as f32),
            _ => key.to_string(),
        }),
        Value::Null => Err("the key of a mapping is null".to_owned()),
        Value::Array(_) | Value::Object(_) => {
            Err("the key of a mapping is a mapping or a sequence".to_owned())
        }
    }
}

/// As Go's `strconv.FormatFloat(value, 'g', -1, 32)`.
fn format_float(value: f32) -> String {
    let scientific = format!("{value:e}");
    let exponent = scientific.split_once('e');
    match exponent.map(|(digits, exponent)| (digits, exponent.parse::<i32>())) {
        Some((digits, Ok(exponent))) if !(-4..6).contains(&exponent) => {
            format!("{digits}e{exponent:+03}")
        }
        _ => value.to_string(),
    }
}
