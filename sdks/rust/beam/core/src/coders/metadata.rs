/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Element metadata: per-element data that the runner writes after the pane.

use std::io::Write;

use beam_model::fn_execution::elements::{
    ElementMetadata as ElementMetadataProto, drain_mode, value_kind,
};
use prost::Message;

use super::standard::{VarIntCoder, take_bytes};
use super::traits::CoderError;

/// Marks whether an element comes from a drain.
///
/// During a drain, sources stop and the pipeline finishes in-flight elements. A DoFn can read this
/// flag to avoid scheduling more work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum DrainMode {
    /// Normal processing.
    #[default]
    Normal,
    /// The pipeline processes this element during a drain.
    Draining,
}

/// The change-data-capture operation an element represents.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ValueKind {
    /// The source system created a new record. An absent kind also means insert.
    #[default]
    Insert,
    /// The state of a record immediately before an update.
    UpdateBefore,
    /// The state of a record immediately after an update.
    UpdateAfter,
    /// The source system removed an existing record.
    Delete,
}

/// Per-element metadata encoded after the pane.
///
/// The wire encoding is a length-prefixed `Elements.ElementMetadata` proto. The `0x80` pane bit
/// marks it, and a reader can skip contents it cannot interpret.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ElementMetadata {
    /// Whether the pipeline processes this element during a drain.
    pub drain: DrainMode,
    /// Change-data-capture operation represented by this element.
    pub value_kind: ValueKind,
    /// W3C trace context identifying the request this element belongs to.
    pub traceparent: Option<String>,
    /// W3C trace context vendor state accompanying `traceparent`.
    pub tracestate: Option<String>,
}

impl ElementMetadata {
    /// Returns true if every field is default.
    ///
    /// `WindowedValueCoder` omits default metadata on encode.
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }

    /// Returns true if this element comes from a drain.
    pub fn is_draining(&self) -> bool {
        self.drain == DrainMode::Draining
    }

    /// Writes a length-prefixed proto, omitting default `drain` and `value_kind` fields.
    pub fn encode(&self, writer: &mut impl Write) -> Result<(), CoderError> {
        let drain = match self.drain {
            DrainMode::Normal => None,
            DrainMode::Draining => Some(drain_mode::Enum::Draining as i32),
        };
        let value_kind = match self.value_kind {
            ValueKind::Insert => None,
            ValueKind::UpdateBefore => Some(value_kind::Enum::UpdateBefore as i32),
            ValueKind::UpdateAfter => Some(value_kind::Enum::UpdateAfter as i32),
            ValueKind::Delete => Some(value_kind::Enum::Delete as i32),
        };
        if self.traceparent.is_none() && self.tracestate.is_none() {
            // Drain (field 1) and value_kind (field 4) fit in 4 proto bytes, so length plus body
            // stay on the stack with no allocation.
            let proto = ElementMetadataProto {
                drain,
                traceparent: None,
                tracestate: None,
                value_kind,
            };
            let len = proto.encoded_len();
            let mut buf = [0u8; 5];
            if len < buf.len() {
                buf[0] = len as u8;
                let mut body = &mut buf[1..=len];
                proto.encode(&mut body).map_err(|e| {
                    CoderError::Format(format!("failed to encode element metadata: {e}"))
                })?;
                writer.write_all(&buf[..=len])?;
                return Ok(());
            }
        }
        // Traced metadata carries owned W3C trace strings for protobuf serialization.
        let bytes = ElementMetadataProto {
            drain,
            traceparent: self.traceparent.clone(),
            tracestate: self.tracestate.clone(),
            value_kind,
        }
        .encode_to_vec();

        let wire_len = i64::try_from(bytes.len()).map_err(|_| {
            CoderError::Format(format!(
                "element metadata length {} exceeds i64",
                bytes.len()
            ))
        })?;
        VarIntCoder::encode_varint(wire_len, writer)?;
        writer.write_all(&bytes)?;
        Ok(())
    }

    /// Reads a length-prefixed metadata proto.
    ///
    /// Returns [`CoderError::Format`] for negative lengths, malformed protobuf bytes, or unknown
    /// value kinds, and [`CoderError::Io`] (`UnexpectedEof` on truncated input, `InvalidData` on
    /// an overlong length varint).
    pub fn decode(input: &mut &[u8]) -> Result<Self, CoderError> {
        let raw_len = VarIntCoder::decode_varint(input)?;
        if raw_len < 0 {
            return Err(CoderError::Format(format!(
                "element metadata declares {raw_len} bytes"
            )));
        }
        let len = usize::try_from(raw_len).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("element metadata declares {raw_len} bytes"),
            )
        })?;
        let proto = ElementMetadataProto::decode(take_bytes(input, len)?)
            .map_err(|e| CoderError::Format(format!("malformed element metadata: {e}")))?;

        // Only an explicit DRAINING value is a drain, also for an unknown value from a newer
        // runner: a false drain would stop a healthy pipeline.
        let drain = if proto.drain == Some(drain_mode::Enum::Draining as i32) {
            DrainMode::Draining
        } else {
            DrainMode::Normal
        };

        // A guess of INSERT could turn a delete into an insert without an error.
        let value_kind = match proto.value_kind {
            None => ValueKind::Insert,
            Some(raw) => match value_kind::Enum::try_from(raw) {
                Ok(value_kind::Enum::ValueKindUnspecified | value_kind::Enum::Insert) => {
                    ValueKind::Insert
                }
                Ok(value_kind::Enum::UpdateBefore) => ValueKind::UpdateBefore,
                Ok(value_kind::Enum::UpdateAfter) => ValueKind::UpdateAfter,
                Ok(value_kind::Enum::Delete) => ValueKind::Delete,
                Err(_) => {
                    return Err(CoderError::Format(format!("unrecognized value kind {raw}")));
                }
            },
        };

        Ok(Self {
            drain,
            value_kind,
            traceparent: proto.traceparent,
            tracestate: proto.tracestate,
        })
    }
}
