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

//! Element metadata wire format: an unknown drain code decodes as `Normal` and an unknown
//! value kind is an error.

use std::io::ErrorKind;

use beam_core::coders::{CoderError, DrainMode, ElementMetadata, ValueKind};

use super::common::{format_message, varints};

/// `Elements.ElementMetadata` field numbers for protocol buffer compatibility tests.
const FIELD_DRAIN: u32 = 1;
const FIELD_VALUE_KIND: u32 = 4;

/// Encodes a proto varint field: the key `(number << 3) | wire_type`, then the value.
fn varint_field(number: u32, value: i64) -> Vec<u8> {
    varints(&[i64::from(number) << 3, value])
}

/// Decodes a proto `body` wrapped in its varint length prefix and checks full consumption.
fn decode_body(body: &[u8]) -> Result<ElementMetadata, CoderError> {
    let mut wire = varints(&[body.len() as i64]);
    wire.extend_from_slice(body);
    let mut cursor = wire.as_slice();
    let decoded = ElementMetadata::decode(&mut cursor)?;
    assert!(cursor.is_empty(), "body {body:?} left trailing bytes");
    Ok(decoded)
}

#[test]
fn default_metadata_is_normal_insert() {
    let metadata = ElementMetadata::default();
    assert_eq!(metadata.drain, DrainMode::Normal);
    assert_eq!(metadata.value_kind, ValueKind::Insert);
    assert!(metadata.is_default());
    assert!(!metadata.is_draining());
}

#[test]
fn every_field_survives_a_round_trip() {
    // 130-byte tracestate forces a 2-byte varint length prefix on the heap encode path.
    let metadata = ElementMetadata {
        drain: DrainMode::Draining,
        value_kind: ValueKind::UpdateBefore,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: Some(format!("congo={}", "a".repeat(130))),
    };
    let mut bytes = Vec::new();
    metadata.encode(&mut bytes).expect("encode");
    assert_ne!(
        bytes[0] & 0x80,
        0,
        "payload >= 128 bytes needs a multi-byte varint length"
    );
    let mut cursor = bytes.as_slice();
    assert_eq!(
        ElementMetadata::decode(&mut cursor).expect("decode"),
        metadata
    );
    assert!(cursor.is_empty());
    assert!(metadata.is_draining());
    assert!(!metadata.is_default());
}

#[test]
fn encode_omits_default_drain_and_value_kind() {
    let md = |drain, value_kind| ElementMetadata {
        drain,
        value_kind,
        ..ElementMetadata::default()
    };
    let cases = [
        (ElementMetadata::default(), vec![0x00]),
        (
            md(DrainMode::Draining, ValueKind::Insert),
            vec![0x02, 0x08, 0x02],
        ),
        (
            md(DrainMode::Normal, ValueKind::UpdateBefore),
            vec![0x02, 0x20, 0x02],
        ),
        (
            md(DrainMode::Normal, ValueKind::UpdateAfter),
            vec![0x02, 0x20, 0x03],
        ),
        (
            md(DrainMode::Normal, ValueKind::Delete),
            vec![0x02, 0x20, 0x04],
        ),
        (
            md(DrainMode::Draining, ValueKind::Delete),
            vec![0x04, 0x08, 0x02, 0x20, 0x04],
        ),
        (
            ElementMetadata {
                traceparent: Some("tp".to_string()),
                ..ElementMetadata::default()
            },
            vec![0x04, 0x12, 0x02, b't', b'p'],
        ),
        (
            ElementMetadata {
                tracestate: Some("k=v".to_string()),
                ..ElementMetadata::default()
            },
            vec![0x05, 0x1A, 0x03, b'k', b'=', b'v'],
        ),
    ];

    for (metadata, expected) in cases {
        assert_eq!(metadata.is_default(), expected == [0x00], "{metadata:?}");
        let mut bytes = Vec::new();
        metadata.encode(&mut bytes).expect("encode");
        assert_eq!(bytes, expected, "{metadata:?}");
        let mut cursor = bytes.as_slice();
        assert_eq!(
            ElementMetadata::decode(&mut cursor).expect("decode"),
            metadata
        );
        assert!(cursor.is_empty(), "{metadata:?}");
    }
}

#[test]
fn explicit_default_enum_values_decode_as_default_metadata() {
    // Legacy encoders may emit explicit DrainMode.UNSPECIFIED (0), NOT_DRAINING (1),
    // VALUE_KIND_UNSPECIFIED (0), or INSERT (1).
    let mut legacy_combined = varint_field(FIELD_DRAIN, 1);
    legacy_combined.extend_from_slice(&varint_field(FIELD_VALUE_KIND, 1));

    for body in [
        varint_field(FIELD_DRAIN, 0),
        varint_field(FIELD_DRAIN, 1),
        varint_field(FIELD_VALUE_KIND, 0),
        varint_field(FIELD_VALUE_KIND, 1),
        legacy_combined,
    ] {
        assert_eq!(
            decode_body(&body).expect("explicit default decodes"),
            ElementMetadata::default(),
            "{body:?}"
        );
    }
}

#[test]
fn unrecognized_drain_code_decodes_as_normal() {
    // An unknown drain code decodes as `DrainMode::Normal`. A false drain would stop a healthy
    // pipeline.
    let decoded = decode_body(&varint_field(FIELD_DRAIN, 99)).expect("unrecognized drain decodes");
    assert_eq!(decoded, ElementMetadata::default());
}

#[test]
fn unknown_proto_fields_are_ignored() {
    let mut body = varint_field(FIELD_DRAIN, 2);
    body.extend_from_slice(&varint_field(7, 1234));
    let decoded = decode_body(&body).expect("unknown field is skipped");
    assert_eq!(decoded.drain, DrainMode::Draining);
    assert_eq!(decoded.value_kind, ValueKind::Insert);
}

#[test]
fn an_unrecognized_value_kind_is_rejected() {
    // Reject unknown value kinds rather than defaulting to INSERT.
    let msg = format_message(decode_body(&varint_field(FIELD_VALUE_KIND, 99)));
    assert!(
        msg.contains("99"),
        "the error should name the value it could not read, got: {msg}"
    );
}

#[test]
fn malformed_proto_bytes_inside_valid_frame_are_rejected() {
    // Field 1 varint key (0x08) with no value byte inside a 1-byte length frame.
    let bytes = [0x01u8, 0x08];
    let msg = format_message(ElementMetadata::decode(&mut bytes.as_slice()));
    assert!(msg.contains("malformed element metadata"), "{msg}");
}

#[test]
fn a_blob_shorter_than_its_length_is_an_eof_error() {
    // Declares 8, then 2^60, bytes and supplies three. Reserving 2^60 up front would abort.
    let huge = [
        0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x10, 0x08, 0x02, 0x20,
    ];
    for bytes in [&[8u8, 0x08, 0x02, 0x20][..], &huge[..]] {
        let err = ElementMetadata::decode(&mut &bytes[..]).expect_err("truncated");
        assert!(
            matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
            "{err:?}"
        );
    }
}

#[test]
fn a_negative_declared_length_is_rejected() {
    let bytes = varints(&[-1]);
    assert_eq!(
        format_message(ElementMetadata::decode(&mut bytes.as_slice())),
        "element metadata declares -1 bytes"
    );
}
