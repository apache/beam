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

use beam_core::coders::{CausedByDrain, CoderError, ElementMetadata, ValueKind, VarIntCoder};

/// `Elements.ElementMetadata` field numbers for protocol buffer compatibility tests.
const FIELD_DRAIN: u32 = 1;
const FIELD_VALUE_KIND: u32 = 4;

/// Encodes a proto varint field: the key `(number << 3) | wire_type`, then the value.
fn varint_field(number: u32, value: i64) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint((i64::from(number)) << 3, &mut out).unwrap();
    VarIntCoder::encode_varint(value, &mut out).unwrap();
    out
}

/// Wraps proto `body` in the varint length prefix that the metadata blob of a pane has.
fn length_delimited(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint(body.len() as i64, &mut out).unwrap();
    out.extend_from_slice(body);
    out
}

fn round_trip(metadata: &ElementMetadata) -> ElementMetadata {
    let mut bytes = Vec::new();
    metadata.encode(&mut bytes).expect("encode");
    ElementMetadata::decode(&mut bytes.as_slice()).expect("decode")
}

#[test]
fn default_metadata_is_normal_insert() {
    let metadata = ElementMetadata::default();
    assert_eq!(metadata.drain, CausedByDrain::Normal);
    assert_eq!(metadata.value_kind, ValueKind::Insert);
    assert!(metadata.is_default());
    assert!(!metadata.is_draining());
}

#[test]
fn every_field_survives_a_round_trip() {
    let metadata = ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::UpdateBefore,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: Some("congo=t61rcWkgMzE".to_string()),
    };
    assert_eq!(round_trip(&metadata), metadata);
    assert!(metadata.is_draining());
    assert!(!metadata.is_default());
}

#[test]
fn empty_proto_decodes_as_default_metadata() {
    let bytes = [0x00u8];
    let mut cursor = bytes.as_slice();
    let decoded = ElementMetadata::decode(&mut cursor).expect("empty proto decodes");
    assert_eq!(decoded, ElementMetadata::default());
    assert!(cursor.is_empty());
}

#[test]
fn default_metadata_encodes_as_empty_proto() {
    let mut bytes = Vec::new();
    ElementMetadata::default()
        .encode(&mut bytes)
        .expect("default metadata encodes");
    assert_eq!(bytes, [0x00]);
}

#[test]
fn encode_omits_default_drain_and_value_kind() {
    let cases = [
        (
            ElementMetadata {
                drain: CausedByDrain::CausedByDrain,
                ..ElementMetadata::default()
            },
            vec![0x02, 0x08, 0x02],
        ),
        (
            ElementMetadata {
                value_kind: ValueKind::UpdateBefore,
                ..ElementMetadata::default()
            },
            vec![0x02, 0x20, 0x02],
        ),
        (
            ElementMetadata {
                value_kind: ValueKind::UpdateAfter,
                ..ElementMetadata::default()
            },
            vec![0x02, 0x20, 0x03],
        ),
        (
            ElementMetadata {
                value_kind: ValueKind::Delete,
                ..ElementMetadata::default()
            },
            vec![0x02, 0x20, 0x04],
        ),
        (
            ElementMetadata {
                drain: CausedByDrain::CausedByDrain,
                value_kind: ValueKind::Delete,
                ..ElementMetadata::default()
            },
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
    // Legacy encoders may emit explicit DRAIN_UNSPECIFIED (0), NOT_DRAINING (1), or INSERT (1).
    let mut legacy_combined = varint_field(FIELD_DRAIN, 1);
    legacy_combined.extend_from_slice(&varint_field(FIELD_VALUE_KIND, 1));

    for body in [
        varint_field(FIELD_DRAIN, 0),
        varint_field(FIELD_DRAIN, 1),
        varint_field(FIELD_VALUE_KIND, 1),
        legacy_combined,
    ] {
        let wire = length_delimited(&body);
        let mut cursor = wire.as_slice();
        let decoded = ElementMetadata::decode(&mut cursor).expect("explicit default decodes");
        assert_eq!(decoded, ElementMetadata::default(), "{body:?}");
        assert!(cursor.is_empty(), "{body:?}");
    }
}

#[test]
fn unspecified_value_kind_decodes_as_insert() {
    let body = varint_field(FIELD_VALUE_KIND, 0);
    let decoded = ElementMetadata::decode(&mut length_delimited(&body).as_slice())
        .expect("VALUE_KIND_UNSPECIFIED decodes");
    assert_eq!(decoded.value_kind, ValueKind::Insert);
}

#[test]
fn unrecognized_drain_code_decodes_as_normal() {
    // An unknown drain code decodes as NORMAL. A false drain would stop a healthy pipeline.
    let body = varint_field(FIELD_DRAIN, 99);
    let decoded = ElementMetadata::decode(&mut length_delimited(&body).as_slice())
        .expect("unrecognized drain decodes");
    assert_eq!(decoded.drain, CausedByDrain::Normal);
    assert_eq!(decoded.value_kind, ValueKind::Insert);
}

#[test]
fn absent_drain_decodes_as_normal_while_preserving_value_kind() {
    let body = varint_field(FIELD_VALUE_KIND, 4);
    let decoded = ElementMetadata::decode(&mut length_delimited(&body).as_slice())
        .expect("absent drain decodes");
    assert_eq!(decoded.drain, CausedByDrain::Normal);
    assert_eq!(decoded.value_kind, ValueKind::Delete);
}

#[test]
fn unknown_proto_fields_are_ignored() {
    let mut body = varint_field(FIELD_DRAIN, 2);
    body.extend_from_slice(&varint_field(7, 1234));
    let decoded = ElementMetadata::decode(&mut length_delimited(&body).as_slice())
        .expect("unknown field is skipped");
    assert_eq!(decoded.drain, CausedByDrain::CausedByDrain);
    assert_eq!(decoded.value_kind, ValueKind::Insert);
}

#[test]
fn an_unrecognized_value_kind_is_rejected() {
    // Reject unknown value kinds rather than defaulting to INSERT.
    let body = varint_field(FIELD_VALUE_KIND, 99);
    let err = ElementMetadata::decode(&mut length_delimited(&body).as_slice())
        .expect_err("an unknown value kind must be rejected");
    assert!(
        err.to_string().contains("99"),
        "the error should name the value it could not read, got: {err}"
    );
}

#[test]
fn malformed_proto_bytes_inside_valid_frame_are_rejected() {
    // Field 1 varint key (0x08) with no value byte inside a 1-byte length frame.
    let bytes = [0x01u8, 0x08];
    let err =
        ElementMetadata::decode(&mut bytes.as_slice()).expect_err("malformed protobuf must fail");
    assert!(matches!(err, CoderError::Format(_)), "{err:?}");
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
    let mut bytes = vec![0xFF; 9];
    bytes.push(0x01); // VarInt -1.
    let err = ElementMetadata::decode(&mut bytes.as_slice()).expect_err("negative");
    assert!(
        matches!(&err, CoderError::Format(msg) if msg == "element metadata declares -1 bytes"),
        "{err:?}"
    );
}
