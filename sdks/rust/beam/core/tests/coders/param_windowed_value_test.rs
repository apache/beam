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

//! Tests for `beam:coder:param_windowed_value:v1`.
//!
//! This coder splits a windowed value in two. The element goes on the wire. The timestamp,
//! windows, pane, and optional element metadata are constants parsed once from the coder proto
//! payload. These tests check payload parsing, payload retention, boundary validation, and wire
//! encoding.

use std::io::ErrorKind;

use beam_core::Instant;
use beam_core::coders::{
    BytesCoder, Coder, CoderError, Context, DrainMode, ElementMetadata, GlobalWindow,
    GlobalWindowCoder, IntervalWindow, IntervalWindowCoder, PaneInfo, ParamWindowedValueCoder,
    Timing, ValueKind, VarIntCoder, WindowedValue,
};

use super::common::{beam_timestamp, format_message, varints};

/// Byte appended after an encoded value so tests can prove a read stopped there.
const SENTINEL: u8 = 0xAB;

/// Golden payload for a global-window, NO_FIRING constant at timestamp 0.
const GLOBAL_NO_FIRING_AT_EPOCH: [u8; 14] = [
    0x80, 0, 0, 0, 0, 0, 0, 0, // Timestamp 0 with flipped sign bit.
    0, 0, 0, 1,    // One global window (0 bytes).
    0x0F, // Pane: first | last | timing UNKNOWN (3 << 2).
    0x00, // Placeholder element: empty nested bytes value.
];

fn window_10_to_20() -> IntervalWindow {
    IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(20))
}

fn global_from_payload(
    bytes: &[u8],
) -> Result<ParamWindowedValueCoder<i64, VarIntCoder, GlobalWindow>, CoderError> {
    ParamWindowedValueCoder::from_payload(VarIntCoder, &GlobalWindowCoder, bytes)
}

fn interval_from_payload(
    bytes: &[u8],
) -> Result<ParamWindowedValueCoder<i64, VarIntCoder, IntervalWindow>, CoderError> {
    ParamWindowedValueCoder::from_payload(VarIntCoder, &IntervalWindowCoder, bytes)
}

// ---------------------------------------------------------------------------
// Payload parsing
// ---------------------------------------------------------------------------

#[test]
fn golden_payload_parses_and_retains_payload_verbatim() {
    let coder = global_from_payload(&GLOBAL_NO_FIRING_AT_EPOCH).expect("golden payload");
    let constants = coder.constants();
    assert_eq!(constants.timestamp_millis, 0);
    assert_eq!(constants.windows, vec![GlobalWindow]);
    assert_eq!(constants.pane, PaneInfo::NO_FIRING);
    assert_eq!(coder.payload(), Some(GLOBAL_NO_FIRING_AT_EPOCH.as_slice()));
    assert_eq!(coder.clone().payload(), coder.payload());
}

#[test]
fn standard_coders_yaml_vectors_parse_and_decode() {
    // Official interval-window vector carrying a multi-byte TAG_TWO_INDICES pane.
    let interval_payload: &[u8] = &[
        0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xE8, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x14, 0x0A, 0x26, 0x1E, 0x28, 0x00,
    ];
    let interval_coder =
        interval_from_payload(interval_payload).expect("standard_coders.yaml interval payload");
    assert_eq!(interval_coder.payload(), Some(interval_payload));
    assert_eq!(
        interval_coder
            .decode(&mut &[0x02][..], Context::Nested)
            .unwrap(),
        WindowedValue::new(
            2,
            1_000,
            vec![window_10_to_20()],
            PaneInfo::new(false, true, Timing::OnTime, Some(30), Some(40)),
        )
    );

    let global_payload: &[u8] = &[
        0x7F, 0xDF, 0x3B, 0x64, 0x5A, 0x1C, 0xAC, 0x09, 0x00, 0x00, 0x00, 0x01, 0x0F, 0x00,
    ];
    let global_coder =
        global_from_payload(global_payload).expect("standard_coders.yaml global payload");
    assert_eq!(
        global_coder
            .decode(&mut &[0x02][..], Context::Nested)
            .unwrap(),
        WindowedValue::global(2, -9_223_372_036_854_775)
    );
}

#[test]
fn payload_accepts_whole_stream_and_nested_placeholders() {
    // Python writes WholeStream bytes (empty or raw remainder), while Java writes nested bytes.
    let neg_varint = varints(&[-1]);
    let suffixes: [&[u8]; 6] = [
        &[],
        &[0x00, SENTINEL],
        &[0x03, b'a', b'b', b'c'],
        b"abc",
        &[0x05, b'a'],
        &neg_varint,
    ];
    for suffix in suffixes {
        let mut bytes = GLOBAL_NO_FIRING_AT_EPOCH[..13].to_vec();
        bytes.extend_from_slice(suffix);
        let coder = global_from_payload(&bytes).expect("placeholder bytes must parse");
        assert_eq!(coder.constants().timestamp_millis, 0);
        assert_eq!(coder.constants().windows, vec![GlobalWindow]);
        assert_eq!(coder.constants().pane, PaneInfo::NO_FIRING);
        assert_eq!(coder.payload(), Some(bytes.as_slice()));
    }
}

#[test]
fn payload_with_truncated_header_is_rejected() {
    let header = &GLOBAL_NO_FIRING_AT_EPOCH[..12];
    let metadata_missing_len = [header, &[0x8F]].concat();
    let metadata_truncated_body = [header, &[0x8F, 0x05, 0x08]].concat();
    let pane_truncated = [header, &[0x26, 30]].concat();

    let cases: [&[u8]; 6] = [
        &GLOBAL_NO_FIRING_AT_EPOCH[..4],  // Truncated timestamp.
        &GLOBAL_NO_FIRING_AT_EPOCH[..10], // Truncated window count.
        header,                           // Missing pane byte.
        &pane_truncated,
        &metadata_missing_len,
        &metadata_truncated_body,
    ];
    for truncated in cases {
        let err = global_from_payload(truncated).expect_err("truncated payload header must fail");
        assert!(
            matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
            "case {truncated:?}: {err:?}"
        );
    }

    // Truncated non-empty window (interval window missing span varint).
    let interval_truncated = [header, &beam_timestamp(0)].concat();
    let err = interval_from_payload(&interval_truncated)
        .expect_err("truncated interval window must fail");
    assert!(
        matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
        "{err:?}"
    );
}

#[test]
fn payload_with_chunked_windows_parses() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&beam_timestamp(1_000));
    bytes.extend_from_slice(&(-1i32).to_be_bytes()); // Chunked iterable marker.
    bytes.extend_from_slice(&varints(&[1]));
    IntervalWindowCoder
        .encode(&window_10_to_20(), &mut bytes, Context::Nested)
        .unwrap();
    bytes.extend_from_slice(&varints(&[0])); // End of chunked iterable.
    PaneInfo::NO_FIRING.encode(false, &mut bytes).unwrap();
    bytes.push(0x00);

    let coder = interval_from_payload(&bytes).expect("chunked windows payload should parse");
    assert_eq!(coder.constants().windows, vec![window_10_to_20()]);
}

#[test]
fn payload_with_invalid_window_count_is_rejected() {
    for (count, tail, expected) in [
        (-2i32, &[][..], "Invalid iterable count: -2"),
        (i32::MAX, &[0x0F, 0x00][..], "1024"),
    ] {
        let mut payload = Vec::new();
        payload.extend_from_slice(&beam_timestamp(0));
        payload.extend_from_slice(&count.to_be_bytes());
        payload.extend_from_slice(tail);

        let msg = format_message(global_from_payload(&payload));
        assert!(msg.contains(expected), "{count}: {msg}");
    }
}

#[test]
fn payload_preserves_element_metadata() {
    let metadata = ElementMetadata {
        drain: DrainMode::Draining,
        value_kind: ValueKind::Delete,
        traceparent: Some("00-abc-def-01".to_string()),
        tracestate: None,
    };
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&beam_timestamp(0));
    bytes.extend_from_slice(&1i32.to_be_bytes());
    PaneInfo::NO_FIRING.encode(true, &mut bytes).unwrap();
    metadata.encode(&mut bytes).unwrap();
    bytes.push(0x00);

    let coder = global_from_payload(&bytes).expect("payload with element metadata should parse");
    assert_eq!(coder.constants().metadata, metadata);

    let decoded = coder.decode(&mut &[0x05][..], Context::Nested).unwrap();
    assert_eq!(decoded.metadata, metadata);
}

// ---------------------------------------------------------------------------
// Wire encoding
// ---------------------------------------------------------------------------

#[test]
fn global_param_coder_encodes_only_the_element_and_restores_constants() {
    // The element's own timestamp, windows and pane are dropped: decode returns the constants.
    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::new(
        VarIntCoder,
        WindowedValue::new((), 1_000, vec![GlobalWindow], PaneInfo::NO_FIRING),
    );
    assert_eq!(coder.payload(), None);

    let mut buf = Vec::new();
    coder
        .encode(
            &WindowedValue::new(
                7,
                999_999,
                vec![GlobalWindow],
                PaneInfo::ON_TIME_AND_ONLY_FIRING,
            ),
            &mut buf,
            Context::Nested,
        )
        .unwrap();
    assert_eq!(buf, vec![0x07], "no windowed value header may be written");
    assert_eq!(
        coder.decode(&mut &buf[..], Context::Nested).unwrap(),
        WindowedValue::new(7, 1_000, vec![GlobalWindow], PaneInfo::NO_FIRING)
    );
}

#[test]
fn param_coder_forwards_context_and_stops_at_sentinel() {
    let coder = ParamWindowedValueCoder::<Vec<u8>, _, GlobalWindow>::new(
        BytesCoder,
        WindowedValue::global((), 42),
    );
    let input = WindowedValue::global(b"abc".to_vec(), 999);
    let expected = WindowedValue::global(b"abc".to_vec(), 42);

    for (context, expected_wire, tail) in [
        (
            Context::Nested,
            &[0x03, b'a', b'b', b'c'][..],
            &[SENTINEL][..],
        ),
        (Context::WholeStream, b"abc", &[][..]),
    ] {
        let mut wire = Vec::new();
        coder.encode(&input, &mut wire, context).unwrap();
        assert_eq!(wire, expected_wire);

        wire.extend_from_slice(tail);
        let mut cursor = wire.as_slice();
        assert_eq!(coder.decode(&mut cursor, context).unwrap(), expected);
        assert_eq!(cursor, tail);
    }
}
