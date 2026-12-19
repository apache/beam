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
    CausedByDrain, Coder, CoderError, Context, ElementMetadata, GlobalWindow, GlobalWindowCoder,
    IntervalWindow, IntervalWindowCoder, PaneInfo, ParamWindowedValueCoder, Timing, ValueKind,
    VarIntCoder, WindowedValue,
};

/// Byte appended after an encoded value so tests can prove a read stopped there.
const SENTINEL: u8 = 0xAB;

/// The interval window `[10ms, 20ms)`.
fn window_10_to_20() -> IntervalWindow {
    IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(20))
}

/// Builds a `param_windowed_value` payload: a windowed value of `bytes` whose element is an
/// empty placeholder.
fn payload<W, WC: Coder<W>>(
    window_coder: &WC,
    timestamp_millis: i64,
    windows: &[W],
    pane: PaneInfo,
) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&((timestamp_millis as u64) ^ (1u64 << 63)).to_be_bytes());
    payload.extend_from_slice(&(windows.len() as i32).to_be_bytes());
    for w in windows {
        window_coder
            .encode(w, &mut payload, Context::Nested)
            .unwrap();
    }
    pane.encode(false, &mut payload).unwrap();
    payload.push(0); // Placeholder element: empty bytes value.
    payload
}

// ---------------------------------------------------------------------------
// Payload parsing
// ---------------------------------------------------------------------------

#[test]
fn new_has_no_raw_payload() {
    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::new(
        VarIntCoder,
        WindowedValue::global((), 0),
    );
    assert_eq!(coder.payload(), None);
}

#[test]
fn payload_supplies_the_constants() {
    let windows = vec![window_10_to_20()];
    let bytes = payload(&IntervalWindowCoder, 1_000, &windows, PaneInfo::NO_FIRING);

    let coder = ParamWindowedValueCoder::<i64, _, IntervalWindow>::from_payload(
        VarIntCoder,
        &IntervalWindowCoder,
        &bytes,
    )
    .expect("payload should parse");

    let constants = coder.constants();
    assert_eq!(constants.timestamp_millis, 1_000);
    assert_eq!(constants.windows, windows);
    assert_eq!(constants.pane, PaneInfo::NO_FIRING);
}

#[test]
fn payload_is_retained_verbatim() {
    // The coder proto must re-emit byte for byte. Keeping the payload makes this lossless.
    // Constants may not round trip: an `Unknown`-timed pane always re-encodes without its
    // indices.
    let bytes = payload(&GlobalWindowCoder, 42, &[GlobalWindow], PaneInfo::NO_FIRING);

    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &bytes,
    )
    .unwrap();

    assert_eq!(coder.payload(), Some(bytes.as_slice()));
}

/// The payload for a global-window, NO_FIRING constant at timestamp 0, spelled
/// out byte by byte rather than produced by this file's `payload()` helper.
const GLOBAL_NO_FIRING_AT_EPOCH: [u8; 14] = [
    0x80, 0, 0, 0, 0, 0, 0, 0, // Timestamp 0 with flipped sign bit.
    0, 0, 0, 1,    // One global window (0 bytes).
    0x0F, // Pane: first | last | timing UNKNOWN (3 << 2).
    0x00, // Placeholder element: empty nested bytes value.
];

#[test]
fn a_golden_payload_parses() {
    // This test also checks the test helper, so the other payload tests build what they claim.
    assert_eq!(
        payload(&GlobalWindowCoder, 0, &[GlobalWindow], PaneInfo::NO_FIRING),
        GLOBAL_NO_FIRING_AT_EPOCH
    );

    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &GLOBAL_NO_FIRING_AT_EPOCH,
    )
    .expect("golden payload");
    let constants = coder.constants();
    assert_eq!(constants.timestamp_millis, 0);
    assert_eq!(constants.windows, vec![GlobalWindow]);
    assert_eq!(constants.pane, PaneInfo::NO_FIRING);
}

#[test]
fn a_payload_without_the_placeholder_element_is_rejected() {
    // Other SDKs decode the payload as a windowed value of bytes, so a bare header is
    // malformed. Accepting it would hide a producer bug until the payload reaches them.
    let header_only = &GLOBAL_NO_FIRING_AT_EPOCH[..13];
    let err = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        header_only,
    )
    .expect_err("the placeholder element is missing");
    assert!(
        matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
        "{err:?}"
    );
}

#[test]
fn payload_with_non_empty_placeholder_bytes_is_accepted() {
    let mut bytes = GLOBAL_NO_FIRING_AT_EPOCH[..13].to_vec();
    bytes.extend_from_slice(&[0x03, b'a', b'b', b'c']);
    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &bytes,
    )
    .expect("non-empty placeholder bytes parse");
    assert_eq!(coder.constants().timestamp_millis, 0);
    assert_eq!(coder.payload(), Some(bytes.as_slice()));
}

#[test]
fn payload_with_truncated_placeholder_bytes_is_rejected() {
    let mut bytes = GLOBAL_NO_FIRING_AT_EPOCH[..13].to_vec();
    bytes.extend_from_slice(&[0x05, b'a']);
    let err = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &bytes,
    )
    .expect_err("truncated placeholder must fail");
    assert!(
        matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
        "{err:?}"
    );
}

#[test]
fn payload_with_negative_placeholder_length_is_rejected() {
    let mut bytes = GLOBAL_NO_FIRING_AT_EPOCH[..13].to_vec();
    VarIntCoder::encode_varint(-1, &mut bytes).unwrap();
    let err = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &bytes,
    )
    .expect_err("negative placeholder length must fail");
    assert!(matches!(err, CoderError::Format(_)), "{err:?}");
}

#[test]
fn payload_with_trailing_bytes_is_accepted() {
    // Accept trailing bytes after the placeholder element. Other SDKs decode the payload with
    // a windowed value coder and do not check for trailing bytes. A rejection here would fail
    // pipelines that other SDKs accept.
    let mut bytes = payload(&GlobalWindowCoder, 42, &[GlobalWindow], PaneInfo::NO_FIRING);
    bytes.push(SENTINEL);

    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &bytes,
    )
    .expect("trailing bytes must be tolerated");

    assert_eq!(coder.constants().timestamp_millis, 42);
}

#[test]
fn payload_with_chunked_windows_parses() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&((1_000u64) ^ (1u64 << 63)).to_be_bytes());
    bytes.extend_from_slice(&(-1i32).to_be_bytes()); // Chunked iterable marker.
    VarIntCoder::encode_varint(1, &mut bytes).unwrap();
    IntervalWindowCoder
        .encode(&window_10_to_20(), &mut bytes, Context::Nested)
        .unwrap();
    VarIntCoder::encode_varint(0, &mut bytes).unwrap(); // End of chunked iterable.
    PaneInfo::NO_FIRING.encode(false, &mut bytes).unwrap();
    bytes.push(0x00);

    let coder = ParamWindowedValueCoder::<i64, _, IntervalWindow>::from_payload(
        VarIntCoder,
        &IntervalWindowCoder,
        &bytes,
    )
    .expect("chunked windows payload should parse");
    assert_eq!(coder.constants().windows, vec![window_10_to_20()]);
}

#[test]
fn payload_with_invalid_negative_window_count_is_rejected() {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(1u64 << 63).to_be_bytes());
    payload.extend_from_slice(&(-2i32).to_be_bytes());

    let err = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &payload,
    )
    .expect_err("an invalid negative window count must be rejected");
    assert!(matches!(err, CoderError::Format(_)), "{err:?}");
}

#[test]
fn payload_with_excessive_empty_windows_is_rejected() {
    // 14-byte payload claiming i32::MAX empty-encoded global windows must fail immediately.
    let mut payload = Vec::new();
    payload.extend_from_slice(&(1u64 << 63).to_be_bytes());
    payload.extend_from_slice(&i32::MAX.to_be_bytes());
    payload.push(0x0F);
    payload.push(0x00);

    let err = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &payload,
    )
    .expect_err("excessive empty-encoded windows must be rejected");
    assert!(matches!(err, CoderError::Format(_)), "{err:?}");
}

#[test]
fn payload_preserves_element_metadata() {
    let metadata = ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::Delete,
        traceparent: Some("00-abc-def-01".to_string()),
        tracestate: None,
    };
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(1u64 << 63).to_be_bytes());
    bytes.extend_from_slice(&1i32.to_be_bytes());
    PaneInfo::NO_FIRING.encode(true, &mut bytes).unwrap();
    metadata.encode(&mut bytes).unwrap();
    bytes.push(0x00);

    let coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        &bytes,
    )
    .expect("payload with element metadata should parse");
    assert_eq!(coder.constants().metadata, metadata);

    let decoded = coder.decode(&mut &[0x05][..], Context::Nested).unwrap();
    assert_eq!(decoded.metadata, metadata);
}

#[test]
fn payload_with_multi_byte_pane_parses() {
    // This pane has two trailing VarInt indices. A parser that reads only the leading byte
    // stops two bytes short. The placeholder element is then not at the expected position,
    // and the parser rejects the payload as truncated.
    let pane = PaneInfo::new(false, true, Timing::OnTime, Some(30), Some(40));
    let windows = [window_10_to_20()];
    let bytes = payload(&IntervalWindowCoder, 1_000, &windows, pane);
    assert_eq!(
        bytes.len(),
        payload(&IntervalWindowCoder, 1_000, &windows, PaneInfo::NO_FIRING).len() + 2,
        "the pane must carry two trailing VarInt indices"
    );

    let coder = ParamWindowedValueCoder::<i64, _, IntervalWindow>::from_payload(
        VarIntCoder,
        &IntervalWindowCoder,
        &bytes,
    )
    .expect("a payload with a multi-byte pane should parse");

    let constants = coder.constants();
    assert_eq!(constants.timestamp_millis, 1_000);
    assert_eq!(constants.pane, pane);
    assert_eq!(constants.windows, windows);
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
fn interval_param_coder_restores_interval_windows_and_pane() {
    let windows = vec![window_10_to_20()];
    let pane = PaneInfo::new(false, true, Timing::OnTime, Some(30), Some(40));
    let coder = ParamWindowedValueCoder::<i64, _, IntervalWindow>::new(
        VarIntCoder,
        WindowedValue::new((), 1_000, windows.clone(), pane),
    );
    assert_eq!(
        coder.decode(&mut &[0x02][..], Context::Nested).unwrap(),
        WindowedValue::new(2, 1_000, windows, pane)
    );
}
