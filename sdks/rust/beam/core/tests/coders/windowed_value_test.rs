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

//! Tests for `IntervalWindow`, `GlobalWindow`, `WindowedValue`, and their standard coders.

use std::fmt::Debug;
use std::time::Duration;

use beam_core::Instant;
use beam_core::coders::{
    BytesCoder, Coder, Context, DrainMode, ElementMetadata, GlobalWindow, GlobalWindowCoder,
    IntervalWindow, IntervalWindowCoder, LengthPrefixCoder, PaneInfo, ParamWindowedValueCoder,
    Timing, ValueKind, VarIntCoder, WindowedValue, WindowedValueCoder,
};

use super::common::{beam_timestamp, format_message};

fn assert_wire_round_trip<T, C>(coder: &C, value: &T, wire: &[u8])
where
    T: Debug + PartialEq,
    C: Coder<T>,
{
    let mut encoded = Vec::new();
    coder.encode(value, &mut encoded, Context::Nested).unwrap();
    assert_eq!(encoded, wire);

    let mut cursor = wire;
    let decoded = coder.decode(&mut cursor, Context::Nested).unwrap();
    assert_eq!(decoded, *value);
    assert!(cursor.is_empty());
}

// ---------------------------------------------------------------------------
// IntervalWindow
// ---------------------------------------------------------------------------

#[test]
fn interval_window_bounds_and_display() {
    let w = IntervalWindow::new(Instant::from_millis(100), Instant::from_millis(250));
    assert_eq!(w.duration(), Duration::from_millis(150));
    assert_eq!(w.max_timestamp(), Instant::from_millis(249));
    assert!(w.contains(Instant::from_millis(100)));
    assert!(w.contains(Instant::from_millis(249)));
    assert!(!w.contains(Instant::from_millis(99)));
    assert!(!w.contains(Instant::from_millis(250)));
    assert_eq!(
        w.to_string(),
        format!(
            "[{}..{})",
            Instant::from_millis(100),
            Instant::from_millis(250)
        )
    );
}

#[test]
fn interval_window_duration_handles_inverted_and_extreme_bounds() {
    let inverted = IntervalWindow::new(Instant::from_millis(50), Instant::from_millis(10));
    assert_eq!(inverted.duration(), Duration::ZERO);

    let full_range = IntervalWindow::new(
        Instant::from_millis(i64::MIN),
        Instant::from_millis(i64::MAX),
    );
    assert_eq!(full_range.duration(), Duration::from_millis(u64::MAX));
}

#[test]
fn interval_window_max_timestamp_handles_below_instant_min_and_i64_min() {
    let below_min = IntervalWindow::new(
        Instant::from_millis(Instant::MIN.as_millis() - 20),
        Instant::from_millis(Instant::MIN.as_millis() - 10),
    );
    assert_eq!(
        below_min.max_timestamp(),
        Instant::from_millis(Instant::MIN.as_millis() - 11)
    );
    assert!(below_min.contains(below_min.max_timestamp()));

    let at_i64_min = IntervalWindow::new(
        Instant::from_millis(i64::MIN),
        Instant::from_millis(i64::MIN),
    );
    assert_eq!(at_i64_min.max_timestamp(), Instant::from_millis(i64::MIN));
}

#[test]
fn interval_window_intersects_and_span() {
    let a = IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(20));
    let b = IntervalWindow::new(Instant::from_millis(15), Instant::from_millis(30));
    let adjacent = IntervalWindow::new(Instant::from_millis(20), Instant::from_millis(30));
    let empty = IntervalWindow::new(Instant::from_millis(15), Instant::from_millis(15));
    let inverted = IntervalWindow::new(Instant::from_millis(18), Instant::from_millis(12));
    assert!(a.intersects(&b));
    assert!(b.intersects(&a));
    assert!(!a.intersects(&adjacent));
    assert!(!adjacent.intersects(&a));
    assert!(!a.intersects(&empty));
    assert!(!empty.intersects(&a));
    assert!(!a.intersects(&inverted));
    assert!(!inverted.intersects(&a));
    let expected_span = IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(30));
    assert_eq!(a.span(&b), expected_span);
    assert_eq!(b.span(&a), expected_span);
}

// ---------------------------------------------------------------------------
// IntervalWindowCoder and GlobalWindowCoder (standard_coders.yaml vectors)
// ---------------------------------------------------------------------------

#[test]
fn interval_window_coder_matches_standard_coders_yaml_vectors() {
    let cases: &[(&[u8], i64, i64)] = &[
        (
            &[
                0x80, 0x00, 0x01, 0x52, 0x9A, 0xA4, 0x9B, 0x68, 0x80, 0xDD, 0xDB, 0x01,
            ],
            1_454_293_425_000,
            3_600_000,
        ),
        (
            &[
                0x80, 0x00, 0x01, 0x53, 0x34, 0xEC, 0x74, 0xE8, 0x80, 0x90, 0xFB, 0xD3, 0x09,
            ],
            1_456_881_825_000,
            2_592_000_000,
        ),
        (
            &[0x7F, 0xDF, 0x3B, 0x64, 0x5A, 0x1C, 0xAD, 0x76, 0xED, 0x02],
            -9_223_372_036_854_410,
            365,
        ),
        (
            &[0x80, 0x20, 0xC4, 0x9B, 0xA5, 0xE3, 0x53, 0xF7, 0x00],
            9_223_372_036_854_775,
            0,
        ),
    ];

    for &(wire, end, span) in cases {
        let expected =
            IntervalWindow::new(Instant::from_millis(end - span), Instant::from_millis(end));
        assert_wire_round_trip(&IntervalWindowCoder, &expected, wire);
    }
}

#[test]
fn interval_window_coder_rejects_span_overflow_on_encode() {
    let huge = IntervalWindow::new(Instant::from_millis(i64::MIN), Instant::from_millis(1));
    let msg = format_message(IntervalWindowCoder.encode(&huge, &mut Vec::new(), Context::Nested));
    assert!(msg.contains("overflows"), "{msg}");
}

#[test]
fn interval_window_coder_rejects_span_overflow_on_decode() {
    // End = i64::MIN (shifted 0x00..00), span = 1 => i64::MIN - 1 overflows.
    let wire = [0x00u8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01];
    let msg = format_message(IntervalWindowCoder.decode(&mut wire.as_slice(), Context::Nested));
    assert!(msg.contains("overflows"), "{msg}");
}

#[test]
fn global_window_coder_writes_and_reads_no_bytes() {
    let mut buf = Vec::new();
    GlobalWindowCoder
        .encode(&GlobalWindow, &mut buf, Context::Nested)
        .unwrap();
    assert!(buf.is_empty());

    let mut cursor = &[0xABu8][..];
    assert_eq!(
        GlobalWindowCoder
            .decode(&mut cursor, Context::Nested)
            .unwrap(),
        GlobalWindow
    );
    assert_eq!(cursor, &[0xAB]);
}

// ---------------------------------------------------------------------------
// WindowedValue and WindowedValueCoder (standard_coders.yaml vectors)
// ---------------------------------------------------------------------------

#[test]
fn windowed_value_helpers_preserve_timestamp_windows_pane_and_metadata() {
    let global = WindowedValue::global_at(42i64, Instant::from_millis(5_000));
    assert_eq!(global.value, 42);
    assert_eq!(global.timestamp(), Instant::from_millis(5_000));
    assert_eq!(global.windows, vec![GlobalWindow]);
    assert_eq!(global.pane, PaneInfo::NO_FIRING);
    assert_eq!(global.metadata, ElementMetadata::default());

    let windows = vec![
        IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(20)),
        IntervalWindow::new(Instant::from_millis(20), Instant::from_millis(30)),
    ];
    let pane = PaneInfo::new(false, true, Timing::Late, Some(3), Some(1));
    let metadata = ElementMetadata {
        drain: DrainMode::Draining,
        value_kind: ValueKind::UpdateAfter,
        traceparent: Some("00-abc-def-01".to_string()),
        tracestate: Some("k=v".to_string()),
    };
    let wv =
        WindowedValue::new(42i64, 5_000, windows.clone(), pane).with_metadata(metadata.clone());

    let mapped = wv.with_value("x");
    assert_eq!(mapped.value, "x");
    assert_eq!(mapped.timestamp_millis, 5_000);
    assert_eq!(mapped.windows, windows);
    assert_eq!(mapped.pane, pane);
    assert_eq!(mapped.metadata, metadata);

    let moved = wv.into_value(99u8);
    assert_eq!(moved.value, 99u8);
    assert_eq!(moved.timestamp_millis, 5_000);
    assert_eq!(moved.windows, windows);
    assert_eq!(moved.pane, pane);
    assert_eq!(moved.metadata, metadata);
}

#[test]
fn windowed_value_coder_global_matches_standard_coders_yaml_vector() {
    let wire: &[u8] = &[
        0x80, 0x00, 0x01, 0x52, 0x9A, 0xA4, 0x9B, 0x68, 0x00, 0x00, 0x00, 0x01, 0x0F, 0x02,
    ];
    let expected = WindowedValue::global(2i64, 1_454_293_425_000);
    assert_wire_round_trip(&WindowedValueCoder::new(VarIntCoder), &expected, wire);
}

#[test]
fn windowed_value_coder_interval_matches_standard_coders_yaml_vectors() {
    let coder = WindowedValueCoder::with_window_coder(VarIntCoder, IntervalWindowCoder);
    let cases: &[(&[u8], WindowedValue<i64, IntervalWindow>)] = &[
        (
            &[
                0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xF9, 0xE5, 0x80, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00,
                0x01, 0x52, 0x9A, 0xA4, 0x9B, 0x68, 0xC0, 0x8B, 0x11, 0x0F, 0x04,
            ],
            WindowedValue::new(
                4i64,
                -400_000,
                vec![IntervalWindow::new(
                    Instant::from_millis(1_454_293_425_000 - 280_000),
                    Instant::from_millis(1_454_293_425_000),
                )],
                PaneInfo::NO_FIRING,
            ),
        ),
        (
            &[
                0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x9C, 0x00, 0x00, 0x00, 0x02, 0x80, 0x00,
                0x01, 0x52, 0x9A, 0xA4, 0x9B, 0x68, 0x80, 0xDD, 0xDB, 0x01, 0x7F, 0xDF, 0x3B, 0x64,
                0x5A, 0x1C, 0xAD, 0x76, 0xED, 0x02, 0x0F, 0x02,
            ],
            WindowedValue::new(
                2i64,
                -100,
                vec![
                    IntervalWindow::new(
                        Instant::from_millis(1_454_293_425_000 - 3_600_000),
                        Instant::from_millis(1_454_293_425_000),
                    ),
                    IntervalWindow::new(
                        Instant::from_millis(-9_223_372_036_854_410 - 365),
                        Instant::from_millis(-9_223_372_036_854_410),
                    ),
                ],
                PaneInfo::NO_FIRING,
            ),
        ),
    ];

    for (wire, expected) in cases {
        assert_wire_round_trip(&coder, expected, wire);
    }
}

#[test]
fn windowed_value_coder_handles_empty_windows_and_whole_stream_context() {
    let coder = WindowedValueCoder::new(BytesCoder);
    let value = WindowedValue::new(
        b"abc".to_vec(),
        0,
        Vec::<GlobalWindow>::new(),
        PaneInfo::NO_FIRING,
    );

    for (context, expected_tail) in [
        (Context::Nested, &[0x03, b'a', b'b', b'c'][..]),
        (Context::WholeStream, b"abc"),
    ] {
        let mut encoded = Vec::new();
        coder.encode(&value, &mut encoded, context).unwrap();
        assert_eq!(&encoded[13..], expected_tail);
        assert_eq!(
            coder.decode(&mut encoded.as_slice(), context).unwrap(),
            value
        );
    }

    // Windows always encode in Nested context even when the outer coder uses WholeStream.
    let bytes_win_coder = WindowedValueCoder::with_window_coder(BytesCoder, BytesCoder);
    let with_bytes_win = WindowedValue::new(
        b"elem".to_vec(),
        0,
        vec![b"win".to_vec()],
        PaneInfo::NO_FIRING,
    );
    let mut whole = Vec::new();
    bytes_win_coder
        .encode(&with_bytes_win, &mut whole, Context::WholeStream)
        .unwrap();
    assert_eq!(
        &whole[12..],
        &[0x03, b'w', b'i', b'n', 0x0F, b'e', b'l', b'e', b'm']
    );
    assert_eq!(
        bytes_win_coder
            .decode(&mut whole.as_slice(), Context::WholeStream)
            .unwrap(),
        with_bytes_win
    );
}

#[test]
fn windowed_value_coder_decodes_chunked_windows() {
    let coder = WindowedValueCoder::new(VarIntCoder);
    let mut wire = Vec::new();
    wire.extend_from_slice(&beam_timestamp(0));
    wire.extend_from_slice(&(-1i32).to_be_bytes()); // Chunked iterable.
    wire.push(0x02); // 2 global windows.
    wire.push(0x00); // End of chunks.
    wire.push(0x0F); // NO_FIRING.
    wire.push(0x07); // Element 7.

    let decoded = coder.decode(&mut wire.as_slice(), Context::Nested).unwrap();
    assert_eq!(
        decoded,
        WindowedValue::new(7, 0, vec![GlobalWindow, GlobalWindow], PaneInfo::NO_FIRING)
    );
}

#[test]
fn windowed_value_coder_rejects_excessive_empty_windows_on_encode_and_decode() {
    let coder = WindowedValueCoder::new(VarIntCoder);
    let too_many = WindowedValue::new(1i64, 0, vec![GlobalWindow; 1_025], PaneInfo::NO_FIRING);
    // Keep prior prefix intact when encode fails in header or element encoding.
    let mut out = vec![0xAA];
    let encode_msg = format_message(coder.encode(&too_many, &mut out, Context::Nested));
    assert!(encode_msg.contains("1024"), "{encode_msg}");
    assert_eq!(out, [0xAA], "failed header encode must roll back output");

    let bad_elem = WindowedValue::global(
        IntervalWindow::new(Instant::from_millis(i64::MIN), Instant::from_millis(1)),
        0,
    )
    .with_metadata(ElementMetadata {
        drain: DrainMode::Draining,
        ..ElementMetadata::default()
    });
    let elem_coder = WindowedValueCoder::new(IntervalWindowCoder).with_element_metadata();
    let elem_msg = format_message(elem_coder.encode(&bad_elem, &mut out, Context::Nested));
    assert!(elem_msg.contains("overflows"), "{elem_msg}");
    assert_eq!(out, [0xAA], "failed element encode must roll back output");

    let mut wire = Vec::new();
    wire.extend_from_slice(&beam_timestamp(0));
    wire.extend_from_slice(&1_025i32.to_be_bytes());
    wire.push(0x0F);
    wire.push(0x01);
    let decode_msg = format_message(coder.decode(&mut wire.as_slice(), Context::Nested));
    assert!(decode_msg.contains("1024"), "{decode_msg}");
}

#[test]
fn length_prefixed_windowed_and_param_coders_round_trip_with_metadata() {
    let metadata = ElementMetadata {
        drain: DrainMode::Draining,
        value_kind: ValueKind::UpdateAfter,
        traceparent: Some("00-abc-def-01".to_string()),
        tracestate: None,
    };
    let wv_coder =
        LengthPrefixCoder::new(WindowedValueCoder::new(BytesCoder).with_element_metadata());
    let value = WindowedValue::global(b"payload".to_vec(), 42).with_metadata(metadata.clone());
    let mut wire = Vec::new();
    wv_coder.encode(&value, &mut wire, Context::Nested).unwrap();
    let mut cursor = wire.as_slice();
    assert_eq!(
        wv_coder.decode(&mut cursor, Context::Nested).unwrap(),
        value
    );
    assert!(cursor.is_empty());

    let param_coder =
        LengthPrefixCoder::new(ParamWindowedValueCoder::<Vec<u8>, _, GlobalWindow>::new(
            BytesCoder,
            WindowedValue::global((), 42).with_metadata(metadata),
        ));
    let plain = WindowedValue::global(b"payload".to_vec(), 999);
    wire.clear();
    param_coder
        .encode(&plain, &mut wire, Context::Nested)
        .unwrap();
    let mut cursor = wire.as_slice();
    assert_eq!(
        param_coder.decode(&mut cursor, Context::Nested).unwrap(),
        value
    );
    assert!(cursor.is_empty());
}
