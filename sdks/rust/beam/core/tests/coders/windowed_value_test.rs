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
    BytesCoder, CausedByDrain, Coder, CoderError, Context, ElementMetadata, GlobalWindow,
    GlobalWindowCoder, IntervalWindow, IntervalWindowCoder, PaneInfo, ParamWindowedValueCoder,
    Timing, ValueKind, VarIntCoder, WindowedValue, WindowedValueCoder,
};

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
    assert!(!a.intersects(&empty));
    assert!(!empty.intersects(&a));
    assert!(!a.intersects(&inverted));
    assert!(!inverted.intersects(&a));
    assert_eq!(
        a.span(&b),
        IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(30))
    );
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
        let mut encoded = Vec::new();
        IntervalWindowCoder
            .encode(&expected, &mut encoded, Context::Nested)
            .unwrap();
        assert_eq!(encoded, wire);

        let mut cursor = wire;
        let decoded = IntervalWindowCoder
            .decode(&mut cursor, Context::Nested)
            .unwrap();
        assert_eq!(decoded, expected);
        assert!(cursor.is_empty());
    }
}

#[test]
fn interval_window_coder_rejects_span_overflow_on_encode() {
    let huge = IntervalWindow::new(Instant::from_millis(i64::MIN), Instant::from_millis(1));
    let err = IntervalWindowCoder
        .encode(&huge, &mut Vec::new(), Context::Nested)
        .expect_err("overflowing span must fail");
    assert!(matches!(err, CoderError::Format(_)), "{err:?}");
}

#[test]
fn interval_window_coder_rejects_span_overflow_on_decode() {
    // End = i64::MIN (shifted 0x00..00), span = 1 => i64::MIN - 1 overflows.
    let wire = [0x00u8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01];
    let err = IntervalWindowCoder
        .decode(&mut wire.as_slice(), Context::Nested)
        .expect_err("overflowing start must fail");
    assert!(matches!(err, CoderError::Format(_)), "{err:?}");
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
        drain: CausedByDrain::CausedByDrain,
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
    let coder = WindowedValueCoder::new(VarIntCoder);

    let mut encoded = Vec::new();
    coder
        .encode(&expected, &mut encoded, Context::Nested)
        .unwrap();
    assert_eq!(encoded, wire);

    let mut cursor = wire;
    assert_eq!(
        coder.decode(&mut cursor, Context::Nested).unwrap(),
        expected
    );
    assert!(cursor.is_empty());
}

#[test]
fn windowed_value_coder_interval_matches_standard_coders_yaml_vectors() {
    let coder = WindowedValueCoder::with_window_coder(VarIntCoder, IntervalWindowCoder);

    let wire_single: &[u8] = &[
        0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xF9, 0xE5, 0x80, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x01,
        0x52, 0x9A, 0xA4, 0x9B, 0x68, 0xC0, 0x8B, 0x11, 0x0F, 0x04,
    ];
    let expected_single = WindowedValue::new(
        4i64,
        -400_000,
        vec![IntervalWindow::new(
            Instant::from_millis(1_454_293_425_000 - 280_000),
            Instant::from_millis(1_454_293_425_000),
        )],
        PaneInfo::NO_FIRING,
    );
    let mut buf = Vec::new();
    coder
        .encode(&expected_single, &mut buf, Context::Nested)
        .unwrap();
    assert_eq!(buf, wire_single);
    assert_eq!(
        coder
            .decode(&mut &wire_single[..], Context::Nested)
            .unwrap(),
        expected_single
    );

    let wire_multi: &[u8] = &[
        0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x9C, 0x00, 0x00, 0x00, 0x02, 0x80, 0x00, 0x01,
        0x52, 0x9A, 0xA4, 0x9B, 0x68, 0x80, 0xDD, 0xDB, 0x01, 0x7F, 0xDF, 0x3B, 0x64, 0x5A, 0x1C,
        0xAD, 0x76, 0xED, 0x02, 0x0F, 0x02,
    ];
    let expected_multi = WindowedValue::new(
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
    );
    buf.clear();
    coder
        .encode(&expected_multi, &mut buf, Context::Nested)
        .unwrap();
    assert_eq!(buf, wire_multi);
    assert_eq!(
        coder.decode(&mut &wire_multi[..], Context::Nested).unwrap(),
        expected_multi
    );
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

    let mut nested = Vec::new();
    coder.encode(&value, &mut nested, Context::Nested).unwrap();
    assert_eq!(&nested[13..], &[0x03, b'a', b'b', b'c']);
    assert_eq!(
        coder
            .decode(&mut nested.as_slice(), Context::Nested)
            .unwrap(),
        value
    );

    let mut whole = Vec::new();
    coder
        .encode(&value, &mut whole, Context::WholeStream)
        .unwrap();
    assert_eq!(&whole[13..], b"abc");
    assert_eq!(
        coder
            .decode(&mut whole.as_slice(), Context::WholeStream)
            .unwrap(),
        value
    );
}

#[test]
fn windowed_value_coder_decodes_chunked_windows() {
    let coder = WindowedValueCoder::new(VarIntCoder);
    let mut wire = Vec::new();
    wire.extend_from_slice(&(1u64 << 63).to_be_bytes());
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
    let encode_err = coder
        .encode(&too_many, &mut Vec::new(), Context::Nested)
        .expect_err("encode must cap empty-encoded windows");
    assert!(
        matches!(encode_err, CoderError::Format(_)),
        "{encode_err:?}"
    );

    let mut wire = Vec::new();
    wire.extend_from_slice(&(1u64 << 63).to_be_bytes());
    wire.extend_from_slice(&1_025i32.to_be_bytes());
    wire.push(0x0F);
    wire.push(0x01);
    let decode_err = coder
        .decode(&mut wire.as_slice(), Context::Nested)
        .expect_err("decode must cap empty-encoded windows");
    assert!(
        matches!(decode_err, CoderError::Format(_)),
        "{decode_err:?}"
    );
}

#[test]
fn param_windowed_value_coder_matches_standard_coders_yaml_vectors() {
    let interval_payload: &[u8] = &[
        0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xE8, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x14, 0x0A, 0x26, 0x1E, 0x28, 0x00,
    ];
    let interval_coder = ParamWindowedValueCoder::<i64, _, IntervalWindow>::from_payload(
        VarIntCoder,
        &IntervalWindowCoder,
        interval_payload,
    )
    .expect("standard_coders.yaml interval payload");
    let decoded = interval_coder
        .decode(&mut &[0x02][..], Context::Nested)
        .unwrap();
    assert_eq!(
        decoded,
        WindowedValue::new(
            2,
            1_000,
            vec![IntervalWindow::new(
                Instant::from_millis(10),
                Instant::from_millis(20)
            )],
            PaneInfo::new(false, true, Timing::OnTime, Some(30), Some(40)),
        )
    );

    let global_payload: &[u8] = &[
        0x7F, 0xDF, 0x3B, 0x64, 0x5A, 0x1C, 0xAC, 0x09, 0x00, 0x00, 0x00, 0x01, 0x0F, 0x00,
    ];
    let global_coder = ParamWindowedValueCoder::<i64, _, GlobalWindow>::from_payload(
        VarIntCoder,
        &GlobalWindowCoder,
        global_payload,
    )
    .expect("standard_coders.yaml global payload");
    let decoded = global_coder
        .decode(&mut &[0x02][..], Context::Nested)
        .unwrap();
    assert_eq!(decoded, WindowedValue::global(2, -9_223_372_036_854_775));
}

#[test]
fn windowed_coders_implement_clone_and_debug_for_opaque_types() {
    struct Opaque;

    #[derive(Clone, Debug)]
    struct OpaqueCoder;

    impl Coder<Opaque> for OpaqueCoder {
        fn urn(&self) -> &'static str {
            "test:opaque:v1"
        }

        fn encode(&self, _: &Opaque, _: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
            Ok(())
        }

        fn decode(&self, _: &mut &[u8], _: Context) -> Result<Opaque, CoderError> {
            Ok(Opaque)
        }
    }

    fn assert_clone_debug<T: Clone + Debug>(value: &T) {
        let cloned = value.clone();
        assert!(!format!("{cloned:?}").is_empty());
    }

    let wv_coder =
        WindowedValueCoder::<Opaque, _, Opaque, _>::with_window_coder(OpaqueCoder, OpaqueCoder);
    assert_clone_debug(&wv_coder);

    let mut wire = Vec::new();
    let sample = WindowedValue::new(Opaque, 0, vec![Opaque], PaneInfo::NO_FIRING);
    wv_coder
        .encode(&sample, &mut wire, Context::Nested)
        .unwrap();
    let decoded = wv_coder
        .decode(&mut wire.as_slice(), Context::Nested)
        .unwrap();
    assert_eq!(decoded.windows.len(), 1);

    let param_coder =
        ParamWindowedValueCoder::<Opaque, _>::new(OpaqueCoder, WindowedValue::global((), 0));
    assert_clone_debug(&param_coder);
}
