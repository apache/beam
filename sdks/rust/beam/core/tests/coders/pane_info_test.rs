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

//! Tests for `PaneInfo` and element metadata encoding.
//!
//! A pane has variable length, and its leading byte gives the length. A wrong length does
//! not raise an error: the cursor stops inside a VarInt, and the decoder reads all the
//! following fields of the element from the wrong offset. These tests check the byte layout
//! directly, not only round trips, so a change to the tag arithmetic cannot pass unnoticed.

use std::io::ErrorKind;

use beam_core::Instant;
use beam_core::coders::{
    CausedByDrain, Coder, Context, ElementMetadata, IntervalWindow, IntervalWindowCoder, PaneInfo,
    StringUtf8Coder, Timing, URN_WINDOWED_VALUE, ValueKind, VarIntCoder, WindowedValue,
    WindowedValueCoder,
};

use super::common::varints;

fn encoded(pane: PaneInfo, element_metadata: bool) -> Vec<u8> {
    let mut buf = Vec::new();
    pane.encode(element_metadata, &mut buf).unwrap();
    buf
}

fn decoded(bytes: &[u8]) -> (PaneInfo, bool) {
    let mut cursor = bytes;
    let result = PaneInfo::decode(&mut cursor).expect("pane should decode");
    assert!(
        cursor.is_empty(),
        "pane decode must consume all {} bytes",
        bytes.len()
    );
    result
}

fn assert_pane_wire(pane: PaneInfo, element_metadata: bool, expected: &[u8]) {
    assert_eq!(encoded(pane, element_metadata), expected, "{pane:?}");
    assert_eq!(decoded(expected), (pane, element_metadata), "{pane:?}");
}

fn encode_nested<T, C: Coder<T>>(coder: &C, value: &T) -> Vec<u8> {
    let mut buf = Vec::new();
    coder.encode(value, &mut buf, Context::Nested).unwrap();
    buf
}

fn decode_nested<T, C: Coder<T>>(coder: &C, bytes: &[u8]) -> T {
    let mut cursor = bytes;
    let decoded = coder.decode(&mut cursor, Context::Nested).unwrap();
    assert!(cursor.is_empty());
    decoded
}

// ---------------------------------------------------------------------------
// Construction and accessors
// ---------------------------------------------------------------------------

#[test]
fn default_pane_is_no_firing() {
    let pane = PaneInfo::default();
    assert_eq!(pane, PaneInfo::NO_FIRING);
    assert!(pane.is_first());
    assert!(pane.is_last());
    assert_eq!(pane.timing(), Timing::Unknown);
    assert_eq!(pane.index(), Some(0));
    assert_eq!(pane.on_time_index(), Some(0));
}

#[test]
fn new_clamps_indices_above_i64_max() {
    let pane = PaneInfo::new(false, false, Timing::Late, Some(u64::MAX), Some(u64::MAX));
    assert_eq!(pane.index(), Some(i64::MAX as u64));
    assert_eq!(pane.on_time_index(), Some(i64::MAX as u64));
}

#[test]
fn early_pane_normalizes_on_time_index_to_none() {
    let pane = PaneInfo::new(false, false, Timing::Early, Some(5), Some(3));
    assert!(!pane.is_first());
    assert!(!pane.is_last());
    assert_eq!(pane.timing(), Timing::Early);
    assert_eq!(pane.index(), Some(5));
    assert_eq!(pane.on_time_index(), None);
    assert_eq!(decoded(&encoded(pane, false)).0, pane);
}

// ---------------------------------------------------------------------------
// Byte layout
// ---------------------------------------------------------------------------

#[test]
fn pane_wire_tags_encode_and_decode_minimal_bytes() {
    let p = PaneInfo::new;
    let cases: &[(PaneInfo, &[u8])] = &[
        // TAG_FIRST: single leading byte.
        (PaneInfo::NO_FIRING, &[0x0F]),
        (PaneInfo::ON_TIME_AND_ONLY_FIRING, &[0x07]),
        // TAG_ONE_INDEX: equal indices or early panes (wire -1 on-time index derived on read).
        (p(false, false, Timing::Late, Some(5), Some(5)), &[0x18, 5]),
        (p(false, false, Timing::Early, Some(5), None), &[0x10, 5]),
        // A first early pane also uses TAG_ONE_INDEX to match Java, Python, and Go wire bytes.
        (p(true, false, Timing::Early, Some(0), None), &[0x11, 0]),
        // TAG_TWO_INDICES: diverging index and on-time index.
        (
            p(true, false, Timing::Late, Some(5), Some(3)),
            &[0x29, 5, 3],
        ),
    ];
    for &(pane, bytes) in cases {
        assert_pane_wire(pane, false, bytes);
    }
}

#[test]
fn metadata_bit_masks_cleanly_on_each_tag() {
    let p = PaneInfo::new;
    let cases: &[(PaneInfo, &[u8])] = &[
        (PaneInfo::NO_FIRING, &[0x8F]),
        (p(false, false, Timing::Late, Some(5), Some(5)), &[0x98, 5]),
        (
            p(false, false, Timing::Late, Some(5), Some(3)),
            &[0xA8, 5, 3],
        ),
    ];
    for &(pane, bytes) in cases {
        assert_pane_wire(pane, true, bytes);
    }
}

#[test]
fn only_both_indices_zero_select_the_index_free_encoding() {
    // Even on a first pane, a single zero index requires encoding both indices to avoid data loss.
    let p = PaneInfo::new;
    let cases = [
        (p(true, false, Timing::Late, Some(0), Some(3)), [0x29, 0, 3]),
        (
            p(true, false, Timing::OnTime, Some(2), Some(0)),
            [0x25, 2, 0],
        ),
    ];
    for (pane, bytes) in cases {
        assert_pane_wire(pane, false, &bytes);
    }
}

#[test]
fn non_first_zero_indices_use_one_index_encoding() {
    // TAG_FIRST with is_first = false decodes index as None (-1), so a non-first pane with
    // index 0 must use TAG_ONE_INDEX to preserve Some(0).
    let p = PaneInfo::new;
    let cases = [
        (p(false, false, Timing::OnTime, Some(0), Some(0)), [0x14, 0]),
        (p(false, true, Timing::OnTime, Some(0), Some(0)), [0x16, 0]),
        (p(false, false, Timing::Late, Some(0), Some(0)), [0x18, 0]),
        (p(false, true, Timing::Late, Some(0), Some(0)), [0x1A, 0]),
    ];
    for (pane, bytes) in cases {
        assert_pane_wire(pane, false, &bytes);
        assert_eq!(pane.index(), Some(0));
        assert_eq!(pane.on_time_index(), Some(0));
    }
}

#[test]
fn an_unknown_pane_always_takes_the_first_encoding() {
    // An UNKNOWN pane canonicalizes in PaneInfo::new and always encodes as TAG_FIRST, matching
    // the canonical wire encoding of Java, Python, and Go.
    let first = PaneInfo::new(true, true, Timing::Unknown, Some(7), Some(7));
    assert_eq!(first, PaneInfo::NO_FIRING);
    assert_pane_wire(first, false, &[0x0F]);

    let non_first = PaneInfo::new(false, false, Timing::Unknown, Some(0), None);
    assert_eq!(non_first.index(), None);
    assert_eq!(non_first.on_time_index(), Some(0));
    assert_pane_wire(non_first, false, &[0x0C]);

    // A non-canonical UNKNOWN pane decoded from TAG_ONE_INDEX still re-encodes as TAG_FIRST.
    let (wire_unknown, has_metadata) = decoded(&[0x1F, 7]);
    assert!(!has_metadata);
    assert_eq!(wire_unknown.timing(), Timing::Unknown);
    assert_eq!(wire_unknown.index(), Some(7));
    assert_eq!(encoded(wire_unknown, false), [0x0F]);
}

#[test]
fn a_pane_without_indices_decodes_to_its_canonical_ones() {
    assert_eq!(
        decoded(&[0x00]).0,
        PaneInfo::new(false, false, Timing::Early, None, None)
    );
    assert_eq!(
        decoded(&[0x05]).0,
        PaneInfo::new(true, false, Timing::OnTime, Some(0), Some(0))
    );
}

#[test]
fn an_unknown_encoding_tag_is_rejected() {
    // Undefined encoding tag 3 must fail both with and without the 0x80 metadata bit.
    for byte in [0x3Fu8, 0xBFu8] {
        let err = PaneInfo::decode(&mut &[byte][..])
            .expect_err("an undefined encoding tag must be rejected");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("Invalid pane encoding 3"),
            "unexpected: {err}"
        );
    }
}

#[test]
fn truncated_pane_bytes_return_unexpected_eof() {
    for bytes in [&[][..], &[0x10][..], &[0x20, 5][..]] {
        let err = PaneInfo::decode(&mut &bytes[..]).expect_err("truncated pane must fail");
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof, "{bytes:?}");
    }
}

#[test]
fn negative_indices_below_minus_one_are_rejected() {
    let neg_two = varints(&[-2]);
    let cases = [
        // Early + TAG_ONE_INDEX derives on_time_index = -1, isolating `index < -1`.
        [&[0x10u8][..], &neg_two, &[]].concat(),
        // TAG_TWO_INDICES with valid on_time_index = 5 isolates `index < -1`.
        [&[0x28u8][..], &neg_two, &[5]].concat(),
        // TAG_TWO_INDICES with valid index = 5 isolates `on_time_index < -1`.
        [&[0x28u8, 5][..], &neg_two, &[]].concat(),
    ];
    for bytes in cases {
        let err =
            PaneInfo::decode(&mut bytes.as_slice()).expect_err("negative index below -1 must fail");
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{bytes:?}");
    }
}

#[test]
fn early_pane_with_non_minus_one_on_time_index_is_rejected() {
    for bytes in [[0x20u8, 5, 0], [0x20u8, 5, 3]] {
        let err = PaneInfo::decode(&mut bytes.as_slice())
            .expect_err("early pane with non-negative on_time_index must be rejected");
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{bytes:?}");
    }
}

#[test]
fn every_canonical_pane_round_trips() {
    for timing in [Timing::Early, Timing::OnTime, Timing::Late, Timing::Unknown] {
        for is_first in [false, true] {
            for is_last in [false, true] {
                let index = if is_first { Some(0) } else { None };
                let on_time_index = if timing == Timing::Early {
                    None
                } else {
                    Some(0)
                };
                let pane = PaneInfo::new(is_first, is_last, timing, index, on_time_index);
                assert_eq!(decoded(&encoded(pane, false)).0, pane, "{pane:?}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Element metadata
// ---------------------------------------------------------------------------

#[test]
fn metadata_round_trips_through_the_windowed_value_coder() {
    let coder = WindowedValueCoder::new(StringUtf8Coder).with_element_metadata();
    assert_eq!(coder.urn(), URN_WINDOWED_VALUE);
    let value = WindowedValue::global("hello".to_string(), 1_000).with_metadata(ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::UpdateAfter,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: Some("congo=t61rcWkgMzE".to_string()),
    });

    // Clone verifies the manual Clone impl preserves the element_metadata flag.
    let cloned = coder.clone();
    let mut buf = encode_nested(&cloned, &value);
    assert_eq!(buf[12] & 0x80, 0x80, "the pane must announce the metadata");
    assert_eq!(decode_nested(&coder, &buf), value);

    // Default v1 coders keep stream framing aligned across mixed 0x80 and v1 elements.
    let plain = WindowedValue::global("plain".to_string(), 2_000);
    let default_coder = WindowedValueCoder::new(StringUtf8Coder);
    default_coder
        .encode(&plain, &mut buf, Context::Nested)
        .unwrap();

    let mut stream = buf.as_slice();
    assert_eq!(
        default_coder.decode(&mut stream, Context::Nested).unwrap(),
        value
    );
    assert_eq!(
        default_coder.decode(&mut stream, Context::Nested).unwrap(),
        plain
    );
    assert!(stream.is_empty());
}

#[test]
fn default_windowed_value_coder_omits_non_default_metadata_on_encode() {
    let coder = WindowedValueCoder::new(StringUtf8Coder);
    let value = WindowedValue::global("hello".to_string(), 1_000).with_metadata(ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::Delete,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: None,
    });

    let buf = encode_nested(&coder, &value);
    assert_eq!(buf[12], 0x0F, "v1 coder must not set the 0x80 metadata bit");
    assert_eq!(buf.len(), 8 + 4 + 1 + 6, "no metadata blob may be written");
    assert_eq!(
        decode_nested(&coder, &buf),
        WindowedValue::global("hello".to_string(), 1_000)
    );
}

#[test]
fn with_window_coder_gates_element_metadata_with_multi_byte_pane() {
    let window = IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(20));
    let pane = PaneInfo::new(false, true, Timing::Late, Some(5), Some(3));
    let plain = WindowedValue::new(7i64, 1_000, vec![window], pane);
    let with_meta = plain.clone().with_metadata(ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        ..ElementMetadata::default()
    });

    let v1 = WindowedValueCoder::with_window_coder(VarIntCoder, IntervalWindowCoder);
    assert_eq!(decode_nested(&v1, &encode_nested(&v1, &with_meta)), plain);

    let meta_coder = v1.with_element_metadata();
    assert_eq!(
        decode_nested(&meta_coder, &encode_nested(&meta_coder, &with_meta)),
        with_meta
    );
}

#[test]
fn default_metadata_writes_no_flag_and_no_blob() {
    let coder = WindowedValueCoder::new(StringUtf8Coder).with_element_metadata();
    let value = WindowedValue::global("hi".to_string(), 0);
    assert!(value.metadata.is_default());

    let buf = encode_nested(&coder, &value);
    assert_eq!(buf[12], 0x0F, "no metadata bit may be set");
    assert_eq!(buf.len(), 8 + 4 + 1 + 3, "no metadata blob may be written");
    assert_eq!(decode_nested(&coder, &buf), value);
}
