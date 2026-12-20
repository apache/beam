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

fn encoded(pane: PaneInfo, element_metadata: bool) -> Vec<u8> {
    let mut buf = Vec::new();
    pane.encode(element_metadata, &mut buf).unwrap();
    buf
}

fn decoded(bytes: &[u8]) -> (PaneInfo, bool) {
    let mut cursor = bytes;
    let result = PaneInfo::decode(&mut cursor).expect("pane should decode");
    assert_eq!(
        bytes.len() - cursor.len(),
        bytes.len(),
        "pane decode must consume exactly the bytes it was given"
    );
    result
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
fn common_panes_are_a_single_byte() {
    // Every untriggered element has NO_FIRING (is_first | is_last | timing UNKNOWN(3) << 2).
    assert_eq!(encoded(PaneInfo::NO_FIRING, false), [0x0F]);
    assert_eq!(encoded(PaneInfo::ON_TIME_AND_ONLY_FIRING, false), [0x07]);
}

#[test]
fn equal_indices_take_the_one_index_encoding() {
    // The on-time index equals the index, so a second copy is redundant. The tag alone tells
    // the reader to derive it.
    let pane = PaneInfo::new(false, false, Timing::Late, Some(5), Some(5));
    assert_eq!(encoded(pane, false), [0x18, 5]);
    assert_eq!(decoded(&[0x18, 5]), (pane, false));
}

#[test]
fn an_early_pane_takes_the_one_index_encoding() {
    // An early pane has no on-time position, so the reader derives `None` (wire `-1`) and the
    // writer does not write it. This matters, because `-1` takes ten VarInt bytes.
    let later = PaneInfo::new(false, false, Timing::Early, Some(5), None);
    assert_eq!(encoded(later, false), [0x10, 5]);
    assert_eq!(decoded(&[0x10, 5]), (later, false));

    // A first early pane also uses TAG_ONE_INDEX to match Java, Python, and Go wire bytes.
    let first = PaneInfo::new(true, false, Timing::Early, Some(0), None);
    assert_eq!(encoded(first, false), [0x11, 0]);
    assert_eq!(decoded(&[0x11, 0]), (first, false));
}

#[test]
fn diverging_indices_take_the_two_index_encoding() {
    let pane = PaneInfo::new(true, false, Timing::Late, Some(5), Some(3));
    assert_eq!(encoded(pane, false), [0x29, 5, 3]);
    assert_eq!(decoded(&[0x29, 5, 3]), (pane, false));
}

#[test]
fn metadata_bit_masks_cleanly_on_each_tag() {
    // TAG_FIRST with 0x80 metadata bit.
    assert_eq!(encoded(PaneInfo::NO_FIRING, true), [0x8F]);
    assert_eq!(decoded(&[0x8F]), (PaneInfo::NO_FIRING, true));

    // TAG_ONE_INDEX with 0x80 metadata bit.
    let one = PaneInfo::new(false, false, Timing::Late, Some(5), Some(5));
    assert_eq!(encoded(one, true), [0x98, 5]);
    assert_eq!(decoded(&[0x98, 5]), (one, true));

    // TAG_TWO_INDICES with 0x80 metadata bit.
    let two = PaneInfo::new(false, false, Timing::Late, Some(5), Some(3));
    assert_eq!(encoded(two, true), [0xA8, 5, 3]);
    assert_eq!(decoded(&[0xA8, 5, 3]), (two, true));
}

#[test]
fn only_both_indices_zero_select_the_index_free_encoding() {
    // Even on a first pane, a single zero index requires encoding both indices to avoid data loss.
    let cases = [
        (
            PaneInfo::new(true, false, Timing::Late, Some(0), Some(3)),
            [0x29, 0, 3],
        ),
        (
            PaneInfo::new(true, false, Timing::OnTime, Some(2), Some(0)),
            [0x25, 2, 0],
        ),
    ];
    for (pane, bytes) in cases {
        assert_eq!(encoded(pane, false), bytes, "{pane:?}");
        assert_eq!(decoded(&bytes), (pane, false), "{pane:?}");
    }
}

#[test]
fn non_first_zero_indices_use_one_index_encoding() {
    // TAG_FIRST with is_first = false decodes index as None (-1), so a non-first pane with
    // index 0 must use TAG_ONE_INDEX to preserve Some(0).
    let cases = [
        (
            PaneInfo::new(false, false, Timing::OnTime, Some(0), Some(0)),
            [0x14, 0x00],
        ),
        (
            PaneInfo::new(false, true, Timing::OnTime, Some(0), Some(0)),
            [0x16, 0x00],
        ),
        (
            PaneInfo::new(false, false, Timing::Late, Some(0), Some(0)),
            [0x18, 0x00],
        ),
        (
            PaneInfo::new(false, true, Timing::Late, Some(0), Some(0)),
            [0x1A, 0x00],
        ),
    ];
    for (pane, bytes) in cases {
        assert_eq!(encoded(pane, false), bytes, "{pane:?}");
        let (round_tripped, has_metadata) = decoded(&bytes);
        assert!(!has_metadata);
        assert_eq!(round_tripped, pane);
        assert_eq!(round_tripped.index(), Some(0));
        assert_eq!(round_tripped.on_time_index(), Some(0));
    }
}

#[test]
fn an_unknown_pane_always_takes_the_first_encoding() {
    // An UNKNOWN pane canonicalizes in PaneInfo::new and always encodes as TAG_FIRST, matching
    // the canonical wire encoding of Java, Python, and Go.
    let first = PaneInfo::new(true, true, Timing::Unknown, Some(7), Some(7));
    assert_eq!(first, PaneInfo::NO_FIRING);
    assert_eq!(encoded(first, false), [0x0F]);
    assert_eq!(decoded(&[0x0F]), (PaneInfo::NO_FIRING, false));

    let non_first = PaneInfo::new(false, false, Timing::Unknown, Some(0), None);
    assert_eq!(non_first.index(), None);
    assert_eq!(non_first.on_time_index(), Some(0));
    assert_eq!(encoded(non_first, false), [0x0C]);
    assert_eq!(decoded(&[0x0C]), (non_first, false));

    // A non-canonical UNKNOWN pane decoded from TAG_ONE_INDEX still re-encodes as TAG_FIRST.
    let (wire_unknown, has_metadata) = decoded(&[0x1F, 7]);
    assert!(!has_metadata);
    assert_eq!(wire_unknown.timing(), Timing::Unknown);
    assert_eq!(wire_unknown.index(), Some(7));
    assert_eq!(encoded(wire_unknown, false), [0x0F]);
}

#[test]
fn a_pane_without_indices_decodes_to_its_canonical_ones() {
    // `None` (wire `-1`) marks a position that does not exist. A non-first pane has no
    // known index, and an early pane has no on-time index.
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
    let mut neg_two = Vec::new();
    VarIntCoder::encode_varint(-2, &mut neg_two).unwrap();

    // Early + TAG_ONE_INDEX derives on_time_index = -1, isolating the `index < -1` check.
    let mut early_one_index = vec![0x10];
    early_one_index.extend_from_slice(&neg_two);
    let err = PaneInfo::decode(&mut early_one_index.as_slice())
        .expect_err("early index -2 must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    // TAG_TWO_INDICES with valid on_time_index = 5 also isolates the `index < -1` check.
    let mut two_indices_bad_index = vec![0x28];
    two_indices_bad_index.extend_from_slice(&neg_two);
    two_indices_bad_index.push(5);
    let err = PaneInfo::decode(&mut two_indices_bad_index.as_slice())
        .expect_err("two-index index -2 must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut late_one_index = vec![0x18];
    late_one_index.extend_from_slice(&neg_two);
    let err =
        PaneInfo::decode(&mut late_one_index.as_slice()).expect_err("index -2 must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut two_indices = vec![0x28, 5];
    two_indices.extend_from_slice(&neg_two);
    let err = PaneInfo::decode(&mut two_indices.as_slice())
        .expect_err("on_time_index -2 must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn early_pane_with_non_minus_one_on_time_index_is_rejected() {
    // TAG_TWO_INDICES + Timing::Early with on_time_index >= 0 violates the early pane contract.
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
    let cloned = coder.clone();
    let value = WindowedValue::global("hello".to_string(), 1_000).with_metadata(ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::UpdateAfter,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: Some("congo=t61rcWkgMzE".to_string()),
    });

    let mut buf = Vec::new();
    cloned.encode(&value, &mut buf, Context::Nested).unwrap();

    assert_eq!(buf[12] & 0x80, 0x80, "the pane must announce the metadata");

    let mut cursor = buf.as_slice();
    let decoded = coder.decode(&mut cursor, Context::Nested).unwrap();
    assert_eq!(decoded, value);
    assert!(cursor.is_empty());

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
    let cloned = coder.clone();
    let value = WindowedValue::global("hello".to_string(), 1_000).with_metadata(ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::Delete,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: None,
    });

    let mut buf = Vec::new();
    cloned.encode(&value, &mut buf, Context::Nested).unwrap();

    assert_eq!(buf[12], 0x0F, "v1 coder must not set the 0x80 metadata bit");
    assert_eq!(
        buf.len(),
        8 + 4 + 1 + 6,
        "v1 coder must not write a metadata blob"
    );

    let mut cursor = buf.as_slice();
    let decoded = coder.decode(&mut cursor, Context::Nested).unwrap();
    assert_eq!(decoded, WindowedValue::global("hello".to_string(), 1_000));
    assert!(cursor.is_empty());
}

#[test]
fn with_window_coder_gates_element_metadata_with_multi_byte_pane() {
    let window = IntervalWindow::new(Instant::from_millis(10), Instant::from_millis(20));
    let pane = PaneInfo::new(false, true, Timing::Late, Some(5), Some(3));
    let value =
        WindowedValue::new(7i64, 1_000, vec![window], pane).with_metadata(ElementMetadata {
            drain: CausedByDrain::CausedByDrain,
            ..ElementMetadata::default()
        });

    let v1 = WindowedValueCoder::with_window_coder(VarIntCoder, IntervalWindowCoder);
    let v1_cloned = v1.clone();
    let mut v1_buf = Vec::new();
    v1_cloned
        .encode(&value, &mut v1_buf, Context::Nested)
        .unwrap();
    let mut v1_cursor = v1_buf.as_slice();
    assert_eq!(
        v1.decode(&mut v1_cursor, Context::Nested).unwrap(),
        WindowedValue::new(7i64, 1_000, vec![window], pane)
    );
    assert!(v1_cursor.is_empty());

    let meta_coder = v1.with_element_metadata();
    let mut meta_buf = Vec::new();
    meta_coder
        .encode(&value, &mut meta_buf, Context::Nested)
        .unwrap();
    let mut meta_cursor = meta_buf.as_slice();
    assert_eq!(
        meta_coder
            .decode(&mut meta_cursor, Context::Nested)
            .unwrap(),
        value
    );
    assert!(meta_cursor.is_empty());
}

#[test]
fn default_metadata_writes_no_flag_and_no_blob() {
    let value = WindowedValue::global("hi".to_string(), 0);
    assert!(value.metadata.is_default());
    let mut buf = Vec::new();
    WindowedValueCoder::new(StringUtf8Coder)
        .with_element_metadata()
        .encode(&value, &mut buf, Context::Nested)
        .unwrap();
    assert_eq!(buf[12], 0x0F, "no metadata bit may be set");
    assert_eq!(buf.len(), 8 + 4 + 1 + 3, "no metadata blob may be written");
}

#[test]
fn explicit_default_metadata_writes_no_flag_bit() {
    let coder = WindowedValueCoder::new(VarIntCoder).with_element_metadata();
    let explicit = WindowedValue::global(7i64, 0).with_metadata(ElementMetadata {
        drain: CausedByDrain::Normal,
        value_kind: ValueKind::Insert,
        traceparent: None,
        tracestate: None,
    });
    let mut buf = Vec::new();
    coder.encode(&explicit, &mut buf, Context::Nested).unwrap();
    assert_eq!(
        buf[12] & 0x80,
        0,
        "explicitly normal metadata must not set the bit"
    );
    assert_eq!(buf.len(), 8 + 4 + 1 + 1, "no metadata blob may be written");
    let decoded = coder.decode(&mut buf.as_slice(), Context::Nested).unwrap();
    assert_eq!(decoded, explicit);
}
