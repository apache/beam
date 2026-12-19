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

use beam_core::coders::{
    CausedByDrain, Coder, Context, ElementMetadata, PaneInfo, StringUtf8Coder, Timing, ValueKind,
    VarIntCoder, WindowedValue, WindowedValueCoder,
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
    let pane = PaneInfo::new(false, false, Timing::Early, Some(5), None);
    assert_eq!(encoded(pane, false), [0x10, 5]);
    assert_eq!(decoded(&[0x10, 5]), (pane, false));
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
    // A single zero index requires encoding both indices to prevent data loss.
    let cases = [
        (
            PaneInfo::new(false, false, Timing::Late, Some(0), Some(3)),
            [0x28, 0, 3],
        ),
        (
            PaneInfo::new(false, false, Timing::OnTime, Some(2), Some(0)),
            [0x24, 2, 0],
        ),
    ];
    for (pane, bytes) in cases {
        assert_eq!(encoded(pane, false), bytes, "{pane:?}");
        assert_eq!(decoded(&bytes), (pane, false), "{pane:?}");
    }
}

#[test]
fn an_unknown_pane_always_takes_the_first_encoding() {
    // An UNKNOWN pane always takes the first encoding, and the encoder drops its indices.
    // The Java, Python and Go SDKs encode it the same way. Encoded indices would give bytes
    // that no other SDK reads back the same way, so the lossy encoding is the interoperable one.
    let pane = PaneInfo::new(true, true, Timing::Unknown, Some(7), Some(7));
    assert_eq!(encoded(pane, false), [0x0F]);
    assert_eq!(decoded(&[0x0F]), (PaneInfo::NO_FIRING, false));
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

    let mut one_index = vec![0x18];
    one_index.extend_from_slice(&neg_two);
    let err = PaneInfo::decode(&mut one_index.as_slice()).expect_err("index -2 must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut two_indices = vec![0x28, 5];
    two_indices.extend_from_slice(&neg_two);
    let err = PaneInfo::decode(&mut two_indices.as_slice())
        .expect_err("on_time_index -2 must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn early_pane_with_non_minus_one_on_time_index_is_rejected() {
    // TAG_TWO_INDICES + Timing::Early with index=5, on_time_index=3 violates early pane contract.
    let err = PaneInfo::decode(&mut &[0x20u8, 5, 3][..])
        .expect_err("early pane with non-negative on_time_index must be rejected");
    assert_eq!(err.kind(), ErrorKind::InvalidData);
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
    let coder = WindowedValueCoder::new(StringUtf8Coder);
    let value = WindowedValue::global("hello".to_string(), 1_000).with_metadata(ElementMetadata {
        drain: CausedByDrain::CausedByDrain,
        value_kind: ValueKind::UpdateAfter,
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: Some("congo=t61rcWkgMzE".to_string()),
    });

    let mut buf = Vec::new();
    coder.encode(&value, &mut buf, Context::Nested).unwrap();

    assert_eq!(buf[12] & 0x80, 0x80, "the pane must announce the metadata");

    let decoded = coder.decode(&mut &buf[..], Context::Nested).unwrap();
    assert_eq!(decoded, value);
}

#[test]
fn default_metadata_writes_no_flag_and_no_blob() {
    let value = WindowedValue::global("hi".to_string(), 0);
    assert!(value.metadata.is_default());
    let mut buf = Vec::new();
    WindowedValueCoder::new(StringUtf8Coder)
        .encode(&value, &mut buf, Context::Nested)
        .unwrap();
    assert_eq!(buf[12], 0x0F, "no metadata bit may be set");
    assert_eq!(buf.len(), 8 + 4 + 1 + 3, "no metadata blob may be written");
}

#[test]
fn explicit_default_metadata_writes_no_flag_bit() {
    let coder = WindowedValueCoder::new(VarIntCoder);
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
