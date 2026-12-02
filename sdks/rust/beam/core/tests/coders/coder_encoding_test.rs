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

//! Golden, edge-case and malformed-input tests for primitive coders.
//!
//! Covers standard URNs, `standard_coders.yaml` golden bytes, framing contexts, `skip_nested`,
//! `CoderRegistry` registration, malformed wire inputs, KV, nullable and iterables.

use std::cell::RefCell;
use std::io::ErrorKind;

use beam_core::Instant;
use beam_core::coders::{
    BoolCoder, BytesCoder, Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder,
    DoubleCoder, FloatCoder, IterableCoder, LengthPrefixCoder, StringUtf8Coder, UnitCoder,
    VarIntCoder,
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct RegisteredCoder {
    urn: String,
    components: Vec<String>,
    payload: Vec<u8>,
}

#[derive(Default)]
struct RecordingRegistry {
    entries: RefCell<Vec<RegisteredCoder>>,
}

impl RecordingRegistry {
    fn last(&self) -> RegisteredCoder {
        self.entries
            .borrow()
            .last()
            .expect("at least one coder registered")
            .clone()
    }
}

impl CoderRegistry for RecordingRegistry {
    fn register_coder_with_payload(
        &self,
        urn: &str,
        component_coder_ids: Vec<String>,
        payload: Vec<u8>,
    ) -> String {
        let mut entries = self.entries.borrow_mut();
        let id = format!("c{}", entries.len());
        entries.push(RegisteredCoder {
            urn: urn.to_string(),
            components: component_coder_ids,
            payload,
        });
        id
    }
}

fn encode_varint(n: i64) -> Vec<u8> {
    let mut out = Vec::new();
    VarIntCoder::encode_varint(n, &mut out).expect("vec write");
    out
}

/// A length prefix encodes the inner value in the outer context, so a string has one length,
/// not two.
#[test]
fn length_prefixed_default_coder_matches_the_cross_sdk_bytes_for_strings() {
    use beam_core::coders::LengthPrefixed;

    let mut golden = vec![11u8];
    golden.extend_from_slice(b"apache beam");

    let value = LengthPrefixed::new("apache beam".to_string());
    assert_eq!(value.encode().unwrap(), golden);
    assert_eq!(
        LengthPrefixed::<String>::decode(&golden)
            .unwrap()
            .into_inner(),
        "apache beam"
    );

    // The type's coder object frames identically to its element methods.
    let coder = LengthPrefixed::<String>::coder();
    let mut buf = Vec::new();
    coder.encode(&value, &mut buf, Context::Nested).unwrap();
    assert_eq!(buf, golden);
    assert_eq!(
        coder.decode(&mut &golden[..], Context::Nested).unwrap(),
        value
    );
}

/// URNs are spelled out, not taken from SDK constants, so a typo in a constant is caught.
#[test]
fn every_coder_reports_its_standard_urn() {
    use beam_core::coders::{LengthPrefixed, LengthPrefixedCoder};

    let cases: [(&str, &str); 12] = [
        (
            Coder::<String>::urn(&StringUtf8Coder),
            "beam:coder:string_utf8:v1",
        ),
        (Coder::<Vec<u8>>::urn(&BytesCoder), "beam:coder:bytes:v1"),
        (Coder::<bool>::urn(&BoolCoder), "beam:coder:bool:v1"),
        (Coder::<f64>::urn(&DoubleCoder), "beam:coder:double:v1"),
        (Coder::<f32>::urn(&FloatCoder), "beam:coder:double:v1"),
        (Coder::<i64>::urn(&VarIntCoder), "beam:coder:varint:v1"),
        (Coder::<i32>::urn(&VarIntCoder), "beam:coder:varint:v1"),
        (Coder::<Instant>::urn(&VarIntCoder), "beam:coder:varint:v1"),
        // `()` has no standard coder of its own; it is written as empty bytes.
        (Coder::<()>::urn(&UnitCoder), "beam:coder:bytes:v1"),
        (
            Coder::<i64>::urn(&LengthPrefixCoder::new(VarIntCoder)),
            "beam:coder:length_prefix:v1",
        ),
        (
            Coder::<LengthPrefixed<i64>>::urn(&LengthPrefixedCoder::new(VarIntCoder)),
            "beam:coder:length_prefix:v1",
        ),
        (
            Coder::<Vec<i64>>::urn(&IterableCoder::new(VarIntCoder)),
            "beam:coder:iterable:v1",
        ),
    ];
    for (actual, expected) in cases {
        assert_eq!(actual, expected);
    }
}

#[test]
fn register_coder_reports_expected_urns_and_delegates_default() {
    let registry = RecordingRegistry::default();
    let by_ref: &RecordingRegistry = &registry;

    let checks: [(&str, String); 9] = [
        ("beam:coder:string_utf8:v1", String::register_coder(by_ref)),
        ("beam:coder:bytes:v1", Vec::<u8>::register_coder(by_ref)),
        ("beam:coder:bool:v1", bool::register_coder(by_ref)),
        ("beam:coder:double:v1", f64::register_coder(by_ref)),
        ("beam:coder:double:v1", f32::register_coder(by_ref)),
        ("beam:coder:varint:v1", i64::register_coder(by_ref)),
        ("beam:coder:varint:v1", i32::register_coder(by_ref)),
        ("beam:coder:bytes:v1", <()>::register_coder(by_ref)),
        ("beam:coder:varint:v1", Instant::register_coder(by_ref)),
    ];

    let entries = registry.entries.borrow();
    assert_eq!(entries.len(), checks.len());
    for ((expected_urn, id), (idx, entry)) in checks.iter().zip(entries.iter().enumerate()) {
        assert_eq!(id, &format!("c{idx}"));
        assert_eq!(entry.urn, *expected_urn);
        assert!(entry.components.is_empty());
        assert!(entry.payload.is_empty());
    }
    drop(entries);

    let payload_id = by_ref.register_coder_with_payload(
        "beam:coder:row:v1",
        vec!["c0".to_string()],
        vec![1, 2, 3],
    );
    assert_eq!(payload_id, "c9");
    assert_eq!(
        registry.last(),
        RegisteredCoder {
            urn: "beam:coder:row:v1".to_string(),
            components: vec!["c0".to_string()],
            payload: vec![1, 2, 3],
        }
    );
}

/// Golden byte vectors copied from `standard_coders.yaml` for all primitive standard coders.
#[test]
fn primitive_coders_match_standard_coders_yaml_vectors() {
    // beam:coder:bytes:v1 (WholeStream and Nested)
    let len200 = b"       10|       20|       30|       40|       50|       60|       70|       80|       90|      100|      110|      120|      130|      140|      150|      160|      170|      180|      190|      200|";
    let mut nested_200 = vec![0xC8, 0x01];
    nested_200.extend_from_slice(len200);
    for (ctx, raw, expected_bytes) in [
        (Context::WholeStream, b"abc".as_slice(), b"abc".as_slice()),
        (
            Context::WholeStream,
            b"ab\0c".as_slice(),
            b"ab\0c".as_slice(),
        ),
        (Context::Nested, b"abc".as_slice(), b"\x03abc".as_slice()),
        (
            Context::Nested,
            b"ab\0c".as_slice(),
            b"\x04ab\0c".as_slice(),
        ),
        (Context::Nested, len200.as_slice(), nested_200.as_slice()),
    ] {
        let mut out = Vec::new();
        BytesCoder.encode(&raw.to_vec(), &mut out, ctx).unwrap();
        assert_eq!(out, expected_bytes);
        let mut reader = expected_bytes;
        assert_eq!(BytesCoder.decode(&mut reader, ctx).unwrap(), raw);
        assert!(reader.is_empty());
    }

    // beam:coder:bool:v1
    for (value, expected) in [(false, [0x00u8]), (true, [0x01u8])] {
        let mut out = Vec::new();
        BoolCoder.encode(&value, &mut out, Context::Nested).unwrap();
        assert_eq!(out, expected);
        assert_eq!(
            BoolCoder
                .decode(&mut expected.as_slice(), Context::Nested)
                .unwrap(),
            value
        );
    }

    // beam:coder:string_utf8:v1 (WholeStream and Nested)
    for (ctx, text, expected_bytes) in [
        (Context::WholeStream, "abc", b"abc".as_slice()),
        (Context::WholeStream, "ab\0c", b"ab\0c".as_slice()),
        (Context::WholeStream, "\u{00ff}", &[0xC3, 0xBF][..]),
        (
            Context::WholeStream,
            "光线",
            &[0xE5, 0x85, 0x89, 0xE7, 0xBA, 0xBF][..],
        ),
        (Context::Nested, "abc", b"\x03abc".as_slice()),
        (Context::Nested, "ab\0c", b"\x04ab\0c".as_slice()),
        (Context::Nested, "\u{00ff}", &[0x02, 0xC3, 0xBF][..]),
        (
            Context::Nested,
            "光线",
            &[0x06, 0xE5, 0x85, 0x89, 0xE7, 0xBA, 0xBF][..],
        ),
    ] {
        let mut out = Vec::new();
        StringUtf8Coder
            .encode(&text.to_string(), &mut out, ctx)
            .unwrap();
        assert_eq!(out, expected_bytes);
        let mut reader = expected_bytes;
        assert_eq!(StringUtf8Coder.decode(&mut reader, ctx).unwrap(), text);
        assert!(reader.is_empty());
    }

    // beam:coder:varint:v1
    for (value, expected) in [
        (0i64, &[0x00u8][..]),
        (1, &[0x01][..]),
        (10, &[0x0A][..]),
        (200, &[0xC8, 0x01][..]),
        (1000, &[0xE8, 0x07][..]),
        (9001, &[0xA9, 0x46][..]),
        (
            -1,
            &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01][..],
        ),
    ] {
        let encoded = value.encode().unwrap();
        assert_eq!(encoded, expected);
        assert_eq!(i64::decode(expected).unwrap(), value);
    }

    // beam:coder:double:v1
    for (value, expected) in [
        (0.0f64, [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]),
        (-0.0, [0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]),
        (0.1, [0x3F, 0xB9, 0x99, 0x99, 0x99, 0x99, 0x99, 0x9A]),
        (-0.1, [0xBF, 0xB9, 0x99, 0x99, 0x99, 0x99, 0x99, 0x9A]),
        (
            f64::from_bits(1),
            [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01],
        ),
        (f64::MAX, [0x7F, 0xEF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
        (
            f64::INFINITY,
            [0x7F, 0xF0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
        ),
        (
            f64::NEG_INFINITY,
            [0xFF, 0xF0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
        ),
    ] {
        let encoded = value.encode().unwrap();
        assert_eq!(encoded, expected);
        assert_eq!(f64::decode(&expected).unwrap().to_bits(), value.to_bits());
    }
    let nan_bytes = [0x7F, 0xF8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    assert!(f64::decode(&nan_bytes).unwrap().is_nan());
}

#[test]
fn a_bool_element_is_one_byte() {
    use beam_core::coders::DefaultCoder;

    for (value, byte) in [(false, 0x00), (true, 0x01)] {
        assert_eq!(DefaultCoder::encode(&value).unwrap(), [byte]);
        assert_eq!(<bool as DefaultCoder>::decode(&[byte]).unwrap(), value);
    }
}

/// An `f32` has the bytes of the same value as a double, so other SDKs read a double.
#[test]
fn an_f32_element_encodes_as_a_double() {
    use beam_core::coders::DefaultCoder;

    for value in [1.5f32, -0.0, f32::MAX, f32::INFINITY] {
        let bytes = DefaultCoder::encode(&value).unwrap();
        assert_eq!(bytes, DefaultCoder::encode(&f64::from(value)).unwrap());
        assert_eq!(<f32 as DefaultCoder>::decode(&bytes).unwrap(), value);
    }
    let vector = vec![1.0f32, -2.5];
    let bytes = DefaultCoder::encode(&vector).unwrap();
    assert_eq!(<Vec<f32> as DefaultCoder>::decode(&bytes).unwrap(), vector);
    // A double outside the `f32` range decodes as an infinity.
    let large = DefaultCoder::encode(&f64::MAX).unwrap();
    assert_eq!(
        <f32 as DefaultCoder>::decode(&large).unwrap(),
        f32::INFINITY
    );
}

#[test]
fn whole_stream_context_and_decode_in_context_round_trip() {
    let cx = DecodeContext::default();

    // Bytes in whole-stream context omit the length prefix.
    let payload = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let mut whole_bytes = Vec::new();
    BytesCoder
        .encode(&payload, &mut whole_bytes, Context::WholeStream)
        .unwrap();
    assert_eq!(whole_bytes, payload);
    let mut r = whole_bytes.as_slice();
    assert_eq!(
        Vec::<u8>::decode_in_context(&mut r, Context::WholeStream, &cx).unwrap(),
        payload
    );
    assert!(r.is_empty());

    let nested_bytes = payload.encode().unwrap();
    let mut r = nested_bytes.as_slice();
    assert_eq!(
        Vec::<u8>::decode_in_context(&mut r, Context::Nested, &cx).unwrap(),
        payload
    );
    assert!(r.is_empty());

    // Unit in whole-stream context writes zero bytes and drains the stream on decode.
    let mut whole_unit = Vec::new();
    UnitCoder
        .encode(&(), &mut whole_unit, Context::WholeStream)
        .unwrap();
    assert!(whole_unit.is_empty());
    let mut r = whole_unit.as_slice();
    <()>::decode_in_context(&mut r, Context::WholeStream, &cx).unwrap();
    assert!(r.is_empty());

    let nested_unit = ().encode().unwrap();
    assert_eq!(nested_unit, [0x00]);
    let mut r = nested_unit.as_slice();
    <()>::decode_in_context(&mut r, Context::Nested, &cx).unwrap();
    assert!(r.is_empty());

    // String in whole-stream and nested contexts through decode_in_context.
    let text = "apache beam".to_string();
    let mut r = text.as_bytes();
    assert_eq!(
        String::decode_in_context(&mut r, Context::WholeStream, &cx).unwrap(),
        text
    );
    assert!(r.is_empty());

    let nested_text = text.encode().unwrap();
    let mut r = nested_text.as_slice();
    assert_eq!(
        String::decode_in_context(&mut r, Context::Nested, &cx).unwrap(),
        text
    );
    assert!(r.is_empty());

    // Fixed-width and varint types decode identically in both contexts.
    let n = -42i64;
    let encoded_i64 = n.encode().unwrap();
    assert_eq!(
        i64::decode_in_context(&mut encoded_i64.as_slice(), Context::WholeStream, &cx).unwrap(),
        n
    );
    let ts = Instant::from_millis(1_000);
    let encoded_ts = ts.encode().unwrap();
    assert_eq!(
        Instant::decode_in_context(&mut encoded_ts.as_slice(), Context::WholeStream, &cx).unwrap(),
        ts
    );
}

fn assert_skip_then_decode<T: DefaultCoder + PartialEq + std::fmt::Debug>(first: &T, second: &T) {
    let mut buf = Vec::new();
    first.encode_element(&mut buf).unwrap();
    second.encode_element(&mut buf).unwrap();

    let mut reader = buf.as_slice();
    T::skip_nested(&mut reader).unwrap();
    let decoded = T::decode_element(&mut reader).unwrap();
    assert_eq!(&decoded, second);
    assert!(reader.is_empty());
}

#[test]
fn skip_nested_advances_past_each_primitive_type() {
    assert_skip_then_decode(&"first".to_string(), &"second".to_string());
    assert_skip_then_decode(&vec![1u8, 2, 3], &vec![4u8, 5]);
    assert_skip_then_decode(&true, &false);
    assert_skip_then_decode(&1.25f64, &-9.5f64);
    assert_skip_then_decode(&1.5f32, &-2.5f32);
    assert_skip_then_decode(&i64::MIN, &i64::MAX);
    assert_skip_then_decode(&i32::MIN, &i32::MAX);
    assert_skip_then_decode(&(), &());
    assert_skip_then_decode(&Instant::from_millis(-42), &Instant::from_millis(9_001));

    // Invalid boolean and out-of-range i32 still fail skip_nested.
    assert!(bool::skip_nested(&mut [0x02u8].as_slice()).is_err());
    let out_of_range = encode_varint(i64::from(i32::MAX) + 1);
    assert!(i32::skip_nested(&mut out_of_range.as_slice()).is_err());
}

#[test]
fn malformed_varint_length_and_utf8_inputs_fail_cleanly() {
    // 11-byte varint exceeds the 64-bit limit.
    let mut overlong = vec![0x80u8; 10];
    overlong.push(0x01);
    let err = VarIntCoder::decode_varint(&mut overlong.as_slice()).expect_err("11-byte varint");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    // 10th varint byte greater than 1 overflows 64 bits.
    let mut tenth_overflow = vec![0xFFu8; 9];
    tenth_overflow.push(0x02);
    let err =
        VarIntCoder::decode_varint(&mut tenth_overflow.as_slice()).expect_err("10th byte > 1");
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    // Truncated varint (continuation bit set at EOF) and empty input.
    for truncated in [&[0x80u8][..], &[][..]] {
        let err = VarIntCoder::decode_varint(&mut &*truncated).expect_err("truncated varint");
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
    }

    // Negative length prefix fails as a format error, not a huge allocation.
    let mut neg_len = encode_varint(-1);
    neg_len.extend_from_slice(b"abc");
    let err = BytesCoder
        .decode(&mut neg_len.as_slice(), Context::Nested)
        .expect_err("negative length");
    assert!(matches!(err, CoderError::Format(ref msg) if msg == "Negative length: -1"));

    // Oversized length prefix (larger than input or huge 2^60) fails with UnexpectedEof.
    for claimed in [4i64, 1 << 60] {
        let mut frame = encode_varint(claimed);
        frame.extend_from_slice(b"abc");
        let err = BytesCoder
            .decode(&mut frame.as_slice(), Context::Nested)
            .expect_err("oversized length");
        assert!(matches!(err, CoderError::Io(ref io) if io.kind() == ErrorKind::UnexpectedEof));
    }

    // Invalid UTF-8 bytes fail with CoderError::Utf8.
    let err = StringUtf8Coder
        .decode(&mut [2u8, 0xC3, 0x28].as_slice(), Context::Nested)
        .expect_err("invalid UTF-8");
    assert!(matches!(err, CoderError::Utf8(_)));

    // An i64 outside the i32 range fails to decode as i32.
    assert!(i32::decode(&(i64::from(i32::MAX) + 1).encode().unwrap()).is_err());
}

/// A nested `()` still takes a zero length byte, which the decoder must not skip.
#[test]
fn a_unit_element_consumes_its_empty_length_byte() {
    let pair = ((), 5i64);
    let bytes = pair.encode().unwrap();
    assert_eq!(bytes, [0x00, 0x05]);
    assert_eq!(<((), i64)>::decode(&bytes).unwrap(), pair);
}

/// For an inner coder whose encoding is the same in either context the framing itself
/// is pinned: VarInt(len) followed by exactly the inner bytes.
#[test]
fn length_prefix_frames_a_context_free_value() {
    use beam_core::coders::LengthPrefixed;

    // 300 is the two-byte VarInt [0xAC, 0x02].
    let golden = [0x02, 0xAC, 0x02];

    let coder = LengthPrefixCoder::new(VarIntCoder);
    let mut buf = Vec::new();
    Coder::<i64>::encode(&coder, &300, &mut buf, Context::Nested).unwrap();
    assert_eq!(buf, golden);
    assert_eq!(
        Coder::<i64>::decode(&coder, &mut &golden[..], Context::Nested).unwrap(),
        300
    );

    assert_eq!(LengthPrefixed::new(300i64).encode().unwrap(), golden);
    let decoded = LengthPrefixed::<i64>::decode(&golden).unwrap();
    assert_eq!(*decoded, 300);
    assert_eq!(decoded.into_inner(), 300);
}

/// The frame bounds the inner decode: bytes the inner coder does not consume are not
/// taken from the following element, and a frame shorter than its prefix is an error.
#[test]
fn length_prefix_decode_is_bounded_by_the_frame() {
    let coder = LengthPrefixCoder::new(VarIntCoder);
    // Frame of 3 holding varint 5 plus two bytes the varint does not need, then 0x09.
    let mut input: &[u8] = &[0x03, 0x05, 0xEE, 0xEE, 0x09];
    assert_eq!(
        Coder::<i64>::decode(&coder, &mut input, Context::Nested).unwrap(),
        5
    );
    assert_eq!(input, &[0x09], "decode must consume exactly the frame");

    let err = Coder::<i64>::decode(&coder, &mut &[0x04, 0x05][..], Context::Nested)
        .expect_err("the frame is truncated");
    assert!(
        matches!(&err, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof),
        "{err:?}"
    );
}

#[test]
fn test_composite_kv_and_nullable_coders() {
    use beam_core::coders::{KvCoder, NullableCoder};

    let kv_coder = KvCoder::new(VarIntCoder, VarIntCoder);
    assert_eq!(kv_coder.urn(), "beam:coder:kv:v1");

    let pair = (42i64, 100i64);
    let mut buf = Vec::new();
    kv_coder
        .encode(&pair, &mut buf, Context::WholeStream)
        .unwrap();
    let decoded = kv_coder
        .decode(&mut buf.as_slice(), Context::WholeStream)
        .unwrap();
    assert_eq!(pair, decoded);

    // DefaultCoder for (K, V).
    let tuple_pair = (10i32, "test_tuple".to_string());
    let mut tuple_buf = Vec::new();
    tuple_pair.encode_element(&mut tuple_buf).unwrap();
    let decoded_tuple = <(i32, String)>::decode_element(&mut tuple_buf.as_slice()).unwrap();
    assert_eq!(tuple_pair, decoded_tuple);

    let null_coder = NullableCoder::new(VarIntCoder);
    assert_eq!(null_coder.urn(), "beam:coder:nullable:v1");

    let mut none_buf = Vec::new();
    null_coder
        .encode(&None, &mut none_buf, Context::WholeStream)
        .unwrap();
    assert_eq!(none_buf, vec![0x00]);
    let decoded_none = null_coder
        .decode(&mut none_buf.as_slice(), Context::WholeStream)
        .unwrap();
    assert_eq!(decoded_none, None);

    let mut some_buf = Vec::new();
    null_coder
        .encode(&Some(999i64), &mut some_buf, Context::WholeStream)
        .unwrap();
    assert_eq!(some_buf[0], 0x01);
    let decoded_some = null_coder
        .decode(&mut some_buf.as_slice(), Context::WholeStream)
        .unwrap();
    assert_eq!(decoded_some, Some(999i64));

    // Error on invalid nullable tag
    let invalid_tag = vec![0x02, 0x00];
    let err = null_coder
        .decode(&mut invalid_tag.as_slice(), Context::WholeStream)
        .unwrap_err();
    assert!(format!("{err}").contains("Invalid nullable tag"));

    // Option<T> DefaultCoder decode methods
    let mut some_elem_buf = Vec::new();
    Some(123i64).encode_element(&mut some_elem_buf).unwrap();
    let d1 = <Option<i64>>::decode_element(&mut some_elem_buf.as_slice()).unwrap();
    assert_eq!(d1, Some(123i64));

    let d2 = <Option<i64>>::decode_in_context(
        &mut some_elem_buf.as_slice(),
        Context::Nested,
        &DecodeContext::default(),
    )
    .unwrap();
    assert_eq!(d2, Some(123i64));

    let d3 = <Option<i64>>::decode_in_context(
        &mut some_elem_buf.as_slice(),
        Context::WholeStream,
        &DecodeContext::default(),
    )
    .unwrap();
    assert_eq!(d3, Some(123i64));

    // Invalid tag on decode_element variants
    let is_invalid_tag = |r: Result<Option<i64>, CoderError>| matches!(r, Err(CoderError::Format(msg)) if msg == "Invalid nullable tag: 5");
    assert!(is_invalid_tag(<Option<i64>>::decode_element(
        &mut [0x05].as_slice()
    )));
    assert!(is_invalid_tag(<Option<i64>>::decode_in_context(
        &mut [0x05].as_slice(),
        Context::Nested,
        &DecodeContext::default()
    )));
    assert!(is_invalid_tag(<Option<i64>>::decode_in_context(
        &mut [0x05].as_slice(),
        Context::WholeStream,
        &DecodeContext::default()
    )));
}

#[test]
fn test_beam_iterable_methods_and_edge_cases() {
    use beam_core::coders::BeamIterable;

    let iter = BeamIterable::from_vec(vec![1, 2, 3]);
    assert_eq!(iter.in_memory_len(), Some(3));
    assert!(!iter.is_empty());
    assert!(!iter.has_state_suffix());

    // PartialEq, Debug. Not Clone: a state suffix can be read only once.
    assert_eq!(iter, BeamIterable::from_vec(vec![1, 2, 3]));
    let debug = format!("{iter:?}");
    assert_eq!(debug, "BeamIterable { elements: [1, 2, 3] }");

    // try_into_iter and into_iter
    let mut try_it = BeamIterable::from_vec(vec![1, 2, 3]).try_into_iter();
    assert_eq!(try_it.next().unwrap().unwrap(), 1);
    assert_eq!(try_it.next().unwrap().unwrap(), 2);
    assert_eq!(try_it.next().unwrap().unwrap(), 3);
    assert!(try_it.next().is_none());

    let collected: Vec<i32> = BeamIterable::from_vec(vec![1, 2, 3])
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(collected, vec![1, 2, 3]);

    // into_vec
    assert_eq!(iter.into_vec().unwrap(), vec![1, 2, 3]);

    // Default and FromIterator
    let default_iter: BeamIterable<i32> = BeamIterable::default();
    assert!(default_iter.is_empty());

    let from_it: BeamIterable<i32> = vec![10, 20].into_iter().collect();
    assert_eq!(from_it.in_memory_len(), Some(2));

    // DefaultCoder for BeamIterable
    let mut wire = Vec::new();
    from_it.encode_element(&mut wire).unwrap();
    let decoded_it = BeamIterable::<i32>::decode_element(&mut wire.as_slice()).unwrap();
    assert_eq!(decoded_it.into_vec().unwrap(), vec![10, 20]);

    // IterableCoder URN and encoding
    let iterable_coder = IterableCoder::new(VarIntCoder);
    assert_eq!(
        <IterableCoder<i64, VarIntCoder> as Coder<BeamIterable<i64>>>::urn(&iterable_coder),
        "beam:coder:iterable:v1"
    );

    let mut it_buf = Vec::new();
    let it_i64 = BeamIterable::from_vec(vec![100i64, 200i64]);
    <IterableCoder<i64, VarIntCoder> as Coder<BeamIterable<i64>>>::encode(
        &iterable_coder,
        &it_i64,
        &mut it_buf,
        Context::WholeStream,
    )
    .unwrap();
    let decoded_it_i64 = <IterableCoder<i64, VarIntCoder> as Coder<BeamIterable<i64>>>::decode(
        &iterable_coder,
        &mut it_buf.as_slice(),
        Context::WholeStream,
    )
    .unwrap();
    assert_eq!(decoded_it_i64.into_vec().unwrap(), vec![100, 200]);

    // Decoding errors. Each input ends right after the offending header, so an
    // implementation that skipped the check would hit EOF instead of this message.
    let format_error = |bytes: &[u8]| match BeamIterable::<i32>::decode_element(&mut &bytes[..]) {
        Err(CoderError::Format(msg)) => msg,
        other => panic!("expected a format error, got {other:?}"),
    };

    // Invalid count: only -1 introduces the chunked form.
    let invalid_count = (-2i32).to_be_bytes();
    assert_eq!(format_error(&invalid_count), "Invalid iterable count: -2");

    // Invalid chunk header
    let mut invalid_chunk = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(-2, &mut invalid_chunk).unwrap();
    assert_eq!(
        format_error(&invalid_chunk),
        "Invalid iterable chunk header: -2"
    );

    // Invalid continuation token length
    let mut invalid_tok = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(-1, &mut invalid_tok).unwrap(); // chunk_len = -1
    VarIntCoder::encode_varint(-1, &mut invalid_tok).unwrap(); // token_len = -1
    assert_eq!(
        format_error(&invalid_tok),
        "Invalid continuation token length: -1"
    );
}

#[test]
fn tuple_coder_encodes_skips_and_registers_nested_kv_pairs() {
    use beam_core::coders::{TupleCoder, URN_KV, URN_STRING_UTF8, URN_VARINT};

    // 3-tuple: first two elements are nested, third takes the enclosing context.
    let triple = (7i64, "mid".to_string(), "tail".to_string());
    let mut whole = Vec::new();
    let triple_coder = TupleCoder::new((VarIntCoder, StringUtf8Coder, StringUtf8Coder));
    triple_coder
        .encode(&triple, &mut whole, Context::WholeStream)
        .unwrap();
    assert_eq!(whole, b"\x07\x03midtail");
    assert_eq!(
        triple_coder
            .decode(&mut whole.as_slice(), Context::WholeStream)
            .unwrap(),
        triple
    );

    assert_skip_then_decode(
        &(1i64, 2i64, "a".to_string()),
        &(3i64, 4i64, "b".to_string()),
    );
    assert_skip_then_decode(
        &(1i64, 2i64, 3i64, "a".to_string()),
        &(4i64, 5i64, 6i64, "b".to_string()),
    );
    assert_skip_then_decode(
        &(1i64, 2i64, 3i64, 4i64, "a".to_string()),
        &(5i64, 6i64, 7i64, 8i64, "b".to_string()),
    );
    assert_skip_then_decode(
        &(1i64, 2i64, 3i64, 4i64, 5i64, "a".to_string()),
        &(6i64, 7i64, 8i64, 9i64, 10i64, "b".to_string()),
    );

    let registry = RecordingRegistry::default();
    <(i64, String, bool)>::register_coder(&registry);
    let last = registry.last();
    assert_eq!(last.urn, URN_KV);
    assert_eq!(last.components.len(), 2);
    let entries = registry.entries.borrow();
    assert_eq!(entries[0].urn, URN_VARINT);
    assert_eq!(entries[1].urn, URN_STRING_UTF8);
    assert_eq!(entries[3].urn, URN_KV);
}

#[test]
fn skip_nested_advances_past_composite_types() {
    use beam_core::coders::{BeamIterable, LengthPrefixed};

    assert_skip_then_decode(&(10i64, "left".to_string()), &(20i64, "right".to_string()));
    assert_skip_then_decode(&None::<String>, &Some("present".to_string()));
    assert_skip_then_decode(&Some("first".to_string()), &Some("second".to_string()));
    assert_skip_then_decode(
        &vec!["a".to_string(), "b".to_string()],
        &vec!["c".to_string()],
    );
    assert_skip_then_decode(
        &LengthPrefixed::new("alpha".to_string()),
        &LengthPrefixed::new("beta".to_string()),
    );
    assert_skip_then_decode(
        &BeamIterable::from_vec(vec![1i64, 2]),
        &BeamIterable::from_vec(vec![3i64]),
    );

    // Invalid nullable tag still fails skip_nested.
    assert!(<Option<String>>::skip_nested(&mut [0x02u8].as_slice()).is_err());

    // Negative length prefix fails LengthPrefixCoder::decode.
    let neg_len = encode_varint(-1);
    let err = LengthPrefixCoder::<i64, _>::new(VarIntCoder)
        .decode(&mut neg_len.as_slice(), Context::Nested)
        .expect_err("negative length prefix");
    assert!(matches!(err, CoderError::Format(_)));
}

#[test]
fn composite_coders_register_expected_urns() {
    use beam_core::coders::{
        BeamIterable, LengthPrefixed, URN_ITERABLE, URN_KV, URN_LENGTH_PREFIX, URN_NULLABLE,
    };

    let registry = RecordingRegistry::default();
    <(i64, String)>::register_coder(&registry);
    assert_eq!(registry.last().urn, URN_KV);

    <Option<String>>::register_coder(&registry);
    assert_eq!(registry.last().urn, URN_NULLABLE);

    <Vec<i64>>::register_coder(&registry);
    assert_eq!(registry.last().urn, URN_ITERABLE);

    <BeamIterable<i64>>::register_coder(&registry);
    assert_eq!(registry.last().urn, URN_ITERABLE);

    <LengthPrefixed<String>>::register_coder(&registry);
    assert_eq!(registry.last().urn, URN_LENGTH_PREFIX);
}
