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

//! Golden, edge-case and malformed-input tests for primitive and composite coders.
//!
//! Covers standard URNs, `standard_coders.yaml` golden bytes, framing contexts, `skip_nested`,
//! `CoderRegistry` registration, malformed wire inputs, KV, tuples, length prefix, nullable and
//! iterables.

use std::cell::RefCell;
use std::io::ErrorKind;

use beam_core::Instant;
use beam_core::coders::{
    BoolCoder, BytesCoder, Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder,
    DoubleCoder, FloatCoder, IntervalWindow, IntervalWindowCoder, IterableCoder, LengthPrefixCoder,
    ParamWindowedValueCoder, StringUtf8Coder, UnitCoder, VarIntCoder, WindowedValue,
    WindowedValueCoder,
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

    fn get(&self, id: &str) -> RegisteredCoder {
        let idx: usize = id
            .strip_prefix('c')
            .expect("id starts with c")
            .parse()
            .expect("numeric id");
        self.entries.borrow()[idx].clone()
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

/// A length prefix encodes the inner value in the whole-stream context, so a string has one
/// length, not two.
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
    use beam_core::coders::{
        GlobalWindow, GlobalWindowCoder, KvCoder, LengthPrefixed, LengthPrefixedCoder,
        NullableCoder, TupleCoder,
    };

    let cases: [(&str, &str); 19] = [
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
            Coder::<(i64, String)>::urn(&KvCoder::new(VarIntCoder, StringUtf8Coder)),
            "beam:coder:kv:v1",
        ),
        (
            Coder::<(i64, String, bool)>::urn(&TupleCoder::new((
                VarIntCoder,
                StringUtf8Coder,
                BoolCoder,
            ))),
            "beam:coder:kv:v1",
        ),
        (
            Coder::<Option<String>>::urn(&NullableCoder::new(StringUtf8Coder)),
            "beam:coder:nullable:v1",
        ),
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
        (
            Coder::<IntervalWindow>::urn(&IntervalWindowCoder),
            "beam:coder:interval_window:v1",
        ),
        (
            Coder::<GlobalWindow>::urn(&GlobalWindowCoder),
            "beam:coder:global_window:v1",
        ),
        (
            Coder::<WindowedValue<i64>>::urn(&WindowedValueCoder::new(VarIntCoder)),
            "beam:coder:windowed_value:v1",
        ),
        (
            Coder::<WindowedValue<i64>>::urn(&ParamWindowedValueCoder::new(
                VarIntCoder,
                WindowedValue::global((), 0),
            )),
            "beam:coder:param_windowed_value:v1",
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
    for (value, byte) in [(false, 0x00), (true, 0x01)] {
        assert_eq!(DefaultCoder::encode(&value).unwrap(), [byte]);
        assert_eq!(<bool as DefaultCoder>::decode(&[byte]).unwrap(), value);
    }
    assert!(<bool as DefaultCoder>::decode(&[0x02]).is_err());
}

/// An `f32` has the bytes of the same value as a double, so other SDKs read a double.
#[test]
fn an_f32_element_encodes_as_a_double() {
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

/// A length prefix writes `VarInt(len)` followed by the inner bytes in both contexts.
#[test]
fn length_prefix_frames_a_context_free_value() {
    use beam_core::coders::{LengthPrefixed, LengthPrefixedCoder};

    // 300 is the two-byte VarInt [0xAC, 0x02].
    let golden = [0x02, 0xAC, 0x02];

    let coder = LengthPrefixCoder::new(VarIntCoder);
    let wrapped_coder = LengthPrefixedCoder::new(VarIntCoder);
    for context in [Context::Nested, Context::WholeStream] {
        let mut buf = Vec::new();
        Coder::<i64>::encode(&coder, &300, &mut buf, context).unwrap();
        assert_eq!(buf, golden);
        assert_eq!(
            Coder::<i64>::decode(&coder, &mut &golden[..], context).unwrap(),
            300
        );

        let mut wrapped_buf = Vec::new();
        wrapped_coder
            .encode(&LengthPrefixed::new(300i64), &mut wrapped_buf, context)
            .unwrap();
        assert_eq!(wrapped_buf, golden);
        assert_eq!(
            wrapped_coder
                .decode(&mut &golden[..], context)
                .unwrap()
                .into_inner(),
            300
        );
        assert_eq!(
            LengthPrefixed::<i64>::decode_in_context(
                &mut &golden[..],
                context,
                &DecodeContext::default(),
            )
            .unwrap()
            .into_inner(),
            300
        );
    }

    assert_eq!(LengthPrefixed::new(300i64).encode().unwrap(), golden);
    let decoded = LengthPrefixed::<i64>::decode(&golden).unwrap();
    assert_eq!(*decoded, 300);
    assert_eq!(decoded.into_inner(), 300);

    // Payloads of 128+ bytes need a multi-byte varint length prefix in place without corrupting
    // earlier bytes in output, and a failing inner coder truncates back to the initial length.
    let long = "x".repeat(200);
    let mut prefixed = vec![0xAA];
    LengthPrefixed::new(long.clone())
        .encode_element(&mut prefixed)
        .unwrap();
    assert_eq!(prefixed[0], 0xAA);
    assert_eq!(&prefixed[1..3], &[0xC8, 0x01]);
    assert_eq!(&prefixed[3..], long.as_bytes());
    let mut cursor = &prefixed[1..];
    assert_eq!(
        LengthPrefixed::<String>::decode_element(&mut cursor)
            .unwrap()
            .into_inner(),
        long
    );
    assert!(cursor.is_empty());

    struct FailingCoder;
    impl Coder<()> for FailingCoder {
        fn urn(&self) -> &'static str {
            UnitCoder.urn()
        }
        fn encode(
            &self,
            _value: &(),
            output: &mut Vec<u8>,
            _context: Context,
        ) -> Result<(), CoderError> {
            output.extend_from_slice(b"partial");
            Err(CoderError::Format("inner failed".to_string()))
        }
        fn decode(&self, _input: &mut &[u8], _context: Context) -> Result<(), CoderError> {
            unreachable!()
        }
    }
    let mut buf = vec![0xBB];
    assert!(matches!(
        LengthPrefixCoder::new(FailingCoder).encode(&(), &mut buf, Context::Nested),
        Err(CoderError::Format(_))
    ));
    assert_eq!(buf, vec![0xBB]);
}

/// The frame bounds the inner decode. Unread bytes stay inside the frame, and a short frame
/// returns an error.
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

    // Context-sensitive KV<bytes, bytes> and Nullable<bytes> framing match standard_coders.yaml.
    let kv_bytes = KvCoder::new(BytesCoder, BytesCoder);
    let pair_bytes = (b"abc".to_vec(), b"def".to_vec());
    let mut kv_whole = Vec::new();
    kv_bytes
        .encode(&pair_bytes, &mut kv_whole, Context::WholeStream)
        .unwrap();
    assert_eq!(kv_whole, b"\x03abcdef");
    assert_eq!(
        kv_bytes
            .decode(&mut kv_whole.as_slice(), Context::WholeStream)
            .unwrap(),
        pair_bytes
    );
    let mut kv_nested = Vec::new();
    kv_bytes
        .encode(&pair_bytes, &mut kv_nested, Context::Nested)
        .unwrap();
    assert_eq!(kv_nested, b"\x03abc\x03def");
    assert_eq!(
        kv_bytes
            .decode(&mut kv_nested.as_slice(), Context::Nested)
            .unwrap(),
        pair_bytes
    );

    let null_bytes = NullableCoder::new(BytesCoder);
    let mut null_whole = Vec::new();
    null_bytes
        .encode(
            &Some(b"abc".to_vec()),
            &mut null_whole,
            Context::WholeStream,
        )
        .unwrap();
    assert_eq!(null_whole, b"\x01abc");
    assert_eq!(
        null_bytes
            .decode(&mut null_whole.as_slice(), Context::WholeStream)
            .unwrap(),
        Some(b"abc".to_vec())
    );
    let mut null_nested = Vec::new();
    null_bytes
        .encode(&Some(b"abc".to_vec()), &mut null_nested, Context::Nested)
        .unwrap();
    assert_eq!(null_nested, b"\x01\x03abc");
    assert_eq!(
        null_bytes
            .decode(&mut null_nested.as_slice(), Context::Nested)
            .unwrap(),
        Some(b"abc".to_vec())
    );
    assert_eq!(
        <Option<String>>::decode_in_context(
            &mut b"\x01abc".as_slice(),
            Context::WholeStream,
            &DecodeContext::default()
        )
        .unwrap(),
        Some("abc".to_string())
    );
    assert_eq!(
        <Option<String>>::decode_in_context(
            &mut b"\x01\x03abc".as_slice(),
            Context::Nested,
            &DecodeContext::default()
        )
        .unwrap(),
        Some("abc".to_string())
    );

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
fn composite_coders_implement_clone_and_debug_without_value_bounds() {
    struct NoCloneDebug;

    #[derive(Clone, Debug)]
    struct NoCloneDebugCoder;

    impl Coder<NoCloneDebug> for NoCloneDebugCoder {
        fn urn(&self) -> &'static str {
            UnitCoder.urn()
        }

        fn encode(
            &self,
            _value: &NoCloneDebug,
            output: &mut Vec<u8>,
            context: Context,
        ) -> Result<(), CoderError> {
            UnitCoder.encode(&(), output, context)
        }

        fn decode(&self, input: &mut &[u8], context: Context) -> Result<NoCloneDebug, CoderError> {
            UnitCoder.decode(input, context)?;
            Ok(NoCloneDebug)
        }
    }

    fn assert_clone_debug<T: Clone + std::fmt::Debug>(value: &T, name: &str) {
        assert!(format!("{:?}", value.clone()).contains(name));
    }
    assert_clone_debug(
        &IterableCoder::<NoCloneDebug, _>::new(NoCloneDebugCoder),
        "IterableCoder",
    );
    assert_clone_debug(
        &beam_core::coders::KvCoder::<NoCloneDebug, NoCloneDebug, _, _>::new(
            NoCloneDebugCoder,
            NoCloneDebugCoder,
        ),
        "KvCoder",
    );
    assert_clone_debug(
        &beam_core::coders::TupleCoder::<(NoCloneDebug, NoCloneDebug, NoCloneDebug), _>::new((
            NoCloneDebugCoder,
            NoCloneDebugCoder,
            NoCloneDebugCoder,
        )),
        "TupleCoder",
    );
    assert_clone_debug(
        &LengthPrefixCoder::<NoCloneDebug, _>::new(NoCloneDebugCoder),
        "LengthPrefixCoder",
    );
    assert_clone_debug(
        &beam_core::coders::LengthPrefixedCoder::<NoCloneDebug, _>::new(NoCloneDebugCoder),
        "LengthPrefixedCoder",
    );
    assert_clone_debug(
        &beam_core::coders::NullableCoder::<NoCloneDebug, _>::new(NoCloneDebugCoder),
        "NullableCoder",
    );
    assert_clone_debug(
        &WindowedValueCoder::<NoCloneDebug, _, NoCloneDebug, _>::with_window_coder(
            NoCloneDebugCoder,
            NoCloneDebugCoder,
        ),
        "WindowedValueCoder",
    );
    assert_clone_debug(
        &ParamWindowedValueCoder::<NoCloneDebug, _>::new(
            NoCloneDebugCoder,
            WindowedValue::global((), 0),
        ),
        "ParamWindowedValueCoder",
    );
}

#[test]
fn tuple_coder_encodes_skips_and_registers_nested_kv_pairs() {
    use beam_core::coders::{TupleCoder, URN_BOOL, URN_KV, URN_STRING_UTF8, URN_VARINT};

    // 3-tuple: first two elements are nested, third takes the enclosing context.
    let triple = (7i64, "mid".to_string(), "tail".to_string());
    let mut whole = Vec::new();
    let triple_coder = TupleCoder::new((VarIntCoder, StringUtf8Coder, StringUtf8Coder));
    assert_eq!(triple_coder.urn(), URN_KV);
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
    assert_eq!(
        <(i64, String, String)>::decode_in_context(
            &mut whole.as_slice(),
            Context::WholeStream,
            &DecodeContext::default(),
        )
        .unwrap(),
        triple
    );
    assert_eq!(
        <(String, String)>::decode_in_context(
            &mut b"\x03keytail".as_slice(),
            Context::WholeStream,
            &DecodeContext::default(),
        )
        .unwrap(),
        ("key".to_string(), "tail".to_string())
    );

    let mut nested = Vec::new();
    triple_coder
        .encode(&triple, &mut nested, Context::Nested)
        .unwrap();
    assert_eq!(nested, b"\x07\x03mid\x04tail");
    assert_eq!(
        triple_coder
            .decode(&mut nested.as_slice(), Context::Nested)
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

    // Registration is right-nested: KV<c0, KV<c1, c2>>.
    let registry = RecordingRegistry::default();
    let root_id = <(i64, String, bool)>::register_coder(&registry);
    let entries = registry.entries.borrow();
    assert_eq!(entries.len(), 5);
    assert_eq!(entries[0].urn, URN_VARINT);
    assert_eq!(entries[1].urn, URN_STRING_UTF8);
    assert_eq!(entries[2].urn, URN_BOOL);
    assert_eq!(entries[3].urn, URN_KV);
    assert_eq!(entries[3].components, vec!["c1", "c2"]);
    assert_eq!(entries[4].urn, URN_KV);
    assert_eq!(entries[4].components, vec!["c0", "c3"]);
    assert_eq!(root_id, "c4");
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
    let mut iter_buf = Vec::new();
    BeamIterable::from_vec(vec![1i64, 2])
        .encode_element(&mut iter_buf)
        .unwrap();
    BeamIterable::from_vec(vec![3i64])
        .encode_element(&mut iter_buf)
        .unwrap();
    let mut iter_reader = iter_buf.as_slice();
    <BeamIterable<i64>>::skip_nested(&mut iter_reader).unwrap();
    let decoded = <BeamIterable<i64>>::decode_element(&mut iter_reader).unwrap();
    assert_eq!(decoded.into_vec().unwrap(), vec![3i64]);
    assert!(iter_reader.is_empty());

    // Invalid nullable tag still fails skip_nested.
    assert!(<Option<String>>::skip_nested(&mut [0x02u8].as_slice()).is_err());

    // LengthPrefixed::skip_nested advances past the frame without decoding the inner value.
    let mut bad_utf8_frame = [0x02u8, 0xFF, 0xFE, 0x07].as_slice();
    <LengthPrefixed<String>>::skip_nested(&mut bad_utf8_frame).unwrap();
    assert_eq!(bad_utf8_frame, &[0x07]);

    // Vec and BeamIterable skip_nested skip invalid UTF-8, chunked and state-backed forms
    // without allocating elements or opening a state stream.
    let mut chunked = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(2, &mut chunked).unwrap();
    "a".to_string().encode_element(&mut chunked).unwrap();
    "b".to_string().encode_element(&mut chunked).unwrap();
    VarIntCoder::encode_varint(0, &mut chunked).unwrap();
    chunked.push(0x55);

    let mut state_backed = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(1, &mut state_backed).unwrap();
    "a".to_string().encode_element(&mut state_backed).unwrap();
    VarIntCoder::encode_varint(-1, &mut state_backed).unwrap();
    VarIntCoder::encode_varint(3, &mut state_backed).unwrap();
    state_backed.extend_from_slice(b"tok\x42");

    for (bytes, sentinel) in [
        ([0u8, 0, 0, 1, 0x02, 0xFF, 0xFE, 0x09].as_slice(), 0x09u8),
        (chunked.as_slice(), 0x55),
        (state_backed.as_slice(), 0x42),
    ] {
        let mut v = bytes;
        <Vec<String>>::skip_nested(&mut v).unwrap();
        assert_eq!(v, &[sentinel]);
        let mut it = bytes;
        <BeamIterable<String>>::skip_nested(&mut it).unwrap();
        assert_eq!(it, &[sentinel]);
    }

    // Corrupt payload inside a complete length-prefixed frame fails as Format, not EOF.
    let truncated_inner = [0x01u8, 0xAC];
    let inner_err = LengthPrefixCoder::<i64, _>::new(VarIntCoder)
        .decode(&mut truncated_inner.as_slice(), Context::Nested)
        .expect_err("truncated varint inside complete frame");
    assert!(matches!(inner_err, CoderError::Format(_)), "{inner_err:?}");
    let ctx_err = <LengthPrefixed<i64>>::decode_in_context(
        &mut truncated_inner.as_slice(),
        Context::Nested,
        &DecodeContext::default(),
    )
    .expect_err("truncated varint inside complete frame");
    assert!(matches!(ctx_err, CoderError::Format(_)), "{ctx_err:?}");

    // Non-EOF inner errors (such as invalid UTF-8) pass through map_inner_eof unchanged.
    let bad_utf8 = [0x02u8, 0xFF, 0xFE];
    let utf8_err = LengthPrefixCoder::<String, _>::new(StringUtf8Coder)
        .decode(&mut bad_utf8.as_slice(), Context::Nested)
        .expect_err("invalid utf8 inside complete frame");
    assert!(matches!(utf8_err, CoderError::Utf8(_)), "{utf8_err:?}");
    let utf8_ctx_err = <LengthPrefixed<String>>::decode_in_context(
        &mut bad_utf8.as_slice(),
        Context::Nested,
        &DecodeContext::default(),
    )
    .expect_err("invalid utf8 inside complete frame");
    assert!(
        matches!(utf8_ctx_err, CoderError::Utf8(_)),
        "{utf8_ctx_err:?}"
    );

    // Negative length prefix fails both LengthPrefixCoder::decode and skip_nested.
    let neg_len = encode_varint(-1);
    let err = LengthPrefixCoder::<i64, _>::new(VarIntCoder)
        .decode(&mut neg_len.as_slice(), Context::Nested)
        .expect_err("negative length prefix");
    assert!(matches!(err, CoderError::Format(_)));
    let skip_err = <LengthPrefixed<i64>>::skip_nested(&mut neg_len.as_slice())
        .expect_err("negative length prefix");
    assert!(matches!(skip_err, CoderError::Format(_)));
}

#[test]
fn tuple_resolve_field_map_reconciles_all_components() {
    use std::sync::Arc;

    use beam_core::coders::FieldMap;
    use beam_core::schema::{Schema, SchemaError};

    struct MapSame;
    struct MapByName;
    struct MapErr;

    struct StubCoder<T>(std::marker::PhantomData<T>);

    impl<T: Send + Sync + 'static> Coder<T> for StubCoder<T> {
        fn urn(&self) -> &'static str {
            UnitCoder.urn()
        }

        fn encode(
            &self,
            _value: &T,
            output: &mut Vec<u8>,
            context: Context,
        ) -> Result<(), CoderError> {
            UnitCoder.encode(&(), output, context)
        }

        fn decode(&self, _input: &mut &[u8], _context: Context) -> Result<T, CoderError> {
            unreachable!("test only checks resolve_field_map")
        }
    }

    macro_rules! stub_default_coder {
        ($ty:ty, $resolve:expr) => {
            impl DefaultCoder for $ty {
                type Coder = StubCoder<$ty>;

                fn coder() -> Self::Coder {
                    StubCoder(std::marker::PhantomData)
                }

                fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
                    ().encode_element(output)
                }

                fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
                    let () = <()>::decode_element(input)?;
                    Ok(Self)
                }

                fn resolve_field_map(schema: &Schema) -> Result<Option<FieldMap>, SchemaError> {
                    let f: fn(&Schema) -> Result<Option<FieldMap>, SchemaError> = $resolve;
                    f(schema)
                }

                fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
                    <()>::register_coder(registry)
                }
            }
        };
    }

    stub_default_coder!(MapSame, |_| Ok(Some(FieldMap::Same)));
    stub_default_coder!(MapByName, |_| {
        Ok(Some(FieldMap::ByName(Arc::from([Some(0)]))))
    });
    stub_default_coder!(MapErr, |_| {
        Err(SchemaError::FieldNotFound("missing".to_string()))
    });

    let schema = Schema::new(Vec::new());

    // Primitive-only tuple has no field map.
    assert_eq!(
        <(i64, String, bool)>::resolve_field_map(&schema).unwrap(),
        None
    );

    // One schema-aware component propagates its map in any position (3..=6 arities).
    assert_eq!(
        <(i64, String, MapSame)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(MapByName, i64, String, bool)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::ByName(Arc::from([Some(0)])))
    );
    assert_eq!(
        <(i64, i64, MapSame, i64, i64)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(i64, i64, i64, i64, i64, MapSame)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );

    // Matching maps agree; disagreeing maps yield None even when an outer map repeats.
    assert_eq!(
        <(MapSame, i64, MapSame)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(MapSame, MapByName, MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );

    // Component schema errors propagate.
    assert!(<(i64, MapErr, MapSame)>::resolve_field_map(&schema).is_err());

    // Sibling composites delegate resolve_field_map.
    use beam_core::coders::{BeamIterable, LengthPrefixed};
    assert_eq!(<(i64, i64)>::resolve_field_map(&schema).unwrap(), None);
    assert_eq!(
        <(MapSame, i64)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(i64, MapSame)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(MapSame, MapSame)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(MapSame, MapByName)>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert!(<(MapErr, i64)>::resolve_field_map(&schema).is_err());
    assert_eq!(
        <Option<MapSame>>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <Vec<MapByName>>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::ByName(Arc::from([Some(0)])))
    );
    assert_eq!(
        <BeamIterable<MapSame>>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <LengthPrefixed<MapByName>>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::ByName(Arc::from([Some(0)])))
    );

    // Nested conflicts absorb agreeing siblings instead of leaking a sibling's FieldMap.
    assert_eq!(
        <(MapSame, (MapByName, MapSame))>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <((MapSame, MapByName), MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <(Option<(MapSame, MapByName)>, MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <(Vec<(MapSame, MapByName)>, MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <(BeamIterable<(MapSame, MapByName)>, MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <(LengthPrefixed<(MapSame, MapByName)>, MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <(i64, (MapSame, MapByName), MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
}

#[test]
fn composite_coders_register_expected_urns_and_value_coders() {
    use beam_core::coders::{
        BeamIterable, LengthPrefixed, URN_ITERABLE, URN_KV, URN_LENGTH_PREFIX, URN_NULLABLE,
        URN_STRING_UTF8, URN_VARINT,
    };

    let registry = RecordingRegistry::default();

    let kv_id = <(i64, String)>::register_coder(&registry);
    let kv = registry.get(&kv_id);
    assert_eq!(kv.urn, URN_KV);
    assert_eq!(kv.components.len(), 2);
    assert_eq!(registry.get(&kv.components[0]).urn, URN_VARINT);
    assert_eq!(registry.get(&kv.components[1]).urn, URN_STRING_UTF8);

    let opt_id = <Option<String>>::register_coder(&registry);
    let opt = registry.get(&opt_id);
    assert_eq!(opt.urn, URN_NULLABLE);
    assert_eq!(opt.components.len(), 1);
    assert_eq!(registry.get(&opt.components[0]).urn, URN_STRING_UTF8);

    let vec_id = <Vec<i64>>::register_coder(&registry);
    let vec_entry = registry.get(&vec_id);
    assert_eq!(vec_entry.urn, URN_ITERABLE);
    assert_eq!(vec_entry.components.len(), 1);
    assert_eq!(registry.get(&vec_entry.components[0]).urn, URN_VARINT);

    let iter_id = <BeamIterable<i64>>::register_coder(&registry);
    let iter_entry = registry.get(&iter_id);
    assert_eq!(iter_entry.urn, URN_ITERABLE);
    assert_eq!(iter_entry.components.len(), 1);
    assert_eq!(registry.get(&iter_entry.components[0]).urn, URN_VARINT);

    let lp_id = <LengthPrefixed<String>>::register_coder(&registry);
    let lp_entry = registry.get(&lp_id);
    assert_eq!(lp_entry.urn, URN_LENGTH_PREFIX);
    assert_eq!(lp_entry.components.len(), 1);
    assert_eq!(registry.get(&lp_entry.components[0]).urn, URN_STRING_UTF8);

    // Value-dependent registration uses each value's coder, falling back to the type coder
    // when a container is empty or None.
    struct ValueTagged(&'static str);

    struct ValueTaggedCoder;

    impl Coder<ValueTagged> for ValueTaggedCoder {
        fn urn(&self) -> &'static str {
            "test:type:v1"
        }

        fn encode(
            &self,
            _value: &ValueTagged,
            output: &mut Vec<u8>,
            context: Context,
        ) -> Result<(), CoderError> {
            UnitCoder.encode(&(), output, context)
        }

        fn decode(&self, _input: &mut &[u8], _context: Context) -> Result<ValueTagged, CoderError> {
            unreachable!("test only checks register_value_coder")
        }
    }

    impl DefaultCoder for ValueTagged {
        type Coder = ValueTaggedCoder;

        fn coder() -> Self::Coder {
            ValueTaggedCoder
        }

        fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
            ().encode_element(output)
        }

        fn decode_element(_input: &mut &[u8]) -> Result<Self, CoderError> {
            unreachable!("test only checks register_value_coder")
        }

        fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
            registry.register_coder("test:type:v1", vec![])
        }

        fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
            registry.register_coder(self.0, vec![])
        }
    }

    let kv_val = (ValueTagged("test:k"), ValueTagged("test:v")).register_value_coder(&registry);
    let kv_val = registry.get(&kv_val);
    assert_eq!(kv_val.urn, URN_KV);
    assert_eq!(registry.get(&kv_val.components[0]).urn, "test:k");
    assert_eq!(registry.get(&kv_val.components[1]).urn, "test:v");

    let t3_val = (
        ValueTagged("test:t0"),
        ValueTagged("test:t1"),
        ValueTagged("test:t2"),
    )
        .register_value_coder(&registry);
    let t3_outer = registry.get(&t3_val);
    assert_eq!(t3_outer.urn, URN_KV);
    assert_eq!(registry.get(&t3_outer.components[0]).urn, "test:t0");
    let t3_inner = registry.get(&t3_outer.components[1]);
    assert_eq!(t3_inner.urn, URN_KV);
    assert_eq!(registry.get(&t3_inner.components[0]).urn, "test:t1");
    assert_eq!(registry.get(&t3_inner.components[1]).urn, "test:t2");

    let some_val = Some(ValueTagged("test:some")).register_value_coder(&registry);
    let some_entry = registry.get(&some_val);
    assert_eq!(some_entry.urn, URN_NULLABLE);
    assert_eq!(registry.get(&some_entry.components[0]).urn, "test:some");

    let none_val = None::<ValueTagged>.register_value_coder(&registry);
    let none_entry = registry.get(&none_val);
    assert_eq!(none_entry.urn, URN_NULLABLE);
    assert_eq!(registry.get(&none_entry.components[0]).urn, "test:type:v1");

    for (id, expected_elem) in [
        (
            vec![ValueTagged("test:vec")].register_value_coder(&registry),
            "test:vec",
        ),
        (
            Vec::<ValueTagged>::new().register_value_coder(&registry),
            "test:type:v1",
        ),
        (
            BeamIterable::from_vec(vec![ValueTagged("test:iter")]).register_value_coder(&registry),
            "test:iter",
        ),
        (
            BeamIterable::<ValueTagged>::default().register_value_coder(&registry),
            "test:type:v1",
        ),
    ] {
        let entry = registry.get(&id);
        assert_eq!(entry.urn, URN_ITERABLE);
        assert_eq!(registry.get(&entry.components[0]).urn, expected_elem);
    }

    let lp_val = LengthPrefixed::new(ValueTagged("test:lp")).register_value_coder(&registry);
    let lp_val = registry.get(&lp_val);
    assert_eq!(lp_val.urn, URN_LENGTH_PREFIX);
    assert_eq!(registry.get(&lp_val.components[0]).urn, "test:lp");

    // Composites propagate CANONICAL_BYTES, iterables stay non-canonical, and LengthPrefixed
    // preserves Copy.
    let copied = LengthPrefixed::new(42i64);
    let copy_two = copied;
    assert_eq!(copied, copy_two);
    const { assert!(<(i64, String)>::CANONICAL_BYTES) };
    const { assert!(!<(i64, f64)>::CANONICAL_BYTES) };
    const { assert!(<(i64, String, bool)>::CANONICAL_BYTES) };
    const { assert!(!<(i64, f64, bool)>::CANONICAL_BYTES) };
    const { assert!(<Option<String>>::CANONICAL_BYTES) };
    const { assert!(!<Option<f64>>::CANONICAL_BYTES) };
    const { assert!(LengthPrefixed::<i64>::CANONICAL_BYTES) };
    const { assert!(!LengthPrefixed::<f64>::CANONICAL_BYTES) };
    const { assert!(!Vec::<i64>::CANONICAL_BYTES) };
    const { assert!(!BeamIterable::<i64>::CANONICAL_BYTES) };
}

#[test]
fn composites_forward_decode_context_to_components() {
    use std::sync::Arc;

    use beam_core::coders::{
        BeamIterable, FieldMap, LengthPrefixed, PageStream, StateStreamReader,
    };
    use beam_core::schema::Schema;

    struct StubStateReader;
    impl StateStreamReader for StubStateReader {
        fn stream_runner_pages(&self, _token: &[u8]) -> Result<PageStream, CoderError> {
            Ok(Box::new(std::iter::once(Ok(vec![0x00]))))
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct ContextProbe {
        saw_schema: bool,
        saw_field_map: bool,
        saw_state_reader: bool,
        whole_stream: bool,
    }

    struct ContextProbeCoder;

    impl Coder<ContextProbe> for ContextProbeCoder {
        fn urn(&self) -> &'static str {
            UnitCoder.urn()
        }

        fn encode(
            &self,
            _value: &ContextProbe,
            output: &mut Vec<u8>,
            context: Context,
        ) -> Result<(), CoderError> {
            UnitCoder.encode(&(), output, context)
        }

        fn decode(
            &self,
            _input: &mut &[u8],
            _context: Context,
        ) -> Result<ContextProbe, CoderError> {
            unreachable!("test decodes through decode_in_context")
        }
    }

    impl DefaultCoder for ContextProbe {
        type Coder = ContextProbeCoder;

        fn coder() -> Self::Coder {
            ContextProbeCoder
        }

        fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
            ().encode_element(output)
        }

        fn decode_element(_input: &mut &[u8]) -> Result<Self, CoderError> {
            unreachable!("test decodes through decode_in_context")
        }

        fn decode_in_context(
            input: &mut &[u8],
            context: Context,
            decode_cx: &DecodeContext<'_>,
        ) -> Result<Self, CoderError> {
            UnitCoder.decode(input, context)?;
            Ok(Self {
                saw_schema: decode_cx.schema.is_some(),
                saw_field_map: decode_cx.field_map.is_some(),
                saw_state_reader: decode_cx.state_reader.is_some(),
                whole_stream: context == Context::WholeStream,
            })
        }

        fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
            <()>::register_coder(registry)
        }
    }

    let schema = Arc::new(Schema::new(Vec::new()));
    let field_map = FieldMap::Same;
    let state_reader: Arc<dyn StateStreamReader> = Arc::new(StubStateReader);
    let cx = DecodeContext::new()
        .with_schema(&schema)
        .with_field_map(&field_map)
        .with_state_reader(&state_reader);
    let expected = |whole_stream| ContextProbe {
        saw_schema: true,
        saw_field_map: true,
        saw_state_reader: true,
        whole_stream,
    };

    // KV forwards decode_cx to both key (Nested) and value (enclosing context).
    let (k, v) = <(ContextProbe, ContextProbe)>::decode_in_context(
        &mut [0x00].as_slice(),
        Context::WholeStream,
        &cx,
    )
    .unwrap();
    assert_eq!(k, expected(false));
    assert_eq!(v, expected(true));

    // 3-tuple forwards decode_cx to leading (Nested) and trailing (enclosing context) elements.
    let (t0, t1, t2) = <(ContextProbe, ContextProbe, ContextProbe)>::decode_in_context(
        &mut [0x00, 0x00].as_slice(),
        Context::WholeStream,
        &cx,
    )
    .unwrap();
    assert_eq!(t0, expected(false));
    assert_eq!(t1, expected(false));
    assert_eq!(t2, expected(true));

    // Option forwards decode_cx and enclosing context.
    let opt = <Option<ContextProbe>>::decode_in_context(
        &mut [0x01].as_slice(),
        Context::WholeStream,
        &cx,
    )
    .unwrap();
    assert_eq!(opt, Some(expected(true)));

    // LengthPrefixed forwards decode_cx with WholeStream context for the inner value.
    let lp = <LengthPrefixed<ContextProbe>>::decode_in_context(
        &mut [0x00].as_slice(),
        Context::Nested,
        &cx,
    )
    .unwrap();
    assert_eq!(lp.into_inner(), expected(true));

    // Vec and state-backed BeamIterable forward all three DecodeContext fields in Nested context.
    let mut state_iter = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(1, &mut state_iter).unwrap();
    state_iter.push(0x00);
    VarIntCoder::encode_varint(-1, &mut state_iter).unwrap();
    VarIntCoder::encode_varint(1, &mut state_iter).unwrap();
    state_iter.push(b't');
    assert_eq!(
        Vec::<ContextProbe>::decode_in_context(
            &mut state_iter.as_slice(),
            Context::WholeStream,
            &cx
        )
        .unwrap(),
        vec![expected(false), expected(false)]
    );
    assert_eq!(
        BeamIterable::<ContextProbe>::decode_in_context(
            &mut state_iter.as_slice(),
            Context::WholeStream,
            &cx,
        )
        .unwrap()
        .into_vec()
        .unwrap(),
        vec![expected(false), expected(false)]
    );
}

#[test]
fn varint_ten_byte_continued_at_eof_returns_invalid_data() {
    for bytes in [
        [0x80; 10],
        [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x81],
    ] {
        let mut cursor = bytes.as_slice();
        let err = VarIntCoder::decode_varint(&mut cursor)
            .expect_err("10-byte continued varint must fail");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn varint_nine_byte_continued_at_eof_returns_unexpected_eof() {
    for bytes in [[0x80; 9], [0xFF; 9]] {
        let mut cursor = bytes.as_slice();
        let err = VarIntCoder::decode_varint(&mut cursor)
            .expect_err("9-byte continued varint at EOF must fail");
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
    }
}
