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

//! Tests for the fixed, chunked, and state-backed framings of `beam:coder:iterable:v1`.
//!
//! The runner chooses the framing at encode time. So a pipeline that works on small data
//! can get a different encoding only because one key has more values. These tests check
//! fixed-count, chunked (`-1` count, VarInt chunk headers, `0` terminator), and state-backed
//! continuation (`beam:coder:state_backed_iterable:v1`) framings for [`IterableCoder`] and
//! [`BeamIterable`].

use std::fmt::Debug;
use std::io::ErrorKind;
use std::iter;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam_core::coders::{
    BeamIterable, BytesCoder, Coder, CoderError, Context, DecodeContext, DefaultCoder,
    IterableCoder, VarIntCoder, decode_iterable_with_state,
};

use super::common::{
    EmptyElem, EmptyElemCoder, chunked_prefix, counting_reader, fn_reader, format_message,
    scripted, state_backed_iterable, state_stream_message, varints, with_reader,
};

/// Builds the inline chunked encoding: `-1`, then `(chunk header, elements)` pairs, then a
/// `0` header.
fn chunked_iterable(chunks: &[&[i64]]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend((-1i32).to_be_bytes());
    for chunk in chunks {
        VarIntCoder::encode_varint(i64::try_from(chunk.len()).unwrap(), &mut buf).unwrap();
        for value in *chunk {
            VarIntCoder::encode_varint(*value, &mut buf).unwrap();
        }
    }
    VarIntCoder::encode_varint(0, &mut buf).unwrap();
    buf
}

// ---------------------------------------------------------------------------
// Golden bytes and decode path
// ---------------------------------------------------------------------------

#[test]
fn iterable_coder_matches_standard_golden_bytes_in_both_contexts() {
    fn assert_golden<T, C>(coder: &C, items: &[T], golden: &[u8])
    where
        T: Clone + PartialEq + Debug + Send + Sync + 'static,
        C: Coder<Vec<T>> + Coder<BeamIterable<T>>,
    {
        let vec_val = items.to_vec();
        let iter_val = BeamIterable::from_vec(vec_val.clone());
        for context in [Context::Nested, Context::WholeStream] {
            let mut vec_buf = Vec::new();
            Coder::<Vec<T>>::encode(coder, &vec_val, &mut vec_buf, context).unwrap();
            assert_eq!(vec_buf, golden);
            let mut r = vec_buf.as_slice();
            assert_eq!(
                Coder::<Vec<T>>::decode(coder, &mut r, context).unwrap(),
                vec_val
            );
            assert!(r.is_empty());

            let mut iter_buf = Vec::new();
            Coder::<BeamIterable<T>>::encode(coder, &iter_val, &mut iter_buf, context).unwrap();
            assert_eq!(iter_buf, golden);
            let mut r = iter_buf.as_slice();
            let decoded = Coder::<BeamIterable<T>>::decode(coder, &mut r, context)
                .unwrap()
                .into_vec()
                .unwrap();
            assert_eq!(decoded, vec_val);
            assert!(r.is_empty());
        }
    }

    let varint_coder = BeamIterable::<i64>::coder();
    assert_golden(&varint_coder, &[], &[0, 0, 0, 0]);
    assert_golden(
        &varint_coder,
        &[1, 10, 200, 1000],
        &[0, 0, 0, 4, 1, 10, 0xC8, 1, 0xE8, 7],
    );
    // Elements stay in Nested context even when IterableCoder encodes in WholeStream context.
    assert_golden(
        &Vec::<Vec<u8>>::coder(),
        &[b"ab\0c".to_vec(), b"de\0f".to_vec()],
        b"\x00\x00\x00\x02\x04ab\x00c\x04de\x00f",
    );
}

#[test]
fn chunked_iterables_decode_to_their_elements() {
    let coder: IterableCoder<i64, VarIntCoder> = IterableCoder::new(VarIntCoder);
    // Chunk boundaries are a transport detail. The decoded value must not show them.
    let cases: [(&[&[i64]], Vec<i64>); 2] =
        [(&[&[1, 2, 3], &[4, 5]], vec![1, 2, 3, 4, 5]), (&[], vec![])];
    for (chunks, expected) in cases {
        let decoded: Vec<i64> = coder
            .decode(&mut &chunked_iterable(chunks)[..], Context::WholeStream)
            .expect("chunked iterable should decode");
        assert_eq!(decoded, expected);
    }
}

/// Literal `standard_coders.yaml` state-backed wire bytes decode inline prefix and token.
#[test]
fn state_backed_iterable_matches_standard_golden_bytes() {
    // -1 (i32 BE), chunk len 2, varint 200, varint 1000, -1 (varint), len 14, "nonEmptySuffix".
    let golden: &[u8] =
        b"\xFF\xFF\xFF\xFF\x02\xC8\x01\xE8\x07\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\x01\x0EnonEmptySuffix";
    let reader = fn_reader(|token| {
        assert_eq!(token, b"nonEmptySuffix");
        Ok(Box::new(iter::once(Ok(varints(&[2000])))))
    });
    let mut cursor = golden;
    let decoded =
        <Vec<i64>>::decode_in_context(&mut cursor, Context::WholeStream, &with_reader(&reader))
            .unwrap();
    assert!(cursor.is_empty());
    assert_eq!(decoded, vec![200, 1000, 2000]);

    let mut skip_cursor = golden;
    <Vec<i64>>::skip_nested(&mut skip_cursor).unwrap();
    assert!(skip_cursor.is_empty());
}

/// Decoding a state-backed iterable into a `Vec` must fail with an error.
///
/// The decoder must not read the token bytes as the next chunk header. That would return a
/// truncated iterable silently, or fail on garbage, and hide that the tail is unreachable.
#[test]
fn decode_state_backed_iterable_without_reader_is_rejected() {
    let encoded = state_backed_iterable(&[7, 8], b"state-token");
    let coder: IterableCoder<i64, VarIntCoder> = IterableCoder::new(VarIntCoder);

    let res: Result<Vec<i64>, _> = coder.decode(&mut &encoded[..], Context::WholeStream);
    let err = res.expect_err("state-backed iterable must not decode as a truncated iterable");

    let msg = err.to_string();
    assert!(
        msg.contains("state-backed"),
        "error should name the condition, got: {msg}"
    );
    assert!(
        msg.contains("beam:coder:state_backed_iterable:v1"),
        "error should name the URN so it is searchable, got: {msg}"
    );
    assert!(
        msg.contains(": 2 element(s) were inlined"),
        "error should report how many elements were inlined, got: {msg}"
    );
}

#[test]
fn decode_state_backed_iterable_streaming() {
    let encoded = state_backed_iterable(&[10, 20], b"state-token");
    let reader = scripted(Ok(vec![Ok(varints(&[30, 40])), Ok(varints(&[50]))]));
    let cx = with_reader(&reader);
    let mut cursor = &encoded[..];
    let decoded: Vec<i64> = <Vec<i64>>::decode_in_context(&mut cursor, Context::Nested, &cx)
        .expect("should decode state-backed iterable with stream reader");
    assert!(cursor.is_empty());
    assert_eq!(decoded, vec![10, 20, 30, 40, 50]);

    let mut cursor2 = &encoded[..];
    let beam_iter: BeamIterable<i64> =
        BeamIterable::<i64>::decode_in_context(&mut cursor2, Context::Nested, &cx)
            .expect("should decode BeamIterable with stream reader");
    assert!(cursor2.is_empty());
    assert!(!beam_iter.is_in_memory());

    let iter = beam_iter.into_iter();
    assert_eq!(iter.size_hint(), (2, None));
    let collected: Vec<i64> = iter.collect::<Result<_, _>>().unwrap();
    assert_eq!(collected, vec![10, 20, 30, 40, 50]);
}

#[test]
fn beam_iterable_debug_does_not_pull_state_pages() {
    let pulls = Arc::new(AtomicUsize::new(0));
    let reader = counting_reader(vec![varints(&[30, 40])], Arc::clone(&pulls));
    let encoded = state_backed_iterable(&[10, 20], b"state-token");
    let beam_iter = BeamIterable::<i64>::decode_in_context(
        &mut encoded.as_slice(),
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap();
    assert!(format!("{beam_iter:?}").contains("BeamIterable"));
    assert_eq!(pulls.load(Ordering::Relaxed), 0);

    let iter = beam_iter.into_iter();
    assert!(format!("{iter:?}").contains("BeamIterableIntoIter"));
    assert_eq!(pulls.load(Ordering::Relaxed), 0);
}

#[test]
fn beam_iterable_in_memory_constructors_and_iteration() {
    let iter = BeamIterable::from_vec(vec![1, 2, 3]);
    assert!(iter.is_in_memory());
    assert!(format!("{iter:?}").contains("BeamIterable"));

    let mut it = BeamIterable::from_vec(vec![1, 2, 3]).into_iter();
    assert!(format!("{it:?}").contains("BeamIterableIntoIter"));
    assert_eq!(it.size_hint(), (3, Some(3)));
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert_eq!(it.size_hint(), (2, Some(2)));
    assert_eq!(it.next().unwrap().unwrap(), 2);
    assert_eq!(it.next().unwrap().unwrap(), 3);
    assert_eq!(it.size_hint(), (0, Some(0)));
    assert!(it.next().is_none());

    let collected: Vec<i32> = BeamIterable::from_vec(vec![1, 2, 3])
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(collected, vec![1, 2, 3]);
    assert_eq!(iter.into_vec().unwrap(), vec![1, 2, 3]);

    assert!(
        BeamIterable::<i32>::default()
            .into_vec()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        BeamIterable::from(vec![4, 5]).into_vec().unwrap(),
        vec![4, 5]
    );
    let from_it: BeamIterable<i32> = vec![10, 20].into_iter().collect();
    assert!(from_it.is_in_memory());

    let mut wire = Vec::new();
    from_it.encode_element(&mut wire).unwrap();
    let mut r = wire.as_slice();
    let decoded_it = BeamIterable::<i32>::decode_element(&mut r).unwrap();
    assert!(r.is_empty());
    assert_eq!(decoded_it.into_vec().unwrap(), vec![10, 20]);

    assert_eq!(
        <IterableCoder<i64, VarIntCoder> as Coder<BeamIterable<i64>>>::urn(&IterableCoder::new(
            VarIntCoder
        )),
        "beam:coder:iterable:v1"
    );
}

#[test]
fn encode_rejects_collection_exceeding_i32_wire_limit() {
    let too_many = vec![(); (i32::MAX as usize) + 1];
    assert!(format_message(too_many.encode_element(&mut Vec::new())).contains("i32 wire limit"));
}

#[test]
fn malformed_iterable_headers_fail_decode_and_skip() {
    let mut invalid_chunk = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(-2, &mut invalid_chunk).unwrap();
    let mut invalid_tok = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(-1, &mut invalid_tok).unwrap();
    VarIntCoder::encode_varint(-1, &mut invalid_tok).unwrap();
    let bad_headers: [(&[u8], &str); 3] = [
        (&(-2i32).to_be_bytes(), "Invalid iterable count: -2"),
        (&invalid_chunk, "Invalid iterable chunk header: -2"),
        (&invalid_tok, "Invalid continuation token length: -1"),
    ];
    for (bytes, expected) in bad_headers {
        assert_eq!(
            format_message(BeamIterable::<i32>::decode_element(&mut &bytes[..])),
            expected
        );
        assert_eq!(
            format_message(Vec::<i64>::skip_nested(&mut &bytes[..])),
            expected
        );
        assert_eq!(
            format_message(BeamIterable::<i64>::skip_nested(&mut &bytes[..])),
            expected
        );
    }
}

#[test]
fn beam_iterable_rejects_state_token_without_reader() {
    let encoded = state_backed_iterable(&[7, 8], b"state-token");
    let check_no_reader = |res: Result<BeamIterable<i64>, CoderError>| {
        let msg = state_stream_message(res);
        assert!(msg.contains("beam:coder:state_backed_iterable:v1"));
        assert!(msg.contains(": 2 element(s) were inlined"));
    };
    check_no_reader(BeamIterable::<i64>::decode_element(&mut &encoded[..]));
    check_no_reader(Coder::<BeamIterable<i64>>::decode(
        &IterableCoder::new(VarIntCoder),
        &mut &encoded[..],
        Context::WholeStream,
    ));
    check_no_reader(BeamIterable::<i64>::decode_in_context(
        &mut &encoded[..],
        Context::Nested,
        &DecodeContext::default(),
    ));
}

#[test]
fn truncated_and_oversized_frames_fail_with_unexpected_eof() {
    let mut trunc_tok = chunked_prefix(&[-1, 5]);
    trunc_tok.extend_from_slice(b"ab");
    for bad in [
        [0x00u8, 0x01].as_slice(),
        &i32::MAX.to_be_bytes(),
        &[0, 0, 0, 2, 0x01],
        &chunked_prefix(&[]),
        &chunked_prefix(&[1, 42]),
        &chunked_prefix(&[-1]),
        &trunc_tok,
    ] {
        let is_eof = |e: CoderError| matches!(e, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof);
        assert!(is_eof(
            Vec::<i64>::decode_element(&mut &bad[..]).unwrap_err()
        ));
        assert!(is_eof(
            BeamIterable::<i64>::decode_element(&mut &bad[..]).unwrap_err()
        ));
        assert!(is_eof(Vec::<i64>::skip_nested(&mut &bad[..]).unwrap_err()));
        assert!(is_eof(
            BeamIterable::<i64>::skip_nested(&mut &bad[..]).unwrap_err()
        ));
    }
}

#[test]
fn huge_chunk_and_token_lengths_are_rejected() {
    for huge in [chunked_prefix(&[1 << 60]), chunked_prefix(&[-1, 1 << 60])] {
        let is_rejected = |e: CoderError| {
            if usize::BITS >= 64 {
                matches!(e, CoderError::Io(io) if io.kind() == ErrorKind::UnexpectedEof)
            } else {
                matches!(e, CoderError::Format(_))
            }
        };
        assert!(is_rejected(
            Vec::<i64>::decode_element(&mut &huge[..]).unwrap_err()
        ));
        assert!(is_rejected(
            BeamIterable::<i64>::decode_element(&mut &huge[..]).unwrap_err()
        ));
        assert!(is_rejected(
            Vec::<i64>::skip_nested(&mut &huge[..]).unwrap_err()
        ));
        assert!(is_rejected(
            BeamIterable::<i64>::skip_nested(&mut &huge[..]).unwrap_err()
        ));
    }
}

#[test]
fn empty_encoded_decode_enforces_limit() {
    for (valid, expected_len) in [
        (1i32.to_be_bytes().to_vec(), 1),
        (1024i32.to_be_bytes().to_vec(), 1024),
        (chunked_prefix(&[600, 424, 0]), 1024),
    ] {
        assert_eq!(
            decode_iterable_with_state(&mut &valid[..], |_| Ok(()), None)
                .unwrap()
                .len(),
            expected_len
        );
        Vec::<EmptyElem>::skip_nested(&mut &valid[..]).unwrap();
    }

    // Empty-encoded element counting does not depend on element position in a mixed decoder.
    let mut mixed_wire = 1025i32.to_be_bytes().to_vec();
    mixed_wire.extend(iter::repeat_n(1u8, 1024));
    for empty_index in [0usize, 1024] {
        let idx = AtomicUsize::new(0);
        let mut cursor = mixed_wire.as_slice();
        let decoded = decode_iterable_with_state(
            &mut cursor,
            |r| {
                let current = idx.fetch_add(1, Ordering::Relaxed);
                if current == empty_index {
                    Ok(0u8)
                } else {
                    let (&byte, rest) = r.split_first().unwrap();
                    *r = rest;
                    Ok(byte)
                }
            },
            None,
        )
        .unwrap();
        assert!(cursor.is_empty());
        assert_eq!(decoded.len(), 1025);
        assert_eq!(decoded[empty_index], 0);
    }

    for hostile in [
        1025i32.to_be_bytes().to_vec(),
        chunked_prefix(&[i64::MAX]),
        chunked_prefix(&[600, 425, 0]),
    ] {
        assert!(
            format_message(decode_iterable_with_state(
                &mut &hostile[..],
                |_| Ok(()),
                None
            ))
            .contains("1024")
        );
        assert!(
            format_message(BeamIterable::<EmptyElem>::decode_element(&mut &hostile[..]))
                .contains("1024")
        );
        assert!(format_message(Vec::<EmptyElem>::skip_nested(&mut &hostile[..])).contains("1024"));
    }
}

#[test]
fn empty_encoded_encode_enforces_limit() {
    struct OptionalByteCoder;
    impl Coder<Option<u8>> for OptionalByteCoder {
        fn urn(&self) -> &'static str {
            "test:optional-byte:v1"
        }

        fn encode(
            &self,
            value: &Option<u8>,
            output: &mut Vec<u8>,
            _: Context,
        ) -> Result<(), CoderError> {
            if let Some(byte) = value {
                output.push(*byte);
            }
            Ok(())
        }

        fn decode(&self, _: &mut &[u8], _: Context) -> Result<Option<u8>, CoderError> {
            unreachable!()
        }
    }

    let at_limit: Vec<EmptyElem> = (0..1024).map(|_| EmptyElem).collect();
    let mut wire = Vec::new();
    at_limit.encode_element(&mut wire).unwrap();
    assert_eq!(wire, 1024i32.to_be_bytes());

    let mut iter_wire = Vec::new();
    BeamIterable::from_vec(at_limit)
        .encode_element(&mut iter_wire)
        .unwrap();
    assert_eq!(iter_wire, 1024i32.to_be_bytes());

    let over_limit: Vec<EmptyElem> = (0..1025).map(|_| EmptyElem).collect();
    assert!(format_message(over_limit.encode_element(&mut Vec::new())).contains("1024"));
    let coder = IterableCoder::new(EmptyElemCoder);
    assert!(
        format_message(Coder::<Vec<EmptyElem>>::encode(
            &coder,
            &over_limit,
            &mut Vec::new(),
            Context::WholeStream,
        ))
        .contains("1024")
    );
    let over_iter = BeamIterable::from_vec(over_limit);
    assert!(
        format_message(Coder::<BeamIterable<EmptyElem>>::encode(
            &coder,
            &over_iter,
            &mut Vec::new(),
            Context::WholeStream,
        ))
        .contains("1024")
    );
    assert!(format_message(over_iter.encode_element(&mut Vec::new())).contains("1024"));

    // Mixed non-empty and empty-encoded elements allow 1,024 empty elements and reject 1,025.
    let mixed_coder = IterableCoder::new(OptionalByteCoder);
    let mut mixed_ok = vec![None; 1024];
    mixed_ok.push(Some(7));
    let mut mixed_wire = Vec::new();
    Coder::<Vec<Option<u8>>>::encode(&mixed_coder, &mixed_ok, &mut mixed_wire, Context::Nested)
        .unwrap();
    assert_eq!(mixed_wire.len(), 5);

    mixed_ok.push(None);
    assert!(
        format_message(Coder::<Vec<Option<u8>>>::encode(
            &mixed_coder,
            &mixed_ok,
            &mut Vec::new(),
            Context::Nested,
        ))
        .contains("1024")
    );
}

#[test]
fn output_truncating_encoder_is_rejected() {
    struct TruncatingCoder;
    impl Coder<()> for TruncatingCoder {
        fn urn(&self) -> &'static str {
            "test:truncating:v1"
        }

        fn encode(&self, _: &(), output: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
            output.pop();
            Ok(())
        }

        fn decode(&self, _: &mut &[u8], _: Context) -> Result<(), CoderError> {
            unreachable!()
        }
    }

    let coder = IterableCoder::new(TruncatingCoder);
    assert!(
        format_message(Coder::<Vec<()>>::encode(
            &coder,
            &vec![()],
            &mut Vec::new(),
            Context::Nested,
        ))
        .contains("truncated output buffer")
    );
}

#[test]
fn slice_growing_decoder_is_rejected() {
    assert!(
        format_message(decode_iterable_with_state(
            &mut &1i32.to_be_bytes()[..],
            |i| {
                *i = &[0u8; 8];
                Ok(())
            },
            None
        ))
        .contains("longer slice")
    );
}

#[test]
fn chunked_bytes_elements_stay_nested_in_whole_stream_context() {
    let mut chunked_bytes = chunked_prefix(&[1]);
    chunked_bytes.extend_from_slice(b"\x02ab\x01\x03cde\x00");
    let bytes_coder = IterableCoder::new(BytesCoder);
    let mut input = chunked_bytes.as_slice();
    assert_eq!(
        Coder::<Vec<Vec<u8>>>::decode(&bytes_coder, &mut input, Context::WholeStream).unwrap(),
        vec![b"ab".to_vec(), b"cde".to_vec()]
    );
    assert!(input.is_empty());

    let mut input = chunked_bytes.as_slice();
    assert_eq!(
        Coder::<BeamIterable<Vec<u8>>>::decode(&bytes_coder, &mut input, Context::WholeStream)
            .unwrap()
            .into_vec()
            .unwrap(),
        vec![b"ab".to_vec(), b"cde".to_vec()]
    );
    assert!(input.is_empty());
}

#[test]
fn multi_chunk_state_prefix_stops_cleanly_before_trailing_sibling() {
    let mut pair_bytes = chunked_prefix(&[2, 1, 2, 1, 3, -1, 11]);
    pair_bytes.extend_from_slice(b"state-token\x63");
    let reader = scripted(Ok(vec![Ok(varints(&[4, 5]))]));
    let mut cursor = pair_bytes.as_slice();
    let (iter, tail) = <(BeamIterable<i64>, i64)>::decode_in_context(
        &mut cursor,
        Context::WholeStream,
        &with_reader(&reader),
    )
    .unwrap();
    assert!(cursor.is_empty());
    assert_eq!(iter.into_vec().unwrap(), vec![1, 2, 3, 4, 5]);
    assert_eq!(tail, 99);
}
