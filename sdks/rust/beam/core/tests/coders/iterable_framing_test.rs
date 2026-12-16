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

use std::io::ErrorKind;
use std::sync::Arc;

use beam_core::coders::{
    BeamIterable, BytesCoder, Coder, CoderError, CoderRegistry, Context, DecodeContext,
    DefaultCoder, IterableCoder, PageStream, StateStreamReader, VarIntCoder,
    decode_iterable_with_state,
};

/// Builds the inline chunked encoding: `-1`, then `(chunk header, elements)` pairs, then a
/// `0` header.
fn chunked_iterable(chunks: &[&[i64]]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend((-1i32).to_be_bytes());
    for chunk in chunks {
        VarIntCoder::encode_varint(chunk.len() as i64, &mut buf).unwrap();
        for value in *chunk {
            VarIntCoder::encode_varint(*value, &mut buf).unwrap();
        }
    }
    VarIntCoder::encode_varint(0, &mut buf).unwrap();
    buf
}

/// Builds the state-backed encoding: inline chunks, then a negative header, then a
/// length-prefixed state token that addresses the remaining elements.
pub(super) fn state_backed_iterable(inline: &[i64], token: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend((-1i32).to_be_bytes());
    if !inline.is_empty() {
        VarIntCoder::encode_varint(inline.len() as i64, &mut buf).unwrap();
        for value in inline {
            VarIntCoder::encode_varint(*value, &mut buf).unwrap();
        }
    }
    // A negative header: the tail is in state, at the token that follows.
    VarIntCoder::encode_varint(-1, &mut buf).unwrap();
    VarIntCoder::encode_varint(token.len() as i64, &mut buf).unwrap();
    buf.extend(token);
    buf
}

// ---------------------------------------------------------------------------
// Shared state-reader test helpers
// ---------------------------------------------------------------------------

struct FnStateReader<F>(F);

impl<F> StateStreamReader for FnStateReader<F>
where
    F: Fn(&[u8]) -> Result<PageStream, CoderError> + Send + Sync,
{
    fn stream_runner_pages(&self, token: &[u8]) -> Result<PageStream, CoderError> {
        (self.0)(token)
    }
}

pub(super) fn fn_reader(
    f: impl Fn(&[u8]) -> Result<PageStream, CoderError> + Send + Sync + 'static,
) -> Arc<dyn StateStreamReader> {
    Arc::new(FnStateReader(f))
}

pub(super) fn with_reader(reader: &Arc<dyn StateStreamReader>) -> DecodeContext<'_> {
    DecodeContext::new().with_state_reader(reader)
}

pub(super) fn scripted(
    open: Result<Vec<Result<Vec<u8>, String>>, String>,
) -> Arc<dyn StateStreamReader> {
    fn_reader(move |token| {
        assert_eq!(token, b"state-token");
        open.clone()
            .map(|pages| {
                Box::new(
                    pages
                        .into_iter()
                        .map(|p| p.map_err(CoderError::StateStream)),
                ) as PageStream
            })
            .map_err(CoderError::StateStream)
    })
}

pub(super) fn varints(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    for v in values {
        VarIntCoder::encode_varint(*v, &mut out).unwrap();
    }
    out
}

pub(super) fn chunked_prefix(headers: &[i64]) -> Vec<u8> {
    let mut buf = (-1i32).to_be_bytes().to_vec();
    buf.extend_from_slice(&varints(headers));
    buf
}

#[derive(Debug)]
pub(super) struct ZeroByteElem;

pub(super) struct ZeroByteCoder;

impl Coder<ZeroByteElem> for ZeroByteCoder {
    fn urn(&self) -> &'static str {
        "test:zst:v1"
    }

    fn encode(&self, _: &ZeroByteElem, _: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
        Ok(())
    }

    fn decode(&self, _: &mut &[u8], _: Context) -> Result<ZeroByteElem, CoderError> {
        Ok(ZeroByteElem)
    }
}

impl DefaultCoder for ZeroByteElem {
    type Coder = ZeroByteCoder;

    fn coder() -> Self::Coder {
        ZeroByteCoder
    }

    fn encode_element(&self, _: &mut Vec<u8>) -> Result<(), CoderError> {
        Ok(())
    }

    fn decode_element(_: &mut &[u8]) -> Result<Self, CoderError> {
        Ok(Self)
    }

    fn skip_nested(_: &mut &[u8]) -> Result<(), CoderError> {
        Ok(())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(_: &R) -> String {
        unreachable!()
    }
}

#[derive(Debug)]
pub(super) struct SliceGrowingElem;

pub(super) struct SliceGrowingCoder;

impl Coder<SliceGrowingElem> for SliceGrowingCoder {
    fn urn(&self) -> &'static str {
        "test:slice-growing:v1"
    }

    fn encode(&self, _: &SliceGrowingElem, _: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
        Ok(())
    }

    fn decode(&self, reader: &mut &[u8], _: Context) -> Result<SliceGrowingElem, CoderError> {
        *reader = &[0u8; 8];
        Ok(SliceGrowingElem)
    }
}

impl DefaultCoder for SliceGrowingElem {
    type Coder = SliceGrowingCoder;

    fn coder() -> Self::Coder {
        SliceGrowingCoder
    }

    fn encode_element(&self, _: &mut Vec<u8>) -> Result<(), CoderError> {
        Ok(())
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        *reader = &[0u8; 8];
        Ok(Self)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(_: &R) -> String {
        unreachable!()
    }
}

// ---------------------------------------------------------------------------
// Golden bytes and decode path
// ---------------------------------------------------------------------------

#[test]
fn iterable_coder_matches_standard_golden_bytes_in_both_contexts() {
    fn assert_golden<T, C>(coder: &C, items: &[T], golden: &[u8])
    where
        T: Clone + PartialEq + std::fmt::Debug + Send + Sync + 'static,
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
        Ok(Box::new(std::iter::once(Ok(varints(&[2000])))))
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
fn test_decode_state_backed_iterable_is_rejected() {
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
fn test_decode_state_backed_iterable_streaming() {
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
    assert_eq!(
        format!("{beam_iter:?}"),
        "BeamIterable { inlined_prefix: [10, 20], has_state_suffix: true }"
    );

    let iter = beam_iter.into_iter();
    assert_eq!(
        format!("{iter:?}"),
        "BeamIterableIntoIter { remaining_prefix: [10, 20], has_state_suffix: true }"
    );
    assert_eq!(iter.size_hint(), (2, None));
    let collected: Vec<i64> = iter.collect::<Result<_, _>>().unwrap();
    assert_eq!(collected, vec![10, 20, 30, 40, 50]);
}

#[test]
fn test_beam_iterable_methods_and_edge_cases() {
    let iter = BeamIterable::from_vec(vec![1, 2, 3]);
    assert!(iter.is_in_memory());

    // PartialEq, Debug. Not Clone: a state suffix can be read only once.
    assert_eq!(iter, BeamIterable::from_vec(vec![1, 2, 3]));
    assert_eq!(format!("{iter:?}"), "BeamIterable { elements: [1, 2, 3] }");

    let mut it = BeamIterable::from_vec(vec![1, 2, 3]).into_iter();
    assert_eq!(
        format!("{it:?}"),
        "BeamIterableIntoIter { remaining_prefix: [1, 2, 3], has_state_suffix: false }"
    );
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
    let from_it: BeamIterable<i32> = vec![10, 20].into_iter().collect();
    assert!(from_it.is_in_memory());

    let mut wire = Vec::new();
    from_it.encode_element(&mut wire).unwrap();
    let mut r = wire.as_slice();
    let decoded_it = BeamIterable::<i32>::decode_element(&mut r).unwrap();
    assert!(r.is_empty());
    assert_eq!(decoded_it.into_vec().unwrap(), vec![10, 20]);

    // Collection lengths exceeding i32::MAX fail write_count before encoding elements.
    let too_many = vec![(); (i32::MAX as usize) + 1];
    assert!(matches!(
        too_many.encode_element(&mut Vec::new()),
        Err(CoderError::Format(ref msg)) if msg.contains("i32 wire limit")
    ));

    assert_eq!(
        <IterableCoder<i64, VarIntCoder> as Coder<BeamIterable<i64>>>::urn(&IterableCoder::new(
            VarIntCoder
        )),
        "beam:coder:iterable:v1"
    );

    // Malformed iterable headers fail decode_element and skip_nested with Format errors.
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
        let mut r = bytes;
        assert!(matches!(
            BeamIterable::<i32>::decode_element(&mut r),
            Err(CoderError::Format(ref msg)) if msg == expected
        ));
        let mut r = bytes;
        assert!(matches!(
            Vec::<i64>::skip_nested(&mut r),
            Err(CoderError::Format(ref msg)) if msg == expected
        ));
        let mut r = bytes;
        assert!(matches!(
            BeamIterable::<i64>::skip_nested(&mut r),
            Err(CoderError::Format(ref msg)) if msg == expected
        ));
    }
}

#[test]
fn state_without_reader_hostile_counts_zero_byte_and_cursor_boundaries() {
    // BeamIterable paths reject state-backed tokens when no StateStreamReader is configured.
    let encoded = state_backed_iterable(&[7, 8], b"state-token");
    let check_no_reader = |res: Result<BeamIterable<i64>, CoderError>| {
        assert!(matches!(
            res,
            Err(CoderError::StateStream(ref msg))
                if msg.contains("beam:coder:state_backed_iterable:v1")
                    && msg.contains(": 2 element(s) were inlined")
        ));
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

    // Oversized counts/tokens and truncated frames fail cleanly with UnexpectedEof.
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

    // 2^60 chunk/token lengths fail with UnexpectedEof on 64-bit targets or Format on 32-bit.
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

    // Zero-byte decoders allow up to 1024 elements total and reject hostile or
    // slice-growing decoders.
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
        Vec::<ZeroByteElem>::skip_nested(&mut &valid[..]).unwrap();
    }
    // Zero-byte element counting does not depend on element position in a mixed decoder.
    let mut mixed_wire = 1025i32.to_be_bytes().to_vec();
    mixed_wire.extend(std::iter::repeat_n(1u8, 1024));
    for zero_index in [0usize, 1024] {
        let mut idx = 0usize;
        let mut cursor = mixed_wire.as_slice();
        let decoded = decode_iterable_with_state(
            &mut cursor,
            |r| {
                let current = idx;
                idx += 1;
                if current == zero_index {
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
        assert_eq!(decoded[zero_index], 0);
    }
    assert!(matches!(
        decode_iterable_with_state(
            &mut &1i32.to_be_bytes()[..],
            |r| {
                *r = &[0u8; 8];
                Ok(())
            },
            None
        ),
        Err(CoderError::Format(_))
    ));
    for hostile in [
        1025i32.to_be_bytes().to_vec(),
        chunked_prefix(&[i64::MAX]),
        chunked_prefix(&[600, 425, 0]),
    ] {
        assert!(matches!(
            decode_iterable_with_state(&mut &hostile[..], |_| Ok(()), None),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            BeamIterable::<ZeroByteElem>::decode_element(&mut &hostile[..]),
            Err(CoderError::Format(_))
        ));
        assert!(matches!(
            Vec::<ZeroByteElem>::skip_nested(&mut &hostile[..]),
            Err(CoderError::Format(_))
        ));
    }

    // Chunked variable-length BytesCoder elements stay nested in WholeStream context.
    let mut chunked_bytes = chunked_prefix(&[1]);
    chunked_bytes.extend_from_slice(b"\x02ab\x01\x03cde\x00");
    let bytes_coder = IterableCoder::new(BytesCoder);
    let mut r = chunked_bytes.as_slice();
    assert_eq!(
        Coder::<Vec<Vec<u8>>>::decode(&bytes_coder, &mut r, Context::WholeStream).unwrap(),
        vec![b"ab".to_vec(), b"cde".to_vec()]
    );
    assert!(r.is_empty());
    let mut r = chunked_bytes.as_slice();
    assert_eq!(
        Coder::<BeamIterable<Vec<u8>>>::decode(&bytes_coder, &mut r, Context::WholeStream)
            .unwrap()
            .into_vec()
            .unwrap(),
        vec![b"ab".to_vec(), b"cde".to_vec()]
    );
    assert!(r.is_empty());

    // Multi-chunk state-backed prefix followed by a trailing sibling stops cleanly at the
    // token end.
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
