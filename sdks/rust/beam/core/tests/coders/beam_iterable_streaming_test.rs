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

//! Streaming, error-handling, and hostile-input tests for state-backed [`BeamIterable`] and
//! [`IterableCoder`].

use std::io::ErrorKind;
use std::iter::FusedIterator;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use beam_core::coders::{
    BeamIterable, BeamIterableIntoIter, BytesCoder, Coder, CoderError, CoderRegistry, Context,
    DecodeContext, DefaultCoder, IterableCoder, LengthPrefixed, StateStreamReader, VarIntCoder,
    decode_iterable_with_state,
};

use super::iterable_framing_test::{
    fn_reader, scripted, state_backed_iterable, varints, with_reader,
};

fn decode_nested<T: DefaultCoder>(
    mut bytes: &[u8],
    reader: &Arc<dyn StateStreamReader>,
) -> Result<T, CoderError> {
    T::decode_in_context(&mut bytes, Context::Nested, &with_reader(reader))
}

fn decode_whole<T: DefaultCoder>(mut bytes: &[u8], reader: &Arc<dyn StateStreamReader>) -> T {
    T::decode_in_context(&mut bytes, Context::WholeStream, &with_reader(reader)).unwrap()
}

fn decode_beam_vec<T: DefaultCoder>(bytes: &[u8], reader: &Arc<dyn StateStreamReader>) -> Vec<T> {
    decode_nested::<BeamIterable<T>>(bytes, reader)
        .unwrap()
        .into_vec()
        .unwrap()
}

fn decode_iter<T: DefaultCoder>(
    bytes: &[u8],
    reader: &Arc<dyn StateStreamReader>,
) -> BeamIterableIntoIter<T> {
    decode_nested::<BeamIterable<T>>(bytes, reader)
        .unwrap()
        .into_iter()
}

fn chunked_prefix(headers: &[i64]) -> Vec<u8> {
    let mut buf = (-1i32).to_be_bytes().to_vec();
    buf.extend_from_slice(&varints(headers));
    buf
}

fn counting_reader(pages: Vec<Vec<u8>>, fetched: Arc<AtomicUsize>) -> Arc<dyn StateStreamReader> {
    fn_reader(move |_| {
        let c = Arc::clone(&fetched);
        let pages = pages.clone();
        Ok(Box::new(pages.into_iter().map(move |p| {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(p)
        })))
    })
}

fn format_message<T: std::fmt::Debug>(result: Result<T, CoderError>) -> String {
    match result {
        Err(CoderError::Format(msg)) => msg,
        other => panic!("expected a format error, got {other:?}"),
    }
}

fn state_stream_message<T: std::fmt::Debug>(result: Result<T, CoderError>) -> String {
    match result {
        Err(CoderError::StateStream(msg)) => msg,
        other => panic!("expected a state stream error, got {other:?}"),
    }
}

#[derive(Debug)]
struct ZeroByteElem;

struct ZeroByteCoder;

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
struct SliceGrowingElem;

struct SliceGrowingCoder;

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

#[test]
fn state_stream_open_and_page_errors_surface_for_eager_and_lazy_decodes() {
    let encoded = state_backed_iterable(&[10], b"state-token");

    // Open failure surfaces for both Vec and BeamIterable.
    let open_err = scripted(Err("permission denied".to_string()));
    let expected_open = "Failed to open runner state stream: permission denied";
    assert_eq!(
        state_stream_message(decode_nested::<Vec<i64>>(&encoded, &open_err)),
        expected_open
    );
    assert_eq!(
        state_stream_message(decode_nested::<BeamIterable<i64>>(&encoded, &open_err)),
        expected_open
    );

    // Page error fails eager Vec decode and surfaces after good elements in lazy decode.
    let expected_err = "Runner state stream error: stream reset";
    let reader = scripted(Ok(vec![
        Ok(varints(&[20])),
        Err("stream reset".to_string()),
    ]));
    assert_eq!(
        state_stream_message(decode_nested::<Vec<i64>>(&encoded, &reader)),
        expected_err
    );
    let reader = scripted(Ok(vec![
        Ok(varints(&[20, 30])),
        Err("stream reset".to_string()),
    ]));
    let mut it = decode_iter::<i64>(&encoded, &reader);
    assert_eq!(it.next().unwrap().unwrap(), 10);
    assert_eq!(it.next().unwrap().unwrap(), 20);
    assert_eq!(it.next().unwrap().unwrap(), 30);
    assert_eq!(state_stream_message(it.next().unwrap()), expected_err);
    assert_eq!(
        state_stream_message(
            decode_nested::<BeamIterable<i64>>(&encoded, &reader)
                .unwrap()
                .into_vec()
        ),
        expected_err
    );

    // Error on first page yields prefix, error, then fuses without polling page 2.
    let encoded = state_backed_iterable(&[7], b"state-token");
    let reader = scripted(Ok(vec![
        Err("stream reset".to_string()),
        Ok(varints(&[99])),
    ]));
    let items: Vec<_> = decode_iter::<i64>(&encoded, &reader).collect();
    assert_eq!(items.len(), 2, "the prefix element, the error, then fused");
    assert_eq!(*items[0].as_ref().unwrap(), 7);
    assert!(
        items[1]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("stream reset")
    );
}

#[test]
fn state_backed_encode_rejection_split_pages_empty_token_and_equality() {
    let encoded = state_backed_iterable(&[10], b"state-token");
    let reader = scripted(Ok(vec![Ok(varints(&[20]))]));
    let iterable = decode_nested::<BeamIterable<i64>>(&encoded, &reader).unwrap();
    let expected_err = "cannot encode a state-backed BeamIterable: drain it with `into_vec` first";
    assert_eq!(format_message(iterable.encode()), expected_err);
    let coder = IterableCoder::<i64, VarIntCoder>::new(VarIntCoder);
    assert_eq!(
        format_message(Coder::<BeamIterable<i64>>::encode(
            &coder,
            &iterable,
            &mut Vec::new(),
            Context::Nested
        )),
        expected_err
    );

    // Split varint (300 = [0xAC, 0x02]) across 2 pages and with an empty page in the middle,
    // plus a variable-length string split across 3 state pages.
    let empty = state_backed_iterable(&[], b"state-token");
    let reader = scripted(Ok(vec![Ok(vec![0x01, 0xAC]), Ok(vec![0x02, 0x03])]));
    assert_eq!(
        decode_nested::<Vec<i64>>(&empty, &reader).unwrap(),
        vec![1, 300, 3]
    );
    assert_eq!(decode_beam_vec::<i64>(&empty, &reader), vec![1, 300, 3]);
    let mid_empty = scripted(Ok(vec![Ok(vec![0xAC]), Ok(vec![]), Ok(vec![0x02])]));
    assert_eq!(decode_beam_vec::<i64>(&empty, &mid_empty), vec![300]);
    let split_str = scripted(Ok(vec![
        Ok(vec![0x06, b'a']),
        Ok(vec![b'b', b'c']),
        Ok(vec![b'd', b'e', b'f']),
    ]));
    assert_eq!(
        decode_beam_vec::<String>(&empty, &split_str),
        vec!["abcdef".to_string()]
    );

    // Non-empty inline prefix with an empty state suffix yields only the prefix and fuses.
    let empty_suffix = scripted(Ok(vec![]));
    let pref = state_backed_iterable(&[10, 20], b"state-token");
    assert_eq!(decode_beam_vec::<i64>(&pref, &empty_suffix), vec![10, 20]);
    let mut pref_it = decode_iter::<i64>(&pref, &empty_suffix);
    assert_eq!(pref_it.next().unwrap().unwrap(), 10);
    assert_eq!(pref_it.next().unwrap().unwrap(), 20);
    assert!(pref_it.next().is_none());
    assert_eq!(pref_it.size_hint(), (0, Some(0)));

    // Empty continuation token is valid; negative token length is not.
    let empty_tok_reader = fn_reader(|token| {
        assert!(token.is_empty(), "unexpected token {token:?}");
        Ok(Box::new(std::iter::once(Ok(varints(&[20])))))
    });
    let empty_tok = state_backed_iterable(&[10], b"");
    assert_eq!(
        decode_nested::<Vec<i64>>(&empty_tok, &empty_tok_reader).unwrap(),
        vec![10, 20]
    );
    assert_eq!(
        decode_beam_vec::<i64>(&empty_tok, &empty_tok_reader),
        vec![10, 20]
    );
    assert_eq!(
        format_message(decode_nested::<Vec<i64>>(
            &chunked_prefix(&[-1, -1]),
            &empty_tok_reader
        )),
        "Invalid continuation token length: -1"
    );

    // PartialEq holds only for in-memory iterables with equal elements.
    let in_memory: BeamIterable<i64> = vec![1, 2].into();
    assert_eq!(in_memory, BeamIterable::from_vec(vec![1, 2]));
    assert_ne!(in_memory, BeamIterable::from_vec(vec![1, 3]));
    let encoded = state_backed_iterable(&[1, 2], b"state-token");
    let eq_reader = scripted(Ok(vec![Ok(varints(&[3]))]));
    let decode = || decode_nested::<BeamIterable<i64>>(&encoded, &eq_reader).unwrap();
    let state_backed = decode();
    let same = &state_backed;
    assert_ne!(*same, state_backed);
    assert_ne!(state_backed, decode());
    assert_ne!(state_backed, in_memory);
    assert_ne!(in_memory, state_backed);

    // State pages fetch lazily: decode and prefix reads pull 0 pages; each page pulls on demand.
    let pulls = Arc::new(AtomicUsize::new(0));
    let lazy_reader = counting_reader(vec![varints(&[30, 40]), varints(&[50])], Arc::clone(&pulls));
    let lazy_wire = state_backed_iterable(&[10, 20], b"state-token");
    let lazy_iter = decode_nested::<BeamIterable<i64>>(&lazy_wire, &lazy_reader).unwrap();
    assert_eq!(pulls.load(Ordering::SeqCst), 0);
    let mut it = lazy_iter.into_iter();
    assert_eq!(it.next().unwrap().unwrap(), 10);
    assert_eq!(it.next().unwrap().unwrap(), 20);
    assert_eq!(pulls.load(Ordering::SeqCst), 0);
    assert_eq!(it.next().unwrap().unwrap(), 30);
    assert_eq!(it.next().unwrap().unwrap(), 40);
    assert_eq!(pulls.load(Ordering::SeqCst), 1);
    assert_eq!(it.next().unwrap().unwrap(), 50);
    assert_eq!(pulls.load(Ordering::SeqCst), 2);
    assert!(it.next().is_none());
}

#[test]
fn page_stream_fuses_after_decode_truncated_or_mid_element_page_errors() {
    let encoded = state_backed_iterable(&[1], b"state-token");
    let items: Vec<_> = decode_iter::<i64>(&encoded, &scripted(Ok(vec![Ok(vec![0xAC])]))).collect();
    assert_eq!(items.len(), 2);
    assert_eq!(*items[0].as_ref().unwrap(), 1);
    assert!(
        matches!(items[1].as_ref().unwrap_err(), CoderError::StateStream(m) if m.contains("truncated element"))
    );

    // Non-EOF decode error (invalid bool) and mid-element page error yield one error then None.
    let empty = state_backed_iterable(&[], b"state-token");
    let items: Vec<_> =
        decode_iter::<bool>(&empty, &scripted(Ok(vec![Ok(vec![0x02, 0x01])]))).collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));

    let reader = scripted(Ok(vec![Ok(vec![0xAC]), Err("stream reset".to_string())]));
    let items: Vec<_> = decode_iter::<i64>(&empty, &reader).collect();
    assert_eq!(items.len(), 1);
    assert!(
        items[0]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("stream reset")
    );

    // Non-EOF Io error (11-byte overlong varint -> InvalidData) fails fast on page 1.
    let pulls = Arc::new(AtomicUsize::new(0));
    let mut overlong = vec![0x80u8; 10];
    overlong.push(0x01);
    let reader = counting_reader(vec![overlong, vec![0x05]], Arc::clone(&pulls));
    let items: Vec<_> = decode_iter::<i64>(&empty, &reader).collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Io(ref io)) if io.kind() == ErrorKind::InvalidData));
    assert_eq!(pulls.load(Ordering::SeqCst), 1);

    // Empty pages skip cleanly and an empty state suffix decodes to [].
    let reader = scripted(Ok(vec![Ok(vec![]), Ok(varints(&[9])), Ok(vec![])]));
    assert_eq!(decode_beam_vec::<i64>(&empty, &reader), vec![9]);
    assert!(
        decode_iter::<i64>(&empty, &scripted(Ok(vec![])))
            .next()
            .is_none()
    );

    // A 0-byte decoder or one that swaps in a longer slice fails cleanly without looping.
    let reader = scripted(Ok(vec![Ok(vec![0x01])]));
    let zst_items: Vec<_> = decode_iter::<ZeroByteElem>(&empty, &reader).collect();
    assert_eq!(zst_items.len(), 1);
    assert!(matches!(zst_items[0], Err(CoderError::Format(_))));

    let grow_items: Vec<_> = decode_iter::<SliceGrowingElem>(&empty, &reader).collect();
    assert_eq!(grow_items.len(), 1);
    assert!(matches!(grow_items[0], Err(CoderError::Format(_))));
}

/// Checks `LengthPrefixed` state forwarding and fail-fast framing.
///
/// A corrupt inner payload inside a complete frame fails on page 1 without fetching more pages.
#[test]
fn length_prefixed_decode_in_context_forwards_state_and_bounds_inner_eof() {
    let inner = state_backed_iterable(&[1], b"state-token");
    let mut framed = varints(&[inner.len() as i64]);
    framed.extend_from_slice(&inner);
    let reader = scripted(Ok(vec![Ok(varints(&[2, 3]))]));
    assert_eq!(
        decode_nested::<LengthPrefixed<Vec<i64>>>(&framed, &reader)
            .unwrap()
            .into_inner(),
        vec![1, 2, 3]
    );

    // LengthPrefixed<BeamIterable<T>> forwards state_reader and rejects re-encoding while lazy.
    let lp_beam = decode_nested::<LengthPrefixed<BeamIterable<i64>>>(&framed, &reader).unwrap();
    assert!(matches!(lp_beam.encode(), Err(CoderError::Format(_))));
    assert_eq!(lp_beam.into_inner().into_vec().unwrap(), vec![1, 2, 3]);

    // A complete 1-byte frame holding a truncated varint fails as Format on page 1.
    let pulls = Arc::new(AtomicUsize::new(0));
    let reader = counting_reader(vec![vec![0x01, 0xAC], vec![0x01, 0x05]], Arc::clone(&pulls));
    let items: Vec<_> =
        decode_iter::<LengthPrefixed<i64>>(&state_backed_iterable(&[], b"state-token"), &reader)
            .collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));
    assert_eq!(pulls.load(Ordering::SeqCst), 1);
}

/// Checks nested state-backed errors and page-split sibling retries.
#[test]
fn nested_state_iterable_truncation_and_sibling_retry() {
    // Inner truncation, open EOF, or page EOF converts to StateStream without pulling
    // outer page 2.
    for mode in 0..3u8 {
        let outer_pulls = Arc::new(AtomicUsize::new(0));
        let inner_opens = Arc::new(AtomicUsize::new(0));
        let (op, io) = (Arc::clone(&outer_pulls), Arc::clone(&inner_opens));
        let reader = fn_reader(move |token| match token {
            b"outer-token" => {
                let c = Arc::clone(&op);
                let pages = [
                    state_backed_iterable(&[], b"inner"),
                    state_backed_iterable(&[1], b"unused"),
                ];
                Ok(Box::new(pages.into_iter().map(move |p| {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(p)
                })))
            }
            b"inner" => {
                io.fetch_add(1, Ordering::SeqCst);
                let eof = || CoderError::Io(std::io::Error::new(ErrorKind::UnexpectedEof, "eof"));
                match mode {
                    0 => Ok(Box::new(std::iter::once(Ok(vec![0xAC])))),
                    1 => Err(eof()),
                    _ => Ok(Box::new(std::iter::once(Err(eof())))),
                }
            }
            other => panic!("unexpected token {other:?}"),
        });
        let items: Vec<_> =
            decode_iter::<Vec<i64>>(&state_backed_iterable(&[], b"outer-token"), &reader).collect();
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], Err(CoderError::StateStream(_))));
        assert_eq!(outer_pulls.load(Ordering::SeqCst), 1);
        assert_eq!(inner_opens.load(Ordering::SeqCst), 1);
    }

    // When a sibling String spans outer pages, decoding retries and reopens the inner token.
    let inner_opens = Arc::new(AtomicUsize::new(0));
    let opens = Arc::clone(&inner_opens);
    let reader = fn_reader(move |token| match token {
        b"outer-split" => {
            let mut page1 = state_backed_iterable(&[10], b"inner-retry");
            page1.extend_from_slice(b"\x04ab");
            Ok(Box::new([Ok(page1), Ok(b"cd".to_vec())].into_iter()))
        }
        b"inner-retry" => {
            opens.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(std::iter::once(Ok(varints(&[20])))))
        }
        other => panic!("unexpected token {other:?}"),
    });
    let pairs: Vec<(Vec<i64>, String)> = decode_iter::<(BeamIterable<i64>, String)>(
        &state_backed_iterable(&[], b"outer-split"),
        &reader,
    )
    .map(|res| {
        let (it, s) = res.unwrap();
        (it.into_vec().unwrap(), s)
    })
    .collect();
    assert_eq!(pairs, vec![(vec![10, 20], "abcd".to_string())]);
    assert_eq!(inner_opens.load(Ordering::SeqCst), 2);
}

#[test]
fn kv_and_tuple_decode_in_context_forward_state_reader() {
    let mut kv_bytes = Vec::new();
    "k".to_string().encode_element(&mut kv_bytes).unwrap();
    kv_bytes.extend_from_slice(&state_backed_iterable(&[1], b"state-token"));
    let (key, iter): (String, BeamIterable<i64>) =
        decode_whole(&kv_bytes, &scripted(Ok(vec![Ok(varints(&[2, 3]))])));
    assert_eq!(key, "k");
    assert_eq!(iter.into_vec().unwrap(), vec![1, 2, 3]);

    let mut triple_bytes = Vec::new();
    7i64.encode_element(&mut triple_bytes).unwrap();
    "mid".to_string().encode_element(&mut triple_bytes).unwrap();
    triple_bytes.extend_from_slice(&state_backed_iterable(&[4], b"state-token"));
    let (n, mid, iter): (i64, String, BeamIterable<i64>) =
        decode_whole(&triple_bytes, &scripted(Ok(vec![Ok(varints(&[5]))])));
    assert_eq!((n, mid), (7, "mid".to_string()));
    assert_eq!(iter.into_vec().unwrap(), vec![4, 5]);

    // Option<BeamIterable<i64>> forwards state_reader for Some and decodes None cleanly.
    let mut some_bytes = vec![0x01];
    some_bytes.extend_from_slice(&state_backed_iterable(&[8], b"state-token"));
    let reader = scripted(Ok(vec![Ok(varints(&[9]))]));
    let decoded: Option<BeamIterable<i64>> = decode_whole(&some_bytes, &reader);
    assert_eq!(decoded.unwrap().into_vec().unwrap(), vec![8, 9]);
    assert!(decode_whole::<Option<BeamIterable<i64>>>(&[0x00], &reader).is_none());

    // Nested lazy BeamIterable<BeamIterable<i64>> forwards state_reader into inner iterables.
    let nested_reader = fn_reader(|token| match token {
        b"outer-tok" => Ok(Box::new(std::iter::once(Ok(state_backed_iterable(
            &[10],
            b"inner-tok",
        ))))),
        b"inner-tok" => Ok(Box::new(std::iter::once(Ok(varints(&[20, 30]))))),
        other => panic!("unexpected token {other:?}"),
    });
    let nested_values: Vec<Vec<i64>> =
        decode_iter::<BeamIterable<i64>>(&state_backed_iterable(&[], b"outer-tok"), &nested_reader)
            .map(|inner| inner.unwrap().into_vec().unwrap())
            .collect();
    assert_eq!(nested_values, vec![vec![10, 20, 30]]);
}

#[test]
fn page_stream_and_custom_suffix_drop_and_fuse_on_eof_and_error() {
    fn assert_fused<I: FusedIterator>(_: &I) {}

    struct DropIter<I> {
        inner: I,
        dropped: Arc<AtomicBool>,
    }
    impl<I: Iterator> Iterator for DropIter<I> {
        type Item = I::Item;
        fn next(&mut self) -> Option<Self::Item> {
            self.inner.next()
        }
    }
    impl<I> Drop for DropIter<I> {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let drop_reader = |pages: Vec<Result<Vec<u8>, String>>, dropped: Arc<AtomicBool>| {
        fn_reader(move |_| {
            let pages: Vec<_> = pages
                .iter()
                .map(|p| p.clone().map_err(CoderError::StateStream))
                .collect();
            Ok(Box::new(DropIter {
                inner: pages.into_iter(),
                dropped: Arc::clone(&dropped),
            }))
        })
    };

    // PageStream drops immediately on EOF while the iterator is still alive.
    let dropped_eof = Arc::new(AtomicBool::new(false));
    let encoded = state_backed_iterable(&[1], b"state-token");
    let mut it = decode_iter::<i64>(
        &encoded,
        &drop_reader(vec![Ok(varints(&[2]))], Arc::clone(&dropped_eof)),
    );
    assert_fused(&it);
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert_eq!(it.next().unwrap().unwrap(), 2);
    assert!(!dropped_eof.load(Ordering::SeqCst));
    assert!(it.next().is_none());
    assert!(dropped_eof.load(Ordering::SeqCst));
    assert_eq!(it.size_hint(), (0, Some(0)));
    assert!(it.next().is_none());

    // PageStream drops immediately on error while the iterator is still alive.
    let dropped_err = Arc::new(AtomicBool::new(false));
    let mut it = decode_iter::<i64>(
        &encoded,
        &drop_reader(
            vec![Err("stream reset".to_string())],
            Arc::clone(&dropped_err),
        ),
    );
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert!(it.next().unwrap().is_err());
    assert!(dropped_err.load(Ordering::SeqCst));
    assert_eq!(it.size_hint(), (0, Some(0)));
    assert!(it.next().is_none());

    // A non-fused custom suffix drops and fuses on both None and Err.
    for fail_second in [false, true] {
        let polls = Arc::new(AtomicUsize::new(0));
        let poll_ref = Arc::clone(&polls);
        let suffix_dropped = Arc::new(AtomicBool::new(false));
        let mut it = BeamIterable::with_suffix(
            vec![1],
            Box::new(DropIter {
                inner: std::iter::from_fn(move || match poll_ref.fetch_add(1, Ordering::SeqCst) {
                    0 => Some(Ok(2)),
                    1 if fail_second => Some(Err(CoderError::Format("boom".to_string()))),
                    1 => None,
                    _ => Some(Ok(99)),
                }),
                dropped: Arc::clone(&suffix_dropped),
            }),
        )
        .into_iter();
        assert_eq!(it.size_hint(), (1, None));
        assert_eq!(it.next().unwrap().unwrap(), 1);
        assert_eq!(it.next().unwrap().unwrap(), 2);
        if fail_second {
            assert!(it.next().unwrap().is_err());
        } else {
            assert!(it.next().is_none());
        }
        assert!(suffix_dropped.load(Ordering::SeqCst));
        assert_eq!(it.size_hint(), (0, Some(0)));
        assert!(it.next().is_none());
        assert_eq!(polls.load(Ordering::SeqCst), 2);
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
