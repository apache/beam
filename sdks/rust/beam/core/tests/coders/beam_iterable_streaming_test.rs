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

//! Streaming and error-handling tests for state-backed [`BeamIterable`] and [`IterableCoder`].

use std::io::{self, ErrorKind};
use std::iter::{self, FusedIterator};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use beam_core::coders::{
    BeamIterable, BeamIterableIntoIter, Coder, CoderError, CoderRegistry, Context, DefaultCoder,
    IterableCoder, LengthPrefixed, StateStreamReader, VarIntCoder,
};

use super::common::{
    EmptyElem, chunked_prefix, counting_reader, fn_reader, format_message, scripted,
    state_backed_iterable, state_stream_message, varints, with_reader,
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

    fn decode(&self, input: &mut &[u8], _: Context) -> Result<SliceGrowingElem, CoderError> {
        *input = &[0u8; 8];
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

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        *input = &[0u8; 8];
        Ok(Self)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(_: &R) -> String {
        unreachable!()
    }
}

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
        self.dropped.store(true, Ordering::Relaxed);
    }
}

fn drop_reader(
    pages: Vec<Result<Vec<u8>, String>>,
    dropped: Arc<AtomicBool>,
) -> Arc<dyn StateStreamReader> {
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
}

fn assert_fused<I: FusedIterator>(_: &I) {}

#[test]
fn state_stream_open_error_surfaces_for_vec_and_beam_iterable() {
    let encoded = state_backed_iterable(&[10], b"state-token");
    let open_err = scripted(Err("permission denied".to_string()));
    let expected = "Failed to open runner state stream: permission denied";
    assert_eq!(
        state_stream_message(decode_nested::<Vec<i64>>(&encoded, &open_err)),
        expected
    );
    assert_eq!(
        state_stream_message(decode_nested::<BeamIterable<i64>>(&encoded, &open_err)),
        expected
    );
}

#[test]
fn state_stream_page_error_surfaces_after_valid_elements() {
    let encoded = state_backed_iterable(&[10], b"state-token");
    let expected = "Runner state stream error: stream reset";
    let reader = scripted(Ok(vec![
        Ok(varints(&[20])),
        Err("stream reset".to_string()),
    ]));
    assert_eq!(
        state_stream_message(decode_nested::<Vec<i64>>(&encoded, &reader)),
        expected
    );

    let reader = scripted(Ok(vec![
        Ok(varints(&[20, 30])),
        Err("stream reset".to_string()),
    ]));
    let mut it = decode_iter::<i64>(&encoded, &reader);
    assert_eq!(it.next().unwrap().unwrap(), 10);
    assert_eq!(it.next().unwrap().unwrap(), 20);
    assert_eq!(it.next().unwrap().unwrap(), 30);
    assert_eq!(state_stream_message(it.next().unwrap()), expected);
    assert_eq!(
        state_stream_message(
            decode_nested::<BeamIterable<i64>>(&encoded, &reader)
                .unwrap()
                .into_vec()
        ),
        expected
    );
}

#[test]
fn state_stream_first_page_error_yields_prefix_then_fuses() {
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
fn state_backed_beam_iterable_rejects_reencode() {
    let encoded = state_backed_iterable(&[10], b"state-token");
    let reader = scripted(Ok(vec![Ok(varints(&[20]))]));
    let iterable = decode_nested::<BeamIterable<i64>>(&encoded, &reader).unwrap();
    let expected = "cannot encode a state-backed BeamIterable: drain it with `into_vec` first";
    assert_eq!(format_message(iterable.encode()), expected);

    let coder = IterableCoder::<i64, VarIntCoder>::new(VarIntCoder);
    assert_eq!(
        format_message(Coder::<BeamIterable<i64>>::encode(
            &coder,
            &iterable,
            &mut Vec::new(),
            Context::Nested
        )),
        expected
    );
}

#[test]
fn state_pages_decode_elements_split_across_pages() {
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
}

#[test]
fn state_page_stream_decodes_small_elements_after_oversized_element() {
    // Large multi-page element followed by small elements split across pages exercises the
    // oversized-buffer shrink path in PageStreamReader::append_page.
    let empty = state_backed_iterable(&[], b"state-token");
    let big = vec![0x5Au8; 4096];
    let mut big_encoded = Vec::new();
    big.encode_element(&mut big_encoded).unwrap();
    let split_at = 2048;
    let mut page2 = big_encoded[split_at..].to_vec();
    page2.extend_from_slice(b"\x04ab");
    let shrink_reader = scripted(Ok(vec![
        Ok(big_encoded[..split_at].to_vec()),
        Ok(page2),
        Ok(b"cd\x03xy".to_vec()),
        Ok(b"z".to_vec()),
    ]));
    assert_eq!(
        decode_beam_vec::<Vec<u8>>(&empty, &shrink_reader),
        vec![big, b"abcd".to_vec(), b"xyz".to_vec()]
    );
}

#[test]
fn state_backed_empty_suffix_yields_prefix_and_fuses() {
    let empty_suffix = scripted(Ok(vec![]));
    let pref = state_backed_iterable(&[10, 20], b"state-token");
    assert_eq!(decode_beam_vec::<i64>(&pref, &empty_suffix), vec![10, 20]);

    let mut pref_it = decode_iter::<i64>(&pref, &empty_suffix);
    assert_eq!(pref_it.next().unwrap().unwrap(), 10);
    assert_eq!(pref_it.next().unwrap().unwrap(), 20);
    assert!(pref_it.next().is_none());
    assert_eq!(pref_it.size_hint(), (0, Some(0)));
}

#[test]
fn state_backed_empty_token_succeeds() {
    let empty_tok_reader = fn_reader(|token| {
        assert!(token.is_empty(), "unexpected token {token:?}");
        Ok(Box::new(iter::once(Ok(varints(&[20])))))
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
}

#[test]
fn state_backed_negative_token_len_fails() {
    let unused_reader = fn_reader(|token| panic!("unexpected token {token:?}"));
    assert_eq!(
        format_message(decode_nested::<Vec<i64>>(
            &chunked_prefix(&[-1, -1]),
            &unused_reader
        )),
        "Invalid continuation token length: -1"
    );
}

#[test]
fn state_backed_pages_fetch_lazily_on_demand() {
    let pulls = Arc::new(AtomicUsize::new(0));
    let lazy_reader = counting_reader(vec![varints(&[30, 40]), varints(&[50])], Arc::clone(&pulls));
    let lazy_wire = state_backed_iterable(&[10, 20], b"state-token");
    let lazy_iter = decode_nested::<BeamIterable<i64>>(&lazy_wire, &lazy_reader).unwrap();
    assert_eq!(pulls.load(Ordering::Relaxed), 0);

    let mut it = lazy_iter.into_iter();
    assert_eq!(it.next().unwrap().unwrap(), 10);
    assert_eq!(it.next().unwrap().unwrap(), 20);
    assert_eq!(pulls.load(Ordering::Relaxed), 0);
    assert_eq!(it.next().unwrap().unwrap(), 30);
    assert_eq!(it.next().unwrap().unwrap(), 40);
    assert_eq!(pulls.load(Ordering::Relaxed), 1);
    assert_eq!(it.next().unwrap().unwrap(), 50);
    assert_eq!(pulls.load(Ordering::Relaxed), 2);
    assert!(it.next().is_none());
}

#[test]
fn page_stream_truncated_element_yields_state_stream_error_and_fuses() {
    let encoded = state_backed_iterable(&[1], b"state-token");
    let items: Vec<_> = decode_iter::<i64>(&encoded, &scripted(Ok(vec![Ok(vec![0xAC])]))).collect();
    assert_eq!(items.len(), 2);
    assert_eq!(*items[0].as_ref().unwrap(), 1);
    assert!(
        matches!(items[1].as_ref().unwrap_err(), CoderError::StateStream(m) if m.contains("truncated element"))
    );
}

#[test]
fn page_stream_format_error_yields_once_and_fuses() {
    let empty = state_backed_iterable(&[], b"state-token");
    let items: Vec<_> =
        decode_iter::<bool>(&empty, &scripted(Ok(vec![Ok(vec![0x02, 0x01])]))).collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));
}

#[test]
fn page_stream_mid_element_page_error_yields_once_and_fuses() {
    let empty = state_backed_iterable(&[], b"state-token");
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
}

#[test]
fn page_stream_invalid_data_io_error_fails_fast_on_first_page() {
    // 11-byte overlong varint returns InvalidData, not UnexpectedEof, so page 2 is not pulled.
    let empty = state_backed_iterable(&[], b"state-token");
    let pulls = Arc::new(AtomicUsize::new(0));
    let mut overlong = vec![0x80u8; 10];
    overlong.push(0x01);
    let reader = counting_reader(vec![overlong, vec![0x05]], Arc::clone(&pulls));
    let items: Vec<_> = decode_iter::<i64>(&empty, &reader).collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Io(ref io)) if io.kind() == ErrorKind::InvalidData));
    assert_eq!(pulls.load(Ordering::Relaxed), 1);
}

#[test]
fn page_stream_skips_empty_pages_and_handles_empty_suffix() {
    let empty = state_backed_iterable(&[], b"state-token");
    let reader = scripted(Ok(vec![Ok(vec![]), Ok(varints(&[9])), Ok(vec![])]));
    assert_eq!(decode_beam_vec::<i64>(&empty, &reader), vec![9]);
    assert!(
        decode_iter::<i64>(&empty, &scripted(Ok(vec![])))
            .next()
            .is_none()
    );
}

#[test]
fn page_stream_rejects_empty_and_slice_growing_decoders() {
    let empty = state_backed_iterable(&[], b"state-token");
    let reader = scripted(Ok(vec![Ok(vec![0x01])]));
    let empty_items: Vec<_> = decode_iter::<EmptyElem>(&empty, &reader).collect();
    assert_eq!(empty_items.len(), 1);
    assert!(matches!(empty_items[0], Err(CoderError::Format(_))));

    let grow_items: Vec<_> = decode_iter::<SliceGrowingElem>(&empty, &reader).collect();
    assert_eq!(grow_items.len(), 1);
    assert!(matches!(grow_items[0], Err(CoderError::Format(_))));
}

#[test]
fn length_prefixed_decode_in_context_forwards_state_reader() {
    let inner = state_backed_iterable(&[1], b"state-token");
    let mut framed = varints(&[i64::try_from(inner.len()).unwrap()]);
    framed.extend_from_slice(&inner);
    let reader = scripted(Ok(vec![Ok(varints(&[2, 3]))]));
    assert_eq!(
        decode_nested::<LengthPrefixed<Vec<i64>>>(&framed, &reader)
            .unwrap()
            .into_inner(),
        vec![1, 2, 3]
    );

    let lp_beam = decode_nested::<LengthPrefixed<BeamIterable<i64>>>(&framed, &reader).unwrap();
    assert!(matches!(lp_beam.encode(), Err(CoderError::Format(_))));
    assert_eq!(lp_beam.into_inner().into_vec().unwrap(), vec![1, 2, 3]);
}

#[test]
fn length_prefixed_corrupt_inner_frame_fails_fast_as_format() {
    // A complete 1-byte frame holding a truncated varint fails as Format on page 1.
    let pulls = Arc::new(AtomicUsize::new(0));
    let reader = counting_reader(vec![vec![0x01, 0xAC], vec![0x01, 0x05]], Arc::clone(&pulls));
    let items: Vec<_> =
        decode_iter::<LengthPrefixed<i64>>(&state_backed_iterable(&[], b"state-token"), &reader)
            .collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));
    assert_eq!(pulls.load(Ordering::Relaxed), 1);
}

#[test]
fn varint_ten_byte_continued_fails_fast_without_pulling_next_page() {
    let pulls = Arc::new(AtomicUsize::new(0));
    let reader = counting_reader(vec![vec![0x80; 10], vec![0x00]], Arc::clone(&pulls));
    let items: Vec<_> =
        decode_iter::<i64>(&state_backed_iterable(&[], b"state-token"), &reader).collect();
    assert_eq!(items.len(), 1);
    assert!(
        matches!(&items[0], Err(CoderError::Io(err)) if err.kind() == ErrorKind::InvalidData),
        "expected InvalidData, got {:?}",
        items[0]
    );
    assert_eq!(pulls.load(Ordering::Relaxed), 1);
}

#[test]
fn varint_nine_plus_one_byte_split_across_pages_decodes() {
    let empty = state_backed_iterable(&[], b"state-token");
    for (first_page, second_byte, expected) in
        [([0xFF; 9], 0x01, -1i64), ([0x80; 9], 0x01, i64::MIN)]
    {
        let pulls = Arc::new(AtomicUsize::new(0));
        let reader = counting_reader(
            vec![first_page.to_vec(), vec![second_byte]],
            Arc::clone(&pulls),
        );
        assert_eq!(decode_beam_vec::<i64>(&empty, &reader), vec![expected]);
        assert_eq!(pulls.load(Ordering::Relaxed), 2);
    }
}

#[test]
fn nested_state_iterable_errors_do_not_pull_outer_page() {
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
                    c.fetch_add(1, Ordering::Relaxed);
                    Ok(p)
                })))
            }
            b"inner" => {
                io.fetch_add(1, Ordering::Relaxed);
                let eof = || CoderError::Io(io::Error::new(ErrorKind::UnexpectedEof, "eof"));
                match mode {
                    0 => Ok(Box::new(iter::once(Ok(vec![0xAC])))),
                    1 => Err(eof()),
                    _ => Ok(Box::new(iter::once(Err(eof())))),
                }
            }
            other => panic!("unexpected token {other:?}"),
        });
        let items: Vec<_> =
            decode_iter::<Vec<i64>>(&state_backed_iterable(&[], b"outer-token"), &reader).collect();
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], Err(CoderError::StateStream(_))));
        assert_eq!(outer_pulls.load(Ordering::Relaxed), 1);
        assert_eq!(inner_opens.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn nested_state_iterable_reopens_when_sibling_spans_pages() {
    let inner_opens = Arc::new(AtomicUsize::new(0));
    let opens = Arc::clone(&inner_opens);
    let reader = fn_reader(move |token| match token {
        b"outer-split" => {
            let mut page1 = state_backed_iterable(&[10], b"inner-retry");
            page1.extend_from_slice(b"\x04ab");
            Ok(Box::new([Ok(page1), Ok(b"cd".to_vec())].into_iter()))
        }
        b"inner-retry" => {
            opens.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(iter::once(Ok(varints(&[20])))))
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
    assert_eq!(inner_opens.load(Ordering::Relaxed), 2);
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
}

#[test]
fn option_decode_in_context_forwards_state_reader() {
    let mut some_bytes = vec![0x01];
    some_bytes.extend_from_slice(&state_backed_iterable(&[8], b"state-token"));
    let reader = scripted(Ok(vec![Ok(varints(&[9]))]));
    let decoded: Option<BeamIterable<i64>> = decode_whole(&some_bytes, &reader);
    assert_eq!(decoded.unwrap().into_vec().unwrap(), vec![8, 9]);
    assert!(decode_whole::<Option<BeamIterable<i64>>>(&[0x00], &reader).is_none());
}

#[test]
fn nested_beam_iterable_decode_in_context_forwards_state_reader() {
    let nested_reader = fn_reader(|token| match token {
        b"outer-tok" => Ok(Box::new(iter::once(Ok(state_backed_iterable(
            &[10],
            b"inner-tok",
        ))))),
        b"inner-tok" => Ok(Box::new(iter::once(Ok(varints(&[20, 30]))))),
        other => panic!("unexpected token {other:?}"),
    });
    let nested_values: Vec<Vec<i64>> =
        decode_iter::<BeamIterable<i64>>(&state_backed_iterable(&[], b"outer-tok"), &nested_reader)
            .map(|inner| inner.unwrap().into_vec().unwrap())
            .collect();
    assert_eq!(nested_values, vec![vec![10, 20, 30]]);
}

#[test]
fn page_stream_drops_and_fuses_on_eof() {
    let dropped = Arc::new(AtomicBool::new(false));
    let encoded = state_backed_iterable(&[1], b"state-token");
    let mut it = decode_iter::<i64>(
        &encoded,
        &drop_reader(vec![Ok(varints(&[2]))], Arc::clone(&dropped)),
    );
    assert_fused(&it);
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert_eq!(it.next().unwrap().unwrap(), 2);
    assert!(!dropped.load(Ordering::Relaxed));
    assert!(it.next().is_none());
    assert!(dropped.load(Ordering::Relaxed));
    assert_eq!(it.size_hint(), (0, Some(0)));
    assert!(it.next().is_none());
}

#[test]
fn page_stream_drops_and_fuses_on_error() {
    let dropped = Arc::new(AtomicBool::new(false));
    let encoded = state_backed_iterable(&[1], b"state-token");
    let mut it = decode_iter::<i64>(
        &encoded,
        &drop_reader(vec![Err("stream reset".to_string())], Arc::clone(&dropped)),
    );
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert!(it.next().unwrap().is_err());
    assert!(dropped.load(Ordering::Relaxed));
    assert_eq!(it.size_hint(), (0, Some(0)));
    assert!(it.next().is_none());
}

#[test]
fn custom_suffix_drops_and_fuses_on_eof_and_error() {
    for fail_second in [false, true] {
        let polls = Arc::new(AtomicUsize::new(0));
        let poll_ref = Arc::clone(&polls);
        let suffix_dropped = Arc::new(AtomicBool::new(false));
        let mut it = BeamIterable::with_suffix(
            vec![1],
            Box::new(DropIter {
                inner: iter::from_fn(move || match poll_ref.fetch_add(1, Ordering::Relaxed) {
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
        assert!(suffix_dropped.load(Ordering::Relaxed));
        assert_eq!(it.size_hint(), (0, Some(0)));
        assert!(it.next().is_none());
        assert_eq!(polls.load(Ordering::Relaxed), 2);
    }
}

#[test]
fn into_vec_reserves_suffix_size_hint() {
    struct HintedSuffix {
        yielded: bool,
    }
    impl Iterator for HintedSuffix {
        type Item = Result<i64, CoderError>;

        fn next(&mut self) -> Option<Self::Item> {
            if self.yielded {
                return None;
            }
            self.yielded = true;
            Some(Ok(2))
        }

        fn size_hint(&self) -> (usize, Option<usize>) {
            if self.yielded {
                (0, Some(0))
            } else {
                (100, None)
            }
        }
    }

    // Reserve uses the suffix lower bound before draining items.
    let values = BeamIterable::with_suffix(vec![1], Box::new(HintedSuffix { yielded: false }))
        .into_vec()
        .unwrap();
    assert_eq!(values, vec![1, 2]);
    assert!(
        values.capacity() >= 101,
        "capacity was {}",
        values.capacity()
    );
}
