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

//! Tests for the two non-inline framings of `beam:coder:iterable:v1`.
//!
//! The runner chooses the framing at encode time. So a pipeline that works on small data
//! can get a different encoding only because one key has more values. These tests check
//! both framings:
//!
//! * the chunked form (`-1` count, VarInt chunk headers, `0` terminator), and
//! * the state-backed continuation (`beam:coder:state_backed_iterable:v1`). Its tail is in
//!   runner state.
//!
//! The tests cover the decode path ([`IterableCoder`]) and
//! [`BeamIterable`](beam_core::coders::BeamIterable).

use beam_core::coders::{Coder, Context, IterableCoder, VarIntCoder};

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
fn state_backed_iterable(inline: &[i64], token: &[u8]) -> Vec<u8> {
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
// Decode path
// ---------------------------------------------------------------------------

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

struct MockStateReader {
    pages: Vec<Vec<u8>>,
}

impl beam_core::coders::StateStreamReader for MockStateReader {
    fn stream_runner_pages(
        &self,
        token: &[u8],
    ) -> Result<beam_core::coders::PageStream, beam_core::coders::CoderError> {
        assert_eq!(token, b"state-token");
        let pages = self.pages.clone();
        Ok(Box::new(pages.into_iter().map(Ok)))
    }
}

#[test]
fn test_decode_state_backed_iterable_streaming() {
    use beam_core::coders::{BeamIterable, DefaultCoder};
    use std::sync::Arc;

    let encoded = state_backed_iterable(&[10, 20], b"state-token");

    // Mock reader provides pages with values `[30, 40]` and `[50]`.
    let mut page1 = Vec::new();
    VarIntCoder::encode_varint(30, &mut page1).unwrap();
    VarIntCoder::encode_varint(40, &mut page1).unwrap();

    let mut page2 = Vec::new();
    VarIntCoder::encode_varint(50, &mut page2).unwrap();

    let reader: Arc<dyn beam_core::coders::StateStreamReader> = Arc::new(MockStateReader {
        pages: vec![page1, page2],
    });

    let cx = with_reader(&reader);
    let mut cursor = &encoded[..];
    let decoded: Vec<i64> = <Vec<i64>>::decode_in_context(&mut cursor, Context::Nested, &cx)
        .expect("should decode state-backed iterable with stream reader");

    assert_eq!(decoded, vec![10, 20, 30, 40, 50]);

    let mut cursor2 = &encoded[..];
    let beam_iter: BeamIterable<i64> =
        BeamIterable::<i64>::decode_in_context(&mut cursor2, Context::Nested, &cx)
            .expect("should decode BeamIterable with stream reader");

    assert_eq!(beam_iter.inlined_prefix(), &[10, 20]);
    assert!(!beam_iter.is_in_memory());
    assert_eq!(beam_iter.in_memory_len(), None);
    assert_eq!(
        format!("{beam_iter:?}"),
        "BeamIterable { inlined_prefix: [10, 20], has_state_suffix: true }"
    );

    let iter = beam_iter.into_iter();
    assert_eq!(iter.size_hint(), (2, None));
    let collected: Vec<i64> = iter.collect::<Result<_, _>>().unwrap();
    assert_eq!(collected, vec![10, 20, 30, 40, 50]);
}

// ---------------------------------------------------------------------------
// State-backed failures
// ---------------------------------------------------------------------------

/// Test state reader that serves a scripted stream page by page, including failures.
struct ScriptedStateReader {
    open: Result<Vec<Result<Vec<u8>, String>>, String>,
}

impl beam_core::coders::StateStreamReader for ScriptedStateReader {
    fn stream_runner_pages(
        &self,
        token: &[u8],
    ) -> Result<beam_core::coders::PageStream, beam_core::coders::CoderError> {
        assert_eq!(token, b"state-token");
        self.open
            .clone()
            .map(|pages| {
                Box::new(
                    pages
                        .into_iter()
                        .map(|page| page.map_err(beam_core::coders::CoderError::StateStream)),
                ) as beam_core::coders::PageStream
            })
            .map_err(beam_core::coders::CoderError::StateStream)
    }
}

fn with_reader(
    reader: &std::sync::Arc<dyn beam_core::coders::StateStreamReader>,
) -> beam_core::coders::DecodeContext<'_> {
    beam_core::coders::DecodeContext::new().with_state_reader(reader)
}

fn scripted(
    open: Result<Vec<Result<Vec<u8>, String>>, String>,
) -> std::sync::Arc<dyn beam_core::coders::StateStreamReader> {
    std::sync::Arc::new(ScriptedStateReader { open })
}

fn varints(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    for v in values {
        VarIntCoder::encode_varint(*v, &mut out).unwrap();
    }
    out
}

fn format_message<T: std::fmt::Debug>(result: Result<T, beam_core::coders::CoderError>) -> String {
    match result {
        Err(beam_core::coders::CoderError::Format(msg)) => msg,
        other => panic!("expected a format error, got {other:?}"),
    }
}

fn state_stream_message<T: std::fmt::Debug>(
    result: Result<T, beam_core::coders::CoderError>,
) -> String {
    match result {
        Err(beam_core::coders::CoderError::StateStream(msg)) => msg,
        other => panic!("expected a state stream error, got {other:?}"),
    }
}

#[test]
fn a_state_stream_that_fails_to_open_is_reported() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    let encoded = state_backed_iterable(&[10], b"state-token");
    let reader = scripted(Err("permission denied".to_string()));
    let cx = with_reader(&reader);

    assert_eq!(
        state_stream_message(Vec::<i64>::decode_in_context(
            &mut &encoded[..],
            Context::Nested,
            &cx
        )),
        "Failed to open runner state stream: permission denied"
    );
    assert_eq!(
        state_stream_message(BeamIterable::<i64>::decode_in_context(
            &mut &encoded[..],
            Context::Nested,
            &cx
        )),
        "Failed to open runner state stream: permission denied"
    );
}

#[test]
fn a_page_error_fails_the_eager_decode() {
    use beam_core::coders::DefaultCoder;

    let encoded = state_backed_iterable(&[10], b"state-token");
    let reader = scripted(Ok(vec![
        Ok(varints(&[20])),
        Err("stream reset".to_string()),
    ]));
    let cx = with_reader(&reader);

    assert_eq!(
        state_stream_message(Vec::<i64>::decode_in_context(
            &mut &encoded[..],
            Context::Nested,
            &cx
        )),
        "Runner state stream error: stream reset"
    );
}

#[test]
fn a_page_error_surfaces_from_the_lazy_iterator_after_the_good_elements() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    let encoded = state_backed_iterable(&[10], b"state-token");
    let reader = scripted(Ok(vec![
        Ok(varints(&[20, 30])),
        Err("stream reset".to_string()),
    ]));
    let cx = with_reader(&reader);
    let iterable =
        BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx).unwrap();

    let mut it = iterable.into_iter();
    assert_eq!(it.next().unwrap().unwrap(), 10);
    assert_eq!(it.next().unwrap().unwrap(), 20);
    assert_eq!(it.next().unwrap().unwrap(), 30);
    assert_eq!(
        state_stream_message(it.next().unwrap()),
        "Runner state stream read error: stream reset"
    );

    // `into_vec` reports the same error, not a truncated vector.
    let fresh =
        BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx).unwrap();
    assert_eq!(
        state_stream_message(fresh.into_vec()),
        "Runner state stream read error: stream reset"
    );
}

#[test]
fn the_iterator_yields_a_page_error_as_an_err_item() {
    use beam_core::coders::{BeamIterable, CoderError, DefaultCoder};

    let encoded = state_backed_iterable(&[7], b"state-token");
    let reader = scripted(Ok(vec![
        Err("stream reset".to_string()),
        Ok(varints(&[99])),
    ]));
    let cx = with_reader(&reader);
    let iterable =
        BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx).unwrap();

    let items: Vec<Result<i64, CoderError>> = iterable.into_iter().collect();
    assert_eq!(items.len(), 2, "the prefix element, the error, then fused");
    assert_eq!(*items[0].as_ref().unwrap(), 7);
    let err = items[1].as_ref().unwrap_err();
    assert!(err.to_string().contains("stream reset"), "{err}");
}

#[test]
fn a_state_backed_iterable_refuses_to_encode() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    let encoded = state_backed_iterable(&[10], b"state-token");
    let reader = scripted(Ok(vec![Ok(varints(&[20]))]));
    let cx = with_reader(&reader);
    let iterable =
        BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx).unwrap();

    // Encoding only the prefix would write a count of 1 and drop element 20 silently.
    assert_eq!(
        format_message(iterable.encode()),
        "cannot encode a state-backed BeamIterable: drain it with `into_vec` first"
    );

    let mut coder_buf = Vec::new();
    let coder = IterableCoder::<i64, VarIntCoder>::new(VarIntCoder);
    assert_eq!(
        format_message(Coder::<BeamIterable<i64>>::encode(
            &coder,
            &iterable,
            &mut coder_buf,
            Context::Nested
        )),
        "cannot encode a state-backed BeamIterable: drain it with `into_vec` first"
    );
}

#[test]
fn an_element_split_across_state_pages_decodes() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    // 300 is the two-byte VarInt [0xAC, 0x02]. The page boundary is between the two bytes.
    let encoded = state_backed_iterable(&[], b"state-token");
    let pages = vec![Ok(vec![0x01, 0xAC]), Ok(vec![0x02, 0x03])];

    let reader = scripted(Ok(pages.clone()));
    let eager =
        Vec::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &with_reader(&reader));
    assert_eq!(eager.unwrap(), vec![1, 300, 3]);

    let reader = scripted(Ok(pages));
    let lazy = BeamIterable::<i64>::decode_in_context(
        &mut &encoded[..],
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap();
    assert_eq!(lazy.into_vec().unwrap(), vec![1, 300, 3]);
}

/// Test reader that serves one page holding `20` for an empty continuation token.
struct EmptyTokenReader;

impl beam_core::coders::StateStreamReader for EmptyTokenReader {
    fn stream_runner_pages(
        &self,
        token: &[u8],
    ) -> Result<beam_core::coders::PageStream, beam_core::coders::CoderError> {
        assert!(token.is_empty(), "unexpected token {token:?}");
        Ok(Box::new(std::iter::once(Ok(varints(&[20])))))
    }
}

#[test]
fn an_empty_continuation_token_is_valid_and_a_negative_length_is_not() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    let reader: std::sync::Arc<dyn beam_core::coders::StateStreamReader> =
        std::sync::Arc::new(EmptyTokenReader);
    let cx = with_reader(&reader);
    let encoded = state_backed_iterable(&[10], b"");
    assert_eq!(
        Vec::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx).unwrap(),
        vec![10, 20]
    );
    assert_eq!(
        BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx)
            .unwrap()
            .into_vec()
            .unwrap(),
        vec![10, 20]
    );

    let mut negative = (-1i32).to_be_bytes().to_vec();
    VarIntCoder::encode_varint(-1, &mut negative).unwrap(); // Continuation marker.
    VarIntCoder::encode_varint(-1, &mut negative).unwrap(); // Negative token length.
    assert_eq!(
        format_message(Vec::<i64>::decode_in_context(
            &mut &negative[..],
            Context::Nested,
            &cx
        )),
        "Invalid continuation token length: -1"
    );
}

#[test]
fn beam_iterables_are_equal_only_when_in_memory_with_equal_elements() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    let in_memory: BeamIterable<i64> = vec![1, 2].into();
    assert_eq!(in_memory.inlined_prefix(), &[1, 2]);
    assert_eq!(in_memory, BeamIterable::from_vec(vec![1, 2]));
    assert_ne!(in_memory, BeamIterable::from_vec(vec![1, 3]));

    // Suffixes are single-pass streams, so an iterable with a suffix is never equal.
    let encoded = state_backed_iterable(&[1, 2], b"state-token");
    let reader = scripted(Ok(vec![Ok(varints(&[3]))]));
    let cx = with_reader(&reader);
    let decode =
        || BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx).unwrap();
    let state_backed = decode();
    let same = &state_backed;
    assert_ne!(*same, state_backed);
    assert_ne!(state_backed, decode());
    assert_ne!(state_backed, in_memory);
}

/// Records the URN of each coder that it registers.
#[derive(Default)]
struct UrnRegistry(std::cell::RefCell<Vec<String>>);

impl beam_core::coders::CoderRegistry for UrnRegistry {
    fn register_coder_with_payload(
        &self,
        urn: &str,
        _component_coder_ids: Vec<String>,
        _payload: Vec<u8>,
    ) -> String {
        let mut urns = self.0.borrow_mut();
        urns.push(urn.to_string());
        format!("c{}", urns.len())
    }
}

/// The coder and the registered proto of a `BeamIterable` name the same URN, the in-memory
/// `beam:coder:iterable:v1`.
#[test]
fn a_beam_iterable_coder_reports_the_urn_that_it_registers() {
    use beam_core::coders::{BeamIterable, DefaultCoder, URN_ITERABLE};

    let coder = IterableCoder::<i64, VarIntCoder>::new(VarIntCoder);
    assert_eq!(Coder::<BeamIterable<i64>>::urn(&coder), URN_ITERABLE);
    assert_eq!(Coder::<Vec<i64>>::urn(&coder), URN_ITERABLE);

    let registry = UrnRegistry::default();
    BeamIterable::<i64>::register_coder(&registry);
    assert_eq!(
        registry.0.borrow().last().map(String::as_str),
        Some(URN_ITERABLE)
    );
}

#[test]
fn page_stream_fuses_after_decode_truncated_or_mid_element_page_errors() {
    use beam_core::coders::{BeamIterable, CoderError, DefaultCoder, decode_beam_iterable};

    // Truncated element at end of state stream yields one StateStream error then None.
    let encoded = state_backed_iterable(&[1], b"state-token");
    let reader = scripted(Ok(vec![Ok(vec![0xAC])]));
    let cx = with_reader(&reader);
    let items: Vec<Result<i64, CoderError>> =
        BeamIterable::<i64>::decode_in_context(&mut &encoded[..], Context::Nested, &cx)
            .unwrap()
            .into_iter()
            .collect();
    assert_eq!(items.len(), 2);
    assert_eq!(*items[0].as_ref().unwrap(), 1);
    assert!(
        matches!(
            items[1].as_ref().unwrap_err(),
            CoderError::StateStream(msg) if msg.contains("truncated element")
        ),
        "{:?}",
        items[1]
    );

    // Non-EOF decode error (invalid bool byte) yields one Format error then None.
    let empty_prefix = state_backed_iterable(&[], b"state-token");
    let reader = scripted(Ok(vec![Ok(vec![0x02, 0x01])]));
    let cx = with_reader(&reader);
    let items: Vec<Result<bool, CoderError>> =
        BeamIterable::<bool>::decode_in_context(&mut &empty_prefix[..], Context::Nested, &cx)
            .unwrap()
            .into_iter()
            .collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));

    // Page error mid-element yields the page error then None without retrying partial bytes.
    let reader = scripted(Ok(vec![Ok(vec![0xAC]), Err("stream reset".to_string())]));
    let cx = with_reader(&reader);
    let items: Vec<Result<i64, CoderError>> =
        BeamIterable::<i64>::decode_in_context(&mut &empty_prefix[..], Context::Nested, &cx)
            .unwrap()
            .into_iter()
            .collect();
    assert_eq!(items.len(), 1);
    assert!(
        items[0]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("stream reset")
    );

    // Empty pages skip cleanly and an empty state suffix decodes to [].
    let reader = scripted(Ok(vec![Ok(vec![]), Ok(varints(&[9])), Ok(vec![])]));
    let cx = with_reader(&reader);
    let values =
        BeamIterable::<i64>::decode_in_context(&mut &empty_prefix[..], Context::Nested, &cx)
            .unwrap()
            .into_vec()
            .unwrap();
    assert_eq!(values, vec![9]);

    let empty_reader = scripted(Ok(vec![]));
    let empty_cx = with_reader(&empty_reader);
    let empty =
        BeamIterable::<i64>::decode_in_context(&mut &empty_prefix[..], Context::Nested, &empty_cx)
            .unwrap()
            .into_vec()
            .unwrap();
    assert!(empty.is_empty());

    // A 0-byte element decoder on a non-empty page fails cleanly instead of looping.
    let reader = scripted(Ok(vec![Ok(vec![0x01])]));
    let items: Vec<Result<(), CoderError>> =
        decode_beam_iterable(&mut &empty_prefix[..], |_r| Ok(()), Some(reader.as_ref()))
            .unwrap()
            .into_iter()
            .collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));

    // A custom decoder that replaces the slice with a longer one fails cleanly without panic.
    let reader = scripted(Ok(vec![Ok(vec![0x01])]));
    let items: Vec<Result<(), CoderError>> = decode_beam_iterable(
        &mut &empty_prefix[..],
        |r| {
            *r = &[0u8; 8];
            Ok(())
        },
        Some(reader.as_ref()),
    )
    .unwrap()
    .into_iter()
    .collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));
}

/// A corrupt inner payload inside a complete `LengthPrefixed` frame fails on page 1 without
/// fetching more state pages, and `LengthPrefixed::decode_in_context` forwards the state
/// reader to its inner value.
#[test]
fn length_prefixed_decode_in_context_forwards_state_and_bounds_inner_eof() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use beam_core::coders::{
        BeamIterable, CoderError, DefaultCoder, LengthPrefixed, PageStream, StateStreamReader,
    };

    // LengthPrefixed<Vec<i64>> forwards state_reader through decode_in_context.
    let inner = state_backed_iterable(&[1], b"state-token");
    let mut framed = Vec::new();
    VarIntCoder::encode_varint(inner.len() as i64, &mut framed).unwrap();
    framed.extend_from_slice(&inner);

    let reader = scripted(Ok(vec![Ok(varints(&[2, 3]))]));
    let decoded = LengthPrefixed::<Vec<i64>>::decode_in_context(
        &mut framed.as_slice(),
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap();
    assert_eq!(decoded.into_inner(), vec![1, 2, 3]);

    // A state page holding a complete 1-byte frame with a truncated varint ([0x01, 0xAC]) must
    // fail as Format immediately without polling page 2.
    struct CountingPages {
        pages_fetched: Arc<AtomicUsize>,
    }

    impl StateStreamReader for CountingPages {
        fn stream_runner_pages(&self, _token: &[u8]) -> Result<PageStream, CoderError> {
            let counter = Arc::clone(&self.pages_fetched);
            Ok(Box::new((0..5).map(move |idx| {
                counter.fetch_add(1, Ordering::SeqCst);
                if idx == 0 {
                    Ok(vec![0x01, 0xAC])
                } else {
                    Ok(vec![0x01, 0x05])
                }
            })))
        }
    }

    let pages_fetched = Arc::new(AtomicUsize::new(0));
    let reader: Arc<dyn StateStreamReader> = Arc::new(CountingPages {
        pages_fetched: Arc::clone(&pages_fetched),
    });
    let encoded = state_backed_iterable(&[], b"state-token");
    let items: Vec<Result<LengthPrefixed<i64>, CoderError>> =
        BeamIterable::<LengthPrefixed<i64>>::decode_in_context(
            &mut encoded.as_slice(),
            Context::Nested,
            &with_reader(&reader),
        )
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(CoderError::Format(_))));
    assert_eq!(
        pages_fetched.load(Ordering::SeqCst),
        1,
        "complete corrupt frame must not pull more state pages"
    );
}

/// A truncated inner state stream inside `BeamIterable<Vec<i64>>` fails on outer page 1
/// without pulling more outer pages or reopening the inner stream.
#[test]
fn nested_state_iterable_truncation_does_not_retry_outer_pages() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use beam_core::coders::{
        BeamIterable, CoderError, DefaultCoder, PageStream, StateStreamReader,
    };

    struct NestedStateReader {
        outer_pages_fetched: Arc<AtomicUsize>,
        inner_opens: Arc<AtomicUsize>,
    }

    impl StateStreamReader for NestedStateReader {
        fn stream_runner_pages(&self, token: &[u8]) -> Result<PageStream, CoderError> {
            match token {
                b"outer-token" => {
                    let counter = Arc::clone(&self.outer_pages_fetched);
                    let page0 = state_backed_iterable(&[], b"inner-token");
                    let page1 = state_backed_iterable(&[1], b"unused");
                    Ok(Box::new([page0, page1].into_iter().map(move |page| {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok(page)
                    })))
                }
                b"inner-token" => {
                    self.inner_opens.fetch_add(1, Ordering::SeqCst);
                    // Truncated varint inside the inner state stream.
                    Ok(Box::new(std::iter::once(Ok(vec![0xAC]))))
                }
                other => panic!("unexpected token {other:?}"),
            }
        }
    }

    let outer_pages_fetched = Arc::new(AtomicUsize::new(0));
    let inner_opens = Arc::new(AtomicUsize::new(0));
    let reader: Arc<dyn StateStreamReader> = Arc::new(NestedStateReader {
        outer_pages_fetched: Arc::clone(&outer_pages_fetched),
        inner_opens: Arc::clone(&inner_opens),
    });

    let encoded = state_backed_iterable(&[], b"outer-token");
    let items: Vec<Result<Vec<i64>, CoderError>> = BeamIterable::<Vec<i64>>::decode_in_context(
        &mut encoded.as_slice(),
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap()
    .into_iter()
    .collect();
    assert_eq!(items.len(), 1);
    assert!(
        matches!(
            items[0].as_ref().unwrap_err(),
            CoderError::StateStream(msg) if msg.contains("truncated element")
        ),
        "{:?}",
        items[0]
    );
    assert_eq!(outer_pages_fetched.load(Ordering::SeqCst), 1);
    assert_eq!(inner_opens.load(Ordering::SeqCst), 1);
}

#[test]
fn kv_and_tuple_decode_in_context_forward_state_reader() {
    use beam_core::coders::{BeamIterable, DefaultCoder};

    let mut kv_bytes = Vec::new();
    "k".to_string().encode_element(&mut kv_bytes).unwrap();
    kv_bytes.extend_from_slice(&state_backed_iterable(&[1], b"state-token"));

    let reader = scripted(Ok(vec![Ok(varints(&[2, 3]))]));
    let (key, iter) = <(String, BeamIterable<i64>)>::decode_in_context(
        &mut kv_bytes.as_slice(),
        Context::WholeStream,
        &with_reader(&reader),
    )
    .unwrap();
    assert_eq!(key, "k");
    assert_eq!(iter.into_vec().unwrap(), vec![1, 2, 3]);

    let mut triple_bytes = Vec::new();
    7i64.encode_element(&mut triple_bytes).unwrap();
    "mid".to_string().encode_element(&mut triple_bytes).unwrap();
    triple_bytes.extend_from_slice(&state_backed_iterable(&[4], b"state-token"));

    let reader = scripted(Ok(vec![Ok(varints(&[5]))]));
    let (n, mid, iter) = <(i64, String, BeamIterable<i64>)>::decode_in_context(
        &mut triple_bytes.as_slice(),
        Context::WholeStream,
        &with_reader(&reader),
    )
    .unwrap();
    assert_eq!((n, mid), (7, "mid".to_string()));
    assert_eq!(iter.into_vec().unwrap(), vec![4, 5]);

    // Option<BeamIterable<i64>> forwards state_reader for Some and decodes None cleanly.
    let mut some_bytes = vec![0x01];
    some_bytes.extend_from_slice(&state_backed_iterable(&[8], b"state-token"));
    let reader = scripted(Ok(vec![Ok(varints(&[9]))]));
    let decoded = <Option<BeamIterable<i64>>>::decode_in_context(
        &mut some_bytes.as_slice(),
        Context::WholeStream,
        &with_reader(&reader),
    )
    .unwrap()
    .unwrap();
    assert_eq!(decoded.into_vec().unwrap(), vec![8, 9]);
    assert!(
        <Option<BeamIterable<i64>>>::decode_in_context(
            &mut [0x00u8].as_slice(),
            Context::WholeStream,
            &with_reader(&reader),
        )
        .unwrap()
        .is_none()
    );

    // Nested lazy BeamIterable<BeamIterable<i64>> forwards state_reader into inner iterables.
    use std::sync::Arc;

    use beam_core::coders::{CoderError, PageStream, StateStreamReader};

    struct NestedLazyReader;

    impl StateStreamReader for NestedLazyReader {
        fn stream_runner_pages(&self, token: &[u8]) -> Result<PageStream, CoderError> {
            match token {
                b"outer-tok" => {
                    let inner_iter = state_backed_iterable(&[10], b"inner-tok");
                    Ok(Box::new(std::iter::once(Ok(inner_iter))))
                }
                b"inner-tok" => Ok(Box::new(std::iter::once(Ok(varints(&[20, 30]))))),
                other => panic!("unexpected token {other:?}"),
            }
        }
    }

    let nested_reader: Arc<dyn StateStreamReader> = Arc::new(NestedLazyReader);
    let outer_bytes = state_backed_iterable(&[], b"outer-tok");
    let outer = BeamIterable::<BeamIterable<i64>>::decode_in_context(
        &mut outer_bytes.as_slice(),
        Context::Nested,
        &with_reader(&nested_reader),
    )
    .unwrap();
    let nested_values: Vec<Vec<i64>> = outer
        .into_iter()
        .map(|inner| inner.unwrap().into_vec().unwrap())
        .collect();
    assert_eq!(nested_values, vec![vec![10, 20, 30]]);
}

#[test]
fn page_stream_and_custom_suffix_drop_and_fuse_on_eof_and_error() {
    use std::iter::FusedIterator;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use beam_core::coders::{
        BeamIterable, CoderError, DefaultCoder, PageStream, StateStreamReader,
    };

    fn assert_fused<I: FusedIterator>(_: &I) {}

    struct DropTrackingPages {
        pages: std::vec::IntoIter<Result<Vec<u8>, CoderError>>,
        dropped: Arc<AtomicBool>,
    }

    impl Iterator for DropTrackingPages {
        type Item = Result<Vec<u8>, CoderError>;

        fn next(&mut self) -> Option<Self::Item> {
            self.pages.next()
        }
    }

    impl Drop for DropTrackingPages {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct DropReader {
        pages: Vec<Result<Vec<u8>, String>>,
        dropped: Arc<AtomicBool>,
    }

    impl StateStreamReader for DropReader {
        fn stream_runner_pages(&self, _token: &[u8]) -> Result<PageStream, CoderError> {
            let pages: Vec<_> = self
                .pages
                .iter()
                .map(|p| match p {
                    Ok(bytes) => Ok(bytes.clone()),
                    Err(msg) => Err(CoderError::StateStream(msg.clone())),
                })
                .collect();
            Ok(Box::new(DropTrackingPages {
                pages: pages.into_iter(),
                dropped: Arc::clone(&self.dropped),
            }))
        }
    }

    // PageStream drops immediately on EOF while the iterator is still alive.
    let dropped_eof = Arc::new(AtomicBool::new(false));
    let reader: Arc<dyn StateStreamReader> = Arc::new(DropReader {
        pages: vec![Ok(varints(&[2]))],
        dropped: Arc::clone(&dropped_eof),
    });
    let encoded = state_backed_iterable(&[1], b"state-token");
    let mut it = BeamIterable::<i64>::decode_in_context(
        &mut encoded.as_slice(),
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap()
    .into_iter();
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
    let reader: Arc<dyn StateStreamReader> = Arc::new(DropReader {
        pages: vec![Err("stream reset".to_string())],
        dropped: Arc::clone(&dropped_err),
    });
    let mut it = BeamIterable::<i64>::decode_in_context(
        &mut encoded.as_slice(),
        Context::Nested,
        &with_reader(&reader),
    )
    .unwrap()
    .into_iter();
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert!(it.next().unwrap().is_err());
    assert!(dropped_err.load(Ordering::SeqCst));
    assert!(it.next().is_none());

    // A non-fused custom suffix passed to with_suffix is dropped and not re-polled after None.
    struct NonFusedSuffix {
        polls: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    }

    impl Iterator for NonFusedSuffix {
        type Item = Result<i64, CoderError>;

        fn next(&mut self) -> Option<Self::Item> {
            match self.polls.fetch_add(1, Ordering::SeqCst) {
                0 => Some(Ok(2)),
                1 => None,
                _ => Some(Ok(99)),
            }
        }
    }

    impl Drop for NonFusedSuffix {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let polls = Arc::new(AtomicUsize::new(0));
    let suffix_dropped = Arc::new(AtomicBool::new(false));
    let mut it = BeamIterable::with_suffix(
        vec![1],
        Box::new(NonFusedSuffix {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&suffix_dropped),
        }),
    )
    .into_iter();
    assert_eq!(it.size_hint(), (1, None));
    assert_eq!(it.next().unwrap().unwrap(), 1);
    assert_eq!(it.next().unwrap().unwrap(), 2);
    assert!(it.next().is_none());
    assert!(suffix_dropped.load(Ordering::SeqCst));
    assert_eq!(it.size_hint(), (0, Some(0)));
    assert!(it.next().is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 2);
}
