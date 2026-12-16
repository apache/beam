// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Reads the inlined prefix of an iterable and the runner state pages after it.

use std::io;

use super::{BeamIterable, PageStream, StateStreamReader};
use crate::coders::URN_STATE_BACKED_ITERABLE;
use crate::coders::standard::{VarIntCoder, read_be_i32, take_bytes};
use crate::coders::traits::CoderError;

/// Caps per-iterable element count when an element decoder consumes zero bytes (for example
/// `beam:coder:global_window:v1`), preventing hang or OOM on hostile wire counts.
const MAX_ZERO_BYTE_ELEMENTS: usize = 1024;

/// Error message for a state-backed iterable when no state channel is configured.
fn state_backed_iterable_message(decoded_so_far: usize) -> String {
    format!(
        "iterable is state-backed ('{URN_STATE_BACKED_ITERABLE}'): {decoded_so_far} element(s) \
         were inlined and the rest require a runner state channel"
    )
}

/// Runs `on_element` `count` times, stopping if a zero-byte element decoder exceeds
/// `MAX_ZERO_BYTE_ELEMENTS` across the iterable or replaces the slice with a longer one.
fn walk_elements<A>(
    reader: &mut &[u8],
    count: usize,
    zero_byte_elements: &mut usize,
    acc: &mut A,
    mut on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    for _ in 0..count {
        let before = reader.len();
        on_element(acc, reader)?;
        let after = reader.len();
        if after > before {
            return Err(CoderError::Format(
                "iterable element decoder replaced reader with a longer slice".to_string(),
            ));
        }
        if after == before {
            *zero_byte_elements += 1;
            if *zero_byte_elements > MAX_ZERO_BYTE_ELEMENTS {
                return Err(CoderError::Format(format!(
                    "zero-byte iterable element count exceeds limit {MAX_ZERO_BYTE_ELEMENTS}"
                )));
            }
        }
    }
    Ok(())
}

/// Parses one fixed-count, chunked, or state-backed iterable framing and returns any
/// continuation token bytes.
fn walk_iterable<'a, A>(
    reader: &mut &'a [u8],
    acc: &mut A,
    mut on_block_len: impl FnMut(&mut A, usize, usize),
    mut on_element: impl FnMut(&mut A, &mut &[u8]) -> Result<(), CoderError>,
) -> Result<Option<&'a [u8]>, CoderError> {
    let mut zero_byte_elements = 0usize;
    let count = read_be_i32(reader)?;
    if count >= 0 {
        let count = usize::try_from(count)
            .map_err(|_| CoderError::Format(format!("Invalid iterable count: {count}")))?;
        on_block_len(acc, count, reader.len());
        walk_elements(reader, count, &mut zero_byte_elements, acc, on_element)?;
        return Ok(None);
    }
    if count != -1 {
        return Err(CoderError::Format(format!(
            "Invalid iterable count: {count}"
        )));
    }
    loop {
        match VarIntCoder::decode_varint(reader)? {
            0 => return Ok(None),
            -1 => {
                let raw_len = VarIntCoder::decode_varint(reader)?;
                let token_len = usize::try_from(raw_len).map_err(|_| {
                    CoderError::Format(format!("Invalid continuation token length: {raw_len}"))
                })?;
                return Ok(Some(take_bytes(reader, token_len)?));
            }
            n if n < 0 => {
                return Err(CoderError::Format(format!(
                    "Invalid iterable chunk header: {n}"
                )));
            }
            n => {
                let chunk_len = usize::try_from(n).map_err(|_| {
                    CoderError::Format(format!("Invalid iterable chunk header: {n}"))
                })?;
                on_block_len(acc, chunk_len, reader.len());
                walk_elements(
                    reader,
                    chunk_len,
                    &mut zero_byte_elements,
                    acc,
                    &mut on_element,
                )?;
            }
        }
    }
}

/// Skips one wire iterable (fixed count, chunked, or state-backed with a token) without
/// allocating elements or opening a state stream.
pub(in crate::coders) fn skip_iterable(
    reader: &mut &[u8],
    mut skip_element: impl FnMut(&mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    walk_iterable(reader, &mut (), |(), _, _| {}, |(), r| skip_element(r))?;
    Ok(())
}

/// Reads the inlined elements of an iterable and returns `(elements, continuation_token)`.
pub(super) fn read_iterable_prefix<'a, T>(
    reader: &mut &'a [u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<(Vec<T>, Option<&'a [u8]>), CoderError> {
    let mut prefix = Vec::new();
    let token = walk_iterable(
        reader,
        &mut prefix,
        // `n` comes from the wire: cap upfront capacity by remaining bytes and 1024.
        |buf, n, remaining| buf.reserve(n.min(remaining).min(1024)),
        |buf, r| {
            buf.push(decode_element(r)?);
            Ok(())
        },
    )?;
    Ok((prefix, token))
}

/// Opens runner state pages for `token`, or fails if no state reader is available.
fn open_state_pages(
    token: &[u8],
    inlined_len: usize,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<PageStream, CoderError> {
    tracing::debug!(
        token_len = token.len(),
        inlined_prefix_len = inlined_len,
        "Received state-backed continuation token from runner"
    );
    let Some(state_reader) = state_reader else {
        return Err(CoderError::StateStream(state_backed_iterable_message(
            inlined_len,
        )));
    };
    state_reader
        .stream_runner_pages(token)
        .map_err(|e| CoderError::StateStream(format!("Failed to open runner state stream: {e}")))
}

/// Opens the state-backed suffix for `token` and attaches it to `prefix`.
pub(super) fn open_beam_iterable_suffix<T: 'static>(
    prefix: Vec<T>,
    token: &[u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError> + Send + 'static,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<BeamIterable<T>, CoderError> {
    let mut stream_reader =
        PageStreamReader::new(open_state_pages(token, prefix.len(), state_reader)?);
    let suffix_iter = std::iter::from_fn(move || stream_reader.decode_next(&mut decode_element));
    Ok(BeamIterable::with_suffix(prefix, Box::new(suffix_iter)))
}

/// Decodes an iterable into a `Vec<T>` and fetches all state suffix elements.
///
/// `decode_element` decodes elements in [`Context::Nested`](crate::coders::Context::Nested) and
/// must advance `reader` by at least one byte on non-empty state pages. Decoding rejects more
/// than 1,024 zero-byte elements per iterable and fails if a token arrives when `state_reader`
/// is `None`.
#[doc(hidden)]
pub fn decode_iterable_with_state<T>(
    reader: &mut &[u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<Vec<T>, CoderError> {
    let (mut result, token) = read_iterable_prefix(reader, &mut decode_element)?;
    let Some(token) = token else {
        return Ok(result);
    };
    let page_iter = open_state_pages(token, result.len(), state_reader)?;
    let mut stream_reader = PageStreamReader::new(page_iter);
    while let Some(item) = stream_reader.decode_next(&mut decode_element) {
        result.push(item?);
    }
    Ok(result)
}

/// Reads runner State API pages as one byte stream. An element can continue on the next page:
/// when it does, this reader appends the next page and decodes the element again.
struct PageStreamReader {
    page_iter: Option<PageStream>,
    /// Bytes not yet decoded, from `pos` on.
    buf: Vec<u8>,
    pos: usize,
    last_element_len: usize,
}

impl PageStreamReader {
    fn new(page_iter: PageStream) -> Self {
        Self {
            page_iter: Some(page_iter),
            buf: Vec::new(),
            pos: 0,
            last_element_len: 0,
        }
    }

    /// Drops the page stream and buffer so EOF and errors free stream handles immediately.
    fn finish(&mut self) {
        self.page_iter = None;
        self.buf = Vec::new();
        self.pos = 0;
        self.last_element_len = 0;
    }

    /// Appends the next non-empty page to the undecoded bytes. Returns `false` at the end of
    /// the stream.
    fn append_page(&mut self) -> Result<bool, CoderError> {
        let Some(page_iter) = self.page_iter.as_mut() else {
            return Ok(false);
        };
        loop {
            match page_iter.next() {
                Some(Ok(page)) if page.is_empty() => {}
                Some(Ok(page)) => {
                    tracing::debug!(
                        page_len = page.len(),
                        "Received a state page from the runner"
                    );
                    if self.pos == self.buf.len() {
                        self.buf = page;
                    } else {
                        let leftover = self.buf.len() - self.pos;
                        let needed = leftover.saturating_add(page.len());
                        let baseline = needed.max(self.last_element_len);
                        // Release peak capacity after an outlier element once a smaller element
                        // decodes, with 4x->2x hysteresis. Keep geometric growth while
                        // `self.pos == 0` so multi-page elements stay amortized O(N).
                        if self.pos > 0 && self.buf.capacity() > baseline.saturating_mul(4) {
                            let mut next = Vec::with_capacity(baseline.saturating_mul(2));
                            next.extend_from_slice(&self.buf[self.pos..]);
                            next.extend_from_slice(&page);
                            self.buf = next;
                        } else {
                            if self.pos > 0 {
                                self.buf.drain(..self.pos);
                            }
                            self.buf.extend_from_slice(&page);
                        }
                    }
                    self.pos = 0;
                    return Ok(true);
                }
                Some(Err(e)) => {
                    return Err(CoderError::StateStream(format!(
                        "Runner state stream error: {e}"
                    )));
                }
                None => return Ok(false),
            }
        }
    }

    /// Decodes the next element from the page stream, or returns `None` at end-of-stream.
    fn decode_next<T>(
        &mut self,
        mut decode: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
    ) -> Option<Result<T, CoderError>> {
        self.page_iter.as_ref()?;
        loop {
            if self.pos == self.buf.len() {
                match self.append_page() {
                    Ok(true) => continue,
                    Ok(false) => {
                        self.finish();
                        return None;
                    }
                    Err(e) => {
                        self.finish();
                        return Some(Err(e));
                    }
                }
            }
            let mut rest = &self.buf[self.pos..];
            let remaining = rest.len();
            match decode(&mut rest) {
                Ok(value) => {
                    let Some(consumed) = remaining.checked_sub(rest.len()).filter(|&n| n > 0)
                    else {
                        self.finish();
                        return Some(Err(CoderError::Format(
                            "state-backed iterable element decoder did not advance reader"
                                .to_string(),
                        )));
                    };
                    self.pos += consumed;
                    self.last_element_len = consumed;
                    if self.pos == self.buf.len() {
                        self.buf = Vec::new();
                        self.pos = 0;
                    }
                    return Some(Ok(value));
                }
                Err(CoderError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    match self.append_page() {
                        Ok(true) => {}
                        Ok(false) => {
                            self.finish();
                            return Some(Err(CoderError::StateStream(format!(
                                "Runner state stream error: truncated element at end of stream: {e}"
                            ))));
                        }
                        Err(page_error) => {
                            self.finish();
                            return Some(Err(page_error));
                        }
                    }
                }
                Err(e) => {
                    self.finish();
                    return Some(Err(e));
                }
            }
        }
    }
}
