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
use std::marker::PhantomData;

use super::{BeamIterable, PageStream, StateStreamReader};
use crate::coders::standard::{
    VarIntCoder, read_be_i32, read_exact_vec, state_backed_iterable_message, take_bytes,
};
use crate::coders::traits::CoderError;

/// Skips one wire iterable (fixed count, chunked, or state-backed with a token) without
/// allocating elements or opening a state stream.
pub(in crate::coders) fn skip_iterable(
    reader: &mut &[u8],
    mut skip_element: impl FnMut(&mut &[u8]) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    let count = read_be_i32(reader)?;
    if count >= 0 {
        for _ in 0..count {
            skip_element(reader)?;
        }
        return Ok(());
    }
    if count != -1 {
        return Err(CoderError::Format(format!(
            "Invalid iterable count: {count}"
        )));
    }
    loop {
        match VarIntCoder::decode_varint(reader)? {
            0 => return Ok(()),
            -1 => {
                let raw_len = VarIntCoder::decode_varint(reader)?;
                let token_len = usize::try_from(raw_len).map_err(|_| {
                    CoderError::Format(format!("Invalid continuation token length: {raw_len}"))
                })?;
                take_bytes(reader, token_len)?;
                return Ok(());
            }
            n if n < 0 => {
                return Err(CoderError::Format(format!(
                    "Invalid iterable chunk header: {n}"
                )));
            }
            n => {
                for _ in 0..n {
                    skip_element(reader)?;
                }
            }
        }
    }
}

/// Reads the inlined elements of an iterable and returns `(elements, continuation_token)`.
pub(super) fn read_iterable_prefix<T>(
    reader: &mut &[u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<(Vec<T>, Option<Vec<u8>>), CoderError> {
    let count = read_be_i32(reader)?;
    if count >= 0 {
        // `count` comes from the wire: reserve at most 1024 elements up front.
        let mut elements = Vec::with_capacity(usize::try_from(count.min(1024)).unwrap_or(0));
        for _ in 0..count {
            elements.push(decode_element(reader)?);
        }
        return Ok((elements, None));
    }
    if count != -1 {
        return Err(CoderError::Format(format!(
            "Invalid iterable count: {count}"
        )));
    }

    let mut prefix = Vec::new();
    loop {
        let chunk_len = VarIntCoder::decode_varint(reader)?;
        match chunk_len {
            0 => return Ok((prefix, None)),
            -1 => {
                let raw_len = VarIntCoder::decode_varint(reader)?;
                let token_len = usize::try_from(raw_len).map_err(|_| {
                    CoderError::Format(format!("Invalid continuation token length: {raw_len}"))
                })?;
                let token = read_exact_vec(reader, token_len)?;
                return Ok((prefix, Some(token)));
            }
            n if n < 0 => {
                return Err(CoderError::Format(format!(
                    "Invalid iterable chunk header: {n}"
                )));
            }
            n => {
                // `n` comes from the wire: reserve at most 1024 elements up front.
                prefix.reserve(usize::try_from(n.min(1024)).unwrap_or(0));
                for _ in 0..n {
                    prefix.push(decode_element(reader)?);
                }
            }
        }
    }
}

/// Opens the state-backed suffix for `token` and attaches it to `prefix`.
pub(super) fn open_beam_iterable_suffix<T: 'static>(
    prefix: Vec<T>,
    token: &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError> + Send + 'static,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<BeamIterable<T>, CoderError> {
    tracing::debug!(
        "BeamIterable: received state-backed continuation token from runner (token_len={}, inlined_prefix_len={})",
        token.len(),
        prefix.len()
    );

    let Some(state_reader) = state_reader else {
        return Err(CoderError::StateStream(state_backed_iterable_message(
            prefix.len(),
        )));
    };
    let page_iter = state_reader
        .stream_runner_pages(token)
        .map_err(|e| CoderError::StateStream(format!("Failed to open runner state stream: {e}")))?;
    let suffix_iter = StateElementIterator::new(page_iter, decode_element);
    Ok(BeamIterable::with_suffix(prefix, Box::new(suffix_iter)))
}

/// Decodes a [`BeamIterable<T>`], with a lazy state suffix if the runner sent a token.
/// Returns an error if a token arrives and `state_reader` is `None`.
pub fn decode_beam_iterable<T: 'static>(
    reader: &mut &[u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError> + Send + 'static,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<BeamIterable<T>, CoderError> {
    let (prefix, token) = read_iterable_prefix(reader, &mut decode_element)?;
    let Some(token) = token else {
        return Ok(BeamIterable::from_vec(prefix));
    };
    open_beam_iterable_suffix(prefix, &token, decode_element, state_reader)
}

/// Decodes an iterable into a `Vec<T>` and fetches all state suffix elements. Returns an
/// error if a token arrives and `state_reader` is `None`.
pub fn decode_iterable_with_state<T>(
    reader: &mut &[u8],
    mut decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
    state_reader: Option<&dyn StateStreamReader>,
) -> Result<Vec<T>, CoderError> {
    let (mut result, token) = read_iterable_prefix(reader, &mut decode_element)?;
    let Some(token) = token else {
        return Ok(result);
    };

    tracing::debug!(
        "decode_iterable_with_state: received state-backed continuation token (token_len={}, inlined_prefix_len={})",
        token.len(),
        result.len()
    );

    let Some(state_reader) = state_reader else {
        return Err(CoderError::StateStream(state_backed_iterable_message(
            result.len(),
        )));
    };
    let page_iter = state_reader
        .stream_runner_pages(&token)
        .map_err(|e| CoderError::StateStream(format!("Failed to open runner state stream: {e}")))?;
    let mut stream_reader = PageStreamReader::new(page_iter, "Runner state stream error");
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
    error_prefix: &'static str,
}

impl PageStreamReader {
    fn new(page_iter: PageStream, error_prefix: &'static str) -> Self {
        Self {
            page_iter: Some(page_iter),
            buf: Vec::new(),
            pos: 0,
            error_prefix,
        }
    }

    /// Drops the page stream and buffer so EOF and errors free stream handles immediately.
    fn finish(&mut self) {
        self.page_iter = None;
        self.buf = Vec::new();
        self.pos = 0;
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
                        "Received a state page of {} bytes from the runner",
                        page.len()
                    );
                    if self.pos == self.buf.len() {
                        self.buf = page;
                    } else {
                        self.buf.drain(..self.pos);
                        self.buf.extend_from_slice(&page);
                    }
                    self.pos = 0;
                    return Ok(true);
                }
                Some(Err(e)) => {
                    return Err(CoderError::StateStream(format!(
                        "{}: {e}",
                        self.error_prefix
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
                    return Some(Ok(value));
                }
                Err(CoderError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    match self.append_page() {
                        Ok(true) => {}
                        Ok(false) => {
                            self.finish();
                            return Some(Err(CoderError::StateStream(format!(
                                "{}: truncated element at end of stream: {e}",
                                self.error_prefix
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

/// Iterator that lazily decodes elements from a stream of raw byte pages.
struct StateElementIterator<T, F> {
    reader: PageStreamReader,
    decode_element: F,
    _marker: PhantomData<fn() -> T>,
}

impl<T, F> StateElementIterator<T, F> {
    fn new(page_iter: PageStream, decode_element: F) -> Self {
        Self {
            reader: PageStreamReader::new(page_iter, "Runner state stream read error"),
            decode_element,
            _marker: PhantomData,
        }
    }
}

impl<T, F> Iterator for StateElementIterator<T, F>
where
    F: FnMut(&mut &[u8]) -> Result<T, CoderError>,
{
    type Item = Result<T, CoderError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.decode_next(&mut self.decode_element)
    }
}
