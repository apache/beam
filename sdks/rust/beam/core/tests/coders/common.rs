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

//! Shared helpers for coder framing and state-backed iterable tests.

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use beam_core::coders::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, PageStream,
    StateStreamReader, VarIntCoder,
};

/// Builds the state-backed encoding: inline chunks, a `-1` marker, and a length-prefixed token.
pub(super) fn state_backed_iterable(inline: &[i64], token: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend((-1i32).to_be_bytes());
    if !inline.is_empty() {
        VarIntCoder::encode_varint(i64::try_from(inline.len()).unwrap(), &mut buf).unwrap();
        for value in inline {
            VarIntCoder::encode_varint(*value, &mut buf).unwrap();
        }
    }
    VarIntCoder::encode_varint(-1, &mut buf).unwrap();
    VarIntCoder::encode_varint(i64::try_from(token.len()).unwrap(), &mut buf).unwrap();
    buf.extend(token);
    buf
}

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

pub(super) fn counting_reader(
    pages: Vec<Vec<u8>>,
    fetched: Arc<AtomicUsize>,
) -> Arc<dyn StateStreamReader> {
    fn_reader(move |_| {
        let c = Arc::clone(&fetched);
        let pages = pages.clone();
        Ok(Box::new(pages.into_iter().map(move |p| {
            c.fetch_add(1, Ordering::Relaxed);
            Ok(p)
        })))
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

pub(super) fn format_message<T: Debug>(result: Result<T, CoderError>) -> String {
    match result {
        Err(CoderError::Format(msg)) => msg,
        other => panic!("expected a format error, got {other:?}"),
    }
}

pub(super) fn state_stream_message<T: Debug>(result: Result<T, CoderError>) -> String {
    match result {
        Err(CoderError::StateStream(msg)) => msg,
        other => panic!("expected a state stream error, got {other:?}"),
    }
}

#[derive(Debug)]
pub(super) struct EmptyElem;

pub(super) struct EmptyElemCoder;

impl Coder<EmptyElem> for EmptyElemCoder {
    fn urn(&self) -> &'static str {
        "test:empty-elem:v1"
    }

    fn encode(&self, _: &EmptyElem, _: &mut Vec<u8>, _: Context) -> Result<(), CoderError> {
        Ok(())
    }

    fn decode(&self, _: &mut &[u8], _: Context) -> Result<EmptyElem, CoderError> {
        Ok(EmptyElem)
    }
}

impl DefaultCoder for EmptyElem {
    type Coder = EmptyElemCoder;

    fn coder() -> Self::Coder {
        EmptyElemCoder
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

/// Test double whose encoder pops a byte from `output` to exercise truncation guards.
pub(super) struct TruncatingCoder;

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
