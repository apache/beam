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

//! Coders that write a varint byte length before the value.

use std::fmt;
use std::io::ErrorKind;

use crate::coders::URN_LENGTH_PREFIX;
use crate::coders::standard::{VarIntCoder, checked_wire_len_i64, read_varint_len, take_bytes};
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap, FieldMapState,
};

/// Coder that writes a varint byte length before the encoded value.
pub struct LengthPrefixCoder<T, C> {
    inner: C,
    _marker: std::marker::PhantomData<T>,
}

impl<T, C: Clone> Clone for LengthPrefixCoder<T, C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<T, C: fmt::Debug> fmt::Debug for LengthPrefixCoder<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LengthPrefixCoder")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T, C: Coder<T>> LengthPrefixCoder<T, C> {
    /// Creates a length-prefix coder that wraps `inner`.
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<T: Send + Sync + 'static, C: Coder<T>> Coder<T> for LengthPrefixCoder<T, C> {
    fn urn(&self) -> &'static str {
        URN_LENGTH_PREFIX
    }

    fn encode(&self, value: &T, output: &mut Vec<u8>, _context: Context) -> Result<(), CoderError> {
        // Reserve 1 byte for the common short varint length, then encode directly into output.
        let start = output.len();
        output.push(0);
        if let Err(err) = self.inner.encode(value, output, Context::WholeStream) {
            output.truncate(start);
            return Err(err);
        }
        let Some(payload_len) = output.len().checked_sub(start + 1) else {
            return Err(truncated_output_error());
        };
        let wire_len = match checked_wire_len_i64(payload_len) {
            Ok(len) => len,
            Err(err) => {
                output.truncate(start);
                return Err(err);
            }
        };
        let mut len_bytes = [0u8; 10];
        let len_size = VarIntCoder::encode_varint_bytes(wire_len, &mut len_bytes);
        if len_size == 1 {
            output[start] = len_bytes[0];
        } else {
            let extra = len_size - 1;
            output.resize(output.len() + extra, 0);
            output.copy_within(start + 1..start + 1 + payload_len, start + len_size);
            output[start..start + len_size].copy_from_slice(&len_bytes[..len_size]);
        }
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<T, CoderError> {
        let mut frame = read_length_prefixed_frame(input)?;
        self.inner
            .decode(&mut frame, Context::WholeStream)
            .map_err(map_inner_eof)
    }
}

/// Wrapper that marks the inner value for encoding with a length prefix.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct LengthPrefixed<T>(pub T);

impl<T> LengthPrefixed<T> {
    /// Wraps `inner` so it encodes with a varint length prefix.
    pub fn new(inner: T) -> Self {
        Self(inner)
    }

    /// Unwraps and returns the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> std::ops::Deref for LengthPrefixed<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> std::ops::DerefMut for LengthPrefixed<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T> From<T> for LengthPrefixed<T> {
    fn from(val: T) -> Self {
        Self(val)
    }
}

/// Coder for [`LengthPrefixed<T>`].
pub struct LengthPrefixedCoder<T, C>(LengthPrefixCoder<T, C>);

impl<T, C: Clone> Clone for LengthPrefixedCoder<T, C> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T, C: fmt::Debug> fmt::Debug for LengthPrefixedCoder<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("LengthPrefixedCoder").field(&self.0).finish()
    }
}

impl<T, C: Coder<T>> LengthPrefixedCoder<T, C> {
    /// Creates a coder for [`LengthPrefixed<T>`] from the inner value coder.
    pub fn new(inner: C) -> Self {
        Self(LengthPrefixCoder::new(inner))
    }
}

impl<T: Send + Sync + 'static, C: Coder<T>> Coder<LengthPrefixed<T>> for LengthPrefixedCoder<T, C> {
    fn urn(&self) -> &'static str {
        URN_LENGTH_PREFIX
    }

    fn encode(
        &self,
        value: &LengthPrefixed<T>,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        self.0.encode(&value.0, output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<LengthPrefixed<T>, CoderError> {
        let val = self.0.decode(input, context)?;
        Ok(LengthPrefixed(val))
    }
}

/// Reads a length-prefixed payload. A negative length is an error, not a huge `usize`.
fn read_length_prefixed_frame<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], CoderError> {
    let len = read_varint_len(input)?;
    Ok(take_bytes(input, len)?)
}

/// Converts EOF inside a complete frame to a format error so page streams do not buffer more
/// pages expecting a split element.
fn map_inner_eof(err: CoderError) -> CoderError {
    match err {
        CoderError::Io(e) if e.kind() == ErrorKind::UnexpectedEof => {
            CoderError::Format(format!("truncated length-prefixed payload: {e}"))
        }
        other => other,
    }
}

fn truncated_output_error() -> CoderError {
    CoderError::Format("length-prefixed inner encoder truncated output buffer".to_string())
}

impl<T: DefaultCoder> DefaultCoder for LengthPrefixed<T> {
    type Coder = LengthPrefixedCoder<T, T::Coder>;
    const CANONICAL_BYTES: bool = T::CANONICAL_BYTES;

    fn coder() -> Self::Coder {
        LengthPrefixedCoder::new(T::coder())
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        Self::coder().encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(input, Context::Nested, &DecodeContext::default())
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        read_length_prefixed_frame(input).map(|_| ())
    }

    fn decode_in_context(
        input: &mut &[u8],
        _context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        // The frame has the same bytes in each context.
        let mut frame = read_length_prefixed_frame(input)?;
        T::decode_in_context(&mut frame, Context::WholeStream, decode_cx)
            .map(LengthPrefixed)
            .map_err(map_inner_eof)
    }

    fn resolve_field_map(
        schema: &crate::schema::Schema,
    ) -> Result<Option<FieldMap>, crate::schema::SchemaError> {
        T::resolve_field_map(schema)
    }

    fn resolve_field_map_state(
        schema: &crate::schema::Schema,
    ) -> Result<FieldMapState, crate::schema::SchemaError> {
        T::resolve_field_map_state(schema)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        let inner_id = T::register_coder(registry);
        registry.register_coder(URN_LENGTH_PREFIX, vec![inner_id])
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        let inner_id = self.0.register_value_coder(registry);
        registry.register_coder(URN_LENGTH_PREFIX, vec![inner_id])
    }
}
