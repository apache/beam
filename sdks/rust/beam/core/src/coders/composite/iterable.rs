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

//! Coder for in-memory iterables (`beam:coder:iterable:v1`).

use std::cmp::Ordering;
use std::fmt;
use std::marker::PhantomData;

use crate::coders::URN_ITERABLE;
use crate::coders::iterable::{
    BeamIterable, MAX_EMPTY_ELEMENTS, decode_iterable_with_state, skip_iterable,
};
use crate::coders::standard::{decode_iterable, write_count};
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap, FieldMapState,
};
use crate::schema::{Schema, SchemaError};

/// Coder for `Vec<T>` and `BeamIterable<T>` (`beam:coder:iterable:v1`).
///
/// Writes a 32-bit big-endian count and nested elements, and decodes fixed or chunked forms.
/// Encoding and decoding reject more than 1,024 empty-encoded elements per iterable.
pub struct IterableCoder<T, C> {
    element_coder: C,
    _marker: PhantomData<T>,
}

// Manual Clone avoids adding a T: Clone bound from PhantomData<T>.
impl<T, C: Clone> Clone for IterableCoder<T, C> {
    fn clone(&self) -> Self {
        Self {
            element_coder: self.element_coder.clone(),
            _marker: PhantomData,
        }
    }
}

// Manual Debug avoids adding a T: Debug bound from PhantomData<T>.
impl<T, C: fmt::Debug> fmt::Debug for IterableCoder<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IterableCoder")
            .field("element_coder", &self.element_coder)
            .finish()
    }
}

impl<T, C: Coder<T>> IterableCoder<T, C> {
    /// Creates an iterable coder from its element coder.
    pub fn new(element_coder: C) -> Self {
        Self {
            element_coder,
            _marker: PhantomData,
        }
    }
}

/// Encodes `items` as a 32-bit big-endian count followed by each item encoded by `encode_item`.
pub(in crate::coders) fn encode_iterable_elements<T>(
    items: &[T],
    output: &mut Vec<u8>,
    encode_item: impl Fn(&T, &mut Vec<u8>) -> Result<(), CoderError>,
) -> Result<(), CoderError> {
    write_count(items.len(), output)?;
    let mut empty_elements = 0usize;
    for item in items {
        let before = output.len();
        encode_item(item, output)?;
        match output.len().cmp(&before) {
            Ordering::Less => {
                return Err(CoderError::Format(
                    "iterable element encoder truncated output buffer".to_string(),
                ));
            }
            Ordering::Equal => {
                empty_elements += 1;
                if empty_elements > MAX_EMPTY_ELEMENTS {
                    return Err(CoderError::Format(format!(
                        "empty-encoded iterable element count exceeds limit {MAX_EMPTY_ELEMENTS}"
                    )));
                }
            }
            Ordering::Greater => {}
        }
    }
    Ok(())
}

impl<T: Send + Sync + 'static, C: Coder<T>> Coder<Vec<T>> for IterableCoder<T, C> {
    fn urn(&self) -> &'static str {
        URN_ITERABLE
    }

    fn encode(
        &self,
        value: &Vec<T>,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        encode_iterable_elements(value, writer, |item, w| {
            self.element_coder.encode(item, w, Context::Nested)
        })
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<Vec<T>, CoderError> {
        decode_iterable(reader, |r| self.element_coder.decode(r, Context::Nested))
    }
}

impl<T: DefaultCoder> DefaultCoder for Vec<T> {
    type Coder = IterableCoder<T, T::Coder>;
    fn coder() -> Self::Coder {
        IterableCoder::new(T::coder())
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        encode_iterable_elements(self, writer, T::encode_element)
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(reader, Context::Nested, &DecodeContext::default())
    }

    fn skip_nested(reader: &mut &[u8]) -> Result<(), CoderError> {
        skip_iterable(reader, T::skip_nested)
    }

    fn decode_in_context(
        reader: &mut &[u8],
        _context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        // The elements are nested in each context.
        decode_iterable_with_state(
            reader,
            |r| T::decode_in_context(r, Context::Nested, decode_cx),
            decode_cx.state_reader.map(|r| r.as_ref()),
        )
    }

    fn resolve_field_map(schema: &Schema) -> Result<Option<FieldMap>, SchemaError> {
        T::resolve_field_map(schema)
    }

    fn resolve_field_map_state(schema: &Schema) -> Result<FieldMapState, SchemaError> {
        T::resolve_field_map_state(schema)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        let elem_id = T::register_coder(registry);
        registry.register_coder(URN_ITERABLE, vec![elem_id])
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        // The first element gives the element coder. All elements share one coder.
        let elem_id = self.first().map_or_else(
            || T::register_coder(registry),
            |first| first.register_value_coder(registry),
        );
        registry.register_coder(URN_ITERABLE, vec![elem_id])
    }
}

impl<T: Send + Sync + 'static, C: Coder<T>> Coder<BeamIterable<T>> for IterableCoder<T, C> {
    fn urn(&self) -> &'static str {
        // The in-memory encoding is `beam:coder:iterable:v1`, matching `register_coder`. Only a
        // runner sends `beam:coder:state_backed_iterable:v1` for its state streams.
        URN_ITERABLE
    }

    fn encode(
        &self,
        value: &BeamIterable<T>,
        writer: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        encode_iterable_elements(value.in_memory_slice()?, writer, |item, w| {
            self.element_coder.encode(item, w, Context::Nested)
        })
    }

    fn decode(&self, reader: &mut &[u8], _context: Context) -> Result<BeamIterable<T>, CoderError> {
        decode_iterable(reader, |r| self.element_coder.decode(r, Context::Nested))
            .map(BeamIterable::from_vec)
    }
}
