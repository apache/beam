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

//! Iterables for `beam:coder:state_backed_iterable:v1`.
//!
//! A runner splits a large iterable (such as a hot `GroupByKey` key) into a `-1` fixed-32 count
//! and zero or more inline chunks. A `-1` marker and varint-prefixed token follow, and
//! [`BeamIterable`] reads the rest lazily from runner state.

mod state;

#[doc(hidden)]
pub use state::decode_iterable_with_state;
pub(super) use state::skip_iterable;

use std::fmt;
use std::iter::FusedIterator;
use std::sync::Mutex;
use std::vec;

use state::{open_beam_iterable_suffix, read_iterable_prefix};

use crate::coders::URN_ITERABLE;
use crate::coders::composite::{IterableCoder, encode_iterable_elements};
use crate::coders::traits::{
    CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap, FieldMapState,
};
use crate::schema::{Schema, SchemaError};

/// Iterator over raw byte pages from runner state.
pub type PageStream = Box<dyn Iterator<Item = Result<Vec<u8>, CoderError>> + Send>;

/// Single-pass iterator over the state-backed suffix of an iterable.
#[doc(hidden)]
pub type StreamingSuffix<T> = Box<dyn Iterator<Item = Result<T, CoderError>> + Send>;

/// Opens runner state streams for continuation tokens.
pub trait StateStreamReader: Send + Sync {
    /// Opens the state pages for `token`.
    ///
    /// Pages concatenate into one byte stream of nested-context elements, and an element may
    /// span pages. [`BeamIterable`] calls this method during decode, so defer page fetches until
    /// the returned [`PageStream`] advances. Implementations must allow repeated calls for the
    /// same token when a sibling element spans pages.
    fn stream_runner_pages(&self, token: &[u8]) -> Result<PageStream, CoderError>;
}

/// Iterable with an in-memory prefix and an optional lazy runner-state suffix.
///
/// You can read the suffix once, so `BeamIterable` is not `Clone`. For two passes, collect
/// the elements with [`into_vec`](Self::into_vec). To encode a state-backed iterable, collect it
/// with [`into_vec`](Self::into_vec) first.
pub struct BeamIterable<T> {
    prefix: Vec<T>,
    suffix: Option<OwnedSuffix<T>>,
}

/// The suffix, owned by one `BeamIterable`. The `Mutex` only makes the type `Sync`, which
/// element types need. `get_mut` and `into_inner` read it without locking.
type OwnedSuffix<T> = Mutex<StreamingSuffix<T>>;

impl<T> BeamIterable<T> {
    /// Creates an in-memory iterable from `elements`.
    pub fn from_vec(elements: Vec<T>) -> Self {
        Self {
            prefix: elements,
            suffix: None,
        }
    }

    /// Creates an iterable with an inlined prefix and a lazy streaming suffix.
    #[doc(hidden)]
    pub fn with_suffix(prefix: Vec<T>, suffix: StreamingSuffix<T>) -> Self {
        Self {
            prefix,
            suffix: Some(Mutex::new(suffix)),
        }
    }

    /// Returns `true` when all elements are already in memory.
    #[doc(hidden)]
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.suffix.is_none()
    }

    /// Returns the elements when fully in memory, or rejects encoding a state-backed suffix.
    pub(in crate::coders) fn in_memory_slice(&self) -> Result<&[T], CoderError> {
        // Encoding only the prefix would write a wrong count and lose the suffix elements.
        if !self.is_in_memory() {
            return Err(CoderError::Format(
                "cannot encode a state-backed BeamIterable: drain it with `into_vec` first"
                    .to_string(),
            ));
        }
        Ok(&self.prefix)
    }

    /// Collects all elements, and fetches the state suffix.
    pub fn into_vec(self) -> Result<Vec<T>, CoderError> {
        let prefix = self.prefix;
        match self.suffix.map(Mutex::into_inner) {
            None => Ok(prefix),
            Some(Err(_)) => Err(poisoned()),
            Some(Ok(mut suffix)) => suffix.try_fold(prefix, |mut elements, item| {
                elements.push(item?);
                Ok(elements)
            }),
        }
    }
}

impl<T: PartialEq> PartialEq for BeamIterable<T> {
    /// Compares in-memory iterables by their elements.
    ///
    /// An iterable with a state suffix is never equal to any iterable, even itself, because a
    /// comparison would consume the single-pass state stream.
    fn eq(&self, other: &Self) -> bool {
        self.suffix.is_none() && other.suffix.is_none() && self.prefix == other.prefix
    }
}

impl<T: fmt::Debug> fmt::Debug for BeamIterable<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.suffix.is_some() {
            f.debug_struct("BeamIterable")
                .field("inlined_prefix", &self.prefix)
                .field("has_state_suffix", &true)
                .finish()
        } else {
            f.debug_struct("BeamIterable")
                .field("elements", &self.prefix)
                .finish()
        }
    }
}

impl<T> Default for BeamIterable<T> {
    fn default() -> Self {
        Self::from_vec(Vec::new())
    }
}

impl<T> From<Vec<T>> for BeamIterable<T> {
    fn from(v: Vec<T>) -> Self {
        Self::from_vec(v)
    }
}

impl<T> FromIterator<T> for BeamIterable<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::from_vec(iter.into_iter().collect())
    }
}

/// The suffix mutex is never locked, so it cannot be poisoned; report it rather than stop.
fn poisoned() -> CoderError {
    CoderError::Format("state-backed iterable suffix mutex was poisoned".to_string())
}

/// Consuming iterator over the elements of a [`BeamIterable`].
///
/// A state fetch or decode failure yields an `Err` item, so `for v in values { let v = v?; .. }`
/// fails the bundle for runner retry.
pub struct BeamIterableIntoIter<T> {
    prefix: vec::IntoIter<T>,
    suffix: Option<OwnedSuffix<T>>,
}

impl<T: fmt::Debug> fmt::Debug for BeamIterableIntoIter<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BeamIterableIntoIter")
            .field("remaining_prefix", &self.prefix.as_slice())
            .field("has_state_suffix", &self.suffix.is_some())
            .finish()
    }
}

impl<T> Iterator for BeamIterableIntoIter<T> {
    type Item = Result<T, CoderError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.prefix.next() {
            return Some(Ok(item));
        }
        let next = match self.suffix.as_mut()?.get_mut() {
            Ok(suffix) => suffix.next(),
            Err(_) => {
                self.suffix = None;
                return Some(Err(poisoned()));
            }
        };
        if matches!(next, None | Some(Err(_))) {
            self.suffix = None;
        }
        next
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let lower = self.prefix.len();
        let upper = self.suffix.is_none().then_some(lower);
        (lower, upper)
    }
}

impl<T> FusedIterator for BeamIterableIntoIter<T> {}

impl<T> IntoIterator for BeamIterable<T> {
    type Item = Result<T, CoderError>;
    type IntoIter = BeamIterableIntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        BeamIterableIntoIter {
            prefix: self.prefix.into_iter(),
            suffix: self.suffix,
        }
    }
}

impl<T: DefaultCoder> DefaultCoder for BeamIterable<T> {
    type Coder = IterableCoder<T, T::Coder>;

    fn coder() -> Self::Coder {
        IterableCoder::new(T::coder())
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        encode_iterable_elements(self.in_memory_slice()?, writer, T::encode_element)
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
        let (prefix, token) = read_iterable_prefix(reader, |r| {
            T::decode_in_context(r, Context::Nested, decode_cx)
        })?;
        let Some(token) = token else {
            return Ok(Self::from_vec(prefix));
        };
        // The suffix decoder outlives this call, so it owns its context. Each clone is an
        // `Arc` clone and runs only when a continuation token arrives.
        let schema = decode_cx.schema.cloned();
        let field_map = decode_cx.field_map.cloned();
        let suffix_state_reader = decode_cx.state_reader.cloned();
        open_beam_iterable_suffix(
            prefix,
            token,
            move |r| {
                let cx = DecodeContext {
                    schema: schema.as_ref(),
                    field_map: field_map.as_ref(),
                    state_reader: suffix_state_reader.as_ref(),
                };
                T::decode_in_context(r, Context::Nested, &cx)
            },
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
        let elem_id = self.prefix.first().map_or_else(
            || T::register_coder(registry),
            |first| first.register_value_coder(registry),
        );
        registry.register_coder(URN_ITERABLE, vec![elem_id])
    }
}
