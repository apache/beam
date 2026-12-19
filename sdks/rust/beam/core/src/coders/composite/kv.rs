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

//! Coder for `KV<K, V>` pairs.

use std::fmt;

use crate::coders::URN_KV;
use crate::coders::traits::{
    Coder, CoderError, CoderRegistry, Context, DecodeContext, DefaultCoder, FieldMap, FieldMapState,
};

/// Coder for `KV<K, V>` pairs, represented as `(K, V)`.
pub struct KvCoder<K, V, KC, VC> {
    key_coder: KC,
    value_coder: VC,
    _marker: std::marker::PhantomData<(K, V)>,
}

impl<K, V, KC: Clone, VC: Clone> Clone for KvCoder<K, V, KC, VC> {
    fn clone(&self) -> Self {
        Self {
            key_coder: self.key_coder.clone(),
            value_coder: self.value_coder.clone(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<K, V, KC: fmt::Debug, VC: fmt::Debug> fmt::Debug for KvCoder<K, V, KC, VC> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KvCoder")
            .field("key_coder", &self.key_coder)
            .field("value_coder", &self.value_coder)
            .finish()
    }
}

impl<K, V, KC: Coder<K>, VC: Coder<V>> KvCoder<K, V, KC, VC> {
    /// Creates a KV coder from its key and value coders.
    pub fn new(key_coder: KC, value_coder: VC) -> Self {
        Self {
            key_coder,
            value_coder,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<K: Send + Sync + 'static, V: Send + Sync + 'static, KC: Coder<K>, VC: Coder<V>> Coder<(K, V)>
    for KvCoder<K, V, KC, VC>
{
    fn urn(&self) -> &'static str {
        URN_KV
    }

    fn encode(
        &self,
        value: &(K, V),
        writer: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        // The key is always nested. The value takes the enclosing context.
        self.key_coder.encode(&value.0, writer, Context::Nested)?;
        self.value_coder.encode(&value.1, writer, context)?;
        Ok(())
    }

    fn decode(&self, reader: &mut &[u8], context: Context) -> Result<(K, V), CoderError> {
        let k = self.key_coder.decode(reader, Context::Nested)?;
        let v = self.value_coder.decode(reader, context)?;
        Ok((k, v))
    }
}

impl<K: DefaultCoder, V: DefaultCoder> DefaultCoder for (K, V) {
    type Coder = KvCoder<K, V, K::Coder, V::Coder>;
    const CANONICAL_BYTES: bool = K::CANONICAL_BYTES && V::CANONICAL_BYTES;

    fn coder() -> Self::Coder {
        KvCoder::new(K::coder(), V::coder())
    }

    fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
        self.0.encode_element(writer)?;
        self.1.encode_element(writer)?;
        Ok(())
    }

    fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
        Self::decode_in_context(reader, Context::Nested, &DecodeContext::default())
    }

    fn skip_nested(reader: &mut &[u8]) -> Result<(), CoderError> {
        K::skip_nested(reader)?;
        V::skip_nested(reader)
    }

    fn decode_in_context(
        reader: &mut &[u8],
        context: Context,
        decode_cx: &DecodeContext<'_>,
    ) -> Result<Self, CoderError> {
        let k = K::decode_in_context(reader, Context::Nested, decode_cx)?;
        let v = V::decode_in_context(reader, context, decode_cx)?;
        Ok((k, v))
    }

    /// Returns the single field map when key and value agree or only one has a map, or `None`.
    fn resolve_field_map(
        schema: &crate::schema::Schema,
    ) -> Result<Option<FieldMap>, crate::schema::SchemaError> {
        Ok(Self::resolve_field_map_state(schema)?.into_option())
    }

    fn resolve_field_map_state(
        schema: &crate::schema::Schema,
    ) -> Result<FieldMapState, crate::schema::SchemaError> {
        Ok(super::merge_field_maps([
            K::resolve_field_map_state(schema)?,
            V::resolve_field_map_state(schema)?,
        ]))
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        let k_id = K::register_coder(registry);
        let v_id = V::register_coder(registry);
        registry.register_coder(URN_KV, vec![k_id, v_id])
    }

    fn register_value_coder<R: CoderRegistry + ?Sized>(&self, registry: &R) -> String {
        let k_id = self.0.register_value_coder(registry);
        let v_id = self.1.register_value_coder(registry);
        registry.register_coder(URN_KV, vec![k_id, v_id])
    }
}
