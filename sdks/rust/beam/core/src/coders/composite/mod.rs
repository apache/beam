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

//! Composite Beam coders: KV, tuples, length prefix, iterable and nullable.

mod iterable;
mod kv;
mod length_prefix;
mod nullable;
mod tuple;

pub use iterable::IterableCoder;
pub(super) use iterable::encode_iterable_elements;
pub use kv::*;
pub use length_prefix::*;
pub use nullable::*;
pub use tuple::*;

use crate::coders::traits::FieldMapState;

/// Reconciles field map states across composite components. A conflict absorbs every sibling.
fn merge_field_maps<const N: usize>(states: [FieldMapState; N]) -> FieldMapState {
    states
        .into_iter()
        .fold(FieldMapState::Unused, |acc, next| match (acc, next) {
            (FieldMapState::Conflict, _) | (_, FieldMapState::Conflict) => FieldMapState::Conflict,
            (FieldMapState::Unused, state) | (state, FieldMapState::Unused) => state,
            (FieldMapState::Single(a), FieldMapState::Single(b)) if a == b => {
                FieldMapState::Single(a)
            }
            (FieldMapState::Single(_), FieldMapState::Single(_)) => FieldMapState::Conflict,
        })
}
