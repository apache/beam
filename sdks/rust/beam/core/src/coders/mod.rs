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

//! Coders for the standard Beam wire format, which the runner and the SDK harness use to
//! exchange PCollection elements, window metadata and KV records.

mod composite;
mod iterable;
mod metadata;
mod pane;
mod standard;
mod traits;
mod windowed;

pub use composite::*;
pub use iterable::*;
pub use metadata::*;
pub use pane::*;
pub use standard::*;
pub use traits::*;
pub use windowed::*;

/// Standard Runner API URN for the bytes coder.
pub const URN_BYTES: &str = "beam:coder:bytes:v1";
/// Standard Runner API URN for the boolean coder.
pub const URN_BOOL: &str = "beam:coder:bool:v1";
/// Standard Runner API URN for the UTF-8 string coder.
pub const URN_STRING_UTF8: &str = "beam:coder:string_utf8:v1";
/// Standard Runner API URN for the 64-bit varint coder.
pub const URN_VARINT: &str = "beam:coder:varint:v1";
/// Standard Runner API URN for the 64-bit IEEE 754 double coder.
pub const URN_DOUBLE: &str = "beam:coder:double:v1";
/// Standard Runner API URN for the key-value pair coder.
pub const URN_KV: &str = "beam:coder:kv:v1";
/// Standard Runner API URN for the iterable coder.
pub const URN_ITERABLE: &str = "beam:coder:iterable:v1";
/// Standard Runner API URN for the length-prefix wrapper coder.
pub const URN_LENGTH_PREFIX: &str = "beam:coder:length_prefix:v1";
/// Standard Runner API URN for the global window coder.
pub const URN_GLOBAL_WINDOW: &str = "beam:coder:global_window:v1";
/// Standard Runner API URN for the interval window coder.
pub const URN_INTERVAL_WINDOW: &str = "beam:coder:interval_window:v1";
/// Standard Runner API URN for the nullable wrapper coder.
pub const URN_NULLABLE: &str = "beam:coder:nullable:v1";
/// Standard Runner API URN for the windowed value coder.
pub const URN_WINDOWED_VALUE: &str = "beam:coder:windowed_value:v1";
/// Standard Runner API URN for the parameterized windowed value coder.
pub const URN_PARAM_WINDOWED_VALUE: &str = "beam:coder:param_windowed_value:v1";
/// Standard Runner API URN for the state-backed iterable coder.
pub const URN_STATE_BACKED_ITERABLE: &str = "beam:coder:state_backed_iterable:v1";
