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

use thiserror::Error;

/// Errors from schema validation or row field extraction.
#[derive(Debug, Error, PartialEq, Eq, Clone)]
pub enum SchemaError {
    /// Named field does not exist in the target schema.
    #[error("Field '{0}' not found in schema")]
    FieldNotFound(String),

    /// Positional field index exceeds the schema field count.
    #[error("Field index {0} out of bounds for schema with {1} fields")]
    IndexOutOfBounds(usize, usize),

    /// Value type for a named field does not match the schema.
    #[error("Type mismatch for field '{field}': expected {expected}, found {actual}")]
    TypeMismatch {
        /// Name of the mismatched field.
        field: String,
        /// Expected schema type description.
        expected: String,
        /// Actual value type description.
        actual: String,
    },

    /// Schema definition violates a structural invariant.
    #[error("Invalid schema definition: {0}")]
    InvalidSchema(String),

    /// Runner API schema proto is missing a required field or holds an unknown enum value.
    #[error("Proto conversion error: {0}")]
    ProtoConversion(String),

    /// Protobuf decoding of a serialized `Schema` failed.
    #[error("Malformed schema proto: {0}")]
    Decode(#[from] prost::DecodeError),

    /// Row value count does not match the schema field count.
    #[error("Value count ({actual}) does not match schema field count ({expected})")]
    ValueCountMismatch {
        /// Number of fields defined by the schema.
        expected: usize,
        /// Number of values supplied.
        actual: usize,
    },

    /// Like [`SchemaError::TypeMismatch`], for a value-level conversion with no field name.
    #[error("Type mismatch: expected {expected}, found {actual}")]
    ValueTypeMismatch {
        /// Expected schema type description.
        expected: String,
        /// Actual value type description.
        actual: String,
    },

    /// Encountered null where the schema declares a non-nullable field.
    #[error("Unexpected null value for non-nullable type {expected}")]
    UnexpectedNull {
        /// Expected non-nullable type description.
        expected: String,
    },

    /// Numeric value falls outside the range of the target Rust type.
    #[error("Value {value} is out of range for {target}")]
    ValueOutOfRange {
        /// String representation of the out-of-range value.
        value: String,
        /// Target type name.
        target: String,
    },

    /// Encountered a null map key, which Beam schemas disallow.
    #[error("Map keys may not be null")]
    NullMapKey,

    /// Logical type encoding or decoding failed.
    #[error("Logical type encoding error: {0}")]
    LogicalTypeEncoding(String),

    /// Row builder combined positional and named field setters.
    #[error("Row builder cannot mix positional and named values")]
    MixedRowBuilder,
}
