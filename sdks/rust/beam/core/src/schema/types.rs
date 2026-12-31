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

use std::fmt;
use std::sync::Arc;

use beam_model::pipeline as proto;
use prost::Message;

use super::error::SchemaError;
use super::proto::proto_opt_value_eq;

/// Primitive (atomic) types of a Beam schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AtomicType {
    /// Signed 8-bit integer (`BYTE`).
    Byte,
    /// Signed 16-bit integer (`INT16`).
    Int16,
    /// Signed 32-bit integer (`INT32`).
    Int32,
    /// Signed 64-bit integer (`INT64`).
    Int64,
    /// 32-bit IEEE 754 float (`FLOAT`).
    Float,
    /// 64-bit IEEE 754 float (`DOUBLE`).
    Double,
    /// UTF-8 string (`STRING`).
    String,
    /// Boolean value (`BOOLEAN`).
    Boolean,
    /// Raw byte sequence (`BYTES`).
    Bytes,
}

impl fmt::Display for AtomicType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Byte => write!(f, "BYTE"),
            Self::Int16 => write!(f, "INT16"),
            Self::Int32 => write!(f, "INT32"),
            Self::Int64 => write!(f, "INT64"),
            Self::Float => write!(f, "FLOAT"),
            Self::Double => write!(f, "DOUBLE"),
            Self::String => write!(f, "STRING"),
            Self::Boolean => write!(f, "BOOLEAN"),
            Self::Bytes => write!(f, "BYTES"),
        }
    }
}

/// Type information for a field in a Beam schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeInfo {
    /// A scalar atomic type.
    Atomic(AtomicType),
    /// A fixed-order list of elements with the given element type.
    Array(Box<FieldType>),
    /// A streamable sequence of elements with the given element type.
    Iterable(Box<FieldType>),
    /// A key-value map with the given key and value types.
    Map(Box<FieldType>, Box<FieldType>),
    /// A nested row. The schema is shared, so a decoder clones only the `Arc` for each row.
    Row(Arc<Schema>),
    /// A named interpretation of a representation type, identified by `urn`.
    Logical {
        /// Runner API URN that identifies this logical type.
        urn: String,
        /// Optional opaque payload defined by the logical type.
        payload: Vec<u8>,
        /// Underlying wire representation type.
        representation: Box<FieldType>,
        /// The argument that parameterizes the logical type, if the type takes one.
        argument: Option<Box<TypedValue>>,
    },
}

impl fmt::Display for TypeInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Atomic(a) => write!(f, "{a}"),
            Self::Array(elem) => write!(f, "ARRAY<{elem}>"),
            Self::Iterable(elem) => write!(f, "ITERABLE<{elem}>"),
            Self::Map(k, v) => write!(f, "MAP<{k}, {v}>"),
            Self::Row(schema) => write!(f, "ROW<{schema:?}>"),
            Self::Logical { urn, .. } => write!(f, "LOGICAL<{urn}>"),
        }
    }
}

/// A complete field type specification, including nullability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldType {
    /// True when the field accepts null values.
    pub nullable: bool,
    /// Structural type of non-null values for this field.
    pub type_info: TypeInfo,
}

impl fmt::Display for FieldType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.nullable {
            write!(f, "{}?", self.type_info)
        } else {
            write!(f, "{}", self.type_info)
        }
    }
}

impl FieldType {
    /// Creates a field type with the given `type_info` and nullability.
    pub fn new(type_info: TypeInfo, nullable: bool) -> Self {
        Self {
            nullable,
            type_info,
        }
    }

    /// Creates a non-nullable atomic field type.
    pub fn atomic(atomic: AtomicType) -> Self {
        Self::new(TypeInfo::Atomic(atomic), false)
    }

    /// Creates a nullable atomic field type.
    pub fn nullable_atomic(atomic: AtomicType) -> Self {
        Self::new(TypeInfo::Atomic(atomic), true)
    }

    /// Creates a non-nullable `BOOLEAN` field type.
    pub fn boolean() -> Self {
        Self::atomic(AtomicType::Boolean)
    }

    /// Creates a non-nullable `BYTE` field type.
    pub fn byte() -> Self {
        Self::atomic(AtomicType::Byte)
    }

    /// Creates a non-nullable `INT16` field type.
    pub fn int16() -> Self {
        Self::atomic(AtomicType::Int16)
    }

    /// Creates a non-nullable `INT32` field type.
    pub fn int32() -> Self {
        Self::atomic(AtomicType::Int32)
    }

    /// Creates a non-nullable `INT64` field type.
    pub fn int64() -> Self {
        Self::atomic(AtomicType::Int64)
    }

    /// Creates a non-nullable `FLOAT` field type.
    pub fn float() -> Self {
        Self::atomic(AtomicType::Float)
    }

    /// Creates a non-nullable `DOUBLE` field type.
    pub fn double() -> Self {
        Self::atomic(AtomicType::Double)
    }

    /// Creates a non-nullable `STRING` field type.
    pub fn string() -> Self {
        Self::atomic(AtomicType::String)
    }

    /// Creates a non-nullable `BYTES` field type.
    pub fn bytes() -> Self {
        Self::atomic(AtomicType::Bytes)
    }

    /// Creates a non-nullable `ARRAY` field type.
    pub fn array(element_type: FieldType) -> Self {
        Self::new(TypeInfo::Array(Box::new(element_type)), false)
    }

    /// Creates a non-nullable `MAP` field type.
    pub fn map(key_type: FieldType, val_type: FieldType) -> Self {
        Self::new(TypeInfo::Map(Box::new(key_type), Box::new(val_type)), false)
    }

    /// Creates a non-nullable nested `ROW` field type.
    pub fn row(schema: impl Into<Arc<Schema>>) -> Self {
        Self::new(TypeInfo::Row(schema.into()), false)
    }

    /// Creates a logical type: a named interpretation of `representation` that an SDK which
    /// recognizes `urn` decodes into a richer value.
    pub fn logical(urn: impl Into<String>, payload: Vec<u8>, representation: Self) -> Self {
        Self::new(
            TypeInfo::Logical {
                urn: urn.into(),
                payload,
                representation: Box::new(representation),
                argument: None,
            },
            false,
        )
    }

    /// Creates a logical type with an argument, for example the precision of a fixed-size
    /// decimal.
    pub fn logical_with_argument(
        urn: impl Into<String>,
        payload: Vec<u8>,
        representation: Self,
        argument: TypedValue,
    ) -> Self {
        Self::new(
            TypeInfo::Logical {
                urn: urn.into(),
                payload,
                representation: Box::new(representation),
                argument: Some(Box::new(argument)),
            },
            false,
        )
    }

    /// Sets whether this field type accepts null values.
    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }
}

/// A named field in a Beam schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// Field name within its enclosing [`Schema`].
    pub name: String,
    /// Optional human-readable description.
    pub description: Option<String>,
    /// Type and nullability of values in this field.
    pub field_type: FieldType,
    /// Optional stable field identifier from the Runner API proto.
    pub id: Option<i32>,
    /// Optional wire encoding position when the schema sets explicit positions.
    pub encoding_position: Option<i32>,
    /// Schema options attached to this field.
    pub options: Vec<SchemaOption>,
}

impl Field {
    /// Creates a field with the given `name` and `field_type`.
    pub fn new(name: impl Into<String>, field_type: FieldType) -> Self {
        Self {
            name: name.into(),
            description: None,
            field_type,
            id: None,
            encoding_position: None,
            options: Vec::new(),
        }
    }

    /// Creates a nullable field with the given `name` and `field_type`.
    pub fn nullable(name: impl Into<String>, field_type: FieldType) -> Self {
        Self::new(name, field_type.with_nullable(true))
    }

    /// Sets the field description.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Sets the wire encoding position of this field.
    pub fn with_encoding_position(mut self, pos: i32) -> Self {
        self.encoding_position = Some(pos);
        self
    }

    /// Appends a [`SchemaOption`] to this field.
    pub fn with_option(mut self, option: SchemaOption) -> Self {
        self.options.push(option);
        self
    }
}

/// Schema that defines the layout and types of a [`Row`](super::Row).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Schema {
    /// Ordered fields that make up the schema.
    pub fields: Vec<Field>,
    /// Optional unique identifier for this schema.
    pub id: Option<String>,
    /// True when every field carries an explicit wire encoding position.
    pub encoding_positions_set: bool,
    /// Schema-level metadata options.
    pub options: Vec<SchemaOption>,
}

impl Schema {
    /// Builds a schema with no id and no options. Sets `encoding_positions_set` when every
    /// field has an encoding position.
    pub fn new(fields: Vec<Field>) -> Self {
        let encoding_positions_set =
            !fields.is_empty() && fields.iter().all(|f| f.encoding_position.is_some());
        Self {
            fields,
            id: None,
            encoding_positions_set,
            options: Vec::new(),
        }
    }

    /// Appends a [`SchemaOption`] to this schema.
    pub fn with_option(mut self, option: SchemaOption) -> Self {
        self.options.push(option);
        self
    }

    /// Starts a [`SchemaBuilder`] with no fields.
    pub fn builder() -> SchemaBuilder {
        SchemaBuilder::default()
    }

    /// Returns the zero-based position of the field named `name`, if present.
    pub fn field_index(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    /// Returns the field named `name`, if present.
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Returns the number of fields in this schema.
    pub fn num_fields(&self) -> usize {
        self.fields.len()
    }

    /// Serializes this schema to `Schema` proto bytes.
    pub fn to_proto_bytes(&self) -> Vec<u8> {
        let proto = proto::Schema::from(self);
        proto.encode_to_vec()
    }

    /// Deserializes a schema from `Schema` proto bytes.
    pub fn from_proto_bytes(bytes: &[u8]) -> Result<Self, SchemaError> {
        let proto = proto::Schema::decode(bytes)?;
        Self::try_from(proto)
    }
}

/// Fluent builder for constructing a [`Schema`].
#[derive(Debug, Default)]
pub struct SchemaBuilder {
    fields: Vec<Field>,
    id: Option<String>,
    options: Vec<SchemaOption>,
}

impl SchemaBuilder {
    /// Adds a field with the given `name` and `field_type`.
    pub fn field(mut self, name: impl Into<String>, field_type: FieldType) -> Self {
        self.fields.push(Field::new(name, field_type));
        self
    }

    /// Adds a nullable field with the given `name` and `field_type`.
    pub fn nullable_field(mut self, name: impl Into<String>, field_type: FieldType) -> Self {
        self.fields.push(Field::nullable(name, field_type));
        self
    }

    /// Sets the schema identifier.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Appends a [`SchemaOption`] to the schema.
    pub fn option(mut self, option: SchemaOption) -> Self {
        self.options.push(option);
        self
    }

    /// Finishes the builder and returns the constructed [`Schema`].
    pub fn build(self) -> Schema {
        Schema {
            id: self.id,
            options: self.options,
            ..Schema::new(self.fields)
        }
    }
}

/// A named value that annotates a [`Schema`] or a [`Field`]. Other SDKs and runners read
/// options by name, so the conversion to the `Schema` proto keeps them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaOption {
    /// Option name used by runners and other SDKs.
    pub name: String,
    /// Typed value carried by this option.
    pub value: TypedValue,
}

impl SchemaOption {
    /// Creates an option with the given `name` and typed `value`.
    pub fn new(name: impl Into<String>, value: TypedValue) -> Self {
        Self {
            name: name.into(),
            value,
        }
    }
}

/// A value together with its schema type: the value of a [`SchemaOption`], or the argument
/// of a logical type.
///
/// Equality compares the schema type and raw proto value structurally, treating all `NaN`
/// floats as equal (`-0.0 == +0.0`) and treating an absent or empty proto value as null.
#[derive(Debug, Clone)]
pub struct TypedValue {
    pub(super) field_type: FieldType,
    /// The value in the proto form, so that a value from another SDK round-trips unchanged.
    /// `None` is null.
    pub(super) value: Option<proto::FieldValue>,
}

impl PartialEq for TypedValue {
    fn eq(&self, other: &Self) -> bool {
        self.field_type == other.field_type
            && proto_opt_value_eq(self.value.as_ref(), other.value.as_ref())
    }
}

impl Eq for TypedValue {}

impl TypedValue {
    /// Returns the schema [`FieldType`] of this value.
    pub fn field_type(&self) -> &FieldType {
        &self.field_type
    }
}
