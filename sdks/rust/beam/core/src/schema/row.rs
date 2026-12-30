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

use super::error::SchemaError;
use super::types::{AtomicType, Field, FieldType, Schema, TypeInfo};

/// A key and its value in a [`FieldValue::Map`]. A `None` value is null.
pub type MapEntry = (FieldValue, Option<FieldValue>);

/// A typed value of a field in a [`Row`].
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    /// Signed 8-bit integer (`BYTE`).
    Byte(i8),
    /// Signed 16-bit integer (`INT16`).
    Int16(i16),
    /// Signed 32-bit integer (`INT32`).
    Int32(i32),
    /// Signed 64-bit integer (`INT64`).
    Int64(i64),
    /// 32-bit IEEE 754 floating-point number (`FLOAT`).
    Float(f32),
    /// 64-bit IEEE 754 floating-point number (`DOUBLE`).
    Double(f64),
    /// UTF-8 text (`STRING`).
    String(String),
    /// Boolean flag (`BOOLEAN`).
    Boolean(bool),
    /// Raw byte sequence (`BYTES`).
    Bytes(Vec<u8>),
    /// Ordered list of nullable elements (`ARRAY` or `ITERABLE`).
    Array(Vec<Option<FieldValue>>),
    /// Key-value entries in wire or insertion order with nullable values (`MAP`).
    Map(Vec<MapEntry>),
    /// Nested structured [`Row`] (`ROW`).
    Row(Row),
}

impl FieldValue {
    /// Returns the short Beam type label for this value variant.
    fn type_name(&self) -> &'static str {
        match self {
            Self::Byte(_) => "BYTE",
            Self::Int16(_) => "INT16",
            Self::Int32(_) => "INT32",
            Self::Int64(_) => "INT64",
            Self::Float(_) => "FLOAT",
            Self::Double(_) => "DOUBLE",
            Self::String(_) => "STRING",
            Self::Boolean(_) => "BOOLEAN",
            Self::Bytes(_) => "BYTES",
            Self::Array(_) => "ARRAY",
            Self::Map(_) => "MAP",
            Self::Row(_) => "ROW",
        }
    }
}

impl fmt::Display for FieldValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Byte(v) => write!(f, "{v}"),
            Self::Int16(v) => write!(f, "{v}"),
            Self::Int32(v) => write!(f, "{v}"),
            Self::Int64(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Double(v) => write!(f, "{v}"),
            Self::String(v) => write!(f, "{v:?}"),
            Self::Boolean(v) => write!(f, "{v}"),
            Self::Bytes(v) => {
                f.write_str("0x")?;
                for byte in v {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
            Self::Array(v) => write!(f, "{v:?}"),
            Self::Map(v) => write!(f, "{v:?}"),
            Self::Row(v) => write!(f, "{v:?}"),
        }
    }
}

/// A structured row that follows its Beam [`Schema`].
///
/// Typed getters (`get_string`, `get_i64`, and siblings) read logical fields through their
/// underlying representation type and return [`SchemaError::FieldNotFound`] or
/// [`SchemaError::TypeMismatch`] on lookup errors.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    schema: Arc<Schema>,
    values: Vec<Option<FieldValue>>,
}

impl Row {
    /// Creates a row from `schema` and `values` in schema order.
    ///
    /// Checks value count, field types, and nullability, including nested collections and row
    /// schemas.
    ///
    /// # Errors
    ///
    /// - [`SchemaError::ValueCountMismatch`] if `values.len()` differs from
    ///   `schema.num_fields()`.
    /// - [`SchemaError::UnexpectedNull`] if a non-nullable field or nested element holds null.
    /// - [`SchemaError::TypeMismatch`] if a value does not match its schema field type,
    ///   including nested collections and row schemas.
    pub fn new(schema: Arc<Schema>, values: Vec<Option<FieldValue>>) -> Result<Self, SchemaError> {
        if values.len() != schema.num_fields() {
            return Err(SchemaError::ValueCountMismatch {
                expected: schema.num_fields(),
                actual: values.len(),
            });
        }
        for (field, value) in schema.fields().iter().zip(&values) {
            check_field(field, value.as_ref())?;
        }
        Ok(Self { schema, values })
    }

    /// Creates a row from values already checked against `schema`.
    ///
    /// Checks only value count so crate-internal decoders and builders do not re-walk checked
    /// values.
    pub(crate) fn from_checked_values(
        schema: Arc<Schema>,
        values: Vec<Option<FieldValue>>,
    ) -> Result<Self, SchemaError> {
        if values.len() != schema.num_fields() {
            return Err(SchemaError::ValueCountMismatch {
                expected: schema.num_fields(),
                actual: values.len(),
            });
        }
        debug_assert!(
            schema
                .fields()
                .iter()
                .zip(&values)
                .all(|(field, value)| check_field(field, value.as_ref()).is_ok()),
            "Row::from_checked_values called with values that do not match schema",
        );
        Ok(Self { schema, values })
    }

    /// Starts a [`PositionalRowBuilder`] for `schema`.
    pub fn builder(schema: Arc<Schema>) -> PositionalRowBuilder {
        PositionalRowBuilder::new(schema)
    }

    /// Starts a [`NamedRowBuilder`] for `schema`.
    pub fn named_builder(schema: Arc<Schema>) -> NamedRowBuilder {
        NamedRowBuilder::new(schema)
    }

    /// Returns the schema of this row.
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Returns the field values in schema order.
    pub fn values(&self) -> &[Option<FieldValue>] {
        &self.values
    }

    /// Consumes the row and returns its field values in schema order.
    pub fn into_values(self) -> Vec<Option<FieldValue>> {
        self.values
    }

    /// Returns the field slot at `index`, or `None` if `index` is out of bounds.
    ///
    /// `Some(&None)` means the field exists and holds null.
    pub fn get_value_by_index(&self, index: usize) -> Option<&Option<FieldValue>> {
        self.values.get(index)
    }

    /// Returns the field slot named `name`, or `None` if `name` is not in the schema.
    ///
    /// `Some(&None)` means the field exists and holds null.
    pub fn get_value(&self, name: &str) -> Option<&Option<FieldValue>> {
        let index = self.schema.field_index(name)?;
        self.get_value_by_index(index)
    }

    fn get_typed<'a, T>(
        &'a self,
        name: &str,
        expected: &str,
        matches_type: impl FnOnce(&TypeInfo) -> bool,
        extract: impl FnOnce(&'a FieldValue) -> Option<T>,
    ) -> Result<Option<T>, SchemaError> {
        let index = self
            .schema
            .field_index(name)
            .ok_or_else(|| SchemaError::FieldNotFound(name.to_string()))?;
        let (Some(field), Some(slot)) = (self.schema.fields().get(index), self.values.get(index))
        else {
            return Err(SchemaError::IndexOutOfBounds(
                index,
                self.schema.num_fields(),
            ));
        };
        let field_type = &field.field_type;
        let underlying = underlying_type_info(field_type);
        if !matches_type(underlying) {
            return Err(SchemaError::TypeMismatch {
                field: name.to_string(),
                expected: expected.to_string(),
                actual: field_type.to_string(),
            });
        }
        match slot {
            Some(val) => extract(val)
                .map(Some)
                .ok_or_else(|| SchemaError::TypeMismatch {
                    field: name.to_string(),
                    expected: underlying.to_string(),
                    actual: val.type_name().to_string(),
                }),
            None if field_type.nullable => Ok(None),
            None => Err(SchemaError::UnexpectedNull {
                expected: format!("{field_type} (field '{name}')"),
            }),
        }
    }

    /// Reads a `STRING` field value.
    pub fn get_string(&self, name: &str) -> Result<Option<&str>, SchemaError> {
        self.get_typed(
            name,
            "STRING",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::String)),
            |v| match v {
                FieldValue::String(s) => Some(s.as_str()),
                _ => None,
            },
        )
    }

    /// Reads an `INT64` field value, or widens an `INT32` value to `i64`.
    pub fn get_i64(&self, name: &str) -> Result<Option<i64>, SchemaError> {
        self.get_typed(
            name,
            "INT64 or INT32",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Int64 | AtomicType::Int32)),
            |v| match v {
                FieldValue::Int64(n) => Some(*n),
                FieldValue::Int32(n) => Some(i64::from(*n)),
                _ => None,
            },
        )
    }

    /// Reads an `INT32` field value.
    pub fn get_i32(&self, name: &str) -> Result<Option<i32>, SchemaError> {
        self.get_typed(
            name,
            "INT32",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Int32)),
            |v| match v {
                FieldValue::Int32(n) => Some(*n),
                _ => None,
            },
        )
    }

    /// Reads an `INT16` field value.
    pub fn get_i16(&self, name: &str) -> Result<Option<i16>, SchemaError> {
        self.get_typed(
            name,
            "INT16",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Int16)),
            |v| match v {
                FieldValue::Int16(n) => Some(*n),
                _ => None,
            },
        )
    }

    /// Reads a `BYTE` field value.
    pub fn get_i8(&self, name: &str) -> Result<Option<i8>, SchemaError> {
        self.get_typed(
            name,
            "BYTE",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Byte)),
            |v| match v {
                FieldValue::Byte(n) => Some(*n),
                _ => None,
            },
        )
    }

    /// Reads a `DOUBLE` field value, or widens a `FLOAT` value to `f64`.
    pub fn get_f64(&self, name: &str) -> Result<Option<f64>, SchemaError> {
        self.get_typed(
            name,
            "DOUBLE or FLOAT",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Double | AtomicType::Float)),
            |v| match v {
                FieldValue::Double(n) => Some(*n),
                FieldValue::Float(n) => Some(f64::from(*n)),
                _ => None,
            },
        )
    }

    /// Reads a `FLOAT` field value.
    pub fn get_f32(&self, name: &str) -> Result<Option<f32>, SchemaError> {
        self.get_typed(
            name,
            "FLOAT",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Float)),
            |v| match v {
                FieldValue::Float(n) => Some(*n),
                _ => None,
            },
        )
    }

    /// Reads a `BOOLEAN` field value.
    pub fn get_bool(&self, name: &str) -> Result<Option<bool>, SchemaError> {
        self.get_typed(
            name,
            "BOOLEAN",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Boolean)),
            |v| match v {
                FieldValue::Boolean(b) => Some(*b),
                _ => None,
            },
        )
    }

    /// Reads a `BYTES` field value.
    pub fn get_bytes(&self, name: &str) -> Result<Option<&[u8]>, SchemaError> {
        self.get_typed(
            name,
            "BYTES",
            |t| matches!(t, TypeInfo::Atomic(AtomicType::Bytes)),
            |v| match v {
                FieldValue::Bytes(b) => Some(b.as_slice()),
                _ => None,
            },
        )
    }

    /// Reads a nested `ROW` field value.
    pub fn get_row(&self, name: &str) -> Result<Option<&Row>, SchemaError> {
        self.get_typed(
            name,
            "ROW",
            |t| matches!(t, TypeInfo::Row(_)),
            |v| match v {
                FieldValue::Row(r) => Some(r),
                _ => None,
            },
        )
    }

    /// Reads an `ARRAY` or `ITERABLE` field value. A `None` element is null.
    pub fn get_array(&self, name: &str) -> Result<Option<&[Option<FieldValue>]>, SchemaError> {
        self.get_typed(
            name,
            "ARRAY or ITERABLE",
            |t| matches!(t, TypeInfo::Array(_) | TypeInfo::Iterable(_)),
            |v| match v {
                FieldValue::Array(items) => Some(items.as_slice()),
                _ => None,
            },
        )
    }

    /// Reads the entries of a `MAP` field value in entry order.
    pub fn get_map(&self, name: &str) -> Result<Option<&[MapEntry]>, SchemaError> {
        self.get_typed(
            name,
            "MAP",
            |t| matches!(t, TypeInfo::Map(_, _)),
            |v| match v {
                FieldValue::Map(entries) => Some(entries.as_slice()),
                _ => None,
            },
        )
    }
}

/// Unwraps nested logical types to reach the representation [`TypeInfo`].
fn underlying_type_info(mut field_type: &FieldType) -> &TypeInfo {
    while let TypeInfo::Logical { representation, .. } = &field_type.type_info {
        field_type = representation;
    }
    &field_type.type_info
}

/// Builds a [`Row`] from values in schema order.
///
/// Each setter checks bounds, nullability, and value types on push and keeps the first error
/// for [`build`](Self::build).
#[derive(Debug)]
#[must_use = "call build() to finish the row"]
pub struct PositionalRowBuilder {
    schema: Arc<Schema>,
    values: Result<Vec<Option<FieldValue>>, SchemaError>,
}

impl PositionalRowBuilder {
    /// Creates an empty positional row builder for `schema`.
    pub fn new(schema: Arc<Schema>) -> Self {
        let values = Vec::with_capacity(schema.num_fields());
        Self {
            schema,
            values: Ok(values),
        }
    }

    fn push(mut self, value: Option<FieldValue>) -> Self {
        if let Ok(values) = &mut self.values {
            let index = values.len();
            if let Some(field) = self.schema.fields().get(index) {
                match check_field(field, value.as_ref()) {
                    Ok(()) => values.push(value),
                    Err(err) => self.values = Err(err),
                }
            } else {
                self.values = Err(SchemaError::ValueCountMismatch {
                    expected: self.schema.num_fields(),
                    actual: index + 1,
                });
            }
        }
        self
    }

    /// Appends a field value in schema order.
    pub fn with_value(self, value: impl Into<FieldValue>) -> Self {
        self.push(Some(value.into()))
    }

    /// Appends a null field value in schema order.
    pub fn with_null(self) -> Self {
        self.push(None)
    }

    /// Appends `value`, or null when `value` is `None`, in schema order.
    pub fn with_optional_value(self, value: Option<impl Into<FieldValue>>) -> Self {
        self.push(value.map(Into::into))
    }

    /// Finishes the row after checking that every schema field has a value.
    ///
    /// # Errors
    ///
    /// - [`SchemaError::ValueCountMismatch`] if the pushed value count differs from the schema
    ///   field count.
    /// - [`SchemaError::UnexpectedNull`] if a non-nullable field or nested element receives null.
    /// - [`SchemaError::TypeMismatch`] if a value does not match its schema field type, including
    ///   nested collections and row schemas.
    pub fn build(self) -> Result<Row, SchemaError> {
        Row::from_checked_values(self.schema, self.values?)
    }
}

/// Builds a [`Row`] from values keyed by field name.
///
/// Each setter checks field names, nullability, and value types on call and keeps the first
/// error for [`build`](Self::build). Omitted nullable fields default to null.
#[derive(Debug)]
#[must_use = "call build() to finish the row"]
pub struct NamedRowBuilder {
    schema: Arc<Schema>,
    values: Result<Vec<Option<FieldValue>>, SchemaError>,
}

impl NamedRowBuilder {
    /// Creates an empty named row builder for `schema`.
    pub fn new(schema: Arc<Schema>) -> Self {
        let values = vec![None; schema.num_fields()];
        Self {
            schema,
            values: Ok(values),
        }
    }

    fn set(mut self, name: &str, value: Option<FieldValue>) -> Self {
        if let Ok(values) = &mut self.values {
            let Some(index) = self.schema.field_index(name) else {
                self.values = Err(SchemaError::FieldNotFound(name.to_string()));
                return self;
            };
            let (Some(field), Some(slot)) =
                (self.schema.fields().get(index), values.get_mut(index))
            else {
                self.values = Err(SchemaError::IndexOutOfBounds(
                    index,
                    self.schema.num_fields(),
                ));
                return self;
            };
            match check_field(field, value.as_ref()) {
                Ok(()) => *slot = value,
                Err(err) => self.values = Err(err),
            }
        }
        self
    }

    /// Sets the field named `name` to `value`.
    pub fn with_field(self, name: &str, value: impl Into<FieldValue>) -> Self {
        self.set(name, Some(value.into()))
    }

    /// Sets the field named `name` to null.
    pub fn with_null(self, name: &str) -> Self {
        self.set(name, None)
    }

    /// Sets the field named `name` to `value`, or null when `value` is `None`.
    pub fn with_optional_field(self, name: &str, value: Option<impl Into<FieldValue>>) -> Self {
        self.set(name, value.map(Into::into))
    }

    /// Finishes the row after checking that every non-nullable field has a value.
    ///
    /// # Errors
    ///
    /// - [`SchemaError::FieldNotFound`] if a field name does not exist in the schema.
    /// - [`SchemaError::UnexpectedNull`] if a non-nullable field or nested element receives null,
    ///   or a non-nullable field has no value.
    /// - [`SchemaError::TypeMismatch`] if a value does not match its schema field type, including
    ///   nested collections and row schemas.
    pub fn build(self) -> Result<Row, SchemaError> {
        let values = self.values?;
        for (field, value) in self.schema.fields().iter().zip(&values) {
            if value.is_none() && !field.field_type.nullable {
                return Err(SchemaError::UnexpectedNull {
                    expected: format!("{} (field '{}')", field.field_type, field.name),
                });
            }
        }
        Row::from_checked_values(self.schema, values)
    }
}

fn check_field(field: &Field, value: Option<&FieldValue>) -> Result<(), SchemaError> {
    check_nullable_value(&field.name, &field.field_type, value)
}

fn check_nullable_value(
    field_name: &str,
    field_type: &FieldType,
    value: Option<&FieldValue>,
) -> Result<(), SchemaError> {
    match value {
        Some(val) => check_value(field_name, field_type, val),
        None if field_type.nullable => Ok(()),
        None => Err(SchemaError::UnexpectedNull {
            expected: format!("{field_type} (field '{field_name}')"),
        }),
    }
}

fn check_value(
    field_name: &str,
    field_type: &FieldType,
    value: &FieldValue,
) -> Result<(), SchemaError> {
    check_type_info(
        field_name,
        &field_type.type_info,
        field_type.nullable,
        value,
    )
}

fn check_type_info(
    field_name: &str,
    type_info: &TypeInfo,
    nullable: bool,
    value: &FieldValue,
) -> Result<(), SchemaError> {
    let mismatch = || {
        let expected = if nullable {
            format!("{type_info}?")
        } else {
            type_info.to_string()
        };
        SchemaError::TypeMismatch {
            field: field_name.to_string(),
            expected,
            actual: value.type_name().to_string(),
        }
    };
    match type_info {
        TypeInfo::Atomic(atomic) => {
            if atomic_matches(*atomic, value) {
                Ok(())
            } else {
                Err(mismatch())
            }
        }
        TypeInfo::Array(element) | TypeInfo::Iterable(element) => match value {
            FieldValue::Array(items) => items
                .iter()
                .try_for_each(|item| check_nullable_value(field_name, element, item.as_ref())),
            _ => Err(mismatch()),
        },
        TypeInfo::Map(key_type, value_type) => match value {
            FieldValue::Map(entries) => entries.iter().try_for_each(|(key, val)| {
                check_value(field_name, key_type, key)?;
                check_nullable_value(field_name, value_type, val.as_ref())
            }),
            _ => Err(mismatch()),
        },
        TypeInfo::Row(schema) => match value {
            FieldValue::Row(row) if row.schema() == schema => Ok(()),
            _ => Err(mismatch()),
        },
        TypeInfo::Logical { representation, .. } => {
            check_type_info(field_name, &representation.type_info, nullable, value)
        }
    }
}

fn atomic_matches(atomic: AtomicType, value: &FieldValue) -> bool {
    match atomic {
        AtomicType::Byte => matches!(value, FieldValue::Byte(_)),
        AtomicType::Int16 => matches!(value, FieldValue::Int16(_)),
        AtomicType::Int32 => matches!(value, FieldValue::Int32(_)),
        AtomicType::Int64 => matches!(value, FieldValue::Int64(_)),
        AtomicType::Float => matches!(value, FieldValue::Float(_)),
        AtomicType::Double => matches!(value, FieldValue::Double(_)),
        AtomicType::String => matches!(value, FieldValue::String(_)),
        AtomicType::Boolean => matches!(value, FieldValue::Boolean(_)),
        AtomicType::Bytes => matches!(value, FieldValue::Bytes(_)),
    }
}

impl From<String> for FieldValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for FieldValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_string())
    }
}

impl From<i64> for FieldValue {
    fn from(v: i64) -> Self {
        Self::Int64(v)
    }
}

impl From<i32> for FieldValue {
    fn from(v: i32) -> Self {
        Self::Int32(v)
    }
}

impl From<i16> for FieldValue {
    fn from(v: i16) -> Self {
        Self::Int16(v)
    }
}

impl From<i8> for FieldValue {
    fn from(v: i8) -> Self {
        Self::Byte(v)
    }
}

impl From<f64> for FieldValue {
    fn from(v: f64) -> Self {
        Self::Double(v)
    }
}

impl From<f32> for FieldValue {
    fn from(v: f32) -> Self {
        Self::Float(v)
    }
}

impl From<bool> for FieldValue {
    fn from(v: bool) -> Self {
        Self::Boolean(v)
    }
}

impl From<Vec<u8>> for FieldValue {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}

impl From<Row> for FieldValue {
    fn from(v: Row) -> Self {
        Self::Row(v)
    }
}
