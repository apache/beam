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

use std::collections::HashMap;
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
    /// Ordered key-value entries with nullable values (`MAP`).
    Map(Vec<MapEntry>),
    /// Nested structured [`Row`] (`ROW`).
    Row(Row),
}

impl FieldValue {
    /// Returns the short Beam type label for this value variant.
    pub(super) fn type_name(&self) -> &'static str {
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
/// underlying representation type.
#[derive(Debug, Clone)]
pub struct Row {
    schema: Arc<Schema>,
    values: Vec<Option<FieldValue>>,
}

// Checks Arc::ptr_eq before walking the schema, matching Row::get_row, RowBuilder::build,
// and TypedValue::new (including schemas with NaN options).
impl PartialEq for Row {
    fn eq(&self, other: &Self) -> bool {
        (Arc::ptr_eq(&self.schema, &other.schema) || self.schema == other.schema)
            && self.values == other.values
    }
}

impl Row {
    /// Creates a row from `schema` and `values` in schema order.
    ///
    /// Checks only that `values.len()` matches `schema.num_fields()`. Use [`RowBuilder`] to
    /// check field types and nullability.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError::ValueCountMismatch`] if `values.len()` differs from
    /// `schema.num_fields()`.
    pub fn new(schema: Arc<Schema>, values: Vec<Option<FieldValue>>) -> Result<Self, SchemaError> {
        if values.len() != schema.num_fields() {
            return Err(SchemaError::ValueCountMismatch {
                expected: schema.num_fields(),
                actual: values.len(),
            });
        }
        Ok(Self { schema, values })
    }

    /// Starts a [`RowBuilder`] for `schema`.
    pub fn builder(schema: Arc<Schema>) -> RowBuilder {
        RowBuilder::new(schema)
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
        extract: impl FnOnce(&TypeInfo, &'a FieldValue) -> Option<T>,
    ) -> Result<Option<T>, SchemaError> {
        let index = self
            .schema
            .field_index(name)
            .ok_or_else(|| SchemaError::FieldNotFound(name.to_string()))?;
        let field_type = &self.schema.fields[index].field_type;
        let underlying = underlying_type_info(field_type);
        if !matches_type(underlying) {
            return Err(SchemaError::TypeMismatch {
                field: name.to_string(),
                expected: expected.to_string(),
                actual: field_type.to_string(),
            });
        }
        match &self.values[index] {
            Some(val) => {
                extract(underlying, val)
                    .map(Some)
                    .ok_or_else(|| SchemaError::TypeMismatch {
                        field: name.to_string(),
                        expected: underlying.to_string(),
                        actual: val.type_name().to_string(),
                    })
            }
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
            |_, v| match v {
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
            |t, v| match (t, v) {
                (TypeInfo::Atomic(AtomicType::Int64), FieldValue::Int64(n)) => Some(*n),
                (TypeInfo::Atomic(AtomicType::Int32), FieldValue::Int32(n)) => Some(i64::from(*n)),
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
            |_, v| match v {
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
            |_, v| match v {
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
            |_, v| match v {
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
            |t, v| match (t, v) {
                (TypeInfo::Atomic(AtomicType::Double), FieldValue::Double(n)) => Some(*n),
                (TypeInfo::Atomic(AtomicType::Float), FieldValue::Float(n)) => Some(f64::from(*n)),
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
            |_, v| match v {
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
            |_, v| match v {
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
            |_, v| match v {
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
            |t, v| match (t, v) {
                (TypeInfo::Row(schema), FieldValue::Row(r))
                    if Arc::ptr_eq(r.schema(), schema) || r.schema() == schema =>
                {
                    Some(r)
                }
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
            |_, v| match v {
                FieldValue::Array(items) => Some(items.as_slice()),
                _ => None,
            },
        )
    }

    /// Reads the entries of a `MAP` field value in row order.
    pub fn get_map(&self, name: &str) -> Result<Option<&[MapEntry]>, SchemaError> {
        self.get_typed(
            name,
            "MAP",
            |t| matches!(t, TypeInfo::Map(_, _)),
            |_, v| match v {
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

/// Builds a [`Row`] from values in schema order, or from values by field name.
///
/// Use one form for each row: [`build`](Self::build) rejects a builder that mixes them. An
/// empty builder builds in positional mode.
#[derive(Debug)]
pub struct RowBuilder {
    schema: Arc<Schema>,
    values: BuilderValues,
}

/// The values that a [`RowBuilder`] collects.
#[derive(Debug)]
enum BuilderValues {
    /// Values in schema order. A new builder starts empty in this state.
    Positional(Vec<Option<FieldValue>>),
    Named(HashMap<String, Option<FieldValue>>),
    /// The builder got both positional and named values.
    Mixed,
}

impl RowBuilder {
    /// Creates an empty row builder for `schema`.
    pub fn new(schema: Arc<Schema>) -> Self {
        Self {
            schema,
            values: BuilderValues::Positional(Vec::new()),
        }
    }

    fn push(mut self, value: Option<FieldValue>) -> Self {
        self.values = match self.values {
            BuilderValues::Positional(mut values) => {
                values.push(value);
                BuilderValues::Positional(values)
            }
            BuilderValues::Named(_) | BuilderValues::Mixed => BuilderValues::Mixed,
        };
        self
    }

    /// Appends a field value. Positional values follow the schema order.
    pub fn with_value(self, value: impl Into<FieldValue>) -> Self {
        self.push(Some(value.into()))
    }

    /// Appends a null field value.
    pub fn with_null(self) -> Self {
        self.push(None)
    }

    /// Sets a field by name. A field with no named value is null.
    pub fn with_named(
        mut self,
        name: impl Into<String>,
        value: Option<impl Into<FieldValue>>,
    ) -> Self {
        let mut named = match self.values {
            BuilderValues::Positional(values) if values.is_empty() => HashMap::new(),
            BuilderValues::Named(named) => named,
            BuilderValues::Positional(_) | BuilderValues::Mixed => {
                self.values = BuilderValues::Mixed;
                return self;
            }
        };
        named.insert(name.into(), value.map(Into::into));
        self.values = BuilderValues::Named(named);
        self
    }

    /// Builds the row after checking field count, names, nullability, and value types.
    ///
    /// # Errors
    ///
    /// - [`SchemaError::MixedRowBuilder`] if the builder mixes positional and named setters.
    /// - [`SchemaError::FieldNotFound`] if a named value does not exist in the schema.
    /// - [`SchemaError::ValueCountMismatch`] if the positional count differs from the schema.
    /// - [`SchemaError::UnexpectedNull`] if a non-nullable field or nested element holds null,
    ///   or a non-nullable field has no named value.
    /// - [`SchemaError::TypeMismatch`] if a value does not match its schema field type,
    ///   including nested collections and rows.
    pub fn build(self) -> Result<Row, SchemaError> {
        let Self { schema, values } = self;
        match values {
            BuilderValues::Positional(values) => {
                if values.len() != schema.num_fields() {
                    return Err(SchemaError::ValueCountMismatch {
                        expected: schema.num_fields(),
                        actual: values.len(),
                    });
                }
                for (field, value) in schema.fields.iter().zip(&values) {
                    check_field(field, value.as_ref())?;
                }
                Row::new(schema, values)
            }
            BuilderValues::Named(named) => {
                let values = named_values(&schema, named)?;
                Row::new(schema, values)
            }
            BuilderValues::Mixed => Err(SchemaError::MixedRowBuilder),
        }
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
        Some(value) => check_value(field_name, field_type, value),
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
    let mismatch = || SchemaError::TypeMismatch {
        field: field_name.to_string(),
        expected: field_type.to_string(),
        actual: value.type_name().to_string(),
    };
    match &field_type.type_info {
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
            FieldValue::Row(row) if Arc::ptr_eq(row.schema(), schema) || row.schema() == schema => {
                schema
                    .fields
                    .iter()
                    .zip(row.values())
                    .try_for_each(|(field, val)| check_field(field, val.as_ref()))
            }
            _ => Err(mismatch()),
        },
        TypeInfo::Logical { representation, .. } => check_value(field_name, representation, value),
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

/// Orders named values by schema fields, rejecting unknown names first.
fn named_values(
    schema: &Schema,
    mut named: HashMap<String, Option<FieldValue>>,
) -> Result<Vec<Option<FieldValue>>, SchemaError> {
    // Check unknown names before missing fields so typos report FieldNotFound deterministically.
    if let Some(unknown) = named
        .keys()
        .filter(|name| schema.field_index(name).is_none())
        .min()
    {
        return Err(SchemaError::FieldNotFound(unknown.clone()));
    }
    schema
        .fields
        .iter()
        .map(|field| {
            let value = named.remove(&field.name).flatten();
            check_field(field, value.as_ref())?;
            Ok(value)
        })
        .collect()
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
