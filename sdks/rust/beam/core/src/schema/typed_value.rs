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

//! Conversion between the [`FieldValue`] of a [`TypedValue`] and its proto form.

use std::sync::Arc;

use beam_model::pipeline as proto;
use proto::atomic_type_value::Value as Atomic;
use proto::field_value::FieldValue as Proto;

use super::error::SchemaError;
use super::proto::proto_atomic_eq;
use super::row::{FieldValue, Row};
use super::types::{AtomicType, FieldType, TypeInfo, TypedValue};

// Treats None, empty proto::FieldValue, and nullable logical null wrappers as equal nulls, and
// treats all NaN floats as equal. Keeps the original proto value intact for lossless round-trips.
impl PartialEq for TypedValue {
    fn eq(&self, other: &Self) -> bool {
        self.field_type == other.field_type
            && proto_opt_field_value_eq(
                Some(&self.field_type),
                self.value.as_ref(),
                other.value.as_ref(),
            )
    }
}

impl Eq for TypedValue {}

/// Returns true when `proto_value` decodes as `Ok(None)` for `field_type`.
fn is_proto_null_for_type(field_type: &FieldType, proto_value: Option<&proto::FieldValue>) -> bool {
    if !field_type.nullable {
        return false;
    }
    match proto_value.and_then(|v| v.field_value.as_ref()) {
        None => true,
        Some(Proto::LogicalTypeValue(logical)) => match &field_type.type_info {
            TypeInfo::Logical { representation, .. } => {
                is_proto_null_for_type(representation, logical.value.as_deref())
            }
            TypeInfo::Atomic(_)
            | TypeInfo::Array(_)
            | TypeInfo::Iterable(_)
            | TypeInfo::Map(_, _)
            | TypeInfo::Row(_) => false,
        },
        Some(
            Proto::AtomicValue(_)
            | Proto::ArrayValue(_)
            | Proto::IterableValue(_)
            | Proto::MapValue(_)
            | Proto::RowValue(_),
        ) => false,
    }
}

fn proto_opt_field_value_eq(
    field_type: Option<&FieldType>,
    left: Option<&proto::FieldValue>,
    right: Option<&proto::FieldValue>,
) -> bool {
    if let Some(ft) = field_type
        && is_proto_null_for_type(ft, left)
        && is_proto_null_for_type(ft, right)
    {
        return true;
    }
    proto_raw_opt_field_value_eq(field_type.map(|ft| &ft.type_info), left, right)
}

fn proto_raw_opt_field_value_eq(
    type_info: Option<&TypeInfo>,
    left: Option<&proto::FieldValue>,
    right: Option<&proto::FieldValue>,
) -> bool {
    match (
        left.and_then(|v| v.field_value.as_ref()),
        right.and_then(|v| v.field_value.as_ref()),
    ) {
        (None, None) => true,
        (Some(l), Some(r)) => proto_kind_eq(type_info, l, r),
        (Some(_), None) | (None, Some(_)) => false,
    }
}

fn proto_slice_eq(
    element_type: Option<&FieldType>,
    left: &[proto::FieldValue],
    right: &[proto::FieldValue],
) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(l, r)| proto_opt_field_value_eq(element_type, Some(l), Some(r)))
}

fn proto_kind_eq(type_info: Option<&TypeInfo>, left: &Proto, right: &Proto) -> bool {
    match (left, right) {
        (Proto::AtomicValue(l), Proto::AtomicValue(r)) => proto_atomic_eq(l, r),
        (Proto::ArrayValue(l), Proto::ArrayValue(r)) => {
            let elem = match type_info {
                Some(TypeInfo::Array(elem)) => Some(elem.as_ref()),
                _ => None,
            };
            proto_slice_eq(elem, &l.element, &r.element)
        }
        (Proto::IterableValue(l), Proto::IterableValue(r)) => {
            let elem = match type_info {
                Some(TypeInfo::Iterable(elem)) => Some(elem.as_ref()),
                _ => None,
            };
            proto_slice_eq(elem, &l.element, &r.element)
        }
        (Proto::MapValue(l), Proto::MapValue(r)) => {
            let (key_type, value_type) = match type_info {
                Some(TypeInfo::Map(k, v)) => (Some(&k.type_info), Some(v.as_ref())),
                _ => (None, None),
            };
            l.entries.len() == r.entries.len()
                && l.entries.iter().zip(&r.entries).all(|(le, re)| {
                    proto_raw_opt_field_value_eq(key_type, le.key.as_ref(), re.key.as_ref())
                        && proto_opt_field_value_eq(
                            value_type,
                            le.value.as_ref(),
                            re.value.as_ref(),
                        )
                })
        }
        (Proto::RowValue(l), Proto::RowValue(r)) => {
            if l.values.len() != r.values.len() {
                return false;
            }
            match type_info {
                Some(TypeInfo::Row(schema)) if schema.fields.len() == l.values.len() => schema
                    .fields
                    .iter()
                    .zip(l.values.iter().zip(&r.values))
                    .all(|(field, (lv, rv))| {
                        proto_opt_field_value_eq(Some(&field.field_type), Some(lv), Some(rv))
                    }),
                _ => proto_slice_eq(None, &l.values, &r.values),
            }
        }
        (Proto::LogicalTypeValue(l), Proto::LogicalTypeValue(r)) => {
            let repr = match type_info {
                Some(TypeInfo::Logical { representation, .. }) => Some(representation.as_ref()),
                _ => None,
            };
            proto_opt_field_value_eq(repr, l.value.as_deref(), r.value.as_deref())
        }
        (
            Proto::AtomicValue(_)
            | Proto::ArrayValue(_)
            | Proto::IterableValue(_)
            | Proto::MapValue(_)
            | Proto::RowValue(_)
            | Proto::LogicalTypeValue(_),
            _,
        ) => false,
    }
}

impl TypedValue {
    /// Creates a typed value by encoding `value` into proto form for `field_type`.
    ///
    /// For a logical type, pass the value of its representation type.
    ///
    /// # Errors
    ///
    /// - [`SchemaError::UnexpectedNull`] if a non-nullable type or nested element receives null.
    /// - [`SchemaError::ValueTypeMismatch`] if `value` does not match `field_type`, including
    ///   nested arrays, iterables, maps, and rows.
    pub fn new(field_type: FieldType, value: Option<FieldValue>) -> Result<Self, SchemaError> {
        let proto_value = match value {
            Some(v) => Some(value_to_proto(&field_type, v)?),
            None if field_type.nullable => None,
            None => {
                return Err(SchemaError::UnexpectedNull {
                    expected: field_type.to_string(),
                });
            }
        };
        Ok(Self {
            field_type,
            value: proto_value,
        })
    }

    /// Decodes the stored proto value as a [`FieldValue`], or `None` if null.
    ///
    /// # Errors
    ///
    /// - [`SchemaError::UnexpectedNull`] if a non-nullable type or nested element is null.
    /// - [`SchemaError::ValueTypeMismatch`] if the proto variant does not match `field_type`.
    /// - [`SchemaError::ValueCountMismatch`] if a proto row has the wrong number of values.
    /// - [`SchemaError::NullMapKey`] if a proto map entry has a null or missing key.
    /// - [`SchemaError::ValueOutOfRange`] if a `BYTE` or `INT16` value overflows its Rust type.
    pub fn value(&self) -> Result<Option<FieldValue>, SchemaError> {
        value_from_proto(&self.field_type, self.value.as_ref())
    }
}

/// Converts a nullable value of `field_type`. An empty proto value is null.
fn nullable_value_to_proto(
    field_type: &FieldType,
    value: Option<FieldValue>,
) -> Result<proto::FieldValue, SchemaError> {
    match value {
        Some(value) => value_to_proto(field_type, value),
        None if field_type.nullable => Ok(proto::FieldValue::default()),
        None => Err(SchemaError::UnexpectedNull {
            expected: field_type.to_string(),
        }),
    }
}

fn mismatch_with_nullability(type_info: &TypeInfo, nullable: bool, actual: &str) -> SchemaError {
    let expected = if nullable {
        format!("{type_info}?")
    } else {
        type_info.to_string()
    };
    SchemaError::ValueTypeMismatch {
        expected,
        actual: actual.to_string(),
    }
}

fn mismatch(field_type: &FieldType, actual: &str) -> SchemaError {
    mismatch_with_nullability(&field_type.type_info, field_type.nullable, actual)
}

fn atomic_value_type_name(value: &Atomic) -> &'static str {
    match value {
        Atomic::Byte(_) => "BYTE",
        Atomic::Int16(_) => "INT16",
        Atomic::Int32(_) => "INT32",
        Atomic::Int64(_) => "INT64",
        Atomic::Float(_) => "FLOAT",
        Atomic::Double(_) => "DOUBLE",
        Atomic::String(_) => "STRING",
        Atomic::Boolean(_) => "BOOLEAN",
        Atomic::Bytes(_) => "BYTES",
    }
}

fn proto_value_type_name(value: &Proto) -> &'static str {
    match value {
        Proto::AtomicValue(proto::AtomicTypeValue { value: Some(v) }) => atomic_value_type_name(v),
        Proto::AtomicValue(proto::AtomicTypeValue { value: None }) => "EMPTY_ATOMIC",
        Proto::ArrayValue(_) => "ARRAY",
        Proto::IterableValue(_) => "ITERABLE",
        Proto::MapValue(_) => "MAP",
        Proto::RowValue(_) => "ROW",
        Proto::LogicalTypeValue(_) => "LOGICAL",
    }
}

/// Encodes `value` using `field_type` to choose between array, iterable, and logical proto forms.
fn value_to_proto(
    field_type: &FieldType,
    value: FieldValue,
) -> Result<proto::FieldValue, SchemaError> {
    value_to_proto_with_type_info(&field_type.type_info, field_type.nullable, value)
}

fn value_to_proto_with_type_info(
    type_info: &TypeInfo,
    nullable: bool,
    value: FieldValue,
) -> Result<proto::FieldValue, SchemaError> {
    let elements = |element: &FieldType, items: Vec<Option<FieldValue>>| {
        items
            .into_iter()
            .map(|item| nullable_value_to_proto(element, item))
            .collect::<Result<Vec<_>, _>>()
    };
    let mismatch = |actual: &str| mismatch_with_nullability(type_info, nullable, actual);
    let field_value = match type_info {
        TypeInfo::Atomic(atomic) => Proto::AtomicValue(proto::AtomicTypeValue {
            value: Some(atomic_to_proto(*atomic, value).map_err(|v| mismatch(v.type_name()))?),
        }),
        TypeInfo::Array(element) => match value {
            FieldValue::Array(items) => Proto::ArrayValue(proto::ArrayTypeValue {
                element: elements(element, items)?,
            }),
            other => return Err(mismatch(other.type_name())),
        },
        TypeInfo::Iterable(element) => match value {
            FieldValue::Array(items) => Proto::IterableValue(proto::IterableTypeValue {
                element: elements(element, items)?,
            }),
            other => return Err(mismatch(other.type_name())),
        },
        TypeInfo::Map(key_type, value_type) => match value {
            FieldValue::Map(entries) => Proto::MapValue(proto::MapTypeValue {
                entries: entries
                    .into_iter()
                    .map(|(key, value)| {
                        Ok(proto::MapTypeEntry {
                            key: Some(value_to_proto(key_type, key)?),
                            value: Some(nullable_value_to_proto(value_type, value)?),
                        })
                    })
                    .collect::<Result<_, SchemaError>>()?,
            }),
            other => return Err(mismatch(other.type_name())),
        },
        TypeInfo::Row(schema) => match value {
            FieldValue::Row(row) if row.schema() == schema => Proto::RowValue(proto::Row {
                values: schema
                    .fields
                    .iter()
                    .zip(row.into_values())
                    .map(|(field, value)| nullable_value_to_proto(&field.field_type, value))
                    .collect::<Result<_, _>>()?,
            }),
            other => return Err(mismatch(other.type_name())),
        },
        TypeInfo::Logical { representation, .. } => {
            Proto::LogicalTypeValue(Box::new(proto::LogicalTypeValue {
                value: Some(Box::new(value_to_proto_with_type_info(
                    &representation.type_info,
                    nullable,
                    value,
                )?)),
            }))
        }
    };
    Ok(proto::FieldValue {
        field_value: Some(field_value),
    })
}

/// Returns `Err(value)` if `value` does not match `atomic`.
fn atomic_to_proto(atomic: AtomicType, value: FieldValue) -> Result<Atomic, FieldValue> {
    match atomic {
        AtomicType::Byte => match value {
            FieldValue::Byte(v) => Ok(Atomic::Byte(i32::from(v))),
            other => Err(other),
        },
        AtomicType::Int16 => match value {
            FieldValue::Int16(v) => Ok(Atomic::Int16(i32::from(v))),
            other => Err(other),
        },
        AtomicType::Int32 => match value {
            FieldValue::Int32(v) => Ok(Atomic::Int32(v)),
            other => Err(other),
        },
        AtomicType::Int64 => match value {
            FieldValue::Int64(v) => Ok(Atomic::Int64(v)),
            other => Err(other),
        },
        AtomicType::Float => match value {
            FieldValue::Float(v) => Ok(Atomic::Float(v)),
            other => Err(other),
        },
        AtomicType::Double => match value {
            FieldValue::Double(v) => Ok(Atomic::Double(v)),
            other => Err(other),
        },
        AtomicType::String => match value {
            FieldValue::String(v) => Ok(Atomic::String(v)),
            other => Err(other),
        },
        AtomicType::Boolean => match value {
            FieldValue::Boolean(v) => Ok(Atomic::Boolean(v)),
            other => Err(other),
        },
        AtomicType::Bytes => match value {
            FieldValue::Bytes(v) => Ok(Atomic::Bytes(v)),
            other => Err(other),
        },
    }
}

/// Converts a proto value of `field_type`. `None` or an empty proto value is null.
fn value_from_proto(
    field_type: &FieldType,
    proto_value: Option<&proto::FieldValue>,
) -> Result<Option<FieldValue>, SchemaError> {
    let elements = |element: &FieldType, items: &[proto::FieldValue]| {
        items
            .iter()
            .map(|item| value_from_proto(element, Some(item)))
            .collect::<Result<Vec<_>, _>>()
            .map(FieldValue::Array)
    };
    let Some(proto_kind) = proto_value.and_then(|v| v.field_value.as_ref()) else {
        return field_type
            .nullable
            .then_some(None)
            .ok_or_else(|| SchemaError::UnexpectedNull {
                expected: field_type.to_string(),
            });
    };
    let decoded = match &field_type.type_info {
        TypeInfo::Atomic(atomic) => match proto_kind {
            Proto::AtomicValue(proto::AtomicTypeValue { value: Some(v) }) => {
                atomic_from_proto(*atomic, v)
                    .ok_or_else(|| mismatch(field_type, atomic_value_type_name(v)))??
            }
            other => return Err(mismatch(field_type, proto_value_type_name(other))),
        },
        TypeInfo::Array(element) => match proto_kind {
            Proto::ArrayValue(array) => elements(element, &array.element)?,
            other => return Err(mismatch(field_type, proto_value_type_name(other))),
        },
        TypeInfo::Iterable(element) => match proto_kind {
            Proto::IterableValue(iterable) => elements(element, &iterable.element)?,
            other => return Err(mismatch(field_type, proto_value_type_name(other))),
        },
        TypeInfo::Map(key_type, value_type) => match proto_kind {
            Proto::MapValue(map) => FieldValue::Map(
                map.entries
                    .iter()
                    .map(|entry| {
                        let key = map_key_from_proto(key_type, entry.key.as_ref())?;
                        let value = value_from_proto(value_type, entry.value.as_ref())?;
                        Ok((key, value))
                    })
                    .collect::<Result<_, SchemaError>>()?,
            ),
            other => return Err(mismatch(field_type, proto_value_type_name(other))),
        },
        TypeInfo::Row(schema) => match proto_kind {
            Proto::RowValue(row) => {
                if row.values.len() != schema.fields.len() {
                    return Err(SchemaError::ValueCountMismatch {
                        expected: schema.fields.len(),
                        actual: row.values.len(),
                    });
                }
                let values = schema
                    .fields
                    .iter()
                    .zip(&row.values)
                    .map(|(field, value)| value_from_proto(&field.field_type, Some(value)))
                    .collect::<Result<Vec<_>, _>>()?;
                FieldValue::Row(Row::from_checked_values(Arc::clone(schema), values)?)
            }
            other => return Err(mismatch(field_type, proto_value_type_name(other))),
        },
        TypeInfo::Logical { representation, .. } => match proto_kind {
            Proto::LogicalTypeValue(logical) => {
                match value_from_proto(representation, logical.value.as_deref())? {
                    Some(value) => value,
                    None if field_type.nullable => return Ok(None),
                    None => {
                        return Err(SchemaError::UnexpectedNull {
                            expected: field_type.to_string(),
                        });
                    }
                }
            }
            other => return Err(mismatch(field_type, proto_value_type_name(other))),
        },
    };
    Ok(Some(decoded))
}

/// Decodes a map key, reporting `NullMapKey` for absent, empty, or null outer logical keys.
fn map_key_from_proto(
    key_type: &FieldType,
    proto_key: Option<&proto::FieldValue>,
) -> Result<FieldValue, SchemaError> {
    let Some(proto_kind) = proto_key.and_then(|v| v.field_value.as_ref()) else {
        return Err(SchemaError::NullMapKey);
    };
    match &key_type.type_info {
        TypeInfo::Logical { representation, .. } => match proto_kind {
            Proto::LogicalTypeValue(logical) => {
                value_from_proto(representation, logical.value.as_deref())?
                    .ok_or(SchemaError::NullMapKey)
            }
            other => Err(mismatch(key_type, proto_value_type_name(other))),
        },
        TypeInfo::Atomic(_)
        | TypeInfo::Array(_)
        | TypeInfo::Iterable(_)
        | TypeInfo::Map(_, _)
        | TypeInfo::Row(_) => value_from_proto(key_type, proto_key)?.ok_or(SchemaError::NullMapKey),
    }
}

/// Returns `None` if `value` is not a value of `atomic`, and an error if it is out of range.
fn atomic_from_proto(
    atomic: AtomicType,
    value: &Atomic,
) -> Option<Result<FieldValue, SchemaError>> {
    let narrow = |v: i32, convert: fn(i32) -> Option<FieldValue>| {
        convert(v).ok_or_else(|| SchemaError::ValueOutOfRange {
            value: v.to_string(),
            target: atomic.to_string(),
        })
    };
    Some(match atomic {
        AtomicType::Byte => match value {
            Atomic::Byte(v) => narrow(*v, |v| i8::try_from(v).ok().map(FieldValue::Byte)),
            _ => return None,
        },
        AtomicType::Int16 => match value {
            Atomic::Int16(v) => narrow(*v, |v| i16::try_from(v).ok().map(FieldValue::Int16)),
            _ => return None,
        },
        AtomicType::Int32 => match value {
            Atomic::Int32(v) => Ok(FieldValue::Int32(*v)),
            _ => return None,
        },
        AtomicType::Int64 => match value {
            Atomic::Int64(v) => Ok(FieldValue::Int64(*v)),
            _ => return None,
        },
        AtomicType::Float => match value {
            Atomic::Float(v) => Ok(FieldValue::Float(*v)),
            _ => return None,
        },
        AtomicType::Double => match value {
            Atomic::Double(v) => Ok(FieldValue::Double(*v)),
            _ => return None,
        },
        AtomicType::String => match value {
            Atomic::String(v) => Ok(FieldValue::String(v.clone())),
            _ => return None,
        },
        AtomicType::Boolean => match value {
            Atomic::Boolean(v) => Ok(FieldValue::Boolean(*v)),
            _ => return None,
        },
        AtomicType::Bytes => match value {
            Atomic::Bytes(v) => Ok(FieldValue::Bytes(v.clone())),
            _ => return None,
        },
    })
}
