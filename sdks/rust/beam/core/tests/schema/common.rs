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

use std::fmt::Debug;
use std::sync::Arc;

use beam_core::schema::{
    FieldType, FieldValue, Schema, SchemaError, SchemaOption, TypeInfo, TypedValue,
};
use beam_model::pipeline as proto;
use prost::Message;
use proto::atomic_type_value::Value as ProtoAtomic;
use proto::field_value::FieldValue as ProtoValue;

pub(super) fn id_and_name() -> Arc<Schema> {
    Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .nullable_field("name", FieldType::string())
            .build(),
    )
}

pub(super) fn nan_option_schema() -> Arc<Schema> {
    let nan_opt = SchemaOption::new(
        "nan",
        TypedValue::new(FieldType::double(), Some(FieldValue::Double(f64::NAN))).expect("nan"),
    );
    Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .option(nan_opt)
            .build(),
    )
}

pub(super) fn iterable(element: FieldType) -> FieldType {
    FieldType::new(TypeInfo::Iterable(Box::new(element)), false)
}

pub(super) fn logical(urn: &str, repr: FieldType) -> FieldType {
    FieldType::logical(urn, Vec::new(), repr)
}

pub(super) fn type_mismatch(field: &str, expected: &str, actual: &str) -> SchemaError {
    SchemaError::TypeMismatch {
        field: field.to_string(),
        expected: expected.to_string(),
        actual: actual.to_string(),
    }
}

pub(super) fn value_mismatch(expected: &str, actual: &str) -> SchemaError {
    SchemaError::ValueTypeMismatch {
        expected: expected.to_string(),
        actual: actual.to_string(),
    }
}

pub(super) fn unexpected_null(expected: &str) -> SchemaError {
    SchemaError::UnexpectedNull {
        expected: expected.to_string(),
    }
}

#[track_caller]
pub(super) fn assert_eq_sym<T: Eq + Debug>(left: &T, right: &T) {
    assert_eq!(left, right);
    assert_eq!(right, left);
}

#[track_caller]
pub(super) fn assert_ne_sym<T: Eq + Debug>(left: &T, right: &T) {
    assert_ne!(left, right);
    assert_ne!(right, left);
}

pub(super) fn decode_option_value(
    field_type: &FieldType,
    value: Option<proto::FieldValue>,
) -> TypedValue {
    let raw = proto::Schema {
        options: vec![proto::Option {
            name: "opt".to_string(),
            r#type: Some(proto::FieldType::from(field_type)),
            value,
        }],
        ..Default::default()
    };
    let schema = Schema::from_proto_bytes(&raw.encode_to_vec()).expect("schema decodes");
    schema.options.into_iter().next().expect("option").value
}

pub(super) fn decode_proto(field_type: &FieldType, value: proto::FieldValue) -> TypedValue {
    decode_option_value(field_type, Some(value))
}

pub(super) fn proto_field_value(kind: ProtoValue) -> proto::FieldValue {
    proto::FieldValue {
        field_value: Some(kind),
    }
}

pub(super) fn proto_atomic_value(value: ProtoAtomic) -> proto::FieldValue {
    proto_field_value(ProtoValue::AtomicValue(proto::AtomicTypeValue {
        value: Some(value),
    }))
}

pub(super) fn proto_string(value: &str) -> proto::FieldValue {
    proto_atomic_value(ProtoAtomic::String(value.to_string()))
}

pub(super) fn proto_i64(value: i64) -> proto::FieldValue {
    proto_atomic_value(ProtoAtomic::Int64(value))
}

pub(super) fn proto_array_value(elements: Vec<proto::FieldValue>) -> proto::FieldValue {
    proto_field_value(ProtoValue::ArrayValue(proto::ArrayTypeValue {
        element: elements,
    }))
}

pub(super) fn proto_iterable_value(elements: Vec<proto::FieldValue>) -> proto::FieldValue {
    proto_field_value(ProtoValue::IterableValue(proto::IterableTypeValue {
        element: elements,
    }))
}

pub(super) fn proto_map_value(
    entries: Vec<(Option<proto::FieldValue>, Option<proto::FieldValue>)>,
) -> proto::FieldValue {
    proto_field_value(ProtoValue::MapValue(proto::MapTypeValue {
        entries: entries
            .into_iter()
            .map(|(key, value)| proto::MapTypeEntry { key, value })
            .collect(),
    }))
}

pub(super) fn proto_row_value(values: Vec<proto::FieldValue>) -> proto::FieldValue {
    proto_field_value(ProtoValue::RowValue(proto::Row { values }))
}

pub(super) fn proto_logical_value(inner: Option<proto::FieldValue>) -> proto::FieldValue {
    proto_field_value(ProtoValue::LogicalTypeValue(Box::new(
        proto::LogicalTypeValue {
            value: inner.map(Box::new),
        },
    )))
}
