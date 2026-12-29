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

use beam_core::schema::{FieldType, Schema, SchemaError};
use beam_model::pipeline as proto;
use proto::atomic_type_value::Value as ProtoAtomic;
use proto::field_type::TypeInfo as ProtoTypeInfo;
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
    let raw = proto::Schema {
        fields: vec![proto::Field {
            name: "id".to_string(),
            r#type: Some(proto::FieldType {
                nullable: false,
                type_info: Some(ProtoTypeInfo::AtomicType(proto::AtomicType::Int64 as i32)),
            }),
            ..Default::default()
        }],
        options: vec![proto::Option {
            name: "nan".to_string(),
            r#type: Some(proto::FieldType {
                nullable: false,
                type_info: Some(ProtoTypeInfo::AtomicType(proto::AtomicType::Double as i32)),
            }),
            value: Some(proto::FieldValue {
                field_value: Some(ProtoValue::AtomicValue(proto::AtomicTypeValue {
                    value: Some(ProtoAtomic::Double(f64::NAN)),
                })),
            }),
        }],
        ..Default::default()
    };
    Arc::new(Schema::try_from(raw).expect("nan option schema converts"))
}

pub(super) fn type_mismatch(field: &str, expected: &str, actual: &str) -> SchemaError {
    SchemaError::TypeMismatch {
        field: field.to_string(),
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
pub(super) fn assert_eq_sym<T: PartialEq + Debug>(left: &T, right: &T) {
    assert_eq!(left, right);
    assert_eq!(right, left);
}

#[track_caller]
pub(super) fn assert_ne_sym<T: PartialEq + Debug>(left: &T, right: &T) {
    assert_ne!(left, right);
    assert_ne!(right, left);
}
