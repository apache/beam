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

use std::sync::Arc;

use beam_core::schema::{FieldType, Schema, TypedValue};
use beam_model::pipeline as proto;
use prost::Message;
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

pub(super) fn decode_option_value(
    field_type: proto::FieldType,
    value: Option<proto::FieldValue>,
) -> TypedValue {
    let raw = proto::Schema {
        options: vec![proto::Option {
            name: "opt".to_string(),
            r#type: Some(field_type),
            value,
        }],
        ..Default::default()
    };
    let schema = Schema::from_proto_bytes(&raw.encode_to_vec()).expect("schema decodes");
    schema.options.into_iter().next().expect("option").value
}

pub(super) fn proto_atomic_type(atomic: proto::AtomicType, nullable: bool) -> proto::FieldType {
    proto::FieldType {
        nullable,
        type_info: Some(ProtoTypeInfo::AtomicType(atomic as i32)),
    }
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

pub(super) fn proto_array_type(element_type: proto::FieldType) -> proto::FieldType {
    proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::ArrayType(Box::new(proto::ArrayType {
            element_type: Some(Box::new(element_type)),
        }))),
    }
}

pub(super) fn proto_iterable_type(element_type: proto::FieldType) -> proto::FieldType {
    proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::IterableType(Box::new(proto::IterableType {
            element_type: Some(Box::new(element_type)),
        }))),
    }
}

pub(super) fn proto_map_type(
    key_type: proto::FieldType,
    value_type: proto::FieldType,
) -> proto::FieldType {
    proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::MapType(Box::new(proto::MapType {
            key_type: Some(Box::new(key_type)),
            value_type: Some(Box::new(value_type)),
        }))),
    }
}

pub(super) fn proto_logical_type(
    urn: &str,
    outer_nullable: bool,
    representation: proto::FieldType,
) -> proto::FieldType {
    proto::FieldType {
        nullable: outer_nullable,
        type_info: Some(ProtoTypeInfo::LogicalType(Box::new(proto::LogicalType {
            urn: urn.to_string(),
            representation: Some(Box::new(representation)),
            ..Default::default()
        }))),
    }
}

pub(super) fn proto_logical_value(inner: Option<proto::FieldValue>) -> proto::FieldValue {
    proto_field_value(ProtoValue::LogicalTypeValue(Box::new(
        proto::LogicalTypeValue {
            value: inner.map(Box::new),
        },
    )))
}
