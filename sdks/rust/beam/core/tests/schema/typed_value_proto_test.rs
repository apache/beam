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

use beam_core::schema::{
    AtomicType, Field, FieldType, FieldValue, Schema, SchemaError, SchemaOption, TypeInfo,
    TypedValue,
};
use beam_model::pipeline as proto;
use proto::atomic_type_value::Value as ProtoAtomic;
use proto::field_type::TypeInfo as ProtoTypeInfo;
use proto::field_value::FieldValue as ProtoValue;

use super::common::{
    decode_option_value, proto_array_type, proto_atomic_type, proto_atomic_value,
    proto_field_value, proto_iterable_type, proto_logical_type, proto_logical_value,
    proto_map_type,
};

#[test]
fn typed_value_map_rejects_missing_and_empty_proto_keys_as_null_map_key() {
    let map_proto_type = proto_map_type(
        proto_atomic_type(proto::AtomicType::String, false),
        proto_atomic_type(proto::AtomicType::Int64, true),
    );
    let map_with_key = |key: Option<proto::FieldValue>| {
        Some(proto_field_value(ProtoValue::MapValue(
            proto::MapTypeValue {
                entries: vec![proto::MapTypeEntry {
                    key,
                    value: Some(proto_atomic_value(ProtoAtomic::Int64(1))),
                }],
            },
        )))
    };

    let absent_key = decode_option_value(map_proto_type.clone(), map_with_key(None));
    assert_eq!(absent_key.value(), Err(SchemaError::NullMapKey));

    let empty_key = decode_option_value(
        map_proto_type,
        map_with_key(Some(proto::FieldValue { field_value: None })),
    );
    assert_eq!(empty_key.value(), Err(SchemaError::NullMapKey));

    let nullable_logical_key_map = proto_map_type(
        proto_logical_type(
            "beam:logical_type:key:v1",
            true,
            proto_atomic_type(proto::AtomicType::String, true),
        ),
        proto_atomic_type(proto::AtomicType::Int64, true),
    );
    let null_logical_key = decode_option_value(
        nullable_logical_key_map,
        map_with_key(Some(proto_logical_value(None))),
    );
    assert_eq!(null_logical_key.value(), Err(SchemaError::NullMapKey));
}

#[test]
fn typed_value_map_handles_nullable_and_rejects_non_nullable_absent_proto_value() {
    let map_entry = Some(proto_field_value(ProtoValue::MapValue(
        proto::MapTypeValue {
            entries: vec![proto::MapTypeEntry {
                key: Some(proto_atomic_value(ProtoAtomic::String("k".to_string()))),
                value: None,
            }],
        },
    )));
    let nullable_map = decode_option_value(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            proto_atomic_type(proto::AtomicType::Int64, true),
        ),
        map_entry.clone(),
    );
    assert_eq!(
        nullable_map.value(),
        Ok(Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])))
    );

    let non_nullable_map = decode_option_value(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            proto_atomic_type(proto::AtomicType::Int64, false),
        ),
        map_entry,
    );
    assert_eq!(
        non_nullable_map.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );
}

#[test]
fn typed_value_rejects_null_inside_non_nullable_proto_array_and_iterable() {
    let proto_arr_null = decode_option_value(
        proto_array_type(proto_atomic_type(proto::AtomicType::Int32, false)),
        Some(proto_field_value(ProtoValue::ArrayValue(
            proto::ArrayTypeValue {
                element: vec![proto::FieldValue::default()],
            },
        ))),
    );
    assert_eq!(
        proto_arr_null.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32".to_string(),
        })
    );

    let proto_iter_null = decode_option_value(
        proto_iterable_type(proto_atomic_type(proto::AtomicType::Int32, false)),
        Some(proto_field_value(ProtoValue::IterableValue(
            proto::IterableTypeValue {
                element: vec![proto::FieldValue::default()],
            },
        ))),
    );
    assert_eq!(
        proto_iter_null.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32".to_string(),
        })
    );
}

#[test]
fn typed_value_rejects_proto_row_value_count_mismatch() {
    let proto_row_type = proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::RowType(proto::RowType {
            schema: Some(proto::Schema {
                fields: vec![proto::Field {
                    name: "a".to_string(),
                    r#type: Some(proto_atomic_type(proto::AtomicType::Int64, false)),
                    ..Default::default()
                }],
                ..Default::default()
            }),
        })),
    };
    let bad_count = decode_option_value(
        proto_row_type,
        Some(proto_field_value(ProtoValue::RowValue(proto::Row {
            values: vec![
                proto_atomic_value(ProtoAtomic::Int64(1)),
                proto_atomic_value(ProtoAtomic::Int64(2)),
            ],
        }))),
    );
    assert_eq!(
        bad_count.value(),
        Err(SchemaError::ValueCountMismatch {
            expected: 1,
            actual: 2,
        })
    );
}

#[test]
fn typed_value_logical_enforces_outer_and_representation_nullability() {
    let make_logical_proto = |outer_nullable: bool, inner_value: Option<proto::FieldValue>| {
        let ft = proto_logical_type(
            "beam:logical_type:custom:v1",
            outer_nullable,
            proto_atomic_type(proto::AtomicType::String, true),
        );
        decode_option_value(ft, Some(proto_logical_value(inner_value)))
    };

    let non_nullable_missing = make_logical_proto(false, None);
    assert_eq!(
        non_nullable_missing.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "LOGICAL<beam:logical_type:custom:v1>".to_string(),
        })
    );

    let non_nullable_empty = make_logical_proto(false, Some(proto::FieldValue::default()));
    assert_eq!(
        non_nullable_empty.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "LOGICAL<beam:logical_type:custom:v1>".to_string(),
        })
    );

    let nullable_empty = make_logical_proto(true, Some(proto::FieldValue::default()));
    assert_eq!(nullable_empty.value(), Ok(None));

    // Standard Beam layout: nullable outer logical type with non-nullable representation.
    let outer_nullable = FieldType::logical(
        "beam:logical_type:fixed_char:v1",
        Vec::new(),
        FieldType::string(),
    )
    .with_nullable(true);
    let rust_null = TypedValue::new(outer_nullable, None).expect("outer nullable accepts None");
    assert_eq!(rust_null.value(), Ok(None));

    let proto_ft = proto_logical_type(
        "beam:logical_type:fixed_char:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, false),
    );
    let missing_repr = decode_option_value(proto_ft.clone(), Some(proto_logical_value(None)));
    assert_eq!(
        missing_repr.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "STRING".to_string(),
        })
    );
    let empty_repr = decode_option_value(
        proto_ft.clone(),
        Some(proto_logical_value(Some(proto::FieldValue::default()))),
    );
    assert_eq!(
        empty_repr.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "STRING".to_string(),
        })
    );

    let wrong_variant = decode_option_value(
        proto_ft,
        Some(proto_atomic_value(ProtoAtomic::String("raw".to_string()))),
    );
    assert_eq!(
        wrong_variant.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "LOGICAL<beam:logical_type:fixed_char:v1>?".to_string(),
            actual: "STRING".to_string(),
        })
    );
}

#[test]
fn typed_value_rejects_out_of_range_byte_and_int16_from_proto() {
    let byte_type = proto_atomic_type(proto::AtomicType::Byte, false);
    for invalid in [-129, 128] {
        let tv = decode_option_value(
            byte_type.clone(),
            Some(proto_atomic_value(ProtoAtomic::Byte(invalid))),
        );
        assert_eq!(
            tv.value(),
            Err(SchemaError::ValueOutOfRange {
                value: invalid.to_string(),
                target: "BYTE".to_string(),
            })
        );
    }

    let int16_type = proto_atomic_type(proto::AtomicType::Int16, false);
    for invalid in [-32_769, 32_768] {
        let tv = decode_option_value(
            int16_type.clone(),
            Some(proto_atomic_value(ProtoAtomic::Int16(invalid))),
        );
        assert_eq!(
            tv.value(),
            Err(SchemaError::ValueOutOfRange {
                value: invalid.to_string(),
                target: "INT16".to_string(),
            })
        );
    }
}

#[test]
fn typed_value_rejects_empty_atomic_proto_value() {
    let tv = decode_option_value(
        proto_atomic_type(proto::AtomicType::Int64, false),
        Some(proto_field_value(ProtoValue::AtomicValue(
            proto::AtomicTypeValue { value: None },
        ))),
    );
    assert_eq!(
        tv.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT64".to_string(),
            actual: "EMPTY_ATOMIC".to_string(),
        })
    );
}

#[test]
fn typed_value_rejects_mismatched_proto_variants() {
    let wrong_atomic = decode_option_value(
        proto_atomic_type(proto::AtomicType::Int64, false),
        Some(proto_atomic_value(ProtoAtomic::String("x".to_string()))),
    );
    assert_eq!(
        wrong_atomic.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT64".to_string(),
            actual: "STRING".to_string(),
        })
    );

    let array_type = proto_array_type(proto_atomic_type(proto::AtomicType::Int32, false));
    let iterable_for_array = decode_option_value(
        array_type,
        Some(proto_field_value(ProtoValue::IterableValue(
            proto::IterableTypeValue {
                element: Vec::new(),
            },
        ))),
    );
    assert_eq!(
        iterable_for_array.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ARRAY<INT32>".to_string(),
            actual: "ITERABLE".to_string(),
        })
    );

    let iterable_type = proto_iterable_type(proto_atomic_type(proto::AtomicType::Int32, false));
    let array_for_iterable = decode_option_value(
        iterable_type,
        Some(proto_field_value(ProtoValue::ArrayValue(
            proto::ArrayTypeValue {
                element: Vec::new(),
            },
        ))),
    );
    assert_eq!(
        array_for_iterable.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ITERABLE<INT32>".to_string(),
            actual: "ARRAY".to_string(),
        })
    );

    let map_type = proto_map_type(
        proto_atomic_type(proto::AtomicType::String, false),
        proto_atomic_type(proto::AtomicType::Int64, false),
    );
    let row_for_map = decode_option_value(
        map_type,
        Some(proto_field_value(ProtoValue::RowValue(proto::Row {
            values: Vec::new(),
        }))),
    );
    assert_eq!(
        row_for_map.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "MAP<STRING, INT64>".to_string(),
            actual: "ROW".to_string(),
        })
    );

    let row_type = proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::RowType(proto::RowType {
            schema: Some(proto::Schema::default()),
        })),
    };
    let map_for_row = decode_option_value(
        row_type,
        Some(proto_field_value(ProtoValue::MapValue(
            proto::MapTypeValue {
                entries: Vec::new(),
            },
        ))),
    );
    assert!(matches!(
        map_for_row.value(),
        Err(SchemaError::ValueTypeMismatch { actual, .. }) if actual == "MAP"
    ));

    let logical_for_atomic = decode_option_value(
        proto_atomic_type(proto::AtomicType::Int64, false),
        Some(proto_logical_value(None)),
    );
    assert_eq!(
        logical_for_atomic.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT64".to_string(),
            actual: "LOGICAL".to_string(),
        })
    );
}

#[test]
fn typed_value_round_trips_through_schema_option_and_logical_argument_proto() {
    let arg = TypedValue::new(FieldType::int32(), Some(FieldValue::Int32(10))).expect("arg");
    let null_arg =
        TypedValue::new(FieldType::nullable_atomic(AtomicType::Int32), None).expect("null arg");
    let opt = SchemaOption::new(
        "owner",
        TypedValue::new(FieldType::string(), Some(FieldValue::from("finance"))).expect("opt"),
    );
    let null_opt = SchemaOption::new(
        "note",
        TypedValue::new(FieldType::nullable_atomic(AtomicType::String), None).expect("null opt"),
    );
    let schema = Schema::new(vec![
        Field::new(
            "code",
            FieldType::logical_with_argument(
                "beam:logical_type:fixed_char:v1",
                Vec::new(),
                FieldType::string(),
                arg.clone(),
            ),
        ),
        Field::new(
            "dt",
            FieldType::logical_with_argument(
                "beam:logical_type:datetime:v1",
                Vec::new(),
                FieldType::string(),
                null_arg.clone(),
            ),
        ),
    ])
    .with_option(opt.clone())
    .with_option(null_opt.clone());

    let decoded = Schema::from_proto_bytes(&schema.to_proto_bytes()).expect("round trip");
    assert_eq!(decoded.options, vec![opt, null_opt]);
    assert_eq!(
        decoded.options[0].value.value(),
        Ok(Some(FieldValue::from("finance")))
    );
    assert_eq!(decoded.options[1].value.value(), Ok(None));
    match &decoded.fields[0].field_type.type_info {
        TypeInfo::Logical { argument, .. } => {
            let decoded_arg = argument.as_deref().expect("argument");
            assert_eq!(decoded_arg, &arg);
            assert_eq!(decoded_arg.value(), Ok(Some(FieldValue::Int32(10))));
        }
        other => panic!("expected logical type, got {other:?}"),
    }
    match &decoded.fields[1].field_type.type_info {
        TypeInfo::Logical { argument, .. } => {
            let decoded_arg = argument.as_deref().expect("null argument");
            assert_eq!(decoded_arg, &null_arg);
            assert_eq!(decoded_arg.value(), Ok(None));
        }
        other => panic!("expected logical type, got {other:?}"),
    }
}
