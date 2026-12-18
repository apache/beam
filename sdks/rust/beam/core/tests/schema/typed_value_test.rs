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

use beam_core::schema::{
    AtomicType, Field, FieldType, FieldValue, Row, Schema, SchemaError, SchemaOption, TypeInfo,
    TypedValue,
};
use beam_model::pipeline as proto;
use prost::Message;

fn decode_option_value(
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

fn proto_atomic_type(atomic: proto::AtomicType, nullable: bool) -> proto::FieldType {
    proto::FieldType {
        nullable,
        type_info: Some(proto::field_type::TypeInfo::AtomicType(atomic as i32)),
    }
}

fn proto_atomic_value(value: proto::atomic_type_value::Value) -> proto::FieldValue {
    proto::FieldValue {
        field_value: Some(proto::field_value::FieldValue::AtomicValue(
            proto::AtomicTypeValue { value: Some(value) },
        )),
    }
}

#[test]
fn typed_value_round_trips_all_atomic_types_and_integer_bounds() {
    let cases = [
        (FieldType::byte(), FieldValue::Byte(i8::MIN)),
        (FieldType::byte(), FieldValue::Byte(i8::MAX)),
        (FieldType::int16(), FieldValue::Int16(i16::MIN)),
        (FieldType::int16(), FieldValue::Int16(i16::MAX)),
        (FieldType::int32(), FieldValue::Int32(-123_456)),
        (FieldType::int64(), FieldValue::Int64(9_876_543_210)),
        (FieldType::float(), FieldValue::Float(1.5)),
        (FieldType::double(), FieldValue::Double(-3.25)),
        (FieldType::string(), FieldValue::String("beam".to_string())),
        (FieldType::boolean(), FieldValue::Boolean(true)),
        (FieldType::bytes(), FieldValue::Bytes(vec![0x01, 0xfe])),
    ];
    for (field_type, expected) in cases {
        let tv = TypedValue::new(field_type.clone(), Some(expected.clone()))
            .expect("atomic typed value builds");
        assert_eq!(tv.field_type(), &field_type);
        assert_eq!(tv.value(), Ok(Some(expected)));
    }
}

#[test]
fn typed_value_rejects_mismatched_atomic_type_with_short_label() {
    assert_eq!(
        TypedValue::new(FieldType::int32(), Some(FieldValue::Int64(1))),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT32".to_string(),
            actual: "INT64".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(FieldType::string(), Some(FieldValue::Bytes(vec![1, 2, 3]))),
        Err(SchemaError::ValueTypeMismatch {
            expected: "STRING".to_string(),
            actual: "BYTES".to_string(),
        })
    );
}

#[test]
fn typed_value_handles_nullable_and_rejects_non_nullable_null() {
    let nullable_int = FieldType::nullable_atomic(AtomicType::Int64);
    let tv = TypedValue::new(nullable_int, None).expect("nullable accepts None");
    assert_eq!(tv.value(), Ok(None));

    assert_eq!(
        TypedValue::new(FieldType::int64(), None),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );

    let from_proto_null =
        decode_option_value(proto_atomic_type(proto::AtomicType::Int64, false), None);
    assert_eq!(
        from_proto_null.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );
}

#[test]
fn typed_value_equality_matches_rust_null_and_empty_proto_null() {
    let nullable_str = FieldType::nullable_atomic(AtomicType::String);
    let rust_null = TypedValue::new(nullable_str.clone(), None).expect("null");
    let java_proto_null = decode_option_value(
        proto_atomic_type(proto::AtomicType::String, true),
        Some(proto::FieldValue { field_value: None }),
    );
    let non_null_a = TypedValue::new(nullable_str.clone(), Some(FieldValue::from("a"))).expect("a");
    let non_null_b = TypedValue::new(nullable_str, Some(FieldValue::from("b"))).expect("b");
    let nullable_int_null =
        TypedValue::new(FieldType::nullable_atomic(AtomicType::Int64), None).expect("int null");

    assert_eq!(rust_null, java_proto_null);
    assert_eq!(java_proto_null, rust_null);
    assert_ne!(rust_null, non_null_a);
    assert_ne!(java_proto_null, non_null_a);
    assert_ne!(non_null_a, non_null_b);
    assert_ne!(rust_null, nullable_int_null);
    assert_eq!(java_proto_null.value(), Ok(None));
}

#[test]
fn typed_value_round_trips_array_and_iterable_and_rejects_wrong_element() {
    let element = FieldType::int32().with_nullable(true);
    let items = FieldValue::Array(vec![
        Some(FieldValue::Int32(1)),
        None,
        Some(FieldValue::Int32(3)),
    ]);

    let array_tv =
        TypedValue::new(FieldType::array(element.clone()), Some(items.clone())).expect("array");
    assert_eq!(array_tv.value(), Ok(Some(items.clone())));

    let iter_type = FieldType::new(TypeInfo::Iterable(Box::new(element)), false);
    let iter_tv = TypedValue::new(iter_type, Some(items.clone())).expect("iterable");
    assert_eq!(iter_tv.value(), Ok(Some(items)));

    assert_eq!(
        TypedValue::new(
            FieldType::array(FieldType::string()),
            Some(FieldValue::Int32(5)),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ARRAY<STRING>".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::array(FieldType::string()),
            Some(FieldValue::Array(vec![Some(FieldValue::Boolean(true))])),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "STRING".to_string(),
            actual: "BOOLEAN".to_string(),
        })
    );
}

#[test]
fn typed_value_round_trips_map_and_rejects_invalid_entries() {
    let map_type = FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true));
    let map_val = FieldValue::Map(vec![
        (FieldValue::from("a"), Some(FieldValue::Int64(1))),
        (FieldValue::from("b"), None),
    ]);
    let tv = TypedValue::new(map_type, Some(map_val.clone())).expect("map");
    assert_eq!(tv.value(), Ok(Some(map_val)));

    assert_eq!(
        TypedValue::new(
            FieldType::map(FieldType::string(), FieldType::int64()),
            Some(FieldValue::Map(vec![(FieldValue::from("a"), None)])),
        ),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );
}

#[test]
fn typed_value_map_rejects_missing_and_empty_proto_keys_as_null_map_key() {
    let map_proto_type = proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::MapType(Box::new(
            proto::MapType {
                key_type: Some(Box::new(proto_atomic_type(
                    proto::AtomicType::String,
                    false,
                ))),
                value_type: Some(Box::new(proto_atomic_type(proto::AtomicType::Int64, true))),
            },
        ))),
    };
    let map_with_key = |key: Option<proto::FieldValue>| {
        Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::MapValue(
                proto::MapTypeValue {
                    entries: vec![proto::MapTypeEntry {
                        key,
                        value: Some(proto_atomic_value(proto::atomic_type_value::Value::Int64(
                            1,
                        ))),
                    }],
                },
            )),
        })
    };

    let absent_key = decode_option_value(map_proto_type.clone(), map_with_key(None));
    assert_eq!(absent_key.value(), Err(SchemaError::NullMapKey));

    let empty_key = decode_option_value(
        map_proto_type,
        map_with_key(Some(proto::FieldValue { field_value: None })),
    );
    assert_eq!(empty_key.value(), Err(SchemaError::NullMapKey));
}

#[test]
fn typed_value_round_trips_nested_row_and_rejects_schema_or_count_mismatch() {
    let inner = Arc::new(
        Schema::builder()
            .field("precision", FieldType::int32())
            .nullable_field("scale", FieldType::int32())
            .build(),
    );
    let row = Row::builder(Arc::clone(&inner))
        .with_value(10i32)
        .with_null()
        .build()
        .expect("row");
    let tv = TypedValue::new(
        FieldType::row(Arc::clone(&inner)),
        Some(FieldValue::Row(row.clone())),
    )
    .expect("row typed value");
    assert_eq!(tv.value(), Ok(Some(FieldValue::Row(row.clone()))));

    // A distinct Arc with an equal Schema must also match by structural equality.
    let equal_schema = Arc::new((*inner).clone());
    let tv_structural = TypedValue::new(
        FieldType::row(equal_schema),
        Some(FieldValue::Row(row.clone())),
    )
    .expect("equal distinct Arc<Schema> matches");
    assert_eq!(tv_structural.value(), Ok(Some(FieldValue::Row(row))));

    let other_schema = Arc::new(Schema::builder().field("x", FieldType::int64()).build());
    let wrong_row = Row::builder(other_schema)
        .with_value(1i64)
        .build()
        .expect("other row");
    let expected_row_type = FieldType::row(inner);
    assert_eq!(
        TypedValue::new(expected_row_type.clone(), Some(FieldValue::Row(wrong_row))),
        Err(SchemaError::ValueTypeMismatch {
            expected: expected_row_type.to_string(),
            actual: "ROW".to_string(),
        })
    );

    let proto_row_type = proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::RowType(proto::RowType {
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
        Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::RowValue(proto::Row {
                values: vec![
                    proto_atomic_value(proto::atomic_type_value::Value::Int64(1)),
                    proto_atomic_value(proto::atomic_type_value::Value::Int64(2)),
                ],
            })),
        }),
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
fn typed_value_nested_row_accepts_shared_arc_schema_with_nan_option() {
    let nan_opt = SchemaOption::new(
        "nan",
        TypedValue::new(FieldType::double(), Some(FieldValue::Double(f64::NAN))).expect("nan"),
    );
    let schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .option(nan_opt)
            .build(),
    );
    let row = Row::builder(Arc::clone(&schema))
        .with_value(42i64)
        .build()
        .expect("row");
    let tv = TypedValue::new(FieldType::row(schema), Some(FieldValue::Row(row)))
        .expect("shared Arc<Schema> with NaN option must match by pointer");
    assert!(matches!(tv.value(), Ok(Some(FieldValue::Row(_)))));
}

#[test]
fn typed_value_logical_round_trips_and_enforces_outer_nullability() {
    let logical_type = FieldType::logical(
        "beam:logical_type:fixed_char:v1",
        Vec::new(),
        FieldType::string(),
    );
    let tv = TypedValue::new(logical_type, Some(FieldValue::from("abc"))).expect("logical");
    assert_eq!(tv.value(), Ok(Some(FieldValue::from("abc"))));

    let make_logical_proto = |outer_nullable: bool, inner_value: Option<proto::FieldValue>| {
        let ft = proto::FieldType {
            nullable: outer_nullable,
            type_info: Some(proto::field_type::TypeInfo::LogicalType(Box::new(
                proto::LogicalType {
                    urn: "beam:logical_type:custom:v1".to_string(),
                    representation: Some(Box::new(proto_atomic_type(
                        proto::AtomicType::String,
                        true,
                    ))),
                    ..Default::default()
                },
            ))),
        };
        let val = Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::LogicalTypeValue(Box::new(
                proto::LogicalTypeValue {
                    value: inner_value.map(Box::new),
                },
            ))),
        });
        decode_option_value(ft, val)
    };

    let non_nullable_missing = make_logical_proto(false, None);
    assert_eq!(
        non_nullable_missing.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "LOGICAL<beam:logical_type:custom:v1>".to_string(),
        })
    );

    let non_nullable_empty =
        make_logical_proto(false, Some(proto::FieldValue { field_value: None }));
    assert_eq!(
        non_nullable_empty.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "LOGICAL<beam:logical_type:custom:v1>".to_string(),
        })
    );

    let nullable_empty = make_logical_proto(true, Some(proto::FieldValue { field_value: None }));
    assert_eq!(nullable_empty.value(), Ok(None));
}

#[test]
fn typed_value_rejects_out_of_range_byte_and_int16_from_proto() {
    let byte_type = proto_atomic_type(proto::AtomicType::Byte, false);
    for invalid in [-129, 128] {
        let tv = decode_option_value(
            byte_type.clone(),
            Some(proto_atomic_value(proto::atomic_type_value::Value::Byte(
                invalid,
            ))),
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
            Some(proto_atomic_value(proto::atomic_type_value::Value::Int16(
                invalid,
            ))),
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
        Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::AtomicValue(
                proto::AtomicTypeValue { value: None },
            )),
        }),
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
fn typed_value_rejects_mismatched_proto_variants_and_handles_absent_map_value() {
    let wrong_atomic = decode_option_value(
        proto_atomic_type(proto::AtomicType::Int64, false),
        Some(proto_atomic_value(proto::atomic_type_value::Value::String(
            "x".to_string(),
        ))),
    );
    assert_eq!(
        wrong_atomic.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT64".to_string(),
            actual: "STRING".to_string(),
        })
    );

    let array_type = proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::ArrayType(Box::new(
            proto::ArrayType {
                element_type: Some(Box::new(proto_atomic_type(proto::AtomicType::Int32, false))),
            },
        ))),
    };
    let iterable_for_array = decode_option_value(
        array_type,
        Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::IterableValue(
                proto::IterableTypeValue {
                    element: Vec::new(),
                },
            )),
        }),
    );
    assert_eq!(
        iterable_for_array.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ARRAY<INT32>".to_string(),
            actual: "ITERABLE".to_string(),
        })
    );

    let iterable_type = proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::IterableType(Box::new(
            proto::IterableType {
                element_type: Some(Box::new(proto_atomic_type(proto::AtomicType::Int32, false))),
            },
        ))),
    };
    let array_for_iterable = decode_option_value(
        iterable_type,
        Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::ArrayValue(
                proto::ArrayTypeValue {
                    element: Vec::new(),
                },
            )),
        }),
    );
    assert_eq!(
        array_for_iterable.value(),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ITERABLE<INT32>".to_string(),
            actual: "ARRAY".to_string(),
        })
    );

    let map_type = proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::MapType(Box::new(
            proto::MapType {
                key_type: Some(Box::new(proto_atomic_type(
                    proto::AtomicType::String,
                    false,
                ))),
                value_type: Some(Box::new(proto_atomic_type(proto::AtomicType::Int64, true))),
            },
        ))),
    };
    let absent_map_value = decode_option_value(
        map_type,
        Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::MapValue(
                proto::MapTypeValue {
                    entries: vec![proto::MapTypeEntry {
                        key: Some(proto_atomic_value(proto::atomic_type_value::Value::String(
                            "k".to_string(),
                        ))),
                        value: None,
                    }],
                },
            )),
        }),
    );
    assert_eq!(
        absent_map_value.value(),
        Ok(Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])))
    );
}

#[test]
fn typed_value_round_trips_through_schema_option_and_logical_argument_proto() {
    let arg = TypedValue::new(FieldType::int32(), Some(FieldValue::Int32(10))).expect("arg");
    let opt = SchemaOption::new(
        "owner",
        TypedValue::new(FieldType::string(), Some(FieldValue::from("finance"))).expect("opt"),
    );
    let schema = Schema::new(vec![Field::new(
        "code",
        FieldType::logical_with_argument(
            "beam:logical_type:fixed_char:v1",
            Vec::new(),
            FieldType::string(),
            arg.clone(),
        ),
    )])
    .with_option(opt.clone());

    let decoded = Schema::from_proto_bytes(&schema.to_proto_bytes()).expect("round trip");
    assert_eq!(decoded.options, vec![opt]);
    assert_eq!(
        decoded.options[0].value.value(),
        Ok(Some(FieldValue::from("finance")))
    );
    match &decoded.fields[0].field_type.type_info {
        TypeInfo::Logical { argument, .. } => {
            let decoded_arg = argument.as_deref().expect("argument");
            assert_eq!(decoded_arg, &arg);
            assert_eq!(decoded_arg.value(), Ok(Some(FieldValue::Int32(10))));
        }
        other => panic!("expected logical type, got {other:?}"),
    }
}
