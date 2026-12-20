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
    AtomicType, FieldType, FieldValue, Row, Schema, SchemaOption, TypeInfo, TypedValue,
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

struct NullableMapFixture {
    field_type: FieldType,
    proto_type: proto::FieldType,
    rust_null_val: FieldValue,
    rust_other_val: FieldValue,
    proto_absent_val: proto::FieldValue,
}

fn nullable_map_fixture() -> NullableMapFixture {
    let field_type = FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true));
    let proto_type = proto_map_type(
        proto_atomic_type(proto::AtomicType::String, false),
        proto_atomic_type(proto::AtomicType::Int64, true),
    );
    let proto_absent_val = proto_field_value(ProtoValue::MapValue(proto::MapTypeValue {
        entries: vec![proto::MapTypeEntry {
            key: Some(proto_atomic_value(ProtoAtomic::String("k".to_string()))),
            value: None,
        }],
    }));
    NullableMapFixture {
        field_type,
        proto_type,
        rust_null_val: FieldValue::Map(vec![(FieldValue::from("k"), None)]),
        rust_other_val: FieldValue::Map(vec![(FieldValue::from("k"), Some(FieldValue::Int64(9)))]),
        proto_absent_val,
    }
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
    assert_ne!(non_null_a, rust_null);
    assert_ne!(java_proto_null, non_null_a);
    assert_ne!(non_null_a, non_null_b);
    assert_ne!(rust_null, nullable_int_null);
    assert_eq!(java_proto_null.value(), Ok(None));
}

#[test]
fn typed_value_equality_normalizes_map_nulls_and_checks_length() {
    let fx = nullable_map_fixture();
    let rust_map =
        TypedValue::new(fx.field_type.clone(), Some(fx.rust_null_val)).expect("rust map");
    let other_sdk_map = decode_option_value(fx.proto_type.clone(), Some(fx.proto_absent_val));
    assert_eq!(rust_map, other_sdk_map);
    assert_eq!(other_sdk_map, rust_map);

    let rust_schema = Schema::new(Vec::new()).with_option(SchemaOption::new("m", rust_map.clone()));
    let proto_schema =
        Schema::new(Vec::new()).with_option(SchemaOption::new("m", other_sdk_map.clone()));
    assert_eq!(rust_schema, proto_schema);

    let non_null_map =
        TypedValue::new(fx.field_type.clone(), Some(fx.rust_other_val)).expect("non-null map");
    assert_ne!(rust_map, non_null_map);
    assert_ne!(other_sdk_map, non_null_map);

    let two_entry_map = TypedValue::new(
        fx.field_type,
        Some(FieldValue::Map(vec![
            (FieldValue::from("k"), None),
            (FieldValue::from("extra"), Some(FieldValue::Int64(2))),
        ])),
    )
    .expect("two-entry map");
    assert_ne!(rust_map, two_entry_map);
    assert_ne!(other_sdk_map, two_entry_map);

    let missing_key_map = decode_option_value(
        fx.proto_type.clone(),
        Some(proto_field_value(ProtoValue::MapValue(
            proto::MapTypeValue {
                entries: vec![proto::MapTypeEntry {
                    key: None,
                    value: None,
                }],
            },
        ))),
    );
    let empty_key_map = decode_option_value(
        fx.proto_type,
        Some(proto_field_value(ProtoValue::MapValue(
            proto::MapTypeValue {
                entries: vec![proto::MapTypeEntry {
                    key: Some(proto::FieldValue::default()),
                    value: Some(proto::FieldValue::default()),
                }],
            },
        ))),
    );
    assert_eq!(missing_key_map, empty_key_map);
    assert_ne!(missing_key_map, other_sdk_map);
}

#[test]
fn typed_value_equality_normalizes_logical_nulls_and_distinguishes_values() {
    let logical_proto_type = proto_logical_type(
        "beam:logical_type:custom:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, true),
    );
    let logical_none =
        decode_option_value(logical_proto_type.clone(), Some(proto_logical_value(None)));
    let logical_empty = decode_option_value(
        logical_proto_type.clone(),
        Some(proto_logical_value(Some(proto::FieldValue::default()))),
    );
    assert_eq!(logical_none, logical_empty);
    assert_eq!(logical_empty, logical_none);

    let logical_a = decode_option_value(
        logical_proto_type.clone(),
        Some(proto_logical_value(Some(proto_atomic_value(
            ProtoAtomic::String("a".to_string()),
        )))),
    );
    let logical_b = decode_option_value(
        logical_proto_type.clone(),
        Some(proto_logical_value(Some(proto_atomic_value(
            ProtoAtomic::String("b".to_string()),
        )))),
    );
    assert_ne!(logical_none, logical_a);
    assert_ne!(logical_a, logical_b);

    let mismatched_kind = decode_option_value(
        logical_proto_type,
        Some(proto_atomic_value(ProtoAtomic::String("x".to_string()))),
    );
    assert_ne!(logical_none, mismatched_kind);
}

#[test]
fn typed_value_equality_normalizes_nulls_inside_array_and_iterable() {
    let fx = nullable_map_fixture();

    let arr_type = FieldType::array(fx.field_type.clone());
    let rust_arr = TypedValue::new(
        arr_type.clone(),
        Some(FieldValue::Array(vec![Some(fx.rust_null_val.clone())])),
    )
    .expect("rust array");
    let proto_arr = decode_option_value(
        proto_array_type(fx.proto_type.clone()),
        Some(proto_field_value(ProtoValue::ArrayValue(
            proto::ArrayTypeValue {
                element: vec![fx.proto_absent_val.clone()],
            },
        ))),
    );
    let empty_arr =
        TypedValue::new(arr_type.clone(), Some(FieldValue::Array(Vec::new()))).expect("empty");
    let diff_arr = TypedValue::new(
        arr_type,
        Some(FieldValue::Array(vec![Some(fx.rust_other_val.clone())])),
    )
    .expect("diff array");
    assert_eq!(rust_arr, proto_arr);
    assert_ne!(rust_arr, empty_arr);
    assert_ne!(rust_arr, diff_arr);

    let iter_type = FieldType::new(TypeInfo::Iterable(Box::new(fx.field_type)), false);
    let rust_iter = TypedValue::new(
        iter_type.clone(),
        Some(FieldValue::Array(vec![Some(fx.rust_null_val)])),
    )
    .expect("rust iterable");
    let proto_iter = decode_option_value(
        proto_iterable_type(fx.proto_type),
        Some(proto_field_value(ProtoValue::IterableValue(
            proto::IterableTypeValue {
                element: vec![fx.proto_absent_val],
            },
        ))),
    );
    let empty_iter =
        TypedValue::new(iter_type.clone(), Some(FieldValue::Array(Vec::new()))).expect("empty");
    let diff_iter = TypedValue::new(
        iter_type,
        Some(FieldValue::Array(vec![Some(fx.rust_other_val)])),
    )
    .expect("diff iterable");
    assert_eq!(rust_iter, proto_iter);
    assert_ne!(rust_iter, empty_iter);
    assert_ne!(rust_iter, diff_iter);
}

#[test]
fn typed_value_equality_normalizes_nulls_inside_row_and_logical_wrapper() {
    let fx = nullable_map_fixture();

    let row_schema = Arc::new(Schema::builder().field("m", fx.field_type.clone()).build());
    let rust_row = TypedValue::new(
        FieldType::row(Arc::clone(&row_schema)),
        Some(FieldValue::Row(
            Row::builder(Arc::clone(&row_schema))
                .with_value(fx.rust_null_val.clone())
                .build()
                .expect("row"),
        )),
    )
    .expect("rust row");
    let proto_row_type = proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::RowType(proto::RowType {
            schema: Some(proto::Schema {
                fields: vec![proto::Field {
                    name: "m".to_string(),
                    r#type: Some(fx.proto_type.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
        })),
    };
    let proto_row = decode_option_value(
        proto_row_type,
        Some(proto_field_value(ProtoValue::RowValue(proto::Row {
            values: vec![fx.proto_absent_val.clone()],
        }))),
    );
    let diff_row = TypedValue::new(
        FieldType::row(Arc::clone(&row_schema)),
        Some(FieldValue::Row(
            Row::builder(row_schema)
                .with_value(fx.rust_other_val.clone())
                .build()
                .expect("diff row"),
        )),
    )
    .expect("diff row tv");
    assert_eq!(rust_row, proto_row);
    assert_ne!(rust_row, diff_row);

    let logical_map_type =
        FieldType::logical("beam:logical_type:wrap:v1", Vec::new(), fx.field_type);
    let rust_logical_map =
        TypedValue::new(logical_map_type.clone(), Some(fx.rust_null_val)).expect("logical map");
    let proto_logical_map = decode_option_value(
        proto_logical_type("beam:logical_type:wrap:v1", false, fx.proto_type),
        Some(proto_logical_value(Some(fx.proto_absent_val))),
    );
    let diff_logical_map =
        TypedValue::new(logical_map_type, Some(fx.rust_other_val)).expect("diff logical map");
    assert_eq!(rust_logical_map, proto_logical_map);
    assert_ne!(rust_logical_map, diff_logical_map);
}

#[test]
fn typed_value_equality_matches_rebuilt_null_with_nullable_logical_wrappers() {
    let logical_type = FieldType::logical(
        "beam:logical_type:custom:v1",
        Vec::new(),
        FieldType::string().with_nullable(true),
    )
    .with_nullable(true);
    let logical_proto_type = proto_logical_type(
        "beam:logical_type:custom:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, true),
    );
    let proto_none =
        decode_option_value(logical_proto_type.clone(), Some(proto_logical_value(None)));
    let proto_empty = decode_option_value(
        logical_proto_type,
        Some(proto_logical_value(Some(proto::FieldValue::default()))),
    );
    let rebuilt = TypedValue::new(
        proto_none.field_type().clone(),
        proto_none.value().expect("decodes to None"),
    )
    .expect("rebuilt");
    let rust_null = TypedValue::new(logical_type, None).expect("rust null");
    assert_eq!(rebuilt, proto_none);
    assert_eq!(proto_none, rebuilt);
    assert_eq!(rust_null, proto_none);
    assert_eq!(rust_null, proto_empty);

    // Nested nullable Logical<Logical<STRING?>> normalizes at every wrapper depth.
    let nested_type = FieldType::logical(
        "beam:logical_type:outer:v1",
        Vec::new(),
        FieldType::logical(
            "beam:logical_type:inner:v1",
            Vec::new(),
            FieldType::string().with_nullable(true),
        )
        .with_nullable(true),
    )
    .with_nullable(true);
    let nested_proto_type = proto_logical_type(
        "beam:logical_type:outer:v1",
        true,
        proto_logical_type(
            "beam:logical_type:inner:v1",
            true,
            proto_atomic_type(proto::AtomicType::String, true),
        ),
    );
    let nested_rust_null = TypedValue::new(nested_type, None).expect("nested null");
    let nested_one_layer =
        decode_option_value(nested_proto_type.clone(), Some(proto_logical_value(None)));
    let nested_two_layers = decode_option_value(
        nested_proto_type.clone(),
        Some(proto_logical_value(Some(proto_logical_value(None)))),
    );
    let nested_two_empty = decode_option_value(
        nested_proto_type.clone(),
        Some(proto_logical_value(Some(proto_logical_value(Some(
            proto::FieldValue::default(),
        ))))),
    );
    let nested_non_null = decode_option_value(
        nested_proto_type,
        Some(proto_logical_value(Some(proto_logical_value(Some(
            proto_atomic_value(ProtoAtomic::String("a".to_string())),
        ))))),
    );
    assert_eq!(nested_rust_null, nested_one_layer);
    assert_eq!(nested_rust_null, nested_two_layers);
    assert_eq!(nested_rust_null, nested_two_empty);
    assert_eq!(nested_one_layer, nested_two_layers);
    assert_ne!(nested_rust_null, nested_non_null);
    assert_ne!(nested_non_null, nested_rust_null);
    assert_ne!(nested_two_layers, nested_non_null);
    assert_ne!(nested_non_null, nested_two_layers);
}

#[test]
fn typed_value_equality_rejects_logical_null_when_non_nullable_or_non_logical() {
    // Nullable outer logical type with non-nullable representation: wrapper null is invalid.
    let outer_nullable_type = FieldType::logical(
        "beam:logical_type:fixed_char:v1",
        Vec::new(),
        FieldType::string(),
    )
    .with_nullable(true);
    let rust_null = TypedValue::new(outer_nullable_type, None).expect("rust null");
    let outer_nullable_proto = proto_logical_type(
        "beam:logical_type:fixed_char:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, false),
    );
    let wrapped_none = decode_option_value(
        outer_nullable_proto.clone(),
        Some(proto_logical_value(None)),
    );
    let wrapped_empty = decode_option_value(
        outer_nullable_proto,
        Some(proto_logical_value(Some(proto::FieldValue::default()))),
    );
    assert_eq!(wrapped_none, wrapped_empty);
    assert_ne!(rust_null, wrapped_none);
    assert_ne!(wrapped_none, rust_null);
    assert_ne!(rust_null, wrapped_empty);
    assert_ne!(wrapped_empty, rust_null);

    // Non-nullable outer logical type with nullable representation.
    let non_nullable_proto = proto_logical_type(
        "beam:logical_type:custom:v1",
        false,
        proto_atomic_type(proto::AtomicType::String, true),
    );
    let top_none = decode_option_value(non_nullable_proto.clone(), None);
    let inner_none = decode_option_value(non_nullable_proto, Some(proto_logical_value(None)));
    assert_ne!(top_none, inner_none);
    assert_ne!(inner_none, top_none);

    // Stray LogicalTypeValue under a non-logical nullable FieldType is not equal to None.
    let str_null =
        TypedValue::new(FieldType::nullable_atomic(AtomicType::String), None).expect("str null");
    let stray_logical = decode_option_value(
        proto_atomic_type(proto::AtomicType::String, true),
        Some(proto_logical_value(None)),
    );
    assert_ne!(str_null, stray_logical);
    assert_ne!(stray_logical, str_null);
}

#[test]
fn typed_value_equality_normalizes_nullable_logical_nulls_inside_containers() {
    let logical_type = FieldType::logical(
        "beam:logical_type:custom:v1",
        Vec::new(),
        FieldType::string().with_nullable(true),
    )
    .with_nullable(true);
    let logical_proto_type = proto_logical_type(
        "beam:logical_type:custom:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, true),
    );
    let wrapped_null = proto_logical_value(None);

    let rust_arr = TypedValue::new(
        FieldType::array(logical_type.clone()),
        Some(FieldValue::Array(vec![None])),
    )
    .expect("array");
    let proto_arr = decode_option_value(
        proto_array_type(logical_proto_type.clone()),
        Some(proto_field_value(ProtoValue::ArrayValue(
            proto::ArrayTypeValue {
                element: vec![wrapped_null.clone()],
            },
        ))),
    );
    assert_eq!(rust_arr, proto_arr);

    let rust_iter = TypedValue::new(
        FieldType::new(TypeInfo::Iterable(Box::new(logical_type.clone())), false),
        Some(FieldValue::Array(vec![None])),
    )
    .expect("iterable");
    let proto_iter = decode_option_value(
        proto_iterable_type(logical_proto_type.clone()),
        Some(proto_field_value(ProtoValue::IterableValue(
            proto::IterableTypeValue {
                element: vec![wrapped_null.clone()],
            },
        ))),
    );
    assert_eq!(rust_iter, proto_iter);

    let rust_map = TypedValue::new(
        FieldType::map(FieldType::string(), logical_type.clone()),
        Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
    )
    .expect("map");
    let proto_map = decode_option_value(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            logical_proto_type.clone(),
        ),
        Some(proto_field_value(ProtoValue::MapValue(
            proto::MapTypeValue {
                entries: vec![proto::MapTypeEntry {
                    key: Some(proto_atomic_value(ProtoAtomic::String("k".to_string()))),
                    value: Some(wrapped_null.clone()),
                }],
            },
        ))),
    );
    assert_eq!(rust_map, proto_map);

    let row_schema = Arc::new(Schema::builder().field("f", logical_type.clone()).build());
    let rust_row = TypedValue::new(
        FieldType::row(Arc::clone(&row_schema)),
        Some(FieldValue::Row(
            Row::builder(row_schema).with_null().build().expect("row"),
        )),
    )
    .expect("row tv");
    let proto_row_type = proto::FieldType {
        nullable: false,
        type_info: Some(ProtoTypeInfo::RowType(proto::RowType {
            schema: Some(proto::Schema {
                fields: vec![proto::Field {
                    name: "f".to_string(),
                    r#type: Some(logical_proto_type.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
        })),
    };
    let proto_row = decode_option_value(
        proto_row_type.clone(),
        Some(proto_field_value(ProtoValue::RowValue(proto::Row {
            values: vec![wrapped_null.clone()],
        }))),
    );
    let extra_val_row_a = decode_option_value(
        proto_row_type.clone(),
        Some(proto_field_value(ProtoValue::RowValue(proto::Row {
            values: vec![
                wrapped_null.clone(),
                proto_atomic_value(ProtoAtomic::Int64(1)),
            ],
        }))),
    );
    let extra_val_row_b = decode_option_value(
        proto_row_type,
        Some(proto_field_value(ProtoValue::RowValue(proto::Row {
            values: vec![
                wrapped_null.clone(),
                proto_atomic_value(ProtoAtomic::Int64(2)),
            ],
        }))),
    );
    assert_eq!(rust_row, proto_row);
    assert_ne!(rust_row, extra_val_row_a);
    assert_eq!(extra_val_row_a, extra_val_row_a);
    assert_ne!(extra_val_row_a, extra_val_row_b);

    // Propagate representation and map key FieldTypes through Logical and Map containers.
    let rust_logical_arr = TypedValue::new(
        FieldType::logical(
            "beam:logical_type:wrap_arr:v1",
            Vec::new(),
            FieldType::array(logical_type.clone()),
        ),
        Some(FieldValue::Array(vec![None])),
    )
    .expect("logical array");
    let proto_logical_arr = decode_option_value(
        proto_logical_type(
            "beam:logical_type:wrap_arr:v1",
            false,
            proto_array_type(logical_proto_type.clone()),
        ),
        Some(proto_logical_value(Some(proto_field_value(
            ProtoValue::ArrayValue(proto::ArrayTypeValue {
                element: vec![wrapped_null.clone()],
            }),
        )))),
    );
    assert_eq!(rust_logical_arr, proto_logical_arr);

    let rust_key_map = TypedValue::new(
        FieldType::map(FieldType::array(logical_type), FieldType::int64()),
        Some(FieldValue::Map(vec![(
            FieldValue::Array(vec![None]),
            Some(FieldValue::Int64(1)),
        )])),
    )
    .expect("map with composite logical key");
    let proto_key_map = decode_option_value(
        proto_map_type(
            proto_array_type(logical_proto_type),
            proto_atomic_type(proto::AtomicType::Int64, false),
        ),
        Some(proto_field_value(ProtoValue::MapValue(
            proto::MapTypeValue {
                entries: vec![proto::MapTypeEntry {
                    key: Some(proto_field_value(ProtoValue::ArrayValue(
                        proto::ArrayTypeValue {
                            element: vec![wrapped_null],
                        },
                    ))),
                    value: Some(proto_atomic_value(ProtoAtomic::Int64(1))),
                }],
            },
        ))),
    );
    assert_eq!(rust_key_map, proto_key_map);
}
