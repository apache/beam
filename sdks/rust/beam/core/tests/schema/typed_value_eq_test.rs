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

use super::common::{
    assert_eq_sym, assert_ne_sym, decode_option_value, decode_proto, proto_array_type,
    proto_array_value, proto_atomic_type, proto_i64, proto_iterable_type, proto_iterable_value,
    proto_logical_type, proto_logical_value, proto_map_type, proto_map_value, proto_row_type,
    proto_row_value, proto_string,
};

struct ElemPair {
    field_type: FieldType,
    proto_type: proto::FieldType,
    rust_val: Option<FieldValue>,
    rust_other: Option<FieldValue>,
    proto_val: proto::FieldValue,
}

/// Checks normalized equality and inequality across Array, Iterable, Map, Row, and Logical.
fn assert_container_eq_normalizes(p: &ElemPair) {
    let arr_type = FieldType::array(p.field_type.clone());
    let rust_arr = TypedValue::new(
        arr_type.clone(),
        Some(FieldValue::Array(vec![p.rust_val.clone()])),
    )
    .expect("rust array");
    let proto_arr = decode_proto(
        proto_array_type(p.proto_type.clone()),
        proto_array_value(vec![p.proto_val.clone()]),
    );
    let empty_arr =
        TypedValue::new(arr_type.clone(), Some(FieldValue::Array(Vec::new()))).expect("empty");
    let diff_arr = TypedValue::new(
        arr_type,
        Some(FieldValue::Array(vec![p.rust_other.clone()])),
    )
    .expect("diff array");
    assert_eq_sym(&rust_arr, &proto_arr);
    assert_ne_sym(&rust_arr, &empty_arr);
    assert_ne_sym(&rust_arr, &diff_arr);

    let iter_type = FieldType::new(TypeInfo::Iterable(Box::new(p.field_type.clone())), false);
    let rust_iter = TypedValue::new(
        iter_type.clone(),
        Some(FieldValue::Array(vec![p.rust_val.clone()])),
    )
    .expect("rust iterable");
    let proto_iter = decode_proto(
        proto_iterable_type(p.proto_type.clone()),
        proto_iterable_value(vec![p.proto_val.clone()]),
    );
    let empty_iter =
        TypedValue::new(iter_type.clone(), Some(FieldValue::Array(Vec::new()))).expect("empty");
    let diff_iter = TypedValue::new(
        iter_type,
        Some(FieldValue::Array(vec![p.rust_other.clone()])),
    )
    .expect("diff iterable");
    assert_eq_sym(&rust_iter, &proto_iter);
    assert_ne_sym(&rust_iter, &empty_iter);
    assert_ne_sym(&rust_iter, &diff_iter);

    let map_type = FieldType::map(FieldType::string(), p.field_type.clone());
    let rust_map = TypedValue::new(
        map_type.clone(),
        Some(FieldValue::Map(vec![(
            FieldValue::from("k"),
            p.rust_val.clone(),
        )])),
    )
    .expect("rust map");
    let proto_map = decode_proto(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            p.proto_type.clone(),
        ),
        proto_map_value(vec![(Some(proto_string("k")), Some(p.proto_val.clone()))]),
    );
    let diff_map = TypedValue::new(
        map_type,
        Some(FieldValue::Map(vec![(
            FieldValue::from("k"),
            p.rust_other.clone(),
        )])),
    )
    .expect("diff map");
    assert_eq_sym(&rust_map, &proto_map);
    assert_ne_sym(&rust_map, &diff_map);

    let row_schema = Arc::new(Schema::builder().field("f", p.field_type.clone()).build());
    let build_row_tv = |val: Option<FieldValue>| {
        let row = Row::new(Arc::clone(&row_schema), vec![val]).expect("row");
        TypedValue::new(
            FieldType::row(Arc::clone(&row_schema)),
            Some(FieldValue::Row(row)),
        )
        .expect("row tv")
    };
    let rust_row = build_row_tv(p.rust_val.clone());
    let proto_row = decode_proto(
        proto_row_type(&[("f", p.proto_type.clone())]),
        proto_row_value(vec![p.proto_val.clone()]),
    );
    let diff_row = build_row_tv(p.rust_other.clone());
    assert_eq_sym(&rust_row, &proto_row);
    assert_ne_sym(&rust_row, &diff_row);

    if let (Some(rust_v), Some(other_v)) = (&p.rust_val, &p.rust_other) {
        let logical_type = FieldType::logical(
            "beam:logical_type:wrap:v1",
            Vec::new(),
            p.field_type.clone(),
        );
        let rust_logical =
            TypedValue::new(logical_type.clone(), Some(rust_v.clone())).expect("logical");
        let proto_logical = decode_proto(
            proto_logical_type("beam:logical_type:wrap:v1", false, p.proto_type.clone()),
            proto_logical_value(Some(p.proto_val.clone())),
        );
        let diff_logical = TypedValue::new(logical_type, Some(other_v.clone())).expect("diff");
        assert_eq_sym(&rust_logical, &proto_logical);
        assert_ne_sym(&rust_logical, &diff_logical);
    }
}

#[test]
fn typed_value_equality_matches_rust_null_and_empty_proto_null() {
    let nullable_str = FieldType::nullable_atomic(AtomicType::String);
    let rust_null = TypedValue::new(nullable_str.clone(), None).expect("null");
    let proto_null = decode_proto(
        proto_atomic_type(proto::AtomicType::String, true),
        proto::FieldValue::default(),
    );
    let non_null_a = TypedValue::new(nullable_str.clone(), Some(FieldValue::from("a"))).expect("a");
    let non_null_b = TypedValue::new(nullable_str, Some(FieldValue::from("b"))).expect("b");
    let int_null =
        TypedValue::new(FieldType::nullable_atomic(AtomicType::Int64), None).expect("int null");

    assert_eq_sym(&rust_null, &proto_null);
    assert_ne_sym(&rust_null, &non_null_a);
    assert_ne_sym(&proto_null, &non_null_a);
    assert_ne_sym(&non_null_a, &non_null_b);
    assert_ne_sym(&rust_null, &int_null);
    assert_eq!(proto_null.value(), Ok(None));
}

#[test]
fn typed_value_equality_normalizes_map_nulls_and_checks_length() {
    let map_type = FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true));
    let rust_map = TypedValue::new(
        map_type.clone(),
        Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
    )
    .expect("rust map");
    let other_sdk_map = decode_proto(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            proto_atomic_type(proto::AtomicType::Int64, true),
        ),
        proto_map_value(vec![(Some(proto_string("k")), None)]),
    );
    assert_eq_sym(&rust_map, &other_sdk_map);

    let rust_schema = Schema::new(Vec::new()).with_option(SchemaOption::new("m", rust_map.clone()));
    let proto_schema =
        Schema::new(Vec::new()).with_option(SchemaOption::new("m", other_sdk_map.clone()));
    assert_eq_sym(&rust_schema, &proto_schema);

    let non_null_map = TypedValue::new(
        map_type.clone(),
        Some(FieldValue::Map(vec![(
            FieldValue::from("k"),
            Some(FieldValue::Int64(1)),
        )])),
    )
    .expect("non-null map");
    let diff_key_map = TypedValue::new(
        map_type.clone(),
        Some(FieldValue::Map(vec![(FieldValue::from("other"), None)])),
    )
    .expect("diff-key map");
    let two_entry_map = TypedValue::new(
        map_type,
        Some(FieldValue::Map(vec![
            (FieldValue::from("k"), None),
            (FieldValue::from("extra"), Some(FieldValue::Int64(2))),
        ])),
    )
    .expect("two-entry map");
    assert_ne_sym(&rust_map, &non_null_map);
    assert_ne_sym(&other_sdk_map, &non_null_map);
    assert_ne_sym(&rust_map, &diff_key_map);
    assert_ne_sym(&other_sdk_map, &diff_key_map);
    assert_ne_sym(&rust_map, &two_entry_map);
    assert_ne_sym(&other_sdk_map, &two_entry_map);
}

#[test]
fn typed_value_equality_normalizes_nullable_logical_wrappers_and_distinguishes_values() {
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
    let rust_null = TypedValue::new(logical_type, None).expect("rust null");
    let proto_none = decode_proto(logical_proto_type.clone(), proto_logical_value(None));
    let proto_empty = decode_proto(
        logical_proto_type.clone(),
        proto_logical_value(Some(proto::FieldValue::default())),
    );
    let rebuilt = TypedValue::new(
        proto_none.field_type().clone(),
        proto_none.value().expect("decodes to None"),
    )
    .expect("rebuilt");
    assert_eq_sym(&rebuilt, &proto_none);
    assert_eq_sym(&rust_null, &proto_none);
    assert_eq_sym(&rust_null, &proto_empty);
    assert_eq_sym(&proto_none, &proto_empty);

    let logical_a = decode_proto(
        logical_proto_type.clone(),
        proto_logical_value(Some(proto_string("a"))),
    );
    let logical_b = decode_proto(
        logical_proto_type.clone(),
        proto_logical_value(Some(proto_string("b"))),
    );
    let wrong_kind = decode_proto(logical_proto_type, proto_string("x"));
    assert_ne_sym(&proto_none, &logical_a);
    assert_ne_sym(&logical_a, &logical_b);
    assert_ne_sym(&proto_none, &wrong_kind);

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
    let nested_rust = TypedValue::new(nested_type, None).expect("nested null");
    let nested_one = decode_proto(nested_proto_type.clone(), proto_logical_value(None));
    let nested_two = decode_proto(
        nested_proto_type.clone(),
        proto_logical_value(Some(proto_logical_value(None))),
    );
    let nested_non_null = decode_proto(
        nested_proto_type,
        proto_logical_value(Some(proto_logical_value(Some(proto_string("a"))))),
    );
    assert_eq_sym(&nested_rust, &nested_one);
    assert_eq_sym(&nested_rust, &nested_two);
    assert_eq_sym(&nested_one, &nested_two);
    assert_ne_sym(&nested_rust, &nested_non_null);
    assert_ne_sym(&nested_two, &nested_non_null);
}

#[test]
fn typed_value_equality_rejects_logical_null_when_non_nullable_or_non_logical() {
    // Nullable outer logical type with non-nullable representation: wrapper null is invalid.
    let outer_nullable = FieldType::logical(
        "beam:logical_type:fixed_char:v1",
        Vec::new(),
        FieldType::string(),
    )
    .with_nullable(true);
    let rust_null = TypedValue::new(outer_nullable, None).expect("rust null");
    let outer_proto = proto_logical_type(
        "beam:logical_type:fixed_char:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, false),
    );
    let wrapped_none = decode_proto(outer_proto.clone(), proto_logical_value(None));
    let wrapped_empty = decode_proto(
        outer_proto,
        proto_logical_value(Some(proto::FieldValue::default())),
    );
    assert_eq_sym(&wrapped_none, &wrapped_empty);
    assert_ne_sym(&rust_null, &wrapped_none);
    assert_ne_sym(&rust_null, &wrapped_empty);

    // Non-nullable outer logical type with nullable representation.
    let non_nullable_proto = proto_logical_type(
        "beam:logical_type:custom:v1",
        false,
        proto_atomic_type(proto::AtomicType::String, true),
    );
    let top_none = decode_option_value(non_nullable_proto.clone(), None);
    let inner_none = decode_proto(non_nullable_proto, proto_logical_value(None));
    assert_ne_sym(&top_none, &inner_none);

    // Stray LogicalTypeValue under a non-logical nullable FieldType is not equal to None.
    let str_null =
        TypedValue::new(FieldType::nullable_atomic(AtomicType::String), None).expect("str null");
    let stray = decode_proto(
        proto_atomic_type(proto::AtomicType::String, true),
        proto_logical_value(None),
    );
    assert_ne_sym(&str_null, &stray);
}

#[test]
fn typed_value_equality_normalizes_nulls_inside_containers() {
    let map_pair = ElemPair {
        field_type: FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true)),
        proto_type: proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            proto_atomic_type(proto::AtomicType::Int64, true),
        ),
        rust_val: Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
        rust_other: Some(FieldValue::Map(vec![(
            FieldValue::from("k"),
            Some(FieldValue::Int64(9)),
        )])),
        proto_val: proto_map_value(vec![(Some(proto_string("k")), None)]),
    };
    assert_container_eq_normalizes(&map_pair);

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
    let logical_pair = ElemPair {
        field_type: logical_type.clone(),
        proto_type: logical_proto_type.clone(),
        rust_val: None,
        rust_other: Some(FieldValue::from("a")),
        proto_val: proto_logical_value(None),
    };
    assert_container_eq_normalizes(&logical_pair);

    // Propagate representation and map key FieldTypes through Logical<Array> and Map<Array, _>.
    let wrapped_null = proto_logical_value(None);
    let rust_logical_arr = TypedValue::new(
        FieldType::logical(
            "beam:logical_type:wrap_arr:v1",
            Vec::new(),
            FieldType::array(logical_type.clone()),
        ),
        Some(FieldValue::Array(vec![None])),
    )
    .expect("logical array");
    let proto_logical_arr = decode_proto(
        proto_logical_type(
            "beam:logical_type:wrap_arr:v1",
            false,
            proto_array_type(logical_proto_type.clone()),
        ),
        proto_logical_value(Some(proto_array_value(vec![wrapped_null.clone()]))),
    );
    assert_eq_sym(&rust_logical_arr, &proto_logical_arr);

    let rust_key_map = TypedValue::new(
        FieldType::map(FieldType::array(logical_type), FieldType::int64()),
        Some(FieldValue::Map(vec![(
            FieldValue::Array(vec![None]),
            Some(FieldValue::Int64(1)),
        )])),
    )
    .expect("map with composite logical key");
    let proto_key_map = decode_proto(
        proto_map_type(
            proto_array_type(logical_proto_type),
            proto_atomic_type(proto::AtomicType::Int64, false),
        ),
        proto_map_value(vec![(
            Some(proto_array_value(vec![wrapped_null])),
            Some(proto_i64(1)),
        )]),
    );
    assert_eq_sym(&rust_key_map, &proto_key_map);
}

#[test]
fn typed_value_equality_compares_all_elements_when_proto_row_count_mismatches() {
    let logical_proto_type = proto_logical_type(
        "beam:logical_type:custom:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, true),
    );
    let wrapped_null = proto_logical_value(None);
    let row_ft = proto_row_type(&[("f", logical_proto_type)]);
    let one_val = decode_proto(row_ft.clone(), proto_row_value(vec![wrapped_null.clone()]));
    let extra_a = decode_proto(
        row_ft.clone(),
        proto_row_value(vec![wrapped_null.clone(), proto_i64(1)]),
    );
    let extra_b = decode_proto(row_ft, proto_row_value(vec![wrapped_null, proto_i64(2)]));
    assert_ne_sym(&one_val, &extra_a);
    assert_eq!(extra_a, extra_a);
    assert_ne_sym(&extra_a, &extra_b);
}
