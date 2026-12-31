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

use beam_core::schema::{AtomicType, FieldType, FieldValue, Row, Schema, SchemaOption, TypedValue};
use beam_model::pipeline as proto;

use super::common::{
    assert_eq_sym, assert_ne_sym, decode_option_value, decode_proto, iterable, logical,
    proto_array_value, proto_i64, proto_iterable_value, proto_logical_value, proto_map_value,
    proto_row_value, proto_string, unexpected_null,
};

fn nullable_custom_logical() -> FieldType {
    logical(
        "beam:logical_type:custom:v1",
        FieldType::string().with_nullable(true),
    )
    .with_nullable(true)
}

struct ElemPair {
    field_type: FieldType,
    rust_val: Option<FieldValue>,
    rust_other: Option<FieldValue>,
    proto_val: proto::FieldValue,
}

/// Checks normalized equality and inequality across Array, Iterable, Map, Row, and Logical.
fn assert_container_eq_normalizes(p: &ElemPair) {
    for (seq_type, proto_seq) in [
        (
            FieldType::array(p.field_type.clone()),
            proto_array_value(vec![p.proto_val.clone()]),
        ),
        (
            iterable(p.field_type.clone()),
            proto_iterable_value(vec![p.proto_val.clone()]),
        ),
    ] {
        let rust_seq = TypedValue::new(
            seq_type.clone(),
            Some(FieldValue::Array(vec![p.rust_val.clone()])),
        )
        .expect("rust seq");
        let proto_seq = decode_proto(&seq_type, proto_seq);
        let diff_seq = TypedValue::new(
            seq_type,
            Some(FieldValue::Array(vec![p.rust_other.clone()])),
        )
        .expect("diff seq");
        assert_eq_sym(&rust_seq, &proto_seq);
        assert_ne_sym(&rust_seq, &diff_seq);
    }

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
        &map_type,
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
    let row_type = FieldType::row(Arc::clone(&row_schema));
    let build_row_tv = |val: Option<FieldValue>| {
        let row = Row::new(Arc::clone(&row_schema), vec![val]).expect("row");
        TypedValue::new(row_type.clone(), Some(FieldValue::Row(row))).expect("row tv")
    };
    let rust_row = build_row_tv(p.rust_val.clone());
    let proto_row = decode_proto(&row_type, proto_row_value(vec![p.proto_val.clone()]));
    let diff_row = build_row_tv(p.rust_other.clone());
    assert_eq_sym(&rust_row, &proto_row);
    assert_ne_sym(&rust_row, &diff_row);

    if let (Some(rust_v), Some(other_v)) = (&p.rust_val, &p.rust_other) {
        let logical_type = logical("beam:logical_type:wrap:v1", p.field_type.clone());
        let rust_logical =
            TypedValue::new(logical_type.clone(), Some(rust_v.clone())).expect("logical");
        let proto_logical = decode_proto(
            &logical_type,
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
    let proto_null = decode_proto(&nullable_str, proto::FieldValue::default());
    let non_null = TypedValue::new(nullable_str, Some(FieldValue::from("a"))).expect("a");

    assert_eq_sym(&rust_null, &proto_null);
    assert_ne_sym(&rust_null, &non_null);
    assert_ne_sym(&proto_null, &non_null);
    assert_eq!(proto_null.value(), Ok(None));
}

#[test]
fn typed_value_equality_normalizes_map_nulls() {
    let map_type = FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true));
    let rust_map = TypedValue::new(
        map_type.clone(),
        Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
    )
    .expect("rust map");
    let other_sdk_map = decode_proto(
        &map_type,
        proto_map_value(vec![(Some(proto_string("k")), None)]),
    );
    assert_eq_sym(&rust_map, &other_sdk_map);

    let rust_schema = Schema::new(Vec::new()).with_option(SchemaOption::new("m", rust_map));
    let proto_schema = Schema::new(Vec::new()).with_option(SchemaOption::new("m", other_sdk_map));
    assert_eq_sym(&rust_schema, &proto_schema);
}

#[test]
fn typed_value_equality_normalizes_nullable_logical_wrappers_and_distinguishes_values() {
    let logical_type = nullable_custom_logical();
    let rust_null = TypedValue::new(logical_type.clone(), None).expect("rust null");
    let proto_none = decode_proto(&logical_type, proto_logical_value(None));
    let proto_empty = decode_proto(
        &logical_type,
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

    let logical_a = decode_proto(&logical_type, proto_logical_value(Some(proto_string("a"))));
    let wrong_kind = decode_proto(&logical_type, proto_string("x"));
    assert_ne_sym(&proto_none, &logical_a);
    assert_ne_sym(&proto_none, &wrong_kind);
}

#[test]
fn typed_value_equality_rejects_logical_null_when_non_nullable_or_non_logical() {
    // Nullable outer logical type with non-nullable representation: wrapper null is invalid.
    let outer_nullable =
        logical("beam:logical_type:fixed_char:v1", FieldType::string()).with_nullable(true);
    let rust_null = TypedValue::new(outer_nullable.clone(), None).expect("rust null");
    let wrapped_none = decode_proto(&outer_nullable, proto_logical_value(None));
    let wrapped_empty = decode_proto(
        &outer_nullable,
        proto_logical_value(Some(proto::FieldValue::default())),
    );
    assert_eq_sym(&wrapped_none, &wrapped_empty);
    assert_ne_sym(&rust_null, &wrapped_none);
    assert_ne_sym(&rust_null, &wrapped_empty);

    // Non-nullable outer logical type with nullable representation.
    let non_nullable = logical(
        "beam:logical_type:custom:v1",
        FieldType::string().with_nullable(true),
    );
    let top_none = decode_option_value(&non_nullable, None);
    let inner_none = decode_proto(&non_nullable, proto_logical_value(None));
    assert_ne_sym(&top_none, &inner_none);

    // Stray LogicalTypeValue under a non-logical nullable FieldType is not equal to None.
    let nullable_str = FieldType::nullable_atomic(AtomicType::String);
    let str_null = TypedValue::new(nullable_str.clone(), None).expect("str null");
    let stray = decode_proto(&nullable_str, proto_logical_value(None));
    assert_ne_sym(&str_null, &stray);

    // Map keys reject all nulls, so nullable logical keys do not normalize None to Logical(None).
    let nullable_key_map = FieldType::map(nullable_custom_logical(), FieldType::int64());
    let none_key = decode_proto(
        &nullable_key_map,
        proto_map_value(vec![(None, Some(proto_i64(1)))]),
    );
    let wrapped_key = decode_proto(
        &nullable_key_map,
        proto_map_value(vec![(Some(proto_logical_value(None)), Some(proto_i64(1)))]),
    );
    assert_ne_sym(&none_key, &wrapped_key);
}

#[test]
fn typed_value_equality_and_decode_handle_two_level_logicals() {
    let make_nested = |outer: bool, inner: bool, repr: bool| {
        let ft = logical(
            "beam:logical_type:outer:v1",
            logical(
                "beam:logical_type:inner:v1",
                FieldType::string().with_nullable(repr),
            )
            .with_nullable(inner),
        )
        .with_nullable(outer);
        let top = decode_option_value(&ft, None);
        let one = decode_proto(&ft, proto_logical_value(None));
        let two = decode_proto(&ft, proto_logical_value(Some(proto_logical_value(None))));
        (ft, top, one, two)
    };

    // Logical(true, Logical(true, String(true))): normalizes null at every wrapper depth.
    let (all_nullable_ft, top, one, two) = make_nested(true, true, true);
    let non_null = decode_proto(
        &all_nullable_ft,
        proto_logical_value(Some(proto_logical_value(Some(proto_string("a"))))),
    );
    assert_eq_sym(&top, &one);
    assert_eq_sym(&top, &two);
    assert_eq_sym(&one, &two);
    assert_ne_sym(&top, &non_null);
    assert_ne_sym(&two, &non_null);
    for tv in [top, one, two] {
        assert_eq!(tv.value(), Ok(None));
    }

    // Logical(true, Logical(false, String(true))): all three unequal; only top decodes to None.
    let (_, top, one, two) = make_nested(true, false, true);
    assert_ne_sym(&top, &one);
    assert_ne_sym(&top, &two);
    assert_ne_sym(&one, &two);
    assert_eq!(top.value(), Ok(None));
    assert_eq!(
        one.value(),
        Err(unexpected_null("LOGICAL<beam:logical_type:inner:v1>"))
    );
    assert_eq!(
        two.value(),
        Err(unexpected_null("LOGICAL<beam:logical_type:inner:v1>"))
    );

    // Logical(true, Logical(true, String(false))): top == one (both None), two is invalid.
    let (_, top, one, two) = make_nested(true, true, false);
    assert_eq_sym(&top, &one);
    assert_ne_sym(&top, &two);
    assert_ne_sym(&one, &two);
    assert_eq!(top.value(), Ok(None));
    assert_eq!(one.value(), Ok(None));
    assert_eq!(two.value(), Err(unexpected_null("STRING")));

    // Logical(false, Logical(true, String(true))): one == two, neither equals top; all fail decode.
    let (_, top, one, two) = make_nested(false, true, true);
    assert_ne_sym(&top, &one);
    assert_ne_sym(&top, &two);
    assert_eq_sym(&one, &two);
    for tv in [top, one, two] {
        assert_eq!(
            tv.value(),
            Err(unexpected_null("LOGICAL<beam:logical_type:outer:v1>"))
        );
    }
}

#[test]
fn typed_value_equality_normalizes_nulls_inside_containers() {
    let map_pair = ElemPair {
        field_type: FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true)),
        rust_val: Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
        rust_other: Some(FieldValue::Map(vec![(
            FieldValue::from("k"),
            Some(FieldValue::Int64(9)),
        )])),
        proto_val: proto_map_value(vec![(Some(proto_string("k")), None)]),
    };
    assert_container_eq_normalizes(&map_pair);

    let logical_type = nullable_custom_logical();
    let logical_pair = ElemPair {
        field_type: logical_type.clone(),
        rust_val: None,
        rust_other: Some(FieldValue::from("a")),
        proto_val: proto_logical_value(None),
    };
    assert_container_eq_normalizes(&logical_pair);

    // Propagate representation and map key FieldTypes through Logical<Array> and Map<Array, _>.
    let wrapped_null = proto_logical_value(None);
    let logical_arr_type = logical(
        "beam:logical_type:wrap_arr:v1",
        FieldType::array(logical_type.clone()),
    );
    let rust_logical_arr = TypedValue::new(
        logical_arr_type.clone(),
        Some(FieldValue::Array(vec![None])),
    )
    .expect("logical array");
    let proto_logical_arr = decode_proto(
        &logical_arr_type,
        proto_logical_value(Some(proto_array_value(vec![wrapped_null.clone()]))),
    );
    assert_eq_sym(&rust_logical_arr, &proto_logical_arr);

    let key_map_type = FieldType::map(FieldType::array(logical_type), FieldType::int64());
    let rust_key_map = TypedValue::new(
        key_map_type.clone(),
        Some(FieldValue::Map(vec![(
            FieldValue::Array(vec![None]),
            Some(FieldValue::Int64(1)),
        )])),
    )
    .expect("map with composite logical key");
    let proto_key_map = decode_proto(
        &key_map_type,
        proto_map_value(vec![(
            Some(proto_array_value(vec![wrapped_null])),
            Some(proto_i64(1)),
        )]),
    );
    assert_eq_sym(&rust_key_map, &proto_key_map);
}

#[test]
fn typed_value_equality_compares_all_elements_when_proto_row_count_mismatches() {
    let wrapped_null = proto_logical_value(None);
    let row_ft = FieldType::row(
        Schema::builder()
            .field("f", nullable_custom_logical())
            .build(),
    );
    let one_val = decode_proto(&row_ft, proto_row_value(vec![wrapped_null.clone()]));
    let extra_a = decode_proto(
        &row_ft,
        proto_row_value(vec![wrapped_null.clone(), proto_i64(1)]),
    );
    let extra_b = decode_proto(&row_ft, proto_row_value(vec![wrapped_null, proto_i64(2)]));
    assert_ne_sym(&one_val, &extra_a);
    assert_eq!(extra_a, extra_a);
    assert_ne_sym(&extra_a, &extra_b);
}
