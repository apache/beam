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

use beam_core::schema::{FieldType, FieldValue, Row, Schema, SchemaError, TypeInfo};

use super::common::{
    assert_eq_sym, assert_ne_sym, id_and_name, nan_option_schema, type_mismatch, unexpected_null,
};

#[test]
fn row_new_exposes_schema_values_and_slot_lookups() {
    let schema = id_and_name();
    let row = Row::new(Arc::clone(&schema), vec![Some(FieldValue::Int64(7)), None])
        .expect("matching value count builds row");

    assert!(Arc::ptr_eq(row.schema(), &schema));
    assert_eq!(row.values(), &[Some(FieldValue::Int64(7)), None]);
    assert_eq!(row.get_value_by_index(0), Some(&Some(FieldValue::Int64(7))));
    assert_eq!(row.get_value_by_index(1), Some(&None));
    assert_eq!(row.get_value_by_index(2), None);
    assert_eq!(row.get_value("id"), Some(&Some(FieldValue::Int64(7))));
    assert_eq!(row.get_value("name"), Some(&None));
    assert_eq!(row.get_value("missing"), None);
    assert_eq!(row.into_values(), vec![Some(FieldValue::Int64(7)), None]);
}

#[test]
fn row_new_rejects_too_few_and_too_many_values() {
    let schema = id_and_name();
    for (values, actual) in [
        (vec![Some(FieldValue::Int64(1))], 1),
        (
            vec![Some(FieldValue::Int64(1)), None, Some(FieldValue::Int64(3))],
            3,
        ),
    ] {
        assert_eq!(
            Row::new(Arc::clone(&schema), values),
            Err(SchemaError::ValueCountMismatch {
                expected: 2,
                actual,
            })
        );
    }
}

#[test]
fn typed_getters_read_all_supported_field_types() {
    let inner_schema = Arc::new(Schema::builder().field("x", FieldType::int32()).build());
    let inner_row = Row::builder(Arc::clone(&inner_schema))
        .with_value(5i32)
        .build()
        .expect("inner row");
    let schema = Arc::new(
        Schema::builder()
            .field("i8", FieldType::byte())
            .field("i16", FieldType::int16())
            .field("i32", FieldType::int32())
            .field("i64", FieldType::int64())
            .field("f32", FieldType::float())
            .field("f64", FieldType::double())
            .field("flag", FieldType::boolean())
            .field("text", FieldType::string())
            .field("raw", FieldType::bytes())
            .field(
                "array",
                FieldType::array(FieldType::int32().with_nullable(true)),
            )
            .field(
                "map",
                FieldType::map(FieldType::string(), FieldType::int64()),
            )
            .field("nested", FieldType::row(inner_schema))
            .build(),
    );
    let row = Row::builder(schema)
        .with_value(-4i8)
        .with_value(-3i16)
        .with_value(9i32)
        .with_value(42i64)
        .with_value(1.5f32)
        .with_value(98.5f64)
        .with_value(true)
        .with_value("Alice")
        .with_value(vec![1u8, 2, 3])
        .with_value(FieldValue::Array(vec![Some(FieldValue::Int32(1)), None]))
        .with_value(FieldValue::Map(vec![(
            FieldValue::from("k"),
            Some(FieldValue::Int64(2)),
        )]))
        .with_value(inner_row.clone())
        .build()
        .expect("row builds");

    assert_eq!(row.get_i8("i8"), Ok(Some(-4)));
    assert_eq!(row.get_i16("i16"), Ok(Some(-3)));
    assert_eq!(row.get_i32("i32"), Ok(Some(9)));
    assert_eq!(row.get_i64("i64"), Ok(Some(42)));
    assert_eq!(row.get_f32("f32"), Ok(Some(1.5)));
    assert_eq!(row.get_f64("f64"), Ok(Some(98.5)));
    assert_eq!(row.get_bool("flag"), Ok(Some(true)));
    assert_eq!(row.get_string("text"), Ok(Some("Alice")));
    assert_eq!(row.get_bytes("raw"), Ok(Some(&[1u8, 2, 3][..])));
    assert_eq!(
        row.get_array("array"),
        Ok(Some(&[Some(FieldValue::Int32(1)), None][..]))
    );
    assert_eq!(
        row.get_map("map"),
        Ok(Some(
            &[(FieldValue::from("k"), Some(FieldValue::Int64(2)))][..]
        ))
    );
    assert_eq!(row.get_row("nested"), Ok(Some(&inner_row)));
}

#[test]
fn typed_getters_widen_int32_to_i64_and_float_to_f64_only() {
    let schema = Arc::new(
        Schema::builder()
            .field("i8", FieldType::byte())
            .field("i16", FieldType::int16())
            .field("i32", FieldType::int32())
            .field("f32", FieldType::float())
            .build(),
    );
    let row = Row::builder(schema)
        .with_value(-4i8)
        .with_value(-3i16)
        .with_value(9i32)
        .with_value(1.5f32)
        .build()
        .expect("row builds");

    assert_eq!(row.get_i64("i32"), Ok(Some(9)));
    assert_eq!(row.get_f64("f32"), Ok(Some(1.5)));
    assert_eq!(row.get_i16("i8"), Err(type_mismatch("i8", "INT16", "BYTE")));
    assert_eq!(
        row.get_i8("i16"),
        Err(type_mismatch("i16", "BYTE", "INT16"))
    );
    assert_eq!(
        row.get_i32("i16"),
        Err(type_mismatch("i16", "INT32", "INT16"))
    );
    assert_eq!(
        row.get_i64("i8"),
        Err(type_mismatch("i8", "INT64 or INT32", "BYTE"))
    );
    assert_eq!(
        row.get_i64("i16"),
        Err(type_mismatch("i16", "INT64 or INT32", "INT16"))
    );
    assert_eq!(
        row.get_f32("i32"),
        Err(type_mismatch("i32", "FLOAT", "INT32"))
    );
    assert_eq!(
        row.get_f64("i32"),
        Err(type_mismatch("i32", "DOUBLE or FLOAT", "INT32"))
    );
}

#[test]
fn typed_getters_handle_null_fields_with_schema_type_checks() {
    let nested_logical = FieldType::logical(
        "beam:logical_type:outer:v1",
        Vec::new(),
        FieldType::logical("beam:logical_type:inner:v1", Vec::new(), FieldType::int64()),
    );
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("name", FieldType::string())
            .nullable_field("i32_col", FieldType::int32())
            .nullable_field("f32_col", FieldType::float())
            .nullable_field("arr", FieldType::array(FieldType::int32()))
            .nullable_field(
                "seq",
                FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int32())), false),
            )
            .nullable_field("ts", nested_logical)
            .build(),
    );
    let row = Row::builder(schema)
        .with_null()
        .with_null()
        .with_null()
        .with_null()
        .with_null()
        .with_null()
        .build()
        .expect("nullable row builds");

    assert_eq!(row.get_string("name"), Ok(None));
    assert_eq!(row.get_i64("i32_col"), Ok(None));
    assert_eq!(row.get_f64("f32_col"), Ok(None));
    assert_eq!(row.get_array("arr"), Ok(None));
    assert_eq!(row.get_array("seq"), Ok(None));
    assert_eq!(row.get_i64("ts"), Ok(None));
    assert_eq!(
        row.get_i64("name"),
        Err(type_mismatch("name", "INT64 or INT32", "STRING?"))
    );
    assert_eq!(
        row.get_map("seq"),
        Err(type_mismatch("seq", "MAP", "ITERABLE<INT32>?"))
    );
}

#[test]
fn typed_getters_reject_unknown_field_and_mismatched_values() {
    let schema = Arc::new(
        Schema::builder()
            .field("text", FieldType::string())
            .field(
                "map",
                FieldType::map(FieldType::string(), FieldType::int64()),
            )
            .build(),
    );
    let row = Row::builder(schema)
        .with_value("secret-payload")
        .with_value(FieldValue::Map(Vec::new()))
        .build()
        .expect("row builds");

    assert_eq!(
        row.get_string("missing"),
        Err(SchemaError::FieldNotFound("missing".to_string()))
    );
    assert_eq!(
        row.get_i64("text"),
        Err(type_mismatch("text", "INT64 or INT32", "STRING"))
    );
    assert_eq!(
        row.get_array("map"),
        Err(type_mismatch(
            "map",
            "ARRAY or ITERABLE",
            "MAP<STRING, INT64>"
        ))
    );
}

#[test]
fn typed_getters_check_schema_type_even_when_slot_holds_some() {
    let logical_ts = FieldType::logical(
        "beam:logical_type:millis_instant:v1",
        Vec::new(),
        FieldType::int64(),
    );
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("id", FieldType::int64())
            .field("ts", logical_ts)
            .build(),
    );
    let mismatched = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::from("oops")),
            Some(FieldValue::Int64(1_000)),
        ],
    )
    .expect("Row::new checks count only");
    assert_eq!(
        mismatched.get_string("id"),
        Err(type_mismatch("id", "STRING", "INT64?"))
    );
    assert_eq!(
        mismatched.get_i64("id"),
        Err(type_mismatch("id", "INT64", "STRING"))
    );
    assert_eq!(mismatched.get_i64("ts"), Ok(Some(1_000)));
    assert_eq!(
        mismatched.get_string("ts"),
        Err(type_mismatch(
            "ts",
            "STRING",
            "LOGICAL<beam:logical_type:millis_instant:v1>"
        ))
    );

    let narrowed_int = Row::new(
        schema,
        vec![Some(FieldValue::Int32(42)), Some(FieldValue::Int64(0))],
    )
    .expect("Row::new checks count only");
    assert_eq!(
        narrowed_int.get_i32("id"),
        Err(type_mismatch("id", "INT32", "INT64?"))
    );
}

#[test]
fn widening_getters_reject_cross_mismatched_schema_and_value_variants() {
    let schema = Arc::new(
        Schema::builder()
            .field("i32_col", FieldType::int32())
            .field("i64_col", FieldType::int64())
            .field("f32_col", FieldType::float())
            .field("f64_col", FieldType::double())
            .build(),
    );
    let swapped = Row::new(
        schema,
        vec![
            Some(FieldValue::Int64(i64::MAX)),
            Some(FieldValue::Int32(7)),
            Some(FieldValue::Double(1e300)),
            Some(FieldValue::Float(1.5)),
        ],
    )
    .expect("Row::new checks count only");
    assert_eq!(
        swapped.get_i64("i32_col"),
        Err(type_mismatch("i32_col", "INT32", "INT64"))
    );
    assert_eq!(
        swapped.get_i64("i64_col"),
        Err(type_mismatch("i64_col", "INT64", "INT32"))
    );
    assert_eq!(
        swapped.get_f64("f32_col"),
        Err(type_mismatch("f32_col", "FLOAT", "DOUBLE"))
    );
    assert_eq!(
        swapped.get_f64("f64_col"),
        Err(type_mismatch("f64_col", "DOUBLE", "FLOAT"))
    );
}

#[test]
fn typed_getters_reject_null_in_non_nullable_field_from_row_new() {
    let corrupt = Row::new(id_and_name(), vec![None, None]).expect("Row::new checks count only");
    assert_eq!(
        corrupt.get_i64("id"),
        Err(unexpected_null("INT64 (field 'id')"))
    );
    assert_eq!(corrupt.get_string("name"), Ok(None));
}

#[test]
fn get_row_checks_nested_schema_by_pointer_and_structural_equality() {
    let inner = Arc::new(Schema::builder().field("x", FieldType::int32()).build());
    let outer = Arc::new(
        Schema::builder()
            .field("child", FieldType::row(Arc::clone(&inner)))
            .build(),
    );

    let equal_child = Row::builder(Arc::new((*inner).clone()))
        .with_value(7i32)
        .build()
        .expect("equal child");
    let ok_outer = Row::new(
        Arc::clone(&outer),
        vec![Some(FieldValue::Row(equal_child.clone()))],
    )
    .expect("Row::new");
    assert_eq!(ok_outer.get_row("child"), Ok(Some(&equal_child)));

    let other = Arc::new(Schema::builder().field("y", FieldType::string()).build());
    let wrong_child = Row::builder(other).with_value("bad").build().expect("row");
    let bad_outer = Row::new(outer, vec![Some(FieldValue::Row(wrong_child))]).expect("Row::new");
    assert_eq!(
        bad_outer.get_row("child"),
        Err(type_mismatch(
            "child",
            &FieldType::row(inner).type_info.to_string(),
            "ROW"
        ))
    );

    let nan_inner = nan_option_schema();
    let nan_outer = Arc::new(
        Schema::builder()
            .field("child", FieldType::row(Arc::clone(&nan_inner)))
            .build(),
    );
    let nan_child = Row::builder(nan_inner)
        .with_value(9i64)
        .build()
        .expect("row");
    let nan_row =
        Row::new(nan_outer, vec![Some(FieldValue::Row(nan_child.clone()))]).expect("Row::new");
    assert_eq!(nan_row, nan_row);
    assert_eq!(nan_row.get_row("child"), Ok(Some(&nan_child)));
}

#[test]
fn row_equality_checks_schema_by_pointer_or_structure_and_values() {
    let schema_a = id_and_name();
    let schema_b = Arc::new((*schema_a).clone());
    let other_schema = Arc::new(
        Schema::builder()
            .field("other_id", FieldType::int64())
            .nullable_field("name", FieldType::string())
            .build(),
    );
    let make = |schema, id| {
        Row::builder(schema)
            .with_value(id)
            .with_null()
            .build()
            .expect("row")
    };

    let row_a = make(Arc::clone(&schema_a), 1i64);
    assert_eq_sym(&row_a, &make(schema_b, 1i64));
    assert_ne_sym(&row_a, &make(schema_a, 2i64));
    assert_ne_sym(&row_a, &make(other_schema, 1i64));

    let nan_schema = nan_option_schema();
    let nan_same = Row::builder(Arc::clone(&nan_schema))
        .with_value(7i64)
        .build()
        .expect("nan same");
    let nan_copy = Row::builder(Arc::clone(&nan_schema))
        .with_value(7i64)
        .build()
        .expect("nan copy");
    let nan_diff = Row::builder(nan_schema)
        .with_value(8i64)
        .build()
        .expect("nan diff");

    assert_eq_sym(&nan_same, &nan_copy);
    assert_ne_sym(&nan_same, &nan_diff);
}

#[test]
fn field_value_display_formats_scalars_strings_and_hex_bytes() {
    let cases = [
        (FieldValue::Byte(-5), "-5"),
        (FieldValue::Int16(12), "12"),
        (FieldValue::Int32(34), "34"),
        (FieldValue::Int64(56), "56"),
        (FieldValue::Float(1.5), "1.5"),
        (FieldValue::Double(2.25), "2.25"),
        (FieldValue::String("hi".to_string()), "\"hi\""),
        (FieldValue::Boolean(false), "false"),
        (FieldValue::Bytes(Vec::new()), "0x"),
        (FieldValue::Bytes(vec![0x00, 0x0a, 0xff]), "0x000aff"),
    ];
    for (value, expected) in cases {
        assert_eq!(value.to_string(), expected);
    }
}
