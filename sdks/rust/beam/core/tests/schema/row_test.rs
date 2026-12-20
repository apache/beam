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
    FieldType, FieldValue, Row, Schema, SchemaError, SchemaOption, TypeInfo, TypedValue,
};

use super::common::id_and_name;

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
    assert_eq!(
        Row::new(Arc::clone(&schema), vec![Some(FieldValue::Int64(1))]),
        Err(SchemaError::ValueCountMismatch {
            expected: 2,
            actual: 1,
        })
    );
    assert_eq!(
        Row::new(
            schema,
            vec![Some(FieldValue::Int64(1)), None, Some(FieldValue::Int64(3))],
        ),
        Err(SchemaError::ValueCountMismatch {
            expected: 2,
            actual: 3,
        })
    );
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
    assert_eq!(
        row.get_i16("i8"),
        Err(SchemaError::TypeMismatch {
            field: "i8".to_string(),
            expected: "INT16".to_string(),
            actual: "BYTE".to_string(),
        })
    );
    assert_eq!(
        row.get_i8("i16"),
        Err(SchemaError::TypeMismatch {
            field: "i16".to_string(),
            expected: "BYTE".to_string(),
            actual: "INT16".to_string(),
        })
    );
    assert_eq!(
        row.get_f32("i32"),
        Err(SchemaError::TypeMismatch {
            field: "i32".to_string(),
            expected: "FLOAT".to_string(),
            actual: "INT32".to_string(),
        })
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
        Err(SchemaError::TypeMismatch {
            field: "name".to_string(),
            expected: "INT64 or INT32".to_string(),
            actual: "STRING?".to_string(),
        })
    );
    assert_eq!(
        row.get_map("seq"),
        Err(SchemaError::TypeMismatch {
            field: "seq".to_string(),
            expected: "MAP".to_string(),
            actual: "ITERABLE<INT32>?".to_string(),
        })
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
        Err(SchemaError::TypeMismatch {
            field: "text".to_string(),
            expected: "INT64 or INT32".to_string(),
            actual: "STRING".to_string(),
        })
    );
    assert_eq!(
        row.get_array("map"),
        Err(SchemaError::TypeMismatch {
            field: "map".to_string(),
            expected: "ARRAY or ITERABLE".to_string(),
            actual: "MAP<STRING, INT64>".to_string(),
        })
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
    let mismatched_str = Row::new(
        Arc::clone(&schema),
        vec![
            Some(FieldValue::from("oops")),
            Some(FieldValue::Int64(1_000)),
        ],
    )
    .expect("Row::new checks count only");
    assert_eq!(
        mismatched_str.get_string("id"),
        Err(SchemaError::TypeMismatch {
            field: "id".to_string(),
            expected: "STRING".to_string(),
            actual: "INT64?".to_string(),
        })
    );
    assert_eq!(
        mismatched_str.get_i64("id"),
        Err(SchemaError::TypeMismatch {
            field: "id".to_string(),
            expected: "INT64".to_string(),
            actual: "STRING".to_string(),
        })
    );
    assert_eq!(mismatched_str.get_i64("ts"), Ok(Some(1_000)));
    assert_eq!(
        mismatched_str.get_string("ts"),
        Err(SchemaError::TypeMismatch {
            field: "ts".to_string(),
            expected: "STRING".to_string(),
            actual: "LOGICAL<beam:logical_type:millis_instant:v1>".to_string(),
        })
    );

    let narrowed_int = Row::new(
        schema,
        vec![Some(FieldValue::Int32(42)), Some(FieldValue::Int64(0))],
    )
    .expect("Row::new checks count only");
    assert_eq!(
        narrowed_int.get_i32("id"),
        Err(SchemaError::TypeMismatch {
            field: "id".to_string(),
            expected: "INT32".to_string(),
            actual: "INT64?".to_string(),
        })
    );
    assert_eq!(
        narrowed_int.get_i64("id"),
        Err(SchemaError::TypeMismatch {
            field: "id".to_string(),
            expected: "INT64".to_string(),
            actual: "INT32".to_string(),
        })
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
        Err(SchemaError::TypeMismatch {
            field: "i32_col".to_string(),
            expected: "INT32".to_string(),
            actual: "INT64".to_string(),
        })
    );
    assert_eq!(
        swapped.get_i64("i64_col"),
        Err(SchemaError::TypeMismatch {
            field: "i64_col".to_string(),
            expected: "INT64".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        swapped.get_f64("f32_col"),
        Err(SchemaError::TypeMismatch {
            field: "f32_col".to_string(),
            expected: "FLOAT".to_string(),
            actual: "DOUBLE".to_string(),
        })
    );
    assert_eq!(
        swapped.get_f64("f64_col"),
        Err(SchemaError::TypeMismatch {
            field: "f64_col".to_string(),
            expected: "DOUBLE".to_string(),
            actual: "FLOAT".to_string(),
        })
    );
}

#[test]
fn typed_getters_reject_null_in_non_nullable_field_from_row_new() {
    let schema = id_and_name();
    let corrupt = Row::new(schema, vec![None, None]).expect("Row::new checks count only");
    assert_eq!(
        corrupt.get_i64("id"),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64 (field 'id')".to_string(),
        })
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

    let distinct_equal = Arc::new((*inner).clone());
    let equal_child = Row::builder(distinct_equal)
        .with_value(7i32)
        .build()
        .expect("equal child");
    let ok_outer = Row::new(
        Arc::clone(&outer),
        vec![Some(FieldValue::Row(equal_child.clone()))],
    )
    .expect("Row::new");
    assert_eq!(ok_outer.get_row("child"), Ok(Some(&equal_child)));

    let other_schema = Arc::new(Schema::builder().field("y", FieldType::string()).build());
    let wrong_child = Row::builder(other_schema)
        .with_value("bad")
        .build()
        .expect("wrong child");
    let bad_outer = Row::new(outer, vec![Some(FieldValue::Row(wrong_child))]).expect("Row::new");
    assert_eq!(
        bad_outer.get_row("child"),
        Err(SchemaError::TypeMismatch {
            field: "child".to_string(),
            expected: FieldType::row(inner).type_info.to_string(),
            actual: "ROW".to_string(),
        })
    );

    let nan_opt = SchemaOption::new(
        "nan",
        TypedValue::new(FieldType::double(), Some(FieldValue::Double(f64::NAN))).expect("nan"),
    );
    let nan_inner = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .option(nan_opt)
            .build(),
    );
    let nan_outer = Arc::new(
        Schema::builder()
            .field("child", FieldType::row(Arc::clone(&nan_inner)))
            .build(),
    );
    let nan_child = Row::builder(nan_inner)
        .with_value(9i64)
        .build()
        .expect("nan child");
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

    let row_a = Row::builder(Arc::clone(&schema_a))
        .with_value(1i64)
        .with_null()
        .build()
        .expect("row a");
    let row_b = Row::builder(schema_b)
        .with_value(1i64)
        .with_null()
        .build()
        .expect("row b");
    let row_diff_val = Row::builder(schema_a)
        .with_value(2i64)
        .with_null()
        .build()
        .expect("row diff val");
    let row_diff_schema = Row::builder(other_schema)
        .with_value(1i64)
        .with_null()
        .build()
        .expect("row diff schema");

    assert_eq!(row_a, row_b);
    assert_ne!(row_a, row_diff_val);
    assert_ne!(row_a, row_diff_schema);

    let nan_opt = SchemaOption::new(
        "nan",
        TypedValue::new(FieldType::double(), Some(FieldValue::Double(f64::NAN))).expect("nan"),
    );
    let nan_schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .option(nan_opt)
            .build(),
    );
    let nan_same = Row::builder(Arc::clone(&nan_schema))
        .with_value(7i64)
        .build()
        .expect("nan same");
    let nan_same_copy = Row::builder(Arc::clone(&nan_schema))
        .with_value(7i64)
        .build()
        .expect("nan same copy");
    let nan_diff = Row::builder(nan_schema)
        .with_value(8i64)
        .build()
        .expect("nan diff");

    assert_eq!(nan_same, nan_same_copy);
    assert_ne!(nan_same, nan_diff);
}

#[test]
fn field_value_from_conversions_cover_all_supported_types() {
    let inner = Row::builder(Arc::new(Schema::new(Vec::new())))
        .build()
        .expect("empty row");
    assert_eq!(FieldValue::from("a"), FieldValue::String("a".to_string()));
    assert_eq!(
        FieldValue::from("b".to_string()),
        FieldValue::String("b".to_string())
    );
    assert_eq!(FieldValue::from(-1i8), FieldValue::Byte(-1));
    assert_eq!(FieldValue::from(-2i16), FieldValue::Int16(-2));
    assert_eq!(FieldValue::from(-3i32), FieldValue::Int32(-3));
    assert_eq!(FieldValue::from(-4i64), FieldValue::Int64(-4));
    assert_eq!(FieldValue::from(1.25f32), FieldValue::Float(1.25));
    assert_eq!(FieldValue::from(2.5f64), FieldValue::Double(2.5));
    assert_eq!(FieldValue::from(true), FieldValue::Boolean(true));
    assert_eq!(
        FieldValue::from(vec![0xau8, 0xbu8]),
        FieldValue::Bytes(vec![0xa, 0xb])
    );
    assert_eq!(FieldValue::from(inner.clone()), FieldValue::Row(inner));
}

#[test]
fn field_value_display_formats_scalars_bytes_and_containers() {
    let inner = Row::builder(Arc::new(Schema::new(Vec::new())))
        .build()
        .expect("empty row");
    assert_eq!(FieldValue::Byte(-5).to_string(), "-5");
    assert_eq!(FieldValue::Int16(12).to_string(), "12");
    assert_eq!(FieldValue::Int32(34).to_string(), "34");
    assert_eq!(FieldValue::Int64(56).to_string(), "56");
    assert_eq!(FieldValue::Float(1.5).to_string(), "1.5");
    assert_eq!(FieldValue::Double(2.25).to_string(), "2.25");
    assert_eq!(FieldValue::String("hi".to_string()).to_string(), "\"hi\"");
    assert_eq!(FieldValue::Boolean(false).to_string(), "false");
    assert_eq!(FieldValue::Bytes(Vec::new()).to_string(), "0x");
    assert_eq!(
        FieldValue::Bytes(vec![0x00, 0x0a, 0xff]).to_string(),
        "0x000aff"
    );
    assert!(
        !FieldValue::Array(vec![Some(FieldValue::Int32(1))])
            .to_string()
            .is_empty()
    );
    assert!(
        !FieldValue::Map(vec![(FieldValue::from("k"), None)])
            .to_string()
            .is_empty()
    );
    assert!(!FieldValue::Row(inner).to_string().is_empty());
}
