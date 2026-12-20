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
fn row_builder_positional_sets_values_and_nulls() {
    let schema = Arc::new(
        Schema::builder()
            .field("a", FieldType::int32())
            .field("b", FieldType::string())
            .nullable_field("c", FieldType::boolean())
            .build(),
    );
    let row = Row::builder(schema)
        .with_value(123i32)
        .with_value("hello")
        .with_null()
        .build()
        .expect("positional row builds");

    assert_eq!(row.get_i32("a"), Ok(Some(123)));
    assert_eq!(row.get_string("b"), Ok(Some("hello")));
    assert_eq!(row.get_bool("c"), Ok(None));
}

#[test]
fn row_builder_positional_rejects_wrong_count_including_empty_builder() {
    let all_nullable = Arc::new(
        Schema::builder()
            .nullable_field("a", FieldType::int64())
            .nullable_field("b", FieldType::string())
            .build(),
    );
    assert_eq!(
        Row::builder(all_nullable).build(),
        Err(SchemaError::ValueCountMismatch {
            expected: 2,
            actual: 0,
        })
    );
}

#[test]
fn row_builder_positional_rejects_null_for_non_nullable_field() {
    let err = Row::builder(id_and_name()).with_null().with_null().build();
    assert_eq!(
        err,
        Err(SchemaError::UnexpectedNull {
            expected: "INT64 (field 'id')".to_string(),
        })
    );
}

#[test]
fn row_builder_named_orders_fields_and_defaults_omitted_nullable_to_null() {
    let row = Row::builder(id_and_name())
        .with_named("id", Some(7i64))
        .build()
        .expect("named row builds");
    assert_eq!(row.values(), &[Some(FieldValue::Int64(7)), None]);
}

#[test]
fn row_builder_named_overwrites_duplicate_field_and_accepts_explicit_null() {
    let row = Row::builder(id_and_name())
        .with_named("name", Some("Alice"))
        .with_named("name", None::<&str>)
        .with_named("id", Some(10i64))
        .build()
        .expect("explicit null on nullable field succeeds");
    assert_eq!(row.values(), &[Some(FieldValue::Int64(10)), None]);
}

#[test]
fn row_builder_named_rejects_omitted_or_null_non_nullable_field() {
    let schema = Arc::new(
        Schema::builder()
            .field("req_int", FieldType::int64())
            .field("req_str", FieldType::string())
            .build(),
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_named("req_int", Some(10i64))
            .build(),
        Err(SchemaError::UnexpectedNull {
            expected: "STRING (field 'req_str')".to_string(),
        })
    );
    assert_eq!(
        Row::builder(schema)
            .with_named("req_int", None::<i64>)
            .with_named("req_str", Some("ok"))
            .build(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64 (field 'req_int')".to_string(),
        })
    );
}

#[test]
fn row_builder_named_reports_unknown_field_before_missing_required_field() {
    let err = Row::builder(id_and_name())
        .with_named("zeta", Some("z"))
        .with_named("di", Some(1i64))
        .build();
    assert_eq!(err, Err(SchemaError::FieldNotFound("di".to_string())));
}

#[test]
fn row_builder_rejects_mixed_positional_and_named_values() {
    let positional_then_named = Row::builder(id_and_name())
        .with_value(1i64)
        .with_named("name", Some("a"))
        .build();
    assert_eq!(positional_then_named, Err(SchemaError::MixedRowBuilder));

    let named_then_positional = Row::builder(id_and_name())
        .with_named("id", Some(1i64))
        .with_null()
        .build();
    assert_eq!(named_then_positional, Err(SchemaError::MixedRowBuilder));
}

#[test]
fn row_builder_rejects_mismatched_atomic_types_in_positional_and_named_modes() {
    assert_eq!(
        Row::builder(id_and_name())
            .with_value(42)
            .with_null()
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "id".to_string(),
            expected: "INT64".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        Row::builder(id_and_name())
            .with_named("id", Some(1i64))
            .with_named("name", Some(99i32))
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "name".to_string(),
            expected: "STRING?".to_string(),
            actual: "INT32".to_string(),
        })
    );
}

#[test]
fn row_builder_rejects_mismatch_for_every_atomic_type() {
    let cases = [
        (FieldType::byte(), FieldValue::Int16(1), "BYTE", "INT16"),
        (FieldType::int16(), FieldValue::Byte(1), "INT16", "BYTE"),
        (FieldType::int32(), FieldValue::Int64(1), "INT32", "INT64"),
        (FieldType::int64(), FieldValue::Int32(1), "INT64", "INT32"),
        (
            FieldType::float(),
            FieldValue::Double(1.0),
            "FLOAT",
            "DOUBLE",
        ),
        (
            FieldType::double(),
            FieldValue::Float(1.0),
            "DOUBLE",
            "FLOAT",
        ),
        (
            FieldType::string(),
            FieldValue::Bytes(vec![1]),
            "STRING",
            "BYTES",
        ),
        (
            FieldType::boolean(),
            FieldValue::Int32(1),
            "BOOLEAN",
            "INT32",
        ),
        (
            FieldType::bytes(),
            FieldValue::from("text"),
            "BYTES",
            "STRING",
        ),
    ];
    for (field_type, wrong_value, expected, actual) in cases {
        let schema = Arc::new(Schema::builder().field("v", field_type).build());
        assert_eq!(
            Row::builder(schema).with_value(wrong_value).build(),
            Err(SchemaError::TypeMismatch {
                field: "v".to_string(),
                expected: expected.to_string(),
                actual: actual.to_string(),
            })
        );
    }
}

#[test]
fn row_builder_checks_array_and_iterable_elements_and_nullability() {
    let schema = Arc::new(
        Schema::builder()
            .field("arr", FieldType::array(FieldType::int32()))
            .field(
                "seq",
                FieldType::new(
                    TypeInfo::Iterable(Box::new(FieldType::int32().with_nullable(true))),
                    false,
                ),
            )
            .field(
                "req_seq",
                FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int32())), false),
            )
            .build(),
    );
    let valid = Row::builder(Arc::clone(&schema))
        .with_value(FieldValue::Array(vec![Some(FieldValue::Int32(1))]))
        .with_value(FieldValue::Array(vec![Some(FieldValue::Int32(2)), None]))
        .with_value(FieldValue::Array(vec![Some(FieldValue::Int32(3))]))
        .build()
        .expect("valid array and iterable build");
    assert_eq!(
        valid.get_array("seq"),
        Ok(Some(&[Some(FieldValue::Int32(2)), None][..]))
    );

    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Array(vec![None]))
            .with_value(FieldValue::Array(Vec::new()))
            .with_value(FieldValue::Array(Vec::new()))
            .build(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32 (field 'arr')".to_string(),
        })
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Array(Vec::new()))
            .with_value(FieldValue::Array(Vec::new()))
            .with_value(FieldValue::Array(vec![None]))
            .build(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32 (field 'req_seq')".to_string(),
        })
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Array(vec![Some(FieldValue::Int64(1))]))
            .with_value(FieldValue::Array(Vec::new()))
            .with_value(FieldValue::Array(Vec::new()))
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "arr".to_string(),
            expected: "INT32".to_string(),
            actual: "INT64".to_string(),
        })
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value("not-an-array")
            .with_value(FieldValue::Array(Vec::new()))
            .with_value(FieldValue::Array(Vec::new()))
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "arr".to_string(),
            expected: "ARRAY<INT32>".to_string(),
            actual: "STRING".to_string(),
        })
    );
    assert_eq!(
        Row::builder(schema)
            .with_value(FieldValue::Array(Vec::new()))
            .with_value("not-an-iterable")
            .with_value(FieldValue::Array(Vec::new()))
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "seq".to_string(),
            expected: "ITERABLE<INT32?>".to_string(),
            actual: "STRING".to_string(),
        })
    );
}

#[test]
fn row_builder_checks_map_entries_and_value_nullability() {
    let schema = Arc::new(
        Schema::builder()
            .field(
                "req",
                FieldType::map(FieldType::string(), FieldType::int64()),
            )
            .field(
                "opt",
                FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true)),
            )
            .build(),
    );
    assert!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Map(vec![(
                FieldValue::from("k"),
                Some(FieldValue::Int64(1)),
            )]))
            .with_value(FieldValue::Map(vec![(FieldValue::from("k"), None)]))
            .build()
            .is_ok()
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Map(vec![(FieldValue::from("k"), None)]))
            .with_value(FieldValue::Map(Vec::new()))
            .build(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64 (field 'req')".to_string(),
        })
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Map(vec![(
                FieldValue::Int32(1),
                Some(FieldValue::Int64(2)),
            )]))
            .with_value(FieldValue::Map(Vec::new()))
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "req".to_string(),
            expected: "STRING".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        Row::builder(Arc::clone(&schema))
            .with_value(FieldValue::Map(vec![(
                FieldValue::from("k"),
                Some(FieldValue::from("v")),
            )]))
            .with_value(FieldValue::Map(Vec::new()))
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "req".to_string(),
            expected: "INT64".to_string(),
            actual: "STRING".to_string(),
        })
    );
    assert_eq!(
        Row::builder(schema)
            .with_value(FieldValue::Map(Vec::new()))
            .with_value("not-a-map")
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "opt".to_string(),
            expected: "MAP<STRING, INT64?>".to_string(),
            actual: "STRING".to_string(),
        })
    );
}

#[test]
fn row_builder_checks_nested_row_schema_and_inner_values() {
    let inner = Arc::new(Schema::builder().field("x", FieldType::int32()).build());
    let outer = Arc::new(
        Schema::builder()
            .field("nested", FieldType::row(Arc::clone(&inner)))
            .build(),
    );
    let distinct_equal = Arc::new((*inner).clone());
    let valid_inner = Row::builder(distinct_equal)
        .with_value(5i32)
        .build()
        .expect("inner");
    assert!(
        Row::builder(Arc::clone(&outer))
            .with_value(valid_inner)
            .build()
            .is_ok()
    );

    assert_eq!(
        Row::builder(Arc::clone(&outer)).with_value(5i32).build(),
        Err(SchemaError::TypeMismatch {
            field: "nested".to_string(),
            expected: FieldType::row(Arc::clone(&inner)).to_string(),
            actual: "INT32".to_string(),
        })
    );

    let other_schema = Arc::new(Schema::builder().field("y", FieldType::int64()).build());
    let wrong_schema_row = Row::builder(other_schema)
        .with_value(1i64)
        .build()
        .expect("other row");
    assert_eq!(
        Row::builder(Arc::clone(&outer))
            .with_value(wrong_schema_row)
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "nested".to_string(),
            expected: FieldType::row(Arc::clone(&inner)).to_string(),
            actual: "ROW".to_string(),
        })
    );

    let bad_value_inner =
        Row::new(Arc::clone(&inner), vec![Some(FieldValue::from("bad"))]).expect("Row::new");
    assert_eq!(
        Row::builder(Arc::clone(&outer))
            .with_value(bad_value_inner)
            .build(),
        Err(SchemaError::TypeMismatch {
            field: "x".to_string(),
            expected: "INT32".to_string(),
            actual: "STRING".to_string(),
        })
    );

    let null_inner = Row::new(inner, vec![None]).expect("Row::new");
    assert_eq!(
        Row::builder(outer).with_value(null_inner).build(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32 (field 'x')".to_string(),
        })
    );
}

#[test]
fn row_builder_nested_row_accepts_shared_arc_schema_with_nan_option() {
    let nan_opt = SchemaOption::new(
        "nan",
        TypedValue::new(FieldType::double(), Some(FieldValue::Double(f64::NAN))).expect("nan"),
    );
    let inner = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .option(nan_opt)
            .build(),
    );
    let outer = Arc::new(
        Schema::builder()
            .field("nested", FieldType::row(Arc::clone(&inner)))
            .build(),
    );
    let inner_row = Row::builder(inner).with_value(7i64).build().expect("inner");
    let built = Row::builder(outer)
        .with_value(inner_row)
        .build()
        .expect("shared Arc<Schema> with NaN option must match by pointer");
    assert_eq!(
        built
            .get_row("nested")
            .expect("nested")
            .expect("some")
            .get_i64("id"),
        Ok(Some(7))
    );
}

#[test]
fn row_builder_checks_logical_field_representation_and_nullability() {
    let nested_logical = FieldType::logical(
        "beam:logical_type:outer:v1",
        Vec::new(),
        FieldType::logical("beam:logical_type:inner:v1", Vec::new(), FieldType::int64()),
    );
    let schema = Arc::new(
        Schema::builder()
            .nullable_field("ts", nested_logical)
            .build(),
    );
    assert!(
        Row::builder(Arc::clone(&schema))
            .with_null()
            .build()
            .is_ok()
    );
    assert!(
        Row::builder(Arc::clone(&schema))
            .with_value(99i64)
            .build()
            .is_ok()
    );
    assert_eq!(
        Row::builder(schema).with_value(99i32).build(),
        Err(SchemaError::TypeMismatch {
            field: "ts".to_string(),
            expected: "INT64".to_string(),
            actual: "INT32".to_string(),
        })
    );
}

#[test]
fn row_builder_implements_debug() {
    let builder = Row::builder(id_and_name()).with_value(1i64);
    assert!(!format!("{builder:?}").is_empty());
}
