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

use super::common::{id_and_name, nan_option_schema, type_mismatch, unexpected_null};

fn build_single(
    name: &str,
    field_type: FieldType,
    value: Option<FieldValue>,
) -> Result<Row, SchemaError> {
    let schema = Arc::new(Schema::builder().field(name, field_type).build());
    match value {
        Some(v) => Row::builder(schema).with_value(v).build(),
        None => Row::builder(schema).with_null().build(),
    }
}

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
        .with_value("hello".to_string())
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

    let empty = Row::builder(Arc::new(Schema::default()))
        .build()
        .expect("empty builder builds empty schema");
    assert!(empty.values().is_empty());
}

#[test]
fn row_builder_positional_rejects_null_for_non_nullable_field() {
    let err = Row::builder(id_and_name()).with_null().with_null().build();
    assert_eq!(err, Err(unexpected_null("INT64 (field 'id')")));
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
        Err(unexpected_null("STRING (field 'req_str')"))
    );
    assert_eq!(
        Row::builder(schema)
            .with_named("req_int", None::<i64>)
            .with_named("req_str", Some("ok"))
            .build(),
        Err(unexpected_null("INT64 (field 'req_int')"))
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
fn row_builder_named_rejects_mismatched_field_type() {
    assert_eq!(
        Row::builder(id_and_name())
            .with_named("id", Some(1i64))
            .with_named("name", Some(99i32))
            .build(),
        Err(type_mismatch("name", "STRING?", "INT32"))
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
        assert_eq!(
            build_single("v", field_type, Some(wrong_value)),
            Err(type_mismatch("v", expected, actual))
        );
    }
}

#[test]
fn row_builder_checks_array_and_iterable_elements_and_nullability() {
    let nullable_iter = TypeInfo::Iterable(Box::new(FieldType::int32().with_nullable(true)));
    let valid = build_single(
        "seq",
        FieldType::new(nullable_iter.clone(), false),
        Some(FieldValue::Array(vec![Some(FieldValue::Int32(2)), None])),
    )
    .expect("nullable iterable builds");
    assert_eq!(
        valid.get_array("seq"),
        Ok(Some(&[Some(FieldValue::Int32(2)), None][..]))
    );

    let req_arr = FieldType::array(FieldType::int32());
    let req_iter = FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int32())), false);
    let cases = [
        (
            "arr",
            req_arr.clone(),
            FieldValue::Array(vec![None]),
            unexpected_null("INT32 (field 'arr')"),
        ),
        (
            "req_seq",
            req_iter,
            FieldValue::Array(vec![None]),
            unexpected_null("INT32 (field 'req_seq')"),
        ),
        (
            "arr",
            req_arr.clone(),
            FieldValue::Array(vec![Some(FieldValue::Int64(1))]),
            type_mismatch("arr", "INT32", "INT64"),
        ),
        (
            "arr",
            req_arr,
            FieldValue::from("not-an-array"),
            type_mismatch("arr", "ARRAY<INT32>", "STRING"),
        ),
        (
            "seq",
            FieldType::new(nullable_iter, false),
            FieldValue::from("not-an-iterable"),
            type_mismatch("seq", "ITERABLE<INT32?>", "STRING"),
        ),
    ];
    for (name, field_type, value, expected_err) in cases {
        assert_eq!(
            build_single(name, field_type, Some(value)),
            Err(expected_err)
        );
    }
}

#[test]
fn row_builder_checks_map_entries_and_value_nullability() {
    let opt_map = FieldType::map(FieldType::string(), FieldType::int64().with_nullable(true));
    assert!(
        build_single(
            "opt",
            opt_map.clone(),
            Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
        )
        .is_ok()
    );

    let req_map = FieldType::map(FieldType::string(), FieldType::int64());
    let cases = [
        (
            "req",
            req_map.clone(),
            FieldValue::Map(vec![(FieldValue::from("k"), None)]),
            unexpected_null("INT64 (field 'req')"),
        ),
        (
            "req",
            req_map.clone(),
            FieldValue::Map(vec![(FieldValue::Int32(1), Some(FieldValue::Int64(2)))]),
            type_mismatch("req", "STRING", "INT32"),
        ),
        (
            "req",
            req_map,
            FieldValue::Map(vec![(FieldValue::from("k"), Some(FieldValue::from("v")))]),
            type_mismatch("req", "INT64", "STRING"),
        ),
        (
            "opt",
            opt_map,
            FieldValue::from("not-a-map"),
            type_mismatch("opt", "MAP<STRING, INT64?>", "STRING"),
        ),
    ];
    for (name, field_type, value, expected_err) in cases {
        assert_eq!(
            build_single(name, field_type, Some(value)),
            Err(expected_err)
        );
    }
}

#[test]
fn row_builder_checks_nested_row_schema_and_inner_values() {
    let inner = Arc::new(Schema::builder().field("x", FieldType::int32()).build());
    let row_type = FieldType::row(Arc::clone(&inner));
    let valid_inner = Row::builder(Arc::new((*inner).clone()))
        .with_value(5i32)
        .build()
        .expect("inner");
    assert!(
        build_single(
            "nested",
            row_type.clone(),
            Some(FieldValue::Row(valid_inner))
        )
        .is_ok()
    );

    let other_schema = Arc::new(Schema::builder().field("y", FieldType::int64()).build());
    let wrong_schema_row = Row::builder(other_schema)
        .with_value(1i64)
        .build()
        .expect("other row");
    let bad_value_inner =
        Row::new(Arc::clone(&inner), vec![Some(FieldValue::from("bad"))]).expect("Row::new");
    let null_inner = Row::new(inner, vec![None]).expect("Row::new");

    let cases = [
        (
            FieldValue::Int32(5),
            type_mismatch("nested", &row_type.to_string(), "INT32"),
        ),
        (
            FieldValue::Row(wrong_schema_row),
            type_mismatch("nested", &row_type.to_string(), "ROW"),
        ),
        (
            FieldValue::Row(bad_value_inner),
            type_mismatch("x", "INT32", "STRING"),
        ),
        (
            FieldValue::Row(null_inner),
            unexpected_null("INT32 (field 'x')"),
        ),
    ];
    for (value, expected_err) in cases {
        assert_eq!(
            build_single("nested", row_type.clone(), Some(value)),
            Err(expected_err)
        );
    }

    let nan_inner = nan_option_schema();
    let nan_inner_row = Row::builder(Arc::clone(&nan_inner))
        .with_value(7i64)
        .build()
        .expect("inner");
    let built = build_single(
        "nested",
        FieldType::row(nan_inner),
        Some(FieldValue::Row(nan_inner_row.clone())),
    )
    .expect("shared Arc<Schema> with NaN option must match by pointer");
    assert_eq!(built, built);
    assert_eq!(built.get_row("nested"), Ok(Some(&nan_inner_row)));
}

#[test]
fn row_builder_checks_logical_field_representation_and_nullability() {
    let nested_logical = FieldType::logical(
        "beam:logical_type:outer:v1",
        Vec::new(),
        FieldType::logical("beam:logical_type:inner:v1", Vec::new(), FieldType::int64()),
    )
    .with_nullable(true);
    assert!(build_single("ts", nested_logical.clone(), None).is_ok());
    assert!(build_single("ts", nested_logical.clone(), Some(FieldValue::Int64(99))).is_ok());
    assert_eq!(
        build_single("ts", nested_logical, Some(FieldValue::Int32(99))),
        Err(type_mismatch("ts", "INT64", "INT32"))
    );
}
