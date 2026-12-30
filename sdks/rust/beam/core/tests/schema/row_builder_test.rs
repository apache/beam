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
    Row::builder(schema).with_optional_value(value).build()
}

#[test]
fn positional_builder_sets_values_and_nulls() {
    let schema = Arc::new(
        Schema::builder()
            .field("a", FieldType::int32())
            .field("b", FieldType::string())
            .nullable_field("c", FieldType::boolean())
            .build(),
    );
    let row = Row::builder(Arc::clone(&schema))
        .with_value(123i32)
        .with_value("hello".to_string())
        .with_null()
        .build()
        .expect("positional row builds");

    assert_eq!(row.get_i32("a"), Ok(Some(123)));
    assert_eq!(row.get_string("b"), Ok(Some("hello")));
    assert_eq!(row.get_bool("c"), Ok(None));

    let opt_row = Row::builder(schema)
        .with_optional_value(Some(7i32))
        .with_optional_value(Some("opt"))
        .with_optional_value(None::<bool>)
        .build()
        .expect("optional positional row builds");
    assert_eq!(opt_row.get_i32("a"), Ok(Some(7)));
    assert_eq!(opt_row.get_string("b"), Ok(Some("opt")));
    assert_eq!(opt_row.get_bool("c"), Ok(None));
}

#[test]
fn positional_builder_rejects_wrong_count_and_handles_empty_schema() {
    let all_nullable = Arc::new(
        Schema::builder()
            .nullable_field("a", FieldType::int64())
            .nullable_field("b", FieldType::string())
            .build(),
    );
    assert_eq!(
        Row::builder(Arc::clone(&all_nullable)).build(),
        Err(SchemaError::ValueCountMismatch {
            expected: 2,
            actual: 0,
        })
    );
    assert_eq!(
        Row::builder(Arc::clone(&all_nullable)).with_null().build(),
        Err(SchemaError::ValueCountMismatch {
            expected: 2,
            actual: 1,
        })
    );
    // Stops on the first overflowing push rather than growing past schema length.
    assert_eq!(
        Row::builder(all_nullable)
            .with_null()
            .with_null()
            .with_null()
            .with_null()
            .build(),
        Err(SchemaError::ValueCountMismatch {
            expected: 2,
            actual: 3,
        })
    );

    let empty_schema = Arc::new(Schema::default());
    let empty = Row::builder(Arc::clone(&empty_schema))
        .build()
        .expect("empty builder builds empty schema");
    assert!(empty.values().is_empty());
    assert_eq!(
        Row::builder(empty_schema).with_value(1i32).build(),
        Err(SchemaError::ValueCountMismatch {
            expected: 0,
            actual: 1,
        })
    );
}

#[test]
fn positional_builder_checks_push_errors_eagerly_before_build_count() {
    assert_eq!(
        Row::builder(id_and_name()).with_value("bad").build(),
        Err(type_mismatch("id", "INT64", "STRING"))
    );
    assert_eq!(
        Row::builder(id_and_name())
            .with_null()
            .with_value(99i32)
            .build(),
        Err(unexpected_null("INT64 (field 'id')"))
    );
    assert_eq!(
        Row::builder(id_and_name())
            .with_value(1i64)
            .with_value(99i32)
            .with_value("extra")
            .build(),
        Err(type_mismatch("name", "STRING?", "INT32"))
    );
}

#[test]
fn named_builder_orders_fields_defaults_omitted_nullable_and_handles_empty_schema() {
    let row = Row::named_builder(id_and_name())
        .with_field("id", 7i64)
        .build()
        .expect("named row builds");
    assert_eq!(row.values(), &[Some(FieldValue::Int64(7)), None]);

    let with_opt = Row::named_builder(id_and_name())
        .with_optional_field("name", Some("Alice"))
        .with_field("id", 8i64)
        .build()
        .expect("optional field builds");
    assert_eq!(
        with_opt.values(),
        &[Some(FieldValue::Int64(8)), Some(FieldValue::from("Alice"))]
    );

    let empty_schema = Arc::new(Schema::default());
    let empty = Row::named_builder(Arc::clone(&empty_schema))
        .build()
        .expect("empty named builder builds empty schema");
    assert!(empty.values().is_empty());
    assert_eq!(
        Row::named_builder(empty_schema)
            .with_field("x", 1i64)
            .build(),
        Err(SchemaError::FieldNotFound("x".to_string()))
    );
}

#[test]
fn named_builder_overwrites_duplicate_field_and_accepts_explicit_null() {
    let row = Row::named_builder(id_and_name())
        .with_field("name", "Alice")
        .with_null("name")
        .with_field("id", 10i64)
        .with_field("id", 20i64)
        .build()
        .expect("explicit null and overwrite succeed");
    assert_eq!(row.values(), &[Some(FieldValue::Int64(20)), None]);
}

#[test]
fn named_builder_rejects_omitted_or_eager_null_non_nullable_field() {
    let schema = Arc::new(
        Schema::builder()
            .field("req_int", FieldType::int64())
            .field("req_str", FieldType::string())
            .build(),
    );
    assert_eq!(
        Row::named_builder(Arc::clone(&schema))
            .with_field("req_int", 10i64)
            .build(),
        Err(unexpected_null("STRING (field 'req_str')"))
    );
    // Rejecting null eagerly keeps the error even when a later call sets a valid value.
    assert_eq!(
        Row::named_builder(Arc::clone(&schema))
            .with_null("req_int")
            .with_field("req_int", 10i64)
            .with_field("req_str", "ok")
            .build(),
        Err(unexpected_null("INT64 (field 'req_int')"))
    );
    assert_eq!(
        Row::named_builder(schema)
            .with_optional_field("req_int", None::<i64>)
            .with_field("req_str", "ok")
            .build(),
        Err(unexpected_null("INT64 (field 'req_int')"))
    );
}

#[test]
fn named_builder_reports_first_error_in_call_order() {
    assert_eq!(
        Row::named_builder(id_and_name())
            .with_field("zeta", "z")
            .with_field("di", 1i64)
            .build(),
        Err(SchemaError::FieldNotFound("zeta".to_string()))
    );
    assert_eq!(
        Row::named_builder(id_and_name())
            .with_field("id", "bad")
            .with_field("missing", 1i64)
            .build(),
        Err(type_mismatch("id", "INT64", "STRING"))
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
            FieldValue::Boolean(true),
            "BYTES",
            "BOOLEAN",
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
            FieldValue::Array(vec![Some(FieldValue::Int32(1)), None]),
            unexpected_null("INT32 (field 'arr')"),
        ),
        (
            "req_seq",
            req_iter,
            FieldValue::Array(vec![Some(FieldValue::Int32(1)), None]),
            unexpected_null("INT32 (field 'req_seq')"),
        ),
        (
            "arr",
            req_arr.clone(),
            FieldValue::Array(vec![Some(FieldValue::Int32(1)), Some(FieldValue::Int64(2))]),
            type_mismatch("arr", "INT32", "INT64"),
        ),
        (
            "arr",
            req_arr,
            FieldValue::Map(Vec::new()),
            type_mismatch("arr", "ARRAY<INT32>", "MAP"),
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
            FieldValue::Map(vec![
                (FieldValue::from("ok"), Some(FieldValue::Int64(1))),
                (FieldValue::from("k"), None),
            ]),
            unexpected_null("INT64 (field 'req')"),
        ),
        (
            "req",
            req_map.clone(),
            FieldValue::Map(vec![
                (FieldValue::from("ok"), Some(FieldValue::Int64(1))),
                (FieldValue::Int32(1), Some(FieldValue::Int64(2))),
            ]),
            type_mismatch("req", "STRING", "INT32"),
        ),
        (
            "req",
            req_map,
            FieldValue::Map(vec![
                (FieldValue::from("ok"), Some(FieldValue::Int64(1))),
                (FieldValue::from("k"), Some(FieldValue::from("v"))),
            ]),
            type_mismatch("req", "INT64", "STRING"),
        ),
        (
            "opt",
            opt_map,
            FieldValue::Array(Vec::new()),
            type_mismatch("opt", "MAP<STRING, INT64?>", "ARRAY"),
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
fn row_builder_checks_nested_row_schema() {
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

    let cases = [
        (
            FieldValue::Int32(5),
            type_mismatch("nested", &row_type.to_string(), "INT32"),
        ),
        (
            FieldValue::Row(wrong_schema_row.clone()),
            type_mismatch("nested", &row_type.to_string(), "ROW"),
        ),
    ];
    for (value, expected_err) in cases {
        assert_eq!(
            build_single("nested", row_type.clone(), Some(value)),
            Err(expected_err)
        );
    }

    assert_eq!(
        build_single(
            "rows",
            FieldType::array(row_type.clone()),
            Some(FieldValue::Array(vec![Some(FieldValue::Row(
                wrong_schema_row
            ))])),
        ),
        Err(type_mismatch("rows", &row_type.to_string(), "ROW"))
    );

    let nan_inner = nan_option_schema();
    let nan_inner_row = Row::builder(Arc::clone(&nan_inner))
        .with_value(7i64)
        .build()
        .expect("inner");
    let built = build_single(
        "nested",
        FieldType::row(Arc::clone(&nan_inner)),
        Some(FieldValue::Row(nan_inner_row.clone())),
    )
    .expect("shared Arc<Schema> with NaN option matches");
    assert_eq!(built.get_row("nested"), Ok(Some(&nan_inner_row)));

    let nan_cloned_row = Row::builder(Arc::new((*nan_inner).clone()))
        .with_value(7i64)
        .build()
        .expect("cloned inner");
    let built_cloned = build_single(
        "nested",
        FieldType::row(nan_inner),
        Some(FieldValue::Row(nan_cloned_row.clone())),
    )
    .expect("cloned Schema with NaN option matches structurally");
    assert_eq!(built_cloned.get_row("nested"), Ok(Some(&nan_cloned_row)));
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
        Err(type_mismatch("ts", "INT64?", "INT32"))
    );

    // Outer field nullability overrides representation nullability.
    let strict_logical = FieldType::logical(
        "beam:logical_type:strict:v1",
        Vec::new(),
        FieldType::int64().with_nullable(true),
    );
    assert_eq!(
        build_single("strict", strict_logical.clone(), None),
        Err(unexpected_null(
            "LOGICAL<beam:logical_type:strict:v1> (field 'strict')"
        ))
    );
    assert_eq!(
        build_single("strict", strict_logical, Some(FieldValue::Int32(99))),
        Err(type_mismatch("strict", "INT64", "INT32"))
    );
}

#[test]
fn row_builder_checks_container_backed_logical_fields() {
    let inner = Arc::new(Schema::builder().field("x", FieldType::int32()).build());
    let row_logical = FieldType::logical(
        "beam:logical_type:row_wrapper:v1",
        Vec::new(),
        FieldType::row(Arc::clone(&inner)),
    )
    .with_nullable(true);
    let valid_inner = Row::builder(Arc::clone(&inner))
        .with_value(5i32)
        .build()
        .expect("inner row");
    let built_row = build_single(
        "wrapped",
        row_logical.clone(),
        Some(FieldValue::Row(valid_inner.clone())),
    )
    .expect("row-backed logical field builds");
    assert_eq!(built_row.get_row("wrapped"), Ok(Some(&valid_inner)));
    assert_eq!(
        build_single("wrapped", row_logical.clone(), None)
            .expect("nullable row-backed logical builds")
            .get_row("wrapped"),
        Ok(None)
    );
    let wrong_schema = Arc::new(Schema::builder().field("y", FieldType::int64()).build());
    let wrong_inner = Row::builder(wrong_schema)
        .with_value(1i64)
        .build()
        .expect("other row");
    assert_eq!(
        build_single("wrapped", row_logical, Some(FieldValue::Row(wrong_inner))),
        Err(type_mismatch(
            "wrapped",
            &format!("{}?", FieldType::row(inner)),
            "ROW",
        ))
    );

    // Outer logical nullability must not leak into non-nullable inner array or map elements.
    let array_logical = FieldType::logical(
        "beam:logical_type:ints:v1",
        Vec::new(),
        FieldType::array(FieldType::int32()),
    )
    .with_nullable(true);
    let built_array = build_single(
        "nums",
        array_logical.clone(),
        Some(FieldValue::Array(vec![Some(FieldValue::Int32(4))])),
    )
    .expect("array-backed logical field builds");
    assert_eq!(
        built_array.get_array("nums"),
        Ok(Some(&[Some(FieldValue::Int32(4))][..]))
    );
    assert_eq!(
        build_single(
            "nums",
            array_logical.clone(),
            Some(FieldValue::Array(vec![None])),
        ),
        Err(unexpected_null("INT32 (field 'nums')"))
    );
    assert_eq!(
        build_single("nums", array_logical, Some(FieldValue::Int32(1))),
        Err(type_mismatch("nums", "ARRAY<INT32>?", "INT32"))
    );

    let map_logical = FieldType::logical(
        "beam:logical_type:counts:v1",
        Vec::new(),
        FieldType::map(FieldType::string(), FieldType::int64()),
    )
    .with_nullable(true);
    let valid_entry = (FieldValue::from("k"), Some(FieldValue::Int64(2)));
    let built_map = build_single(
        "kv",
        map_logical.clone(),
        Some(FieldValue::Map(vec![valid_entry.clone()])),
    )
    .expect("map-backed logical field builds");
    assert_eq!(built_map.get_map("kv"), Ok(Some(&[valid_entry][..])));
    assert_eq!(
        build_single(
            "kv",
            map_logical,
            Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])),
        ),
        Err(unexpected_null("INT64 (field 'kv')"))
    );
}
