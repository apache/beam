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

fn id_and_name() -> Arc<Schema> {
    Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .nullable_field("name", FieldType::string())
            .build(),
    )
}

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
            actual: "MAP".to_string(),
        })
    );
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

#[test]
fn row_builder_implements_debug() {
    let builder = Row::builder(id_and_name()).with_value(1i64);
    assert!(!format!("{builder:?}").is_empty());
}
