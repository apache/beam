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

use beam_core::schema::{AtomicType, FieldType, FieldValue, Row, Schema, TypedValue};

use super::common::{iterable, logical, nan_option_schema, unexpected_null, value_mismatch};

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
            FieldValue::Bytes(vec![1, 2, 3]),
            "STRING",
            "BYTES",
        ),
        (
            FieldType::boolean(),
            FieldValue::Array(Vec::new()),
            "BOOLEAN",
            "ARRAY",
        ),
        (
            FieldType::bytes(),
            FieldValue::Map(Vec::new()),
            "BYTES",
            "MAP",
        ),
    ];
    for (field_type, value, expected, actual) in cases {
        assert_eq!(
            TypedValue::new(field_type, Some(value)),
            Err(value_mismatch(expected, actual))
        );
    }
}

#[test]
fn typed_value_handles_nullable_and_rejects_non_nullable_null() {
    let tv = TypedValue::new(FieldType::nullable_atomic(AtomicType::Int64), None)
        .expect("nullable accepts None");
    assert_eq!(tv.value(), Ok(None));

    assert_eq!(
        TypedValue::new(FieldType::int64(), None),
        Err(unexpected_null("INT64"))
    );
}

#[test]
fn typed_value_round_trips_array_and_iterable_and_rejects_invalid_values() {
    let element = FieldType::int32().with_nullable(true);
    let items = FieldValue::Array(vec![
        Some(FieldValue::Int32(1)),
        None,
        Some(FieldValue::Int32(3)),
    ]);

    let array_tv =
        TypedValue::new(FieldType::array(element.clone()), Some(items.clone())).expect("array");
    assert_eq!(array_tv.value(), Ok(Some(items.clone())));

    let iter_tv = TypedValue::new(iterable(element), Some(items.clone())).expect("iterable");
    assert_eq!(iter_tv.value(), Ok(Some(items)));

    let req_iter = iterable(FieldType::int32());
    let cases = [
        (
            FieldType::array(FieldType::string()),
            FieldValue::Int32(5),
            value_mismatch("ARRAY<STRING>", "INT32"),
        ),
        (
            FieldType::array(FieldType::string()),
            FieldValue::Array(vec![Some(FieldValue::Boolean(true))]),
            value_mismatch("STRING", "BOOLEAN"),
        ),
        (
            FieldType::array(FieldType::int32()),
            FieldValue::Array(vec![None]),
            unexpected_null("INT32"),
        ),
        (
            req_iter.clone(),
            FieldValue::Int32(5),
            value_mismatch("ITERABLE<INT32>", "INT32"),
        ),
        (
            req_iter,
            FieldValue::Array(vec![None]),
            unexpected_null("INT32"),
        ),
    ];
    for (field_type, value, expected_err) in cases {
        assert_eq!(TypedValue::new(field_type, Some(value)), Err(expected_err));
    }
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

    let req_map = FieldType::map(FieldType::string(), FieldType::int64());
    let cases = [
        (
            FieldValue::Map(vec![(FieldValue::from("a"), None)]),
            unexpected_null("INT64"),
        ),
        (
            FieldValue::Map(vec![(FieldValue::Int32(1), Some(FieldValue::Int64(2)))]),
            value_mismatch("STRING", "INT32"),
        ),
        (
            FieldValue::Map(vec![(FieldValue::from("k"), Some(FieldValue::from("v")))]),
            value_mismatch("INT64", "STRING"),
        ),
        (
            FieldValue::from("not-a-map"),
            value_mismatch("MAP<STRING, INT64>", "STRING"),
        ),
    ];
    for (value, expected_err) in cases {
        assert_eq!(
            TypedValue::new(req_map.clone(), Some(value)),
            Err(expected_err)
        );
    }
}

#[test]
fn typed_value_round_trips_nested_row_and_rejects_invalid_rows() {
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

    // Matches both shared Arc<Schema> and a distinct Arc holding an equal Schema.
    for target in [Arc::clone(&inner), Arc::new((*inner).clone())] {
        let tv = TypedValue::new(FieldType::row(target), Some(FieldValue::Row(row.clone())))
            .expect("row typed value");
        assert_eq!(tv.value(), Ok(Some(FieldValue::Row(row.clone()))));
    }

    let nan_schema = nan_option_schema();
    let nan_row = Row::builder(Arc::clone(&nan_schema))
        .with_value(42i64)
        .build()
        .expect("row");
    for target in [Arc::clone(&nan_schema), Arc::new((*nan_schema).clone())] {
        let nan_tv = TypedValue::new(
            FieldType::row(target),
            Some(FieldValue::Row(nan_row.clone())),
        )
        .expect("shared and cloned Arc<Schema> with NaN option must match");
        assert_eq!(nan_tv.value(), Ok(Some(FieldValue::Row(nan_row.clone()))));
    }

    let other_schema = Arc::new(Schema::builder().field("x", FieldType::int64()).build());
    let wrong_row = Row::builder(other_schema)
        .with_value(1i64)
        .build()
        .expect("other row");

    let expected_row_type = FieldType::row(inner);
    let cases = [
        (
            FieldValue::Row(wrong_row),
            value_mismatch(&expected_row_type.to_string(), "ROW"),
        ),
        (
            FieldValue::Int32(1),
            value_mismatch(&expected_row_type.to_string(), "INT32"),
        ),
    ];
    for (value, expected_err) in cases {
        assert_eq!(
            TypedValue::new(expected_row_type.clone(), Some(value)),
            Err(expected_err)
        );
    }
}

#[test]
fn typed_value_round_trips_nested_logical_and_row_representation() {
    let simple = logical("beam:logical_type:fixed_char:v1", FieldType::string());
    let nested = logical(
        "beam:logical_type:outer:v1",
        logical("beam:logical_type:inner:v1", FieldType::string()),
    );
    for (field_type, text) in [(simple.clone(), "abc"), (nested, "deep")] {
        let tv = TypedValue::new(field_type, Some(FieldValue::from(text))).expect("logical");
        assert_eq!(tv.value(), Ok(Some(FieldValue::from(text))));
    }

    let nullable_outer = simple.clone().with_nullable(true);
    let nullable_repr = logical(
        "beam:logical_type:custom:v1",
        FieldType::string().with_nullable(true),
    );
    let nullable_array_logical = logical(
        "beam:logical_type:list:v1",
        FieldType::array(FieldType::int64()),
    )
    .with_nullable(true);
    for (field_type, value, expected) in [
        (
            simple,
            FieldValue::Int32(1),
            value_mismatch("STRING", "INT32"),
        ),
        (
            nullable_outer,
            FieldValue::Int32(1),
            value_mismatch("STRING?", "INT32"),
        ),
        (
            nullable_repr,
            FieldValue::Int32(1),
            value_mismatch("STRING", "INT32"),
        ),
        (
            nullable_array_logical.clone(),
            FieldValue::Int32(1),
            value_mismatch("ARRAY<INT64>?", "INT32"),
        ),
        (
            nullable_array_logical.clone(),
            FieldValue::Array(vec![Some(FieldValue::from("bad"))]),
            value_mismatch("INT64", "STRING"),
        ),
        (
            nullable_array_logical,
            FieldValue::Array(vec![None]),
            unexpected_null("INT64"),
        ),
    ] {
        assert_eq!(TypedValue::new(field_type, Some(value)), Err(expected));
    }

    let repr_schema = Arc::new(
        Schema::builder()
            .field("seconds", FieldType::int64())
            .field("micros", FieldType::int64())
            .build(),
    );
    let row = Row::builder(Arc::clone(&repr_schema))
        .with_value(100i64)
        .with_value(250i64)
        .build()
        .expect("row");
    let logical_row = logical(
        "beam:logical_type:micros_instant:v1",
        FieldType::row(repr_schema),
    );
    let tv_row =
        TypedValue::new(logical_row, Some(FieldValue::Row(row.clone()))).expect("logical row");
    assert_eq!(tv_row.value(), Ok(Some(FieldValue::Row(row))));
}
