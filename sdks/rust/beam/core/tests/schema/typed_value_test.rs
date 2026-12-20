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
    AtomicType, FieldType, FieldValue, Row, Schema, SchemaError, SchemaOption, TypeInfo, TypedValue,
};
use beam_model::pipeline as proto;

use super::common::{decode_option_value, proto_atomic_type};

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
    assert_eq!(
        TypedValue::new(FieldType::int32(), Some(FieldValue::Int64(1))),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT32".to_string(),
            actual: "INT64".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(FieldType::string(), Some(FieldValue::Bytes(vec![1, 2, 3]))),
        Err(SchemaError::ValueTypeMismatch {
            expected: "STRING".to_string(),
            actual: "BYTES".to_string(),
        })
    );
}

#[test]
fn typed_value_handles_nullable_and_rejects_non_nullable_null() {
    let nullable_int = FieldType::nullable_atomic(AtomicType::Int64);
    let tv = TypedValue::new(nullable_int, None).expect("nullable accepts None");
    assert_eq!(tv.value(), Ok(None));

    assert_eq!(
        TypedValue::new(FieldType::int64(), None),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );

    let from_proto_null =
        decode_option_value(proto_atomic_type(proto::AtomicType::Int64, false), None);
    assert_eq!(
        from_proto_null.value(),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );
}

#[test]
fn typed_value_round_trips_array_and_iterable_and_rejects_wrong_element() {
    let element = FieldType::int32().with_nullable(true);
    let items = FieldValue::Array(vec![
        Some(FieldValue::Int32(1)),
        None,
        Some(FieldValue::Int32(3)),
    ]);

    let array_tv =
        TypedValue::new(FieldType::array(element.clone()), Some(items.clone())).expect("array");
    assert_eq!(array_tv.value(), Ok(Some(items.clone())));

    let iter_type = FieldType::new(TypeInfo::Iterable(Box::new(element)), false);
    let iter_tv = TypedValue::new(iter_type, Some(items.clone())).expect("iterable");
    assert_eq!(iter_tv.value(), Ok(Some(items)));

    assert_eq!(
        TypedValue::new(
            FieldType::array(FieldType::string()),
            Some(FieldValue::Int32(5)),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ARRAY<STRING>".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::array(FieldType::string()),
            Some(FieldValue::Array(vec![Some(FieldValue::Boolean(true))])),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "STRING".to_string(),
            actual: "BOOLEAN".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::array(FieldType::int32()),
            Some(FieldValue::Array(vec![None])),
        ),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int32())), false),
            Some(FieldValue::Int32(5)),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "ITERABLE<INT32>".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int32())), false),
            Some(FieldValue::Array(vec![None])),
        ),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32".to_string(),
        })
    );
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

    assert_eq!(
        TypedValue::new(
            FieldType::map(FieldType::string(), FieldType::int64()),
            Some(FieldValue::Map(vec![(FieldValue::from("a"), None)])),
        ),
        Err(SchemaError::UnexpectedNull {
            expected: "INT64".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::map(FieldType::string(), FieldType::int64()),
            Some(FieldValue::Map(vec![(
                FieldValue::Int32(1),
                Some(FieldValue::Int64(2)),
            )])),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "STRING".to_string(),
            actual: "INT32".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::map(FieldType::string(), FieldType::int64()),
            Some(FieldValue::Map(vec![(
                FieldValue::from("k"),
                Some(FieldValue::from("v")),
            )])),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT64".to_string(),
            actual: "STRING".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(
            FieldType::map(FieldType::string(), FieldType::int64()),
            Some(FieldValue::from("not-a-map")),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "MAP<STRING, INT64>".to_string(),
            actual: "STRING".to_string(),
        })
    );
}

#[test]
fn typed_value_round_trips_nested_row_and_rejects_schema_or_field_mismatch() {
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
    let tv = TypedValue::new(
        FieldType::row(Arc::clone(&inner)),
        Some(FieldValue::Row(row.clone())),
    )
    .expect("row typed value");
    assert_eq!(tv.value(), Ok(Some(FieldValue::Row(row.clone()))));

    // A distinct Arc with an equal Schema must also match by structural equality.
    let equal_schema = Arc::new((*inner).clone());
    let tv_structural = TypedValue::new(
        FieldType::row(equal_schema),
        Some(FieldValue::Row(row.clone())),
    )
    .expect("equal distinct Arc<Schema> matches");
    assert_eq!(tv_structural.value(), Ok(Some(FieldValue::Row(row))));

    let other_schema = Arc::new(Schema::builder().field("x", FieldType::int64()).build());
    let wrong_row = Row::builder(other_schema)
        .with_value(1i64)
        .build()
        .expect("other row");
    let expected_row_type = FieldType::row(Arc::clone(&inner));
    assert_eq!(
        TypedValue::new(expected_row_type.clone(), Some(FieldValue::Row(wrong_row))),
        Err(SchemaError::ValueTypeMismatch {
            expected: expected_row_type.to_string(),
            actual: "ROW".to_string(),
        })
    );
    assert_eq!(
        TypedValue::new(expected_row_type.clone(), Some(FieldValue::Int32(1))),
        Err(SchemaError::ValueTypeMismatch {
            expected: expected_row_type.to_string(),
            actual: "INT32".to_string(),
        })
    );

    let mismatched_inner = Row::new(
        Arc::clone(&inner),
        vec![Some(FieldValue::from("bad")), None],
    )
    .expect("Row::new");
    assert_eq!(
        TypedValue::new(
            FieldType::row(Arc::clone(&inner)),
            Some(FieldValue::Row(mismatched_inner)),
        ),
        Err(SchemaError::ValueTypeMismatch {
            expected: "INT32".to_string(),
            actual: "STRING".to_string(),
        })
    );

    let null_inner = Row::new(Arc::clone(&inner), vec![None, None]).expect("Row::new");
    assert_eq!(
        TypedValue::new(FieldType::row(inner), Some(FieldValue::Row(null_inner))),
        Err(SchemaError::UnexpectedNull {
            expected: "INT32".to_string(),
        })
    );
}

#[test]
fn typed_value_nested_row_accepts_shared_arc_schema_with_nan_option() {
    let nan_opt = SchemaOption::new(
        "nan",
        TypedValue::new(FieldType::double(), Some(FieldValue::Double(f64::NAN))).expect("nan"),
    );
    let schema = Arc::new(
        Schema::builder()
            .field("id", FieldType::int64())
            .option(nan_opt)
            .build(),
    );
    let row = Row::builder(Arc::clone(&schema))
        .with_value(42i64)
        .build()
        .expect("row");
    let tv = TypedValue::new(FieldType::row(schema), Some(FieldValue::Row(row.clone())))
        .expect("shared Arc<Schema> with NaN option must match by pointer");
    assert_eq!(tv.value(), Ok(Some(FieldValue::Row(row))));
}

#[test]
fn typed_value_round_trips_nested_logical_and_row_representation() {
    let simple_logical = FieldType::logical(
        "beam:logical_type:fixed_char:v1",
        Vec::new(),
        FieldType::string(),
    );
    let tv = TypedValue::new(simple_logical, Some(FieldValue::from("abc"))).expect("logical");
    assert_eq!(tv.value(), Ok(Some(FieldValue::from("abc"))));

    let nested_logical = FieldType::logical(
        "beam:logical_type:outer:v1",
        Vec::new(),
        FieldType::logical(
            "beam:logical_type:inner:v1",
            Vec::new(),
            FieldType::string(),
        ),
    );
    let tv_nested = TypedValue::new(nested_logical, Some(FieldValue::from("deep"))).expect("nest");
    assert_eq!(tv_nested.value(), Ok(Some(FieldValue::from("deep"))));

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
    let logical_row = FieldType::logical(
        "beam:logical_type:micros_instant:v1",
        Vec::new(),
        FieldType::row(repr_schema),
    );
    let tv_row =
        TypedValue::new(logical_row, Some(FieldValue::Row(row.clone()))).expect("logical row");
    assert_eq!(tv_row.value(), Ok(Some(FieldValue::Row(row))));
}
