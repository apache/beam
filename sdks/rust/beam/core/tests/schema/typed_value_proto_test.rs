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

use beam_core::schema::{
    AtomicType, Field, FieldType, FieldValue, Schema, SchemaError, SchemaOption, TypeInfo,
    TypedValue,
};
use beam_model::pipeline as proto;
use proto::atomic_type_value::Value as ProtoAtomic;
use proto::field_value::FieldValue as ProtoValue;

use super::common::{
    decode_proto, proto_array_type, proto_array_value, proto_atomic_type, proto_atomic_value,
    proto_field_value, proto_i64, proto_iterable_type, proto_iterable_value, proto_logical_type,
    proto_logical_value, proto_map_type, proto_map_value, proto_row_type, proto_row_value,
    proto_string, unexpected_null, value_mismatch,
};

#[test]
fn typed_value_map_rejects_missing_empty_and_null_logical_proto_keys() {
    let string_key_map = proto_map_type(
        proto_atomic_type(proto::AtomicType::String, false),
        proto_atomic_type(proto::AtomicType::Int64, true),
    );
    let logical_key_map = proto_map_type(
        proto_logical_type(
            "beam:logical_type:key:v1",
            true,
            proto_atomic_type(proto::AtomicType::String, true),
        ),
        proto_atomic_type(proto::AtomicType::Int64, true),
    );
    let cases = [
        (string_key_map.clone(), None),
        (string_key_map, Some(proto::FieldValue::default())),
        (logical_key_map, Some(proto_logical_value(None))),
    ];
    for (map_type, key) in cases {
        let tv = decode_proto(map_type, proto_map_value(vec![(key, Some(proto_i64(1)))]));
        assert_eq!(tv.value(), Err(SchemaError::NullMapKey));
    }
}

#[test]
fn typed_value_map_handles_nullable_and_rejects_non_nullable_absent_proto_value() {
    let entry = proto_map_value(vec![(Some(proto_string("k")), None)]);
    let nullable_map = decode_proto(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            proto_atomic_type(proto::AtomicType::Int64, true),
        ),
        entry.clone(),
    );
    assert_eq!(
        nullable_map.value(),
        Ok(Some(FieldValue::Map(vec![(FieldValue::from("k"), None)])))
    );

    let non_nullable_map = decode_proto(
        proto_map_type(
            proto_atomic_type(proto::AtomicType::String, false),
            proto_atomic_type(proto::AtomicType::Int64, false),
        ),
        entry,
    );
    assert_eq!(non_nullable_map.value(), Err(unexpected_null("INT64")));
}

#[test]
fn typed_value_rejects_null_inside_non_nullable_proto_array_and_iterable() {
    let elem = proto_atomic_type(proto::AtomicType::Int32, false);
    let cases = [
        (
            proto_array_type(elem.clone()),
            proto_array_value(vec![proto::FieldValue::default()]),
        ),
        (
            proto_iterable_type(elem),
            proto_iterable_value(vec![proto::FieldValue::default()]),
        ),
    ];
    for (field_type, value) in cases {
        assert_eq!(
            decode_proto(field_type, value).value(),
            Err(unexpected_null("INT32"))
        );
    }
}

#[test]
fn typed_value_rejects_proto_row_value_count_mismatch() {
    let row_type = proto_row_type(&[("a", proto_atomic_type(proto::AtomicType::Int64, false))]);
    let bad_count = decode_proto(row_type, proto_row_value(vec![proto_i64(1), proto_i64(2)]));
    assert_eq!(
        bad_count.value(),
        Err(SchemaError::ValueCountMismatch {
            expected: 1,
            actual: 2,
        })
    );
}

#[test]
fn typed_value_logical_enforces_outer_and_representation_nullability() {
    let nullable_repr = |outer_nullable: bool, inner: Option<proto::FieldValue>| {
        let ft = proto_logical_type(
            "beam:logical_type:custom:v1",
            outer_nullable,
            proto_atomic_type(proto::AtomicType::String, true),
        );
        decode_proto(ft, proto_logical_value(inner))
    };
    for inner in [None, Some(proto::FieldValue::default())] {
        assert_eq!(
            nullable_repr(false, inner).value(),
            Err(unexpected_null("LOGICAL<beam:logical_type:custom:v1>"))
        );
    }
    assert_eq!(
        nullable_repr(true, Some(proto::FieldValue::default())).value(),
        Ok(None)
    );

    // Standard Beam layout: nullable outer logical type with non-nullable representation.
    let outer_nullable = FieldType::logical(
        "beam:logical_type:fixed_char:v1",
        Vec::new(),
        FieldType::string(),
    )
    .with_nullable(true);
    let rust_null = TypedValue::new(outer_nullable, None).expect("outer nullable accepts None");
    assert_eq!(rust_null.value(), Ok(None));

    let proto_ft = proto_logical_type(
        "beam:logical_type:fixed_char:v1",
        true,
        proto_atomic_type(proto::AtomicType::String, false),
    );
    for inner in [None, Some(proto::FieldValue::default())] {
        assert_eq!(
            decode_proto(proto_ft.clone(), proto_logical_value(inner)).value(),
            Err(unexpected_null("STRING"))
        );
    }
    assert_eq!(
        decode_proto(proto_ft, proto_string("raw")).value(),
        Err(value_mismatch(
            "LOGICAL<beam:logical_type:fixed_char:v1>?",
            "STRING"
        ))
    );
}

#[test]
fn typed_value_rejects_out_of_range_byte_and_int16_from_proto() {
    let byte_type = proto_atomic_type(proto::AtomicType::Byte, false);
    let int16_type = proto_atomic_type(proto::AtomicType::Int16, false);
    let cases = [
        (byte_type.clone(), ProtoAtomic::Byte(-129), "-129", "BYTE"),
        (byte_type, ProtoAtomic::Byte(128), "128", "BYTE"),
        (
            int16_type.clone(),
            ProtoAtomic::Int16(-32_769),
            "-32769",
            "INT16",
        ),
        (int16_type, ProtoAtomic::Int16(32_768), "32768", "INT16"),
    ];
    for (field_type, value, expected_val, target) in cases {
        let tv = decode_proto(field_type, proto_atomic_value(value));
        assert_eq!(
            tv.value(),
            Err(SchemaError::ValueOutOfRange {
                value: expected_val.to_string(),
                target: target.to_string(),
            })
        );
    }
}

#[test]
fn typed_value_rejects_empty_atomic_proto_value() {
    let tv = decode_proto(
        proto_atomic_type(proto::AtomicType::Int64, false),
        proto_field_value(ProtoValue::AtomicValue(proto::AtomicTypeValue {
            value: None,
        })),
    );
    assert_eq!(tv.value(), Err(value_mismatch("INT64", "EMPTY_ATOMIC")));
}

#[test]
fn typed_value_rejects_mismatched_proto_variants() {
    let i32_ft = proto_atomic_type(proto::AtomicType::Int32, false);
    let i64_ft = proto_atomic_type(proto::AtomicType::Int64, false);
    let str_ft = proto_atomic_type(proto::AtomicType::String, false);
    let empty_row_expected = FieldType::row(Schema::default()).to_string();

    let cases = [
        (i64_ft.clone(), proto_string("x"), "INT64", "STRING"),
        (
            proto_array_type(i32_ft.clone()),
            proto_iterable_value(Vec::new()),
            "ARRAY<INT32>",
            "ITERABLE",
        ),
        (
            proto_iterable_type(i32_ft),
            proto_array_value(Vec::new()),
            "ITERABLE<INT32>",
            "ARRAY",
        ),
        (
            proto_map_type(str_ft, i64_ft.clone()),
            proto_row_value(Vec::new()),
            "MAP<STRING, INT64>",
            "ROW",
        ),
        (
            proto_row_type(&[]),
            proto_map_value(Vec::new()),
            empty_row_expected.as_str(),
            "MAP",
        ),
        (i64_ft, proto_logical_value(None), "INT64", "LOGICAL"),
    ];
    for (field_type, value, expected, actual) in cases {
        assert_eq!(
            decode_proto(field_type, value).value(),
            Err(value_mismatch(expected, actual))
        );
    }
}

#[test]
fn typed_value_round_trips_through_schema_option_and_logical_argument_proto() {
    let arg = TypedValue::new(FieldType::int32(), Some(FieldValue::Int32(10))).expect("arg");
    let null_arg =
        TypedValue::new(FieldType::nullable_atomic(AtomicType::Int32), None).expect("null arg");
    let opt = SchemaOption::new(
        "owner",
        TypedValue::new(FieldType::string(), Some(FieldValue::from("finance"))).expect("opt"),
    );
    let null_opt = SchemaOption::new(
        "note",
        TypedValue::new(FieldType::nullable_atomic(AtomicType::String), None).expect("null opt"),
    );
    let schema = Schema::new(vec![
        Field::new(
            "code",
            FieldType::logical_with_argument(
                "beam:logical_type:fixed_char:v1",
                Vec::new(),
                FieldType::string(),
                arg.clone(),
            ),
        ),
        Field::new(
            "dt",
            FieldType::logical_with_argument(
                "beam:logical_type:datetime:v1",
                Vec::new(),
                FieldType::string(),
                null_arg.clone(),
            ),
        ),
    ])
    .with_option(opt.clone())
    .with_option(null_opt.clone());

    let decoded = Schema::from_proto_bytes(&schema.to_proto_bytes()).expect("round trip");
    assert_eq!(decoded.options, vec![opt, null_opt]);
    assert_eq!(
        decoded.options[0].value.value(),
        Ok(Some(FieldValue::from("finance")))
    );
    assert_eq!(decoded.options[1].value.value(), Ok(None));

    for (index, expected_arg, expected_val) in
        [(0, &arg, Some(FieldValue::Int32(10))), (1, &null_arg, None)]
    {
        match &decoded.fields[index].field_type.type_info {
            TypeInfo::Logical { argument, .. } => {
                let decoded_arg = argument.as_deref().expect("argument");
                assert_eq!(decoded_arg, expected_arg);
                assert_eq!(decoded_arg.value(), Ok(expected_val));
            }
            other => panic!("expected logical type, got {other:?}"),
        }
    }
}
