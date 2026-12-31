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

use beam_core::schema::{AtomicType, Field, FieldType, Schema, TypeInfo};
use beam_model::pipeline as proto;
use proto::atomic_type_value::Value as ProtoAtomic;
use proto::field_value::FieldValue as ProtoValue;

use super::common::{assert_eq_sym, assert_ne_sym};

#[test]
fn test_schema_builder_and_accessors() {
    let schema = Schema::builder()
        .field("id", FieldType::int64())
        .field("name", FieldType::string())
        .nullable_field("age", FieldType::int32())
        .id("test-schema")
        .build();

    assert_eq!(schema.num_fields(), 3);
    assert_eq!(schema.field_index("id"), Some(0));
    assert_eq!(schema.field_index("name"), Some(1));
    assert_eq!(schema.field_index("age"), Some(2));
    assert_eq!(schema.field_index("unknown"), None);

    assert!(!schema.fields[0].field_type.nullable);
    assert!(schema.fields[2].field_type.nullable);
}

#[test]
fn test_schema_display() {
    assert_eq!(FieldType::int64().to_string(), "INT64");
    assert_eq!(
        FieldType::nullable_atomic(AtomicType::String).to_string(),
        "STRING?"
    );
    assert_eq!(
        FieldType::array(FieldType::int32()).to_string(),
        "ARRAY<INT32>"
    );
    assert_eq!(
        FieldType::map(FieldType::string(), FieldType::double()).to_string(),
        "MAP<STRING, DOUBLE>"
    );
}

#[test]
fn schema_round_trips_through_proto_bytes() {
    let nested = Schema::new(vec![Field::new("x", FieldType::double())]);
    let schema = Schema {
        id: Some("events".to_string()),
        ..Schema::new(vec![
            Field::new("id", FieldType::int64()).with_encoding_position(0),
            Field::nullable("tags", FieldType::array(FieldType::string()))
                .with_description("labels")
                .with_encoding_position(1),
            Field::new(
                "attrs",
                FieldType::map(FieldType::string(), FieldType::bytes()),
            )
            .with_encoding_position(2),
            Field::new("point", FieldType::row(nested)).with_encoding_position(3),
            Field::new(
                "ts",
                FieldType::logical(
                    "beam:logical_type:micros_instant:v1",
                    Vec::new(),
                    FieldType::int64(),
                ),
            )
            .with_encoding_position(4),
            Field::new(
                "seq",
                FieldType::new(TypeInfo::Iterable(Box::new(FieldType::int16())), false),
            )
            .with_encoding_position(5),
        ])
    };
    assert!(schema.encoding_positions_set);

    let bytes = schema.to_proto_bytes();
    let decoded = Schema::from_proto_bytes(&bytes).expect("schema proto must decode");
    assert_eq!(decoded, schema);
}

#[test]
fn encoding_positions_require_every_field_and_positions_set_flag() {
    assert!(!Schema::new(Vec::new()).encoding_positions_set);

    let partial = Schema::new(vec![
        Field::new("a", FieldType::int64()).with_encoding_position(1),
        Field::new("b", FieldType::int64()),
    ]);
    assert!(!partial.encoding_positions_set);
    let partial_round_trip =
        Schema::from_proto_bytes(&partial.to_proto_bytes()).expect("schema proto must decode");
    assert!(!partial_round_trip.encoding_positions_set);
    assert_eq!(partial_round_trip.fields[0].encoding_position, None);
    assert_eq!(partial_round_trip.fields[1].encoding_position, None);

    let mut unflagged =
        proto::Schema::from(&Schema::new(vec![Field::new("a", FieldType::int64())]));
    unflagged.encoding_positions_set = false;
    unflagged.fields[0].encoding_position = 3;
    let decoded = Schema::try_from(unflagged).expect("proto schema must convert");
    assert!(!decoded.encoding_positions_set);
    assert_eq!(decoded.fields[0].encoding_position, None);
}

#[test]
fn schema_options_and_logical_type_argument_round_trip_from_proto() {
    let proto_string_type = || proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::AtomicType(
            proto::AtomicType::String as i32,
        )),
    };
    let proto_int32_type = || proto::FieldType {
        nullable: false,
        type_info: Some(proto::field_type::TypeInfo::AtomicType(
            proto::AtomicType::Int32 as i32,
        )),
    };
    let string_option = |name: &str, value: &str| proto::Option {
        name: name.to_string(),
        r#type: Some(proto_string_type()),
        value: Some(proto::FieldValue {
            field_value: Some(proto::field_value::FieldValue::AtomicValue(
                proto::AtomicTypeValue {
                    value: Some(proto::atomic_type_value::Value::String(value.to_string())),
                },
            )),
        }),
    };

    let original = proto::Schema {
        id: "with-options-and-logical-arg".to_string(),
        encoding_positions_set: false,
        options: vec![string_option("beam:option:schema_tag", "v1")],
        fields: vec![proto::Field {
            name: "code".to_string(),
            description: String::new(),
            id: 0,
            encoding_position: 0,
            options: vec![string_option("beam:option:field_hint", "fixed")],
            r#type: Some(proto::FieldType {
                nullable: false,
                type_info: Some(proto::field_type::TypeInfo::LogicalType(Box::new(
                    proto::LogicalType {
                        urn: "beam:logical_type:fixed_char:v1".to_string(),
                        payload: vec![0x01, 0x02],
                        representation: Some(Box::new(proto_string_type())),
                        argument_type: Some(Box::new(proto_int32_type())),
                        argument: Some(proto::FieldValue {
                            field_value: Some(proto::field_value::FieldValue::AtomicValue(
                                proto::AtomicTypeValue {
                                    value: Some(proto::atomic_type_value::Value::Int32(10)),
                                },
                            )),
                        }),
                    },
                ))),
            }),
        }],
    };

    let schema = Schema::try_from(original.clone()).expect("proto schema must convert");
    assert_eq!(schema.options.len(), 1);
    assert_eq!(schema.options[0].name, "beam:option:schema_tag");
    assert_eq!(schema.options[0].value.field_type(), &FieldType::string());

    assert_eq!(schema.fields[0].options.len(), 1);
    assert_eq!(schema.fields[0].options[0].name, "beam:option:field_hint");
    match &schema.fields[0].field_type.type_info {
        TypeInfo::Logical {
            urn,
            payload,
            argument,
            ..
        } => {
            assert_eq!(urn, "beam:logical_type:fixed_char:v1");
            assert_eq!(payload, &[0x01, 0x02]);
            let arg = argument.as_ref().expect("logical type argument");
            assert_eq!(arg.field_type(), &FieldType::int32());
        }
        other => panic!("expected logical field type, got {other:?}"),
    }

    assert_eq!(proto::Schema::from(&schema), original);
    let round_tripped = Schema::from_proto_bytes(&schema.to_proto_bytes()).expect("round trip");
    assert_eq!(round_tripped, schema);
}

#[test]
fn typed_value_equality_treats_nan_floats_as_equal_recursively() {
    let schema_with_opt = |field_type: &FieldType, value: Option<proto::FieldValue>| {
        let raw = proto::Schema {
            options: vec![proto::Option {
                name: "opt".to_string(),
                r#type: Some(proto::FieldType::from(field_type)),
                value,
            }],
            ..Default::default()
        };
        Schema::try_from(raw).expect("option schema converts")
    };
    let fv = |field_value: ProtoValue| proto::FieldValue {
        field_value: Some(field_value),
    };
    let atom = |v: ProtoAtomic| {
        fv(ProtoValue::AtomicValue(proto::AtomicTypeValue {
            value: Some(v),
        }))
    };
    let f64_nan = || atom(ProtoAtomic::Double(f64::NAN));
    let f64_alt_nan = || atom(ProtoAtomic::Double(f64::from_bits(0x7ff8_0000_0000_0001)));
    let f64_one = || atom(ProtoAtomic::Double(1.0));

    // Distinct NaN signs/payloads and signed zeros compare equal; non-float atomics compare by value.
    let atomic_equal_cases = [
        (
            FieldType::float(),
            atom(ProtoAtomic::Float(f32::NAN)),
            atom(ProtoAtomic::Float(-f32::NAN)),
            atom(ProtoAtomic::Float(1.0)),
        ),
        (
            FieldType::float(),
            atom(ProtoAtomic::Float(-0.0)),
            atom(ProtoAtomic::Float(0.0)),
            atom(ProtoAtomic::Float(1.0)),
        ),
        (
            FieldType::double(),
            f64_nan(),
            atom(ProtoAtomic::Double(-f64::NAN)),
            f64_one(),
        ),
        (FieldType::double(), f64_nan(), f64_alt_nan(), f64_one()),
        (
            FieldType::double(),
            atom(ProtoAtomic::Double(-0.0)),
            atom(ProtoAtomic::Double(0.0)),
            f64_one(),
        ),
        (
            FieldType::int64(),
            atom(ProtoAtomic::Int64(7)),
            atom(ProtoAtomic::Int64(7)),
            atom(ProtoAtomic::Int64(8)),
        ),
    ];
    for (ft, left_val, right_val, diff_val) in atomic_equal_cases {
        assert_eq_sym(
            &schema_with_opt(&ft, Some(left_val.clone())),
            &schema_with_opt(&ft, Some(right_val)),
        );
        assert_ne_sym(
            &schema_with_opt(&ft, Some(left_val)),
            &schema_with_opt(&ft, Some(diff_val)),
        );
    }

    // Recursive containers match distinct NaN payloads and reject value, key, and length mismatches.
    let array = |elems| {
        fv(ProtoValue::ArrayValue(proto::ArrayTypeValue {
            element: elems,
        }))
    };
    let iterable = |elems| {
        fv(ProtoValue::IterableValue(proto::IterableTypeValue {
            element: elems,
        }))
    };
    let row = |vals| fv(ProtoValue::RowValue(proto::Row { values: vals }));
    let map = |pairs: Vec<(proto::FieldValue, proto::FieldValue)>| {
        fv(ProtoValue::MapValue(proto::MapTypeValue {
            entries: pairs
                .into_iter()
                .map(|(k, v)| proto::MapTypeEntry {
                    key: Some(k),
                    value: Some(v),
                })
                .collect(),
        }))
    };
    let logical = |inner: Option<proto::FieldValue>| {
        fv(ProtoValue::LogicalTypeValue(Box::new(
            proto::LogicalTypeValue {
                value: inner.map(Box::new),
            },
        )))
    };

    let inner_row = Arc::new(Schema::builder().field("x", FieldType::double()).build());
    let container_cases: Vec<(
        FieldType,
        proto::FieldValue,
        proto::FieldValue,
        Vec<proto::FieldValue>,
    )> = vec![
        (
            FieldType::array(FieldType::double()),
            array(vec![f64_nan()]),
            array(vec![f64_alt_nan()]),
            vec![array(vec![f64_one()]), array(vec![f64_nan(), f64_one()])],
        ),
        (
            FieldType::new(TypeInfo::Iterable(Box::new(FieldType::double())), false),
            iterable(vec![f64_nan()]),
            iterable(vec![f64_alt_nan()]),
            vec![
                iterable(vec![f64_one()]),
                iterable(vec![f64_nan(), f64_one()]),
            ],
        ),
        (
            FieldType::row(inner_row),
            row(vec![f64_nan()]),
            row(vec![f64_alt_nan()]),
            vec![row(vec![f64_one()]), row(vec![f64_nan(), f64_one()])],
        ),
        (
            FieldType::map(FieldType::double(), FieldType::double()),
            map(vec![(f64_nan(), f64_nan())]),
            map(vec![(f64_alt_nan(), f64_alt_nan())]),
            vec![
                map(vec![(f64_nan(), f64_one())]),
                map(vec![(f64_one(), f64_nan())]),
                map(vec![(f64_nan(), f64_nan()), (f64_one(), f64_one())]),
            ],
        ),
        (
            FieldType::logical("beam:logical_type:nan:v1", Vec::new(), FieldType::double()),
            logical(Some(f64_nan())),
            logical(Some(f64_alt_nan())),
            vec![logical(Some(f64_one()))],
        ),
    ];
    for (ft, left_val, right_val, diff_vals) in container_cases {
        let left = schema_with_opt(&ft, Some(left_val));
        assert_eq_sym(&left, &schema_with_opt(&ft, Some(right_val)));
        for diff_val in diff_vals {
            assert_ne_sym(&left, &schema_with_opt(&ft, Some(diff_val)));
        }
    }

    // Null normalization, null vs non-null, field_type mismatch, and mismatched proto variants.
    let opt_double = FieldType::double().with_nullable(true);
    let empty = proto::FieldValue::default();
    assert_eq_sym(
        &schema_with_opt(&opt_double, None),
        &schema_with_opt(&opt_double, Some(empty.clone())),
    );
    assert_ne_sym(
        &schema_with_opt(&opt_double, None),
        &schema_with_opt(&opt_double, Some(f64_one())),
    );
    assert_ne_sym(
        &schema_with_opt(&opt_double, None),
        &schema_with_opt(&FieldType::string().with_nullable(true), None),
    );
    assert_ne_sym(
        &schema_with_opt(&opt_double, Some(array(vec![f64_one()]))),
        &schema_with_opt(&opt_double, Some(iterable(vec![f64_one()]))),
    );
    assert_ne_sym(
        &schema_with_opt(&opt_double, Some(atom(ProtoAtomic::Float(1.0)))),
        &schema_with_opt(&opt_double, Some(f64_one())),
    );
    let empty_atom = fv(ProtoValue::AtomicValue(proto::AtomicTypeValue {
        value: None,
    }));
    assert_eq_sym(
        &schema_with_opt(&opt_double, Some(empty_atom.clone())),
        &schema_with_opt(&opt_double, Some(empty_atom.clone())),
    );
    assert_ne_sym(
        &schema_with_opt(&opt_double, Some(empty_atom)),
        &schema_with_opt(&opt_double, Some(f64_one())),
    );
    let opt_logical = FieldType::logical(
        "beam:logical_type:opt:v1",
        Vec::new(),
        FieldType::double().with_nullable(true),
    )
    .with_nullable(true);
    assert_eq_sym(
        &schema_with_opt(&opt_logical, Some(logical(None))),
        &schema_with_opt(&opt_logical, Some(logical(Some(empty)))),
    );
}
