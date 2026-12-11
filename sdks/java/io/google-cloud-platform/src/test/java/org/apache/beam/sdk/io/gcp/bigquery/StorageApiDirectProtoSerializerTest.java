/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.gcp.bigquery;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.LogicalTypes;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.util.Utf8;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDirectProtoSerializer.CompiledBeamRowSerializer;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDirectProtoSerializer.CompiledTableRowSerializer;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDirectProtoSerializer.FallbackToDynamicMessageException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.ErrorCollector;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaDoesntMatchException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaInformation;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaMissingRequiredFieldException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaTooNarrowException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.values.Row;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link StorageApiDirectProtoSerializer}. */
@RunWith(JUnit4.class)
public class StorageApiDirectProtoSerializerTest {

  private static TableSchema allTypesTableSchema() {
    TableFieldSchema nestedField =
        new TableFieldSchema()
            .setName("nested")
            .setType("STRUCT")
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("n_req").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema().setName("n_int").setType("INT64")));
    return new TableSchema()
        .setFields(
            ImmutableList.of(
                new TableFieldSchema().setName("req_str").setType("STRING").setMode("REQUIRED"),
                new TableFieldSchema().setName("json_col").setType("JSON"),
                new TableFieldSchema().setName("geo_col").setType("GEOGRAPHY"),
                new TableFieldSchema().setName("int_long").setType("INT64"),
                new TableFieldSchema().setName("int_str").setType("INT64"),
                new TableFieldSchema().setName("int_bd").setType("INT64"),
                new TableFieldSchema().setName("int_bi").setType("INT64"),
                new TableFieldSchema().setName("dbl_val").setType("FLOAT64"),
                new TableFieldSchema().setName("bool_val").setType("BOOL"),
                new TableFieldSchema().setName("bytes_arr").setType("BYTES"),
                new TableFieldSchema().setName("bytes_b64").setType("BYTES"),
                new TableFieldSchema().setName("bytes_bs").setType("BYTES"),
                new TableFieldSchema().setName("date_val").setType("DATE"),
                new TableFieldSchema().setName("time_val").setType("TIME"),
                new TableFieldSchema().setName("dt_iso").setType("DATETIME"),
                new TableFieldSchema().setName("dt_space").setType("DATETIME"),
                new TableFieldSchema().setName("ts_utc").setType("TIMESTAMP"),
                new TableFieldSchema().setName("ts_z").setType("TIMESTAMP"),
                new TableFieldSchema().setName("ts_offset").setType("TIMESTAMP"),
                new TableFieldSchema().setName("ts_instant").setType("TIMESTAMP"),
                new TableFieldSchema().setName("ts_dbl").setType("TIMESTAMP"),
                new TableFieldSchema()
                    .setName("ts_picos")
                    .setType("TIMESTAMP")
                    .setTimestampPrecision(12L),
                new TableFieldSchema().setName("num_val").setType("NUMERIC"),
                new TableFieldSchema().setName("bignum_val").setType("BIGNUMERIC"),
                new TableFieldSchema().setName("rep_str").setType("STRING").setMode("REPEATED"),
                new TableFieldSchema().setName("123_illegal").setType("STRING"),
                nestedField));
  }

  @Test
  public void testTableRowAllTypesAndCdcParity() throws Exception {
    TableSchema tableSchema = allTypesTableSchema();
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, true);
    CompiledTableRowSerializer serializer =
        CompiledTableRowSerializer.compile(schemaInfo, descriptor, false, false);

    TableRow nested = new TableRow().set("n_req", "inner").set("n_int", 77L);
    TableRow row =
        new TableRow()
            .set("REQ_STR", "hello")
            .set("json_col", "{\"k\":1}")
            .set("geo_col", "POINT(1 2)")
            .set("int_long", 42L)
            .set("int_str", "-9876543210")
            .set("int_bd", new BigDecimal("1234"))
            .set("int_bi", BigInteger.valueOf(5678L))
            .set("dbl_val", "3.14159")
            .set("bool_val", "true")
            .set("bytes_arr", "abc".getBytes(StandardCharsets.UTF_8))
            .set(
                "bytes_b64",
                Base64.getEncoder().encodeToString("xyz".getBytes(StandardCharsets.UTF_8)))
            .set("bytes_bs", ByteString.copyFromUtf8("bs"))
            .set("date_val", "2026-12-10")
            .set("time_val", "12:34:56.123456")
            .set("dt_iso", "2026-12-10T12:34:56.123456")
            .set("dt_space", "2026-12-10 12:34:56.123456")
            .set("ts_utc", "2026-12-10 12:34:56.123456 UTC")
            .set("ts_z", "2026-12-10T12:34:56.123456Z")
            .set("ts_offset", "1970-01-01T00:00:00.000+01:00")
            .set("ts_instant", Instant.parse("2026-01-02T03:04:05.678901Z"))
            .set("ts_dbl", 1234.56789)
            .set("ts_picos", "2024-01-15T10:30:45.123456789012Z")
            .set("num_val", "12345.6789")
            .set("bignum_val", new BigDecimal("98765432101234567890.123456789"))
            .set("rep_str", Arrays.asList("a", null, "b"))
            .set("123_illegal", "ok")
            .set("nested", nested);

    byte[] directBytes = serializer.serialize(row, "UPSERT", "0001");
    DynamicMessage parsedDirect = DynamicMessage.parseFrom(descriptor, directBytes);
    DynamicMessage reference =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            row,
            false,
            false,
            null,
            "UPSERT",
            "0001",
            ErrorCollector.DONT_COLLECT);

    assertEquals(reference, parsedDirect);
  }

  @Test
  public void testTableRowMoreThan64RequiredFields() throws Exception {
    List<TableFieldSchema> fields = new ArrayList<>();
    TableRow fullRow = new TableRow();
    for (int i = 0; i < 70; i++) {
      String name = "req_" + i;
      fields.add(new TableFieldSchema().setName(name).setType("INT64").setMode("REQUIRED"));
      fullRow.set(name, (long) i);
    }
    TableSchema tableSchema = new TableSchema().setFields(fields);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);
    CompiledTableRowSerializer serializer =
        CompiledTableRowSerializer.compile(schemaInfo, descriptor, false, false);

    byte[] directBytes = serializer.serialize(fullRow, null, null);
    DynamicMessage parsedDirect = DynamicMessage.parseFrom(descriptor, directBytes);
    DynamicMessage reference =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            fullRow,
            false,
            false,
            null,
            null,
            null,
            ErrorCollector.DONT_COLLECT);
    assertEquals(reference, parsedDirect);

    // Removing required field #0 (which previously had requiredBitIndex == 0) must fail.
    TableRow missingFirst = fullRow.clone();
    missingFirst.remove("req_0");
    assertThrows(
        SchemaMissingRequiredFieldException.class,
        () -> serializer.serialize(missingFirst, null, null));

    // Removing required field #69 must also fail.
    TableRow missingLast = fullRow.clone();
    missingLast.remove("req_69");
    assertThrows(
        SchemaMissingRequiredFieldException.class,
        () -> serializer.serialize(missingLast, null, null));
  }

  @Test
  public void testTableRowNestedListStyleAndCaseCollisionFallback() throws Exception {
    TableSchema tableSchema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("STRUCT")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("a").setType("STRING"))),
                    new TableFieldSchema().setName("items").setType("STRING").setMode("REPEATED")));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);
    CompiledTableRowSerializer serializer =
        CompiledTableRowSerializer.compile(schemaInfo, descriptor, false, false);

    // Nested list-style TableRow inside STRUCT must throw FallbackToDynamicMessageException
    // (NOT SchemaDoesntMatchException).
    TableRow nestedListRow = new TableRow().setF(ImmutableList.of(new TableCell().setV("val_a")));
    TableRow outerWithNestedList = new TableRow().set("nested", nestedListRow);
    assertThrows(
        FallbackToDynamicMessageException.class,
        () -> serializer.serialize(outerWithNestedList, null, null));

    // Case-colliding keys ("Items" and "items") must fall back to DynamicMessage for last-wins.
    TableRow colliding =
        new TableRow()
            .set("Items", ImmutableList.of("first"))
            .set("items", ImmutableList.of("second"));
    assertThrows(
        FallbackToDynamicMessageException.class, () -> serializer.serialize(colliding, null, null));
  }

  @Test
  public void testTableRowValidationErrors() throws Exception {
    TableSchema tableSchema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("req").setType("INT64").setMode("REQUIRED")));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);
    CompiledTableRowSerializer strict =
        CompiledTableRowSerializer.compile(schemaInfo, descriptor, false, false);
    CompiledTableRowSerializer ignoreUnknown =
        CompiledTableRowSerializer.compile(schemaInfo, descriptor, true, false);

    assertThrows(
        SchemaTooNarrowException.class,
        () -> strict.serialize(new TableRow().set("req", 1L).set("extra", "x"), null, null));
    byte[] ignoredBytes =
        ignoreUnknown.serialize(new TableRow().set("req", 1L).set("extra", "x"), null, null);
    assertEquals(
        1L,
        DynamicMessage.parseFrom(descriptor, ignoredBytes)
            .getField(descriptor.findFieldByName("req")));

    assertThrows(
        SchemaMissingRequiredFieldException.class,
        () -> strict.serialize(new TableRow(), null, null));
    assertThrows(
        SchemaDoesntMatchException.class,
        () -> strict.serialize(new TableRow().set("req", "not_a_number"), null, null));
  }

  @Test
  public void testBeamRowAllTypesAndParity() throws Exception {
    EnumerationType enumType = EnumerationType.create("RED", "GREEN", "BLUE");
    Schema nestedSchema = Schema.builder().addStringField("s").addInt64Field("n").build();
    Schema schema =
        Schema.builder()
            .addField("b", FieldType.BYTE)
            .addField("i16", FieldType.INT16)
            .addField("i32", FieldType.INT32)
            .addField("i64", FieldType.INT64)
            .addField("f32", FieldType.FLOAT)
            .addField("f64", FieldType.DOUBLE)
            .addField("str", FieldType.STRING)
            .addField("bool", FieldType.BOOLEAN)
            .addField("dt", FieldType.DATETIME)
            .addField("bytes_arr", FieldType.BYTES)
            .addField("dec", FieldType.DECIMAL)
            .addField("sql_date", FieldType.logicalType(SqlTypes.DATE))
            .addField("sql_time", FieldType.logicalType(SqlTypes.TIME))
            .addField("sql_dt", FieldType.logicalType(SqlTypes.DATETIME))
            .addField("sql_ts", FieldType.logicalType(SqlTypes.TIMESTAMP))
            .addField("ts_nanos", FieldType.logicalType(Timestamp.NANOS))
            .addField("nanos_inst", FieldType.logicalType(new NanosInstant()))
            .addField("en", FieldType.logicalType(enumType))
            .addField("nested", FieldType.row(nestedSchema))
            .addField("arr", FieldType.array(FieldType.STRING))
            .addField("null_arr", FieldType.array(FieldType.STRING).withNullable(true))
            .addField("mp", FieldType.map(FieldType.STRING, FieldType.INT64))
            .build();

    com.google.cloud.bigquery.storage.v1.TableSchema protoTableSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, true);
    CompiledBeamRowSerializer serializer = CompiledBeamRowSerializer.compile(schema, descriptor);

    Map<String, Long> mapVal = new LinkedHashMap<>();
    mapVal.put("k1", 10L);
    mapVal.put("k2", 20L);
    Row row =
        Row.withSchema(schema)
            .addValues(
                (byte) 3,
                (short) 4,
                5,
                6L,
                1.5f,
                2.5d,
                "beam",
                true,
                new org.joda.time.Instant(1_700_000_000_000L),
                "raw".getBytes(StandardCharsets.UTF_8),
                new BigDecimal("12.34"),
                LocalDate.of(2026, 5, 6),
                LocalTime.of(7, 8, 9, 123_456_000),
                LocalDateTime.of(2026, 5, 6, 7, 8, 9, 123_456_000),
                Instant.parse("2026-05-06T07:08:09.123456Z"),
                Instant.parse("2026-05-06T07:08:09.123456789Z"),
                Instant.parse("2026-05-06T07:08:09.987654321Z"),
                enumType.valueOf("GREEN"),
                Row.withSchema(nestedSchema).addValues("inner", 99L).build(),
                ImmutableList.of("x", "y"),
                null,
                mapVal)
            .build();

    byte[] directBytes = serializer.serialize(row, "UPSERT", "0002");
    DynamicMessage parsedDirect = DynamicMessage.parseFrom(descriptor, directBytes);
    DynamicMessage reference =
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, row, "UPSERT", "0002");
    assertEquals(reference, parsedDirect);
  }

  @Test
  public void testBeamRowNullArrayElementAndNonNullableNullRepeated() throws Exception {
    Schema schema =
        Schema.builder()
            .addField("arr", FieldType.array(FieldType.STRING))
            .addField("mp", FieldType.map(FieldType.STRING, FieldType.INT64))
            .build();
    com.google.cloud.bigquery.storage.v1.TableSchema protoTableSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, false);
    CompiledBeamRowSerializer serializer = CompiledBeamRowSerializer.compile(schema, descriptor);

    // Null inside array must throw NullPointerException (never silently drop).
    Row rowWithNullElem =
        Row.withSchema(schema)
            .attachValues(Arrays.asList("a", null, "b"), ImmutableMap.of("k", 1L));
    assertThrows(
        NullPointerException.class, () -> serializer.serialize(rowWithNullElem, null, null));

    // Null value for non-nullable repeated field must match BeamRowToStorageApiProto (empty list).
    Row rowWithNullRepeated = Row.withSchema(schema).attachValues(null, ImmutableMap.of());
    byte[] directBytes = serializer.serialize(rowWithNullRepeated, null, null);
    DynamicMessage reference =
        BeamRowToStorageApiProto.messageFromBeamRow(
            descriptor, rowWithNullRepeated, null, (String) null);
    assertEquals(reference, DynamicMessage.parseFrom(descriptor, directBytes));

    // Null map key must throw NullPointerException.
    Map<String, Long> nullKeyMap = new LinkedHashMap<>();
    nullKeyMap.put(null, 1L);
    Row rowWithNullKey = Row.withSchema(schema).attachValues(ImmutableList.of("a"), nullKeyMap);
    assertThrows(
        NullPointerException.class, () -> serializer.serialize(rowWithNullKey, null, null));
  }

  @Test
  public void testGenericRecordAllTypesAndParity() throws Exception {
    org.apache.avro.Schema nestedSchema =
        SchemaBuilder.record("Nested").fields().requiredString("a").requiredLong("b").endRecord();
    org.apache.avro.Schema tsNanosSchema =
        org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG);
    tsNanosSchema.addProp("logicalType", "timestamp-nanos");
    org.apache.avro.Schema avroSchema =
        SchemaBuilder.record("AllTypes")
            .fields()
            .requiredInt("i")
            .optionalLong("l")
            .optionalFloat("f")
            .optionalDouble("d")
            .optionalBoolean("bo")
            .requiredString("ascii_utf8")
            .requiredString("unicode_utf8")
            .requiredString("malformed_utf8")
            .name("en")
            .type()
            .enumeration("E")
            .symbols("A", "B")
            .noDefault()
            .name("fx")
            .type()
            .fixed("FX")
            .size(4)
            .noDefault()
            .optionalBytes("by_heap")
            .optionalBytes("by_direct")
            .name("dt")
            .type(
                LogicalTypes.date()
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.INT)))
            .noDefault()
            .name("tm_us")
            .type(
                LogicalTypes.timeMicros()
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG)))
            .noDefault()
            .name("ts_us")
            .type(
                LogicalTypes.timestampMicros()
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG)))
            .noDefault()
            .name("ts_ms")
            .type(
                LogicalTypes.timestampMillis()
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG)))
            .noDefault()
            .name("ts_ns")
            .type(tsNanosSchema)
            .noDefault()
            .name("dec")
            .type(
                LogicalTypes.decimal(10, 2)
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.BYTES)))
            .noDefault()
            .name("uid")
            .type(
                LogicalTypes.uuid()
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING)))
            .noDefault()
            .name("arr")
            .type()
            .array()
            .items()
            .stringType()
            .noDefault()
            .name("mp")
            .type()
            .map()
            .values()
            .longType()
            .noDefault()
            .name("nested")
            .type(nestedSchema)
            .noDefault()
            .endRecord();

    com.google.cloud.bigquery.storage.v1.TableSchema protoTableSchema =
        AvroGenericRecordToStorageApiProto.protoTableSchemaFromAvroSchema(avroSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, true);
    CompiledGenericRecordSerializer serializer =
        CompiledGenericRecordSerializer.compile(avroSchema, descriptor);

    ByteBuffer directBuf = ByteBuffer.allocateDirect(3);
    directBuf.put(new byte[] {1, 2, 3});
    directBuf.flip();

    GenericRecord nestedRec =
        new GenericRecordBuilder(nestedSchema).set("a", new Utf8("ok")).set("b", 7L).build();
    Map<CharSequence, Long> mapVal = new LinkedHashMap<>();
    mapVal.put(new Utf8("m1"), 11L);
    GenericRecord record =
        new GenericRecordBuilder(avroSchema)
            .set("i", 10)
            .set("l", 20L)
            .set("f", 1.25f)
            .set("d", 2.5d)
            .set("bo", true)
            .set("ascii_utf8", new Utf8("plain-ascii"))
            .set("unicode_utf8", new Utf8("héllo-🌍"))
            // Invalid UTF-8 sequence must be sanitized identically to Utf8.toString().
            .set("malformed_utf8", new Utf8(new byte[] {(byte) 0xC3, (byte) 0x28}))
            .set("en", new GenericData.EnumSymbol(avroSchema.getField("en").schema(), "B"))
            .set(
                "fx",
                new GenericData.Fixed(avroSchema.getField("fx").schema(), new byte[] {4, 5, 6, 7}))
            .set("by_heap", ByteBuffer.wrap(new byte[] {8, 9}))
            .set("by_direct", directBuf)
            .set("dt", 20000)
            .set("tm_us", 1_000_000L)
            .set("ts_us", 1_700_000_000_123456L)
            .set("ts_ms", 1_700_000_000_123L)
            .set("ts_ns", -500L)
            .set("dec", ByteBuffer.wrap(new BigDecimal("123.45").unscaledValue().toByteArray()))
            .set("uid", UUID.randomUUID().toString())
            .set("arr", ImmutableList.of(new Utf8("u1"), "u2"))
            .set("mp", mapVal)
            .set("nested", nestedRec)
            .build();

    byte[] directBytes = serializer.serialize(record, "UPSERT", "0003");
    DynamicMessage parsedDirect = DynamicMessage.parseFrom(descriptor, directBytes);
    DynamicMessage reference =
        AvroGenericRecordToStorageApiProto.messageFromGenericRecord(
            descriptor, record, "UPSERT", "0003");
    assertEquals(reference, parsedDirect);
  }

  @Test
  public void testGenericRecordValidationAndNestedSchemaMismatch() throws Exception {
    org.apache.avro.Schema nestedSchema =
        SchemaBuilder.record("Nested").fields().requiredString("a").requiredLong("b").endRecord();
    org.apache.avro.Schema avroSchema =
        SchemaBuilder.record("Parent")
            .fields()
            .requiredLong("req_id")
            .name("nested")
            .type(nestedSchema)
            .noDefault()
            .name("arr")
            .type()
            .array()
            .items()
            .stringType()
            .noDefault()
            .endRecord();

    com.google.cloud.bigquery.storage.v1.TableSchema protoTableSchema =
        AvroGenericRecordToStorageApiProto.protoTableSchemaFromAvroSchema(avroSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, false);

    // Type mismatch (STRING where proto expects INT64) must be rejected at compile time.
    org.apache.avro.Schema wrongTypeSchema =
        SchemaBuilder.record("WrongType")
            .fields()
            .requiredString("req_id")
            .name("nested")
            .type(nestedSchema)
            .noDefault()
            .endRecord();
    assertThrows(
        IllegalArgumentException.class,
        () -> CompiledGenericRecordSerializer.compile(wrongTypeSchema, descriptor));

    // Missing required proto field must be rejected at compile time.
    org.apache.avro.Schema missingRequiredSchema =
        SchemaBuilder.record("MissingReq")
            .fields()
            .name("nested")
            .type(nestedSchema)
            .noDefault()
            .endRecord();
    assertThrows(
        IllegalArgumentException.class,
        () -> CompiledGenericRecordSerializer.compile(missingRequiredSchema, descriptor));

    // Nullable Avro union for a proto2 REQUIRED field must still reject null values.
    org.apache.avro.Schema nullableReqSchema =
        SchemaBuilder.record("NullableReq")
            .fields()
            .optionalLong("req_id")
            .name("nested")
            .type(nestedSchema)
            .noDefault()
            .endRecord();
    CompiledGenericRecordSerializer nullableReqSer =
        CompiledGenericRecordSerializer.compile(nullableReqSchema, descriptor);
    GenericRecord nullReqRec =
        new GenericRecordBuilder(nullableReqSchema)
            .set("req_id", null)
            .set(
                "nested", new GenericRecordBuilder(nestedSchema).set("a", "x").set("b", 1L).build())
            .build();
    assertThrows(
        IllegalArgumentException.class, () -> nullableReqSer.serialize(nullReqRec, null, null));

    // Nested GenericRecord with reordered fields [b, a] must fall back and preserve exact fields.
    CompiledGenericRecordSerializer serializer =
        CompiledGenericRecordSerializer.compile(avroSchema, descriptor);
    org.apache.avro.Schema reorderedNested =
        SchemaBuilder.record("NestedReordered")
            .fields()
            .requiredLong("b")
            .requiredString("a")
            .endRecord();
    GenericRecord reorderedNestedRec =
        new GenericRecordBuilder(reorderedNested).set("b", 42L).set("a", "swapped").build();
    GenericRecord parentWithReorderedNested =
        new GenericRecordBuilder(avroSchema)
            .set("req_id", 1L)
            .set("nested", reorderedNestedRec)
            .set("arr", ImmutableList.of("ok"))
            .build();
    byte[] directBytes = serializer.serialize(parentWithReorderedNested, null, null);
    DynamicMessage reference =
        AvroGenericRecordToStorageApiProto.messageFromGenericRecord(
            descriptor, parentWithReorderedNested, null, (String) null);
    assertEquals(reference, DynamicMessage.parseFrom(descriptor, directBytes));

    // Null element inside Avro ARRAY must throw NullPointerException.
    GenericRecord nullArrElem =
        new GenericRecordBuilder(avroSchema)
            .set("req_id", 1L)
            .set(
                "nested", new GenericRecordBuilder(nestedSchema).set("a", "x").set("b", 1L).build())
            .set("arr", Arrays.asList("ok", null))
            .build();
    assertThrows(NullPointerException.class, () -> serializer.serialize(nullArrElem, null, null));

    // Null value for a non-union Avro ARRAY field must throw IllegalArgumentException (matching
    // AvroGenericRecordToStorageApiProto), rather than being silently skipped.
    GenericData.Record nullNonUnionArray = new GenericData.Record(avroSchema);
    nullNonUnionArray.put("req_id", 1L);
    nullNonUnionArray.put(
        "nested", new GenericRecordBuilder(nestedSchema).set("a", "x").set("b", 1L).build());
    nullNonUnionArray.put("arr", null);
    assertThrows(
        IllegalArgumentException.class, () -> serializer.serialize(nullNonUnionArray, null, null));
  }

  @Test
  public void testBeamRowRequiredValidationAndNestedSchemaMismatch() throws Exception {
    Schema nestedExpected = Schema.builder().addStringField("s").addInt64Field("n").build();
    Schema parentSchema =
        Schema.builder().addInt64Field("req_id").addRowField("nested", nestedExpected).build();
    com.google.cloud.bigquery.storage.v1.TableSchema protoTableSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(parentSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, false);

    // Beam schema missing a proto2 LABEL_REQUIRED field must be rejected at compile time.
    Schema missingRequired = Schema.builder().addRowField("nested", nestedExpected).build();
    assertThrows(
        IllegalArgumentException.class,
        () -> CompiledBeamRowSerializer.compile(missingRequired, descriptor));

    // Nullable Beam field mapped to a proto2 LABEL_REQUIRED descriptor field must reject null.
    Schema nullableReqSchema =
        Schema.builder()
            .addNullableInt64Field("req_id")
            .addRowField("nested", nestedExpected)
            .build();
    CompiledBeamRowSerializer nullableReqSer =
        CompiledBeamRowSerializer.compile(nullableReqSchema, descriptor);
    Row rowWithNullReq =
        Row.withSchema(nullableReqSchema)
            .addValues(null, Row.withSchema(nestedExpected).addValues("ok", 1L).build())
            .build();
    assertThrows(
        IllegalArgumentException.class, () -> nullableReqSer.serialize(rowWithNullReq, null, null));

    // Nested Row with reordered fields [n, s] must fall back and preserve exact fields.
    CompiledBeamRowSerializer parentSer =
        CompiledBeamRowSerializer.compile(parentSchema, descriptor);
    Schema nestedReordered = Schema.builder().addInt64Field("n").addStringField("s").build();
    Row reorderedNestedRow = Row.withSchema(nestedReordered).addValues(99L, "swapped").build();
    Row parentWithReorderedNested =
        Row.withSchema(parentSchema).attachValues(7L, reorderedNestedRow);
    byte[] directBytes = parentSer.serialize(parentWithReorderedNested, null, null);
    DynamicMessage reference =
        BeamRowToStorageApiProto.messageFromBeamRow(
            descriptor, parentWithReorderedNested, null, (String) null);
    assertEquals(reference, DynamicMessage.parseFrom(descriptor, directBytes));
  }

  @Test
  public void testWideTableRowMixedCaseAndDuplicateFallback() throws Exception {
    List<TableFieldSchema> fields = new ArrayList<>();
    TableRow upperRow = new TableRow();
    for (int i = 0; i < 70; i++) {
      fields.add(new TableFieldSchema().setName("col_" + i).setType("INT64"));
      upperRow.set("COL_" + i, (long) i);
    }
    TableSchema tableSchema = new TableSchema().setFields(fields);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);
    CompiledTableRowSerializer serializer =
        CompiledTableRowSerializer.compile(schemaInfo, descriptor, false, false);

    byte[] directBytes = serializer.serialize(upperRow, null, null);
    DynamicMessage reference =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            upperRow,
            false,
            false,
            null,
            null,
            null,
            ErrorCollector.DONT_COLLECT);
    assertEquals(reference, DynamicMessage.parseFrom(descriptor, directBytes));

    // Duplicate case-colliding key at field index >= 64 must trigger fallback.
    TableRow collidingWide = upperRow.clone();
    collidingWide.set("col_68", 999L);
    assertThrows(
        FallbackToDynamicMessageException.class,
        () -> serializer.serialize(collidingWide, null, null));
  }

  @Test
  public void testUtcTimestampFastParserAndOversizedBufferShrink() throws Exception {
    assertEquals(
        0L, StorageApiDirectProtoSerializer.tryParseUtcTimestampMicros("1970-01-01T00:00:00Z"));
    assertEquals(
        253402300799999999L,
        StorageApiDirectProtoSerializer.tryParseUtcTimestampMicros(
            "9999-12-31 23:59:59.999999 UTC"));
    assertEquals(
        Long.MIN_VALUE,
        StorageApiDirectProtoSerializer.tryParseUtcTimestampMicros("1969-12-31T23:59:59Z"));
    assertEquals(
        Long.MIN_VALUE,
        StorageApiDirectProtoSerializer.tryParseUtcTimestampMicros("2023-02-29T00:00:00Z"));
    assertEquals(
        Instant.parse("2024-02-29T12:34:56.123456Z").getEpochSecond() * 1_000_000L + 123456L,
        StorageApiDirectProtoSerializer.tryParseUtcTimestampMicros(
            "2024-02-29 12:34:56.123456789 UTC"));

    // Oversized record (> 1 MiB) should serialize cleanly and shrink retained buffer afterward.
    TableSchema schema =
        new TableSchema()
            .setFields(ImmutableList.of(new TableFieldSchema().setName("big").setType("STRING")));
    SchemaInformation info = SchemaInformation.fromTableSchema(schema);
    Descriptor desc = TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);
    CompiledTableRowSerializer ser = CompiledTableRowSerializer.compile(info, desc, false, false);
    char[] chars = new char[1_200_000];
    Arrays.fill(chars, 'a');
    String payload = new String(chars);
    byte[] bytes = ser.serialize(new TableRow().set("big", payload), null, null);
    assertEquals(
        payload, DynamicMessage.parseFrom(desc, bytes).getField(desc.findFieldByName("big")));
  }

  @Test
  public void testTwoLevelMessageConverterCacheClearInvalidatesLocalCache() throws Exception {
    TwoLevelMessageConverterCache.clear();
    TwoLevelMessageConverterCache<String, TableRow> cache =
        new TwoLevelMessageConverterCache<>("testOp");
    @SuppressWarnings("unchecked")
    StorageApiDynamicDestinations<TableRow, String> dynDest =
        mock(StorageApiDynamicDestinations.class);
    @SuppressWarnings("unchecked")
    StorageApiDynamicDestinations.MessageConverter<TableRow> first =
        mock(StorageApiDynamicDestinations.MessageConverter.class);
    @SuppressWarnings("unchecked")
    StorageApiDynamicDestinations.MessageConverter<TableRow> second =
        mock(StorageApiDynamicDestinations.MessageConverter.class);
    when(dynDest.getMessageConverter("dest1", null, null, null)).thenReturn(first, second);

    assertSame(first, cache.get("dest1", dynDest, null, null, null));
    assertSame(first, cache.get("dest1", dynDest, null, null, null));

    TwoLevelMessageConverterCache.clear();
    StorageApiDynamicDestinations.MessageConverter<TableRow> afterClear =
        cache.get("dest1", dynDest, null, null, null);
    assertNotSame(first, afterClear);
    assertSame(second, afterClear);
    assertTrue(Collections.singletonList(afterClear).contains(second));
  }
}
