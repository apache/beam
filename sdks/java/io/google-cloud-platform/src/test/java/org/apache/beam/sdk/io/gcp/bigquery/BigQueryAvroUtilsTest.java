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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.junit.Assert.assertEquals;

import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.common.collect.Lists;
import com.google.common.io.BaseEncoding;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.util.Utf8;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link BigQueryAvroUtils}. */
@RunWith(JUnit4.class)
public class BigQueryAvroUtilsTest {

  private TableSchema tableSchema(Function<TableFieldSchema, TableFieldSchema> fn) {
    TableFieldSchema column = new TableFieldSchema().setName("value");
    TableSchema tableSchema = new TableSchema();
    tableSchema.setFields(Lists.newArrayList(fn.apply(column)));
    return tableSchema;
  }

  private Schema avroSchema(
      Function<SchemaBuilder.FieldBuilder<Schema>, SchemaBuilder.FieldAssembler<Schema>> fn) {
    return fn.apply(
            SchemaBuilder.record("root")
                .namespace("org.apache.beam.sdk.io.gcp.bigquery")
                .doc("Translated Avro Schema for root")
                .fields()
                .name("value"))
        .endRecord();
  }

  @SuppressWarnings("JavaInstantGetSecondsGetNano")
  @Test
  public void testConvertGenericRecordToTableRow() {
    {
      // bool
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().booleanType().noDefault()))
              .set("value", false)
              .build();
      TableRow expected = new TableRow().set("value", false);
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // int
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().intType().noDefault()))
              .set("value", 5)
              .build();
      TableRow expected = new TableRow().set("value", "5");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // long
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().longType().noDefault()))
              .set("value", 5L)
              .build();
      TableRow expected = new TableRow().set("value", "5");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // float
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().floatType().noDefault()))
              .set("value", 5.5f)
              .build();
      TableRow expected = new TableRow().set("value", 5.5);
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // double
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().doubleType().noDefault()))
              .set("value", 5.55)
              .build();
      TableRow expected = new TableRow().set("value", 5.55);
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // bytes
      byte[] bytes = "chirp,chirp".getBytes(StandardCharsets.UTF_8);
      ByteBuffer bb = ByteBuffer.wrap(bytes);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().bytesType().noDefault()))
              .set("value", bb)
              .build();
      TableRow expected = new TableRow().set("value", BaseEncoding.base64().encode(bytes));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // string
      Schema schema = avroSchema(f -> f.type().stringType().noDefault());
      GenericRecord record = new GenericRecordBuilder(schema).set("value", "test").build();
      GenericRecord utf8Record =
          new GenericRecordBuilder(schema).set("value", new Utf8("test")).build();
      TableRow expected = new TableRow().set("value", "test");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);
      TableRow utf8Row = BigQueryAvroUtils.convertGenericRecordToTableRow(utf8Record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
      assertEquals(expected, utf8Row);
      assertEquals(expected, utf8Row.clone());
    }

    {
      // decimal
      LogicalType lt = LogicalTypes.decimal(38, 9);
      Schema decimalType = lt.addToSchema(SchemaBuilder.builder().bytesType());
      BigDecimal bd = new BigDecimal("123456789.123456789");
      ByteBuffer bytes = new Conversions.DecimalConversion().toBytes(bd, null, lt);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(decimalType).noDefault()))
              .set("value", bytes)
              .build();
      TableRow expected = new TableRow().set("value", bd.toString());
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // date
      LogicalType lt = LogicalTypes.date();
      Schema dateType = lt.addToSchema(SchemaBuilder.builder().intType());
      LocalDate date = LocalDate.of(2000, 1, 1);
      int days = (int) date.toEpochDay();
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(dateType).noDefault()))
              .set("value", days)
              .build();
      TableRow expected = new TableRow().set("value", "2000-01-01");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // time-millis
      LogicalType lt = LogicalTypes.timeMillis();
      Schema timeType = lt.addToSchema(SchemaBuilder.builder().intType());
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      int millis = (int) (time.toNanoOfDay() / 1000000);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timeType).noDefault()))
              .set("value", millis)
              .build();
      TableRow expected = new TableRow().set("value", "01:02:03.123");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // time-micros
      LogicalType lt = LogicalTypes.timeMicros();
      Schema timeType = lt.addToSchema(SchemaBuilder.builder().longType());
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      long micros = time.toNanoOfDay() / 1000;
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timeType).noDefault()))
              .set("value", micros)
              .build();
      TableRow expected = new TableRow().set("value", "01:02:03.123456");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // local-timestamp-millis
      LogicalType lt = LogicalTypes.localTimestampMillis();
      Schema timestampType = lt.addToSchema(SchemaBuilder.builder().longType());
      LocalDate date = LocalDate.of(2000, 1, 1);
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      LocalDateTime ts = LocalDateTime.of(date, time);
      long millis = ts.toInstant(ZoneOffset.UTC).toEpochMilli();
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timestampType).noDefault()))
              .set("value", millis)
              .build();
      TableRow expected = new TableRow().set("value", "2000-01-01 01:02:03.123");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // local-timestamp-micros
      LogicalType lt = LogicalTypes.localTimestampMicros();
      Schema timestampType = lt.addToSchema(SchemaBuilder.builder().longType());
      LocalDate date = LocalDate.of(2000, 1, 1);
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      LocalDateTime ts = LocalDateTime.of(date, time);
      long seconds = ts.toInstant(ZoneOffset.UTC).getEpochSecond();
      int nanos = ts.toInstant(ZoneOffset.UTC).getNano();
      long micros = seconds * 1000000 + (nanos / 1000);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timestampType).noDefault()))
              .set("value", micros)
              .build();
      TableRow expected = new TableRow().set("value", "2000-01-01 01:02:03.123456");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // timestamp-nanos
      // TODO: Use LogicalTypes.TimestampNanos once avro version is updated.
      String timestampNanosJson = "{\"type\": \"long\", \"logicalType\": \"timestamp-nanos\"}";
      Schema timestampType = new Schema.Parser().parse(timestampNanosJson);

      // 2000-01-01 01:02:03.123456789 UTC
      LocalDate date = LocalDate.of(2000, 1, 1);
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      LocalDateTime ts = LocalDateTime.of(date, time);
      long seconds = ts.toInstant(ZoneOffset.UTC).getEpochSecond();
      int nanos = ts.toInstant(ZoneOffset.UTC).getNano();
      long totalNanos = seconds * 1_000_000_000L + nanos;
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timestampType).noDefault()))
              .set("value", totalNanos)
              .build();
      TableRow expected = new TableRow().set("value", "2000-01-01 01:02:03.123456789 UTC");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // timestamp-micros
      LogicalType lt = LogicalTypes.timestampMillis();
      Schema timestampType = lt.addToSchema(SchemaBuilder.builder().longType());
      LocalDate date = LocalDate.of(2000, 1, 1);
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      LocalDateTime ts = LocalDateTime.of(date, time);
      long millis = ts.toInstant(ZoneOffset.UTC).toEpochMilli();
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timestampType).noDefault()))
              .set("value", millis)
              .build();
      TableRow expected = new TableRow().set("value", "2000-01-01 01:02:03.123 UTC");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // timestamp-millis
      LogicalType lt = LogicalTypes.timestampMicros();
      Schema timestampType = lt.addToSchema(SchemaBuilder.builder().longType());
      LocalDate date = LocalDate.of(2000, 1, 1);
      LocalTime time = LocalTime.of(1, 2, 3, 123456789);
      LocalDateTime ts = LocalDateTime.of(date, time);
      long seconds = ts.toInstant(ZoneOffset.UTC).getEpochSecond();
      int nanos = ts.toInstant(ZoneOffset.UTC).getNano();
      long micros = seconds * 1000000 + (nanos / 1000);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(timestampType).noDefault()))
              .set("value", micros)
              .build();
      TableRow expected = new TableRow().set("value", "2000-01-01 01:02:03.123456 UTC");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // enum
      Schema enumSchema = SchemaBuilder.enumeration("color").symbols("red", "green", "blue");
      GenericData.EnumSymbol symbol = new GenericData.EnumSymbol(enumSchema, "RED");
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(enumSchema).noDefault()))
              .set("value", symbol)
              .build();
      TableRow expected = new TableRow().set("value", "RED");
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // fixed
      UUID uuid = UUID.randomUUID();
      ByteBuffer bb = ByteBuffer.allocate(16);
      bb.putLong(uuid.getMostSignificantBits());
      bb.putLong(uuid.getLeastSignificantBits());
      bb.rewind();
      byte[] bytes = bb.array();
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().fixed("uuid").size(16).noDefault()))
              .set("value", bb)
              .build();
      TableRow expected = new TableRow().set("value", BaseEncoding.base64().encode(bytes));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // fixed (GenericData.Fixed)
      Schema fixedSchema = SchemaBuilder.fixed("uuid").size(16);
      UUID uuid = UUID.randomUUID();
      ByteBuffer bb = ByteBuffer.allocate(16);
      bb.putLong(uuid.getMostSignificantBits());
      bb.putLong(uuid.getLeastSignificantBits());
      byte[] bytes = bb.array();
      GenericData.Fixed fixed = new GenericData.Fixed(fixedSchema, bytes);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(fixedSchema).noDefault()))
              .set("value", fixed)
              .build();
      TableRow expected = new TableRow().set("value", BaseEncoding.base64().encode(bytes));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // nullable fixed (GenericData.Fixed)
      Schema fixedSchema = SchemaBuilder.fixed("uuid").size(16);
      byte[] bytes = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
      GenericData.Fixed fixed = new GenericData.Fixed(fixedSchema, bytes);
      GenericRecord record =
          new GenericRecordBuilder(
                  avroSchema(
                      f ->
                          f.type()
                              .unionOf()
                              .nullType()
                              .and()
                              .type(fixedSchema)
                              .endUnion()
                              .noDefault()))
              .set("value", fixed)
              .build();
      TableRow expected = new TableRow().set("value", BaseEncoding.base64().encode(bytes));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // fixed (read-only sliced ByteBuffer)
      byte[] full = new byte[] {0, 1, 2, 3, 4, 5, 6, 7};
      ByteBuffer sliced = ByteBuffer.wrap(full, 2, 4).slice().asReadOnlyBuffer();
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().fixed("slice4").size(4).noDefault()))
              .set("value", sliced)
              .build();
      TableRow expected =
          new TableRow().set("value", BaseEncoding.base64().encode(new byte[] {2, 3, 4, 5}));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // fixed decimal (GenericData.Fixed)
      LogicalType lt = LogicalTypes.decimal(38, 9);
      Schema fixedDecimalSchema = lt.addToSchema(SchemaBuilder.fixed("decimal_fixed").size(16));
      BigDecimal bd = new BigDecimal("123456789.123456789");
      GenericData.Fixed fixed =
          (GenericData.Fixed)
              new Conversions.DecimalConversion().toFixed(bd, fixedDecimalSchema, lt);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(fixedDecimalSchema).noDefault()))
              .set("value", fixed)
              .build();
      TableRow expected = new TableRow().set("value", bd.toString());
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // fixed decimal (ByteBuffer)
      LogicalType lt = LogicalTypes.decimal(38, 9);
      Schema fixedDecimalSchema = lt.addToSchema(SchemaBuilder.fixed("decimal_fixed").size(16));
      BigDecimal bd = new BigDecimal("-98765.432100000");
      ByteBuffer bytes = new Conversions.DecimalConversion().toBytes(bd, fixedDecimalSchema, lt);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(fixedDecimalSchema).noDefault()))
              .set("value", bytes)
              .build();
      TableRow expected = new TableRow().set("value", bd.toString());
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // null
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().optional().booleanType())).build();
      TableRow expected = new TableRow();
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // array
      GenericRecord record =
          new GenericRecordBuilder(
                  avroSchema(f -> f.type().array().items().booleanType().noDefault()))
              .set("value", Lists.newArrayList(true, false))
              .build();
      TableRow expected = new TableRow().set("value", Lists.newArrayList(true, false));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // map
      Map<String, Integer> map = new HashMap<>();
      map.put("left", 1);
      map.put("right", -1);
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type().map().values().intType().noDefault()))
              .set("value", map)
              .build();
      TableRow expected =
          new TableRow()
              .set(
                  "value",
                  Lists.newArrayList(
                      new TableRow().set("key", "left").set("value", "1"),
                      new TableRow().set("key", "right").set("value", "-1")));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }

    {
      // record
      Schema subSchema =
          SchemaBuilder.builder()
              .record("record")
              .fields()
              .name("int")
              .type()
              .intType()
              .noDefault()
              .name("float")
              .type()
              .floatType()
              .noDefault()
              .endRecord();
      GenericRecord subRecord =
          new GenericRecordBuilder(subSchema).set("int", 5).set("float", 5.5f).build();
      GenericRecord record =
          new GenericRecordBuilder(avroSchema(f -> f.type(subSchema).noDefault()))
              .set("value", subRecord)
              .build();
      TableRow expected =
          new TableRow().set("value", new TableRow().set("int", "5").set("float", 5.5));
      TableRow row = BigQueryAvroUtils.convertGenericRecordToTableRow(record);

      assertEquals(expected, row);
      assertEquals(expected, row.clone());
    }
  }

  @Test
  public void testConvertBigQuerySchemaToAvroSchema() {
    {
      // REQUIRED
      TableSchema tableSchema = tableSchema(f -> f.setType("BOOLEAN").setMode("REQUIRED"));
      Schema expected = avroSchema(f -> f.type().booleanType().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
    }

    {
      // NULLABLE
      TableSchema tableSchema = tableSchema(f -> f.setType("BOOLEAN").setMode("NULLABLE"));
      Schema expected =
          avroSchema(f -> f.type().unionOf().nullType().and().booleanType().endUnion().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
    }

    {
      // default mode -> NULLABLE
      TableSchema tableSchema = tableSchema(f -> f.setType("BOOLEAN"));
      Schema expected =
          avroSchema(f -> f.type().unionOf().nullType().and().booleanType().endUnion().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
    }

    {
      // REPEATED
      TableSchema tableSchema = tableSchema(f -> f.setType("BOOLEAN").setMode("REPEATED"));
      Schema expected = avroSchema(f -> f.type().array().items().booleanType().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
    }

    {
      // INTEGER
      TableSchema tableSchema = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));
      Schema expected = avroSchema(f -> f.type().longType().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
    }

    {
      // FLOAT
      TableSchema tableSchema = tableSchema(f -> f.setType("FLOAT").setMode("REQUIRED"));
      Schema expected = avroSchema(f -> f.type().doubleType().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // BYTES
      TableSchema tableSchema = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));
      Schema expected = avroSchema(f -> f.type().bytesType().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // STRING
      TableSchema tableSchema = tableSchema(f -> f.setType("STRING").setMode("REQUIRED"));
      Schema expected = avroSchema(f -> f.type().stringType().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // NUMERIC
      TableSchema tableSchema = tableSchema(f -> f.setType("NUMERIC").setMode("REQUIRED"));
      Schema decimalType =
          LogicalTypes.decimal(38, 9).addToSchema(SchemaBuilder.builder().bytesType());
      Schema expected = avroSchema(f -> f.type(decimalType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // NUMERIC with precision
      TableSchema tableSchema =
          tableSchema(f -> f.setType("NUMERIC").setPrecision(29L).setMode("REQUIRED"));
      Schema decimalType =
          LogicalTypes.decimal(29, 0).addToSchema(SchemaBuilder.builder().bytesType());
      Schema expected = avroSchema(f -> f.type(decimalType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // NUMERIC with precision and scale
      TableSchema tableSchema =
          tableSchema(f -> f.setType("NUMERIC").setPrecision(10L).setScale(9L).setMode("REQUIRED"));
      Schema decimalType =
          LogicalTypes.decimal(10, 9).addToSchema(SchemaBuilder.builder().bytesType());
      Schema expected = avroSchema(f -> f.type(decimalType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // BIGNUMERIC
      TableSchema tableSchema = tableSchema(f -> f.setType("BIGNUMERIC").setMode("REQUIRED"));
      Schema decimalType =
          LogicalTypes.decimal(77, 38).addToSchema(SchemaBuilder.builder().bytesType());
      Schema expected = avroSchema(f -> f.type(decimalType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // BIGNUMERIC with precision
      TableSchema tableSchema =
          tableSchema(f -> f.setType("BIGNUMERIC").setPrecision(38L).setMode("REQUIRED"));
      Schema decimalType =
          LogicalTypes.decimal(38, 0).addToSchema(SchemaBuilder.builder().bytesType());
      Schema expected = avroSchema(f -> f.type(decimalType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // BIGNUMERIC with precision and scale
      TableSchema tableSchema =
          tableSchema(
              f -> f.setType("BIGNUMERIC").setPrecision(39L).setScale(38L).setMode("REQUIRED"));
      Schema decimalType =
          LogicalTypes.decimal(39, 38).addToSchema(SchemaBuilder.builder().bytesType());
      Schema expected = avroSchema(f -> f.type(decimalType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // DATE
      TableSchema tableSchema = tableSchema(f -> f.setType("DATE").setMode("REQUIRED"));
      Schema dateType = LogicalTypes.date().addToSchema(SchemaBuilder.builder().intType());
      Schema expected = avroSchema(f -> f.type(dateType).noDefault());
      Schema expectedExport =
          avroSchema(f -> f.type().stringBuilder().prop("sqlType", "DATE").endString().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expectedExport, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // TIME
      TableSchema tableSchema = tableSchema(f -> f.setType("TIME").setMode("REQUIRED"));
      Schema timeType = LogicalTypes.timeMicros().addToSchema(SchemaBuilder.builder().longType());
      Schema expected = avroSchema(f -> f.type(timeType).noDefault());
      Schema expectedExport =
          avroSchema(f -> f.type().stringBuilder().prop("sqlType", "TIME").endString().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expectedExport, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // DATETIME
      TableSchema tableSchema = tableSchema(f -> f.setType("DATETIME").setMode("REQUIRED"));
      Schema timeType =
          BigQueryAvroUtils.DATETIME_LOGICAL_TYPE.addToSchema(SchemaBuilder.builder().stringType());
      Schema expected = avroSchema(f -> f.type(timeType).noDefault());
      Schema expectedExport =
          avroSchema(
              f -> f.type().stringBuilder().prop("sqlType", "DATETIME").endString().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expectedExport, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // TIMESTAMP
      TableSchema tableSchema = tableSchema(f -> f.setType("TIMESTAMP").setMode("REQUIRED"));
      Schema timestampType =
          LogicalTypes.timestampMicros().addToSchema(SchemaBuilder.builder().longType());
      Schema expected = avroSchema(f -> f.type(timestampType).noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // GEOGRAPHY
      TableSchema tableSchema = tableSchema(f -> f.setType("GEOGRAPHY").setMode("REQUIRED"));
      Schema expected =
          avroSchema(
              f -> f.type().stringBuilder().prop("sqlType", "GEOGRAPHY").endString().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // JSON
      TableSchema tableSchema = tableSchema(f -> f.setType("JSON").setMode("REQUIRED"));
      Schema expected =
          avroSchema(f -> f.type().stringBuilder().prop("sqlType", "JSON").endString().noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(tableSchema, false));
    }

    {
      // STRUCT/RECORD
      TableFieldSchema subInteger =
          new TableFieldSchema().setName("int").setType("INTEGER").setMode("NULLABLE");
      TableFieldSchema subFloat =
          new TableFieldSchema().setName("float").setType("FLOAT").setMode("REQUIRED");
      TableSchema structTableSchema =
          tableSchema(
              f ->
                  f.setType("STRUCT")
                      .setMode("REQUIRED")
                      .setFields(Lists.newArrayList(subInteger, subFloat)));
      TableSchema recordTableSchema =
          tableSchema(
              f ->
                  f.setType("RECORD")
                      .setMode("REQUIRED")
                      .setFields(Lists.newArrayList(subInteger, subFloat)));

      Schema expected =
          avroSchema(
              f ->
                  f.type()
                      .record("value")
                      .fields()
                      .name("int")
                      .type()
                      .unionOf()
                      .nullType()
                      .and()
                      .longType()
                      .endUnion()
                      .noDefault()
                      .name("float")
                      .type()
                      .doubleType()
                      .noDefault()
                      .endRecord()
                      .noDefault());

      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(structTableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(structTableSchema, false));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(recordTableSchema));
      assertEquals(expected, BigQueryAvroUtils.toGenericAvroSchema(recordTableSchema, false));
    }
  }

  @Test
  public void testConvertAvroSchemaToBigQuerySchema() {
    {
      // required
      Schema avroSchema = avroSchema(f -> f.type().booleanType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("BOOLEAN").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // nullable
      Schema avroSchema = avroSchema(f -> f.type().optional().booleanType());
      TableSchema expected = tableSchema(f -> f.setType("BOOLEAN").setMode("NULLABLE"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // array
      Schema avroSchema = avroSchema(f -> f.type().array().items().booleanType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("BOOLEAN").setMode("REPEATED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // int
      Schema avroSchema = avroSchema(f -> f.type().intType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // long
      Schema avroSchema = avroSchema(f -> f.type().longType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // float
      Schema avroSchema = avroSchema(f -> f.type().floatType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("FLOAT").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // double
      Schema avroSchema = avroSchema(f -> f.type().doubleType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("FLOAT").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // bytes
      Schema avroSchema = avroSchema(f -> f.type().bytesType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // string
      Schema avroSchema = avroSchema(f -> f.type().stringType().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("STRING").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }

    {
      // decimal -> NUMERIC
      Schema decimalType =
          LogicalTypes.decimal(38, 9).addToSchema(SchemaBuilder.builder().bytesType());
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("NUMERIC").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // fixed decimal -> NUMERIC
      Schema decimalType =
          LogicalTypes.decimal(38, 9).addToSchema(SchemaBuilder.fixed("decimal_fixed").size(16));
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("NUMERIC").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // decimal -> NUMERIC (P)
      Schema decimalType =
          LogicalTypes.decimal(29, 0).addToSchema(SchemaBuilder.builder().bytesType());
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected =
          tableSchema(f -> f.setType("NUMERIC").setPrecision(29L).setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // decimal -> NUMERIC (P,S)
      Schema decimalType =
          LogicalTypes.decimal(10, 9).addToSchema(SchemaBuilder.builder().bytesType());
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected =
          tableSchema(f -> f.setType("NUMERIC").setPrecision(10L).setScale(9L).setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // decimal -> BIGNUMERIC
      Schema decimalType =
          LogicalTypes.decimal(77, 38).addToSchema(SchemaBuilder.builder().bytesType());
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("BIGNUMERIC").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // decimal -> BIGNUMERIC (P)
      Schema decimalType =
          LogicalTypes.decimal(38, 0).addToSchema(SchemaBuilder.builder().bytesType());
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected =
          tableSchema(f -> f.setType("BIGNUMERIC").setPrecision(38L).setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // decimal -> BIGNUMERIC (P,S)
      Schema decimalType =
          LogicalTypes.decimal(39, 38).addToSchema(SchemaBuilder.builder().bytesType());
      Schema avroSchema = avroSchema(f -> f.type(decimalType).noDefault());
      TableSchema expected =
          tableSchema(
              f -> f.setType("BIGNUMERIC").setPrecision(39L).setScale(38L).setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("BYTES").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // date
      Schema dateType = LogicalTypes.date().addToSchema(SchemaBuilder.builder().intType());
      Schema avroSchema = avroSchema(f -> f.type(dateType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("DATE").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // time-millis
      Schema timeType = LogicalTypes.timeMillis().addToSchema(SchemaBuilder.builder().intType());
      Schema avroSchema = avroSchema(f -> f.type(timeType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("TIME").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // time-micros
      Schema timeType = LogicalTypes.timeMicros().addToSchema(SchemaBuilder.builder().longType());
      Schema avroSchema = avroSchema(f -> f.type(timeType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("TIME").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // local-timestamp-millis
      Schema timestampType =
          LogicalTypes.localTimestampMillis().addToSchema(SchemaBuilder.builder().longType());
      Schema avroSchema = avroSchema(f -> f.type(timestampType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("DATETIME").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // local-timestamp-micros
      Schema timestampType =
          LogicalTypes.localTimestampMicros().addToSchema(SchemaBuilder.builder().longType());
      Schema avroSchema = avroSchema(f -> f.type(timestampType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("DATETIME").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // timestamp-millis
      Schema timestampType =
          LogicalTypes.timestampMillis().addToSchema(SchemaBuilder.builder().longType());
      Schema avroSchema = avroSchema(f -> f.type(timestampType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("TIMESTAMP").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // timestamp-micros
      Schema timestampType =
          LogicalTypes.timestampMicros().addToSchema(SchemaBuilder.builder().longType());
      Schema avroSchema = avroSchema(f -> f.type(timestampType).noDefault());
      TableSchema expected = tableSchema(f -> f.setType("TIMESTAMP").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // timestamp-nanos
      // TODO: Use LogicalTypes.TimestampNanos once avro version is updated.
      String timestampNanosJson = "{\"type\": \"long\", \"logicalType\": \"timestamp-nanos\"}";
      Schema timestampType = new Schema.Parser().parse(timestampNanosJson);
      Schema avroSchema = avroSchema(f -> f.type(timestampType).noDefault());
      TableSchema expected =
          tableSchema(f -> f.setType("TIMESTAMP").setMode("REQUIRED").setTimestampPrecision(12L));
      TableSchema expectedRaw = tableSchema(f -> f.setType("INTEGER").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // string prop: sqlType=GEOGRAPHY
      Schema avroSchema =
          avroSchema(
              f -> f.type().stringBuilder().prop("sqlType", "GEOGRAPHY").endString().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("GEOGRAPHY").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("STRING").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // string prop: sqlType=JSON
      Schema avroSchema =
          avroSchema(f -> f.type().stringBuilder().prop("sqlType", "JSON").endString().noDefault());
      TableSchema expected = tableSchema(f -> f.setType("JSON").setMode("REQUIRED"));
      TableSchema expectedRaw = tableSchema(f -> f.setType("STRING").setMode("REQUIRED"));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
      assertEquals(expectedRaw, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema, false));
    }

    {
      // record
      Schema recordSchema =
          SchemaBuilder.record("value")
              .fields()
              .name("int")
              .type()
              .optional()
              .intType()
              .name("float")
              .type()
              .floatType()
              .noDefault()
              .endRecord();
      Schema avroSchema = avroSchema(f -> f.type(recordSchema).noDefault());

      TableFieldSchema subInteger =
          new TableFieldSchema().setName("int").setType("INTEGER").setMode("NULLABLE");
      TableFieldSchema subFloat =
          new TableFieldSchema().setName("float").setType("FLOAT").setMode("REQUIRED");
      TableSchema expected =
          tableSchema(
              f ->
                  f.setType("RECORD")
                      .setMode("REQUIRED")
                      .setFields(Lists.newArrayList(subInteger, subFloat)));

      assertEquals(expected, BigQueryAvroUtils.fromGenericAvroSchema(avroSchema));
    }
  }

  @Test
  public void testFormatTimestampInputMillis() {
    // Min: Earliest timestamp supported by BQ
    // https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/data-types#timestamp_type
    long minMillis = -62135596800000L;
    String expectedMin = "0001-01-01 00:00:00";
    assertThat(
        BigQueryAvroUtils.formatDatetime(
            minMillis, BigQueryAvroUtils.TimestampPrecision.MILLISECONDS),
        equalTo(expectedMin));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            minMillis, BigQueryAvroUtils.TimestampPrecision.MILLISECONDS),
        equalTo(expectedMin + " UTC"));

    // Existing: Regular timestamp
    long millis = 1452062291123L;
    String expected = "2016-01-06 06:38:11.123";
    assertThat(
        BigQueryAvroUtils.formatDatetime(millis, BigQueryAvroUtils.TimestampPrecision.MILLISECONDS),
        equalTo(expected));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            millis, BigQueryAvroUtils.TimestampPrecision.MILLISECONDS),
        equalTo(expected + " UTC"));

    // Max: Latest timestamp supported by BQ
    long maxMillis = 253402300799999L;
    String expectedMax = "9999-12-31 23:59:59.999";
    assertThat(
        BigQueryAvroUtils.formatDatetime(
            maxMillis, BigQueryAvroUtils.TimestampPrecision.MILLISECONDS),
        equalTo(expectedMax));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            maxMillis, BigQueryAvroUtils.TimestampPrecision.MILLISECONDS),
        equalTo(expectedMax + " UTC"));
  }

  @Test
  public void testFormatTimestampInputMicros() {
    long minMicro = -62_135_596_800_000_000L;
    String expectedMin = "0001-01-01 00:00:00";
    assertThat(
        BigQueryAvroUtils.formatDatetime(
            minMicro, BigQueryAvroUtils.TimestampPrecision.MICROSECONDS),
        equalTo(expectedMin));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            minMicro, BigQueryAvroUtils.TimestampPrecision.MICROSECONDS),
        equalTo(expectedMin + " UTC"));

    long micros = 1452_062_291_123_456L;
    String expected = "2016-01-06 06:38:11.123456";
    assertThat(
        BigQueryAvroUtils.formatDatetime(micros, BigQueryAvroUtils.TimestampPrecision.MICROSECONDS),
        equalTo(expected));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            micros, BigQueryAvroUtils.TimestampPrecision.MICROSECONDS),
        equalTo(expected + " UTC"));

    // Max: Latest timestamp supported by BQ
    long maxMicros = 253_402_300_799_999_000L;
    String expectedMax = "9999-12-31 23:59:59.999";
    assertThat(
        BigQueryAvroUtils.formatDatetime(
            maxMicros, BigQueryAvroUtils.TimestampPrecision.MICROSECONDS),
        equalTo(expectedMax));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            maxMicros, BigQueryAvroUtils.TimestampPrecision.MICROSECONDS),
        equalTo(expectedMax + " UTC"));
  }

  @Test
  public void testFormatTimestampInputNanos() {
    long minNanos = Long.MIN_VALUE; // -9223372036854775808L
    String expectedMin = "1677-09-21 00:12:43.145224192";
    assertThat(
        BigQueryAvroUtils.formatDatetime(
            minNanos, BigQueryAvroUtils.TimestampPrecision.NANOSECONDS),
        equalTo(expectedMin));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            minNanos, BigQueryAvroUtils.TimestampPrecision.NANOSECONDS),
        equalTo(expectedMin + " UTC"));

    long nanos = 1452062291123456789L;
    String expected = "2016-01-06 06:38:11.123456789";
    assertThat(
        BigQueryAvroUtils.formatDatetime(nanos, BigQueryAvroUtils.TimestampPrecision.NANOSECONDS),
        equalTo(expected));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(nanos, BigQueryAvroUtils.TimestampPrecision.NANOSECONDS),
        equalTo(expected + " UTC"));

    long maxNanos = Long.MAX_VALUE; // 9223372036854775807L
    String expectedMax = "2262-04-11 23:47:16.854775807";
    assertThat(
        BigQueryAvroUtils.formatDatetime(
            maxNanos, BigQueryAvroUtils.TimestampPrecision.NANOSECONDS),
        equalTo(expectedMax));
    assertThat(
        BigQueryAvroUtils.formatTimestamp(
            maxNanos, BigQueryAvroUtils.TimestampPrecision.NANOSECONDS),
        equalTo(expectedMax + " UTC"));
  }

  @Test
  public void testFormatTimestampInputMicrosOutputSecondsFormat() {
    BigQueryAvroUtils.TimestampPrecision precision =
        BigQueryAvroUtils.TimestampPrecision.MICROSECONDS;
    long seconds = 1452062291L;
    long micros = seconds * 1000L * 1000L;
    String expected = "2016-01-06 06:38:11";
    assertThat(BigQueryAvroUtils.formatDatetime(micros, precision), equalTo(expected));
    assertThat(BigQueryAvroUtils.formatTimestamp(micros, precision), equalTo(expected + " UTC"));
  }

  @Test
  public void testFormatTimestampNegative() {
    BigQueryAvroUtils.TimestampPrecision precision =
        BigQueryAvroUtils.TimestampPrecision.MICROSECONDS;
    assertThat(
        BigQueryAvroUtils.formatDatetime(-1L, precision), equalTo("1969-12-31 23:59:59.999999"));
    assertThat(
        BigQueryAvroUtils.formatDatetime(-100_000L, precision), equalTo("1969-12-31 23:59:59.900"));
    assertThat(
        BigQueryAvroUtils.formatDatetime(-1_000_000L, precision), equalTo("1969-12-31 23:59:59"));
    // No leap seconds before 1972. 477 leap years from 1 through 1969.
    assertThat(
        BigQueryAvroUtils.formatDatetime(-(1969L * 365 + 477) * 86400 * 1_000_000, precision),
        equalTo("0001-01-01 00:00:00"));
  }

  @Test
  public void testSchemaCollisionsInAvroConversion() {
    TableSchema schema = new TableSchema();
    schema.setFields(
        Lists.newArrayList(
            new TableFieldSchema()
                .setName("key_value_pair_1")
                .setType("RECORD")
                .setMode("REPEATED")
                .setFields(
                    Lists.newArrayList(
                        new TableFieldSchema().setName("key").setType("STRING"),
                        new TableFieldSchema()
                            .setName("value")
                            .setType("RECORD")
                            .setFields(
                                Lists.newArrayList(
                                    new TableFieldSchema()
                                        .setName("string_value")
                                        .setType("STRING"),
                                    new TableFieldSchema().setName("int_value").setType("INTEGER"),
                                    new TableFieldSchema().setName("double_value").setType("FLOAT"),
                                    new TableFieldSchema()
                                        .setName("float_value")
                                        .setType("FLOAT"))))),
            new TableFieldSchema()
                .setName("key_value_pair_2")
                .setType("RECORD")
                .setMode("REPEATED")
                .setFields(
                    Lists.newArrayList(
                        new TableFieldSchema().setName("key").setType("STRING"),
                        new TableFieldSchema()
                            .setName("value")
                            .setType("RECORD")
                            .setFields(
                                Lists.newArrayList(
                                    new TableFieldSchema()
                                        .setName("string_value")
                                        .setType("STRING"),
                                    new TableFieldSchema().setName("int_value").setType("INTEGER"),
                                    new TableFieldSchema().setName("double_value").setType("FLOAT"),
                                    new TableFieldSchema()
                                        .setName("float_value")
                                        .setType("FLOAT"))))),
            new TableFieldSchema()
                .setName("key_value_pair_3")
                .setType("RECORD")
                .setMode("REPEATED")
                .setFields(
                    Lists.newArrayList(
                        new TableFieldSchema().setName("key").setType("STRING"),
                        new TableFieldSchema()
                            .setName("value")
                            .setType("RECORD")
                            .setFields(
                                Lists.newArrayList(
                                    new TableFieldSchema()
                                        .setName("key_value_pair_1")
                                        .setType("RECORD")
                                        .setMode("REPEATED")
                                        .setFields(
                                            Lists.newArrayList(
                                                new TableFieldSchema()
                                                    .setName("key")
                                                    .setType("STRING"),
                                                new TableFieldSchema()
                                                    .setName("value")
                                                    .setType("RECORD")
                                                    .setFields(
                                                        Lists.newArrayList(
                                                            new TableFieldSchema()
                                                                .setName("string_value")
                                                                .setType("STRING"),
                                                            new TableFieldSchema()
                                                                .setName("int_value")
                                                                .setType("INTEGER"),
                                                            new TableFieldSchema()
                                                                .setName("double_value")
                                                                .setType("FLOAT"),
                                                            new TableFieldSchema()
                                                                .setName("float_value")
                                                                .setType("FLOAT"))))))))),
            new TableFieldSchema().setName("platform").setType("STRING")));
    // To string should be sufficient here as this exercises Avro's conversion feature
    String output = BigQueryAvroUtils.toGenericAvroSchema(schema, false).toString();
    assertThat(output.length(), greaterThan(0));
  }
}
