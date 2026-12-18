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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.common.base.Functions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.values.Row;
import org.apache.commons.math3.util.Pair;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests form {@link BeamRowToStorageApiProto}. */
@RunWith(JUnit4.class)
public class BeamRowToStorageApiProtoTest {
  private static final LocalTime TEST_TIME_MICROS = LocalTime.of(12, 30, 45, 123_456_000);
  private static final LocalDateTime TEST_DATETIME_MICROS =
      LocalDateTime.of(2024, 1, 15, 12, 30, 45, 123_456_000);
  private static final java.time.Instant TEST_INSTANT_MICROS =
      java.time.Instant.parse("2024-01-15T12:30:45.123456Z");
  private static final java.time.Instant TEST_INSTANT_NANOS =
      java.time.Instant.parse("2024-01-15T12:30:45.123456789Z");

  private static final Schema TIMESTAMP_NANOS_SCHEMA =
      Schema.builder()
          .addField("timestampNanos", FieldType.logicalType(Timestamp.NANOS).withNullable(true))
          .build();
  private static final Schema TIMESTAMP_NANOS_ARRAY_SCHEMA =
      Schema.builder()
          .addField("timestampNanosArray", FieldType.array(FieldType.logicalType(Timestamp.NANOS)))
          .build();
  private static final Schema NANOS_INSTANT_SCHEMA =
      Schema.builder()
          .addField("nanosInstant", FieldType.logicalType(new NanosInstant()).withNullable(true))
          .build();
  private static final Schema NANOS_INSTANT_ARRAY_SCHEMA =
      Schema.builder()
          .addField("nanosInstantArray", FieldType.array(FieldType.logicalType(new NanosInstant())))
          .build();
  private static final EnumerationType TEST_ENUM =
      EnumerationType.create("ONE", "TWO", "RED", "BLUE");
  private static final Schema BASE_SCHEMA =
      Schema.builder()
          .addField("byteValue", FieldType.BYTE.withNullable(true))
          .addField("int16Value", FieldType.INT16)
          .addField("int32Value", FieldType.INT32.withNullable(true))
          .addField("int64Value", FieldType.INT64.withNullable(true))
          .addField("decimalValue", FieldType.DECIMAL.withNullable(true))
          .addField("floatValue", FieldType.FLOAT.withNullable(true))
          .addField("doubleValue", FieldType.DOUBLE.withNullable(true))
          .addField("stringValue", FieldType.STRING.withNullable(true))
          .addField("datetimeValue", FieldType.DATETIME.withNullable(true))
          .addField("booleanValue", FieldType.BOOLEAN.withNullable(true))
          .addField("bytesValue", FieldType.BYTES.withNullable(true))
          .addField("arrayValue", FieldType.array(FieldType.STRING))
          .addField("arrayNullValue", FieldType.array(FieldType.STRING).withNullable(true))
          .addField("iterableValue", FieldType.array(FieldType.STRING))
          .addField("sqlDateValue", FieldType.logicalType(SqlTypes.DATE).withNullable(true))
          .addField("sqlTimeValue", FieldType.logicalType(SqlTypes.TIME).withNullable(true))
          .addField("sqlDatetimeValue", FieldType.logicalType(SqlTypes.DATETIME).withNullable(true))
          .addField(
              "sqlTimestampValue", FieldType.logicalType(SqlTypes.TIMESTAMP).withNullable(true))
          .addField("enumValue", FieldType.logicalType(TEST_ENUM).withNullable(true))
          .build();

  private static final DescriptorProto BASE_SCHEMA_PROTO =
      DescriptorProto.newBuilder()
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bytevalue")
                  .setNumber(1)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("int16value")
                  .setNumber(2)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_REQUIRED)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("int32value")
                  .setNumber(3)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("int64value")
                  .setNumber(4)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("decimalvalue")
                  .setNumber(5)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("floatvalue")
                  .setNumber(6)
                  .setType(FieldDescriptorProto.Type.TYPE_DOUBLE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("doublevalue")
                  .setNumber(7)
                  .setType(FieldDescriptorProto.Type.TYPE_DOUBLE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("stringvalue")
                  .setNumber(8)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datetimevalue")
                  .setNumber(9)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("booleanvalue")
                  .setNumber(10)
                  .setType(FieldDescriptorProto.Type.TYPE_BOOL)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bytesvalue")
                  .setNumber(11)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("arrayvalue")
                  .setNumber(12)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_REPEATED)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("arraynullvalue")
                  .setNumber(13)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_REPEATED)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("iterablevalue")
                  .setNumber(14)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_REPEATED)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("sqldatevalue")
                  .setNumber(15)
                  .setType(FieldDescriptorProto.Type.TYPE_INT32)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("sqltimevalue")
                  .setNumber(16)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("sqldatetimevalue")
                  .setNumber(17)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("sqltimestampvalue")
                  .setNumber(18)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("enumvalue")
                  .setNumber(19)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .build();

  private static final byte[] BYTES = "BYTE BYTE BYTE".getBytes(StandardCharsets.UTF_8);
  private static final Row BASE_ROW =
      Row.withSchema(BASE_SCHEMA)
          .withFieldValue("byteValue", (byte) 1)
          .withFieldValue("int16Value", (short) 2)
          .withFieldValue("int32Value", (int) 3)
          .withFieldValue("int64Value", (long) 4)
          .withFieldValue("decimalValue", BigDecimal.valueOf(5))
          .withFieldValue("floatValue", (float) 3.14)
          .withFieldValue("doubleValue", (double) 2.68)
          .withFieldValue("stringValue", "I am a string. Hear me roar.")
          .withFieldValue("datetimeValue", Instant.now())
          .withFieldValue("booleanValue", true)
          .withFieldValue("bytesValue", BYTES)
          .withFieldValue("arrayValue", ImmutableList.of("one", "two", "red", "blue"))
          .withFieldValue("arrayNullValue", null)
          .withFieldValue("iterableValue", ImmutableList.of("blue", "red", "two", "one"))
          .withFieldValue("sqlDateValue", LocalDate.now(ZoneOffset.UTC))
          .withFieldValue("sqlTimeValue", TEST_TIME_MICROS)
          .withFieldValue("sqlDatetimeValue", TEST_DATETIME_MICROS)
          .withFieldValue("sqlTimestampValue", TEST_INSTANT_MICROS)
          .withFieldValue("enumValue", TEST_ENUM.valueOf("RED"))
          .build();
  private static final Map<String, Object> BASE_PROTO_EXPECTED_FIELDS =
      ImmutableMap.<String, Object>builder()
          .put("bytevalue", 1L)
          .put("int16value", 2L)
          .put("int32value", 3L)
          .put("int64value", 4L)
          .put(
              "decimalvalue",
              BeamRowToStorageApiProto.serializeBigDecimalToNumeric(BigDecimal.valueOf(5)))
          .put("floatvalue", (double) 3.14)
          .put("doublevalue", (double) 2.68)
          .put("stringvalue", "I am a string. Hear me roar.")
          .put("datetimevalue", BASE_ROW.getDateTime("datetimeValue").getMillis() * 1000)
          .put("booleanvalue", true)
          .put("bytesvalue", ByteString.copyFrom(BYTES))
          .put("arrayvalue", ImmutableList.of("one", "two", "red", "blue"))
          .put("iterablevalue", ImmutableList.of("blue", "red", "two", "one"))
          .put(
              "sqldatevalue",
              (int) BASE_ROW.getLogicalTypeValue("sqlDateValue", LocalDate.class).toEpochDay())
          .put(
              "sqltimevalue",
              CivilTimeEncoder.encodePacked64TimeMicros(
                  BASE_ROW.getLogicalTypeValue("sqlTimeValue", LocalTime.class)))
          .put(
              "sqldatetimevalue",
              CivilTimeEncoder.encodePacked64DatetimeMicros(
                  BASE_ROW.getLogicalTypeValue("sqlDatetimeValue", LocalDateTime.class)))
          .put(
              "sqltimestampvalue",
              ChronoUnit.MICROS.between(
                  java.time.Instant.EPOCH,
                  BASE_ROW.getLogicalTypeValue("sqlTimestampValue", java.time.Instant.class)))
          .put("enumvalue", "RED")
          .build();

  private static final Schema NESTED_SCHEMA =
      Schema.builder()
          .addField("nested", FieldType.row(BASE_SCHEMA).withNullable(true))
          .addField("nestedArray", FieldType.array(FieldType.row(BASE_SCHEMA)))
          .addField("nestedIterable", FieldType.iterable(FieldType.row(BASE_SCHEMA)))
          .addField("nestedMap", FieldType.map(FieldType.STRING, FieldType.row(BASE_SCHEMA)))
          .build();
  private static final Row NESTED_ROW =
      Row.withSchema(NESTED_SCHEMA)
          .withFieldValue("nested", BASE_ROW)
          .withFieldValue("nestedArray", ImmutableList.of(BASE_ROW, BASE_ROW))
          .withFieldValue("nestedIterable", ImmutableList.of(BASE_ROW, BASE_ROW))
          .withFieldValue("nestedMap", ImmutableMap.of("key1", BASE_ROW, "key2", BASE_ROW))
          .build();

  @Test
  public void testDescriptorFromSchema() {
    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(BASE_SCHEMA), true, false);
    Map<String, FieldDescriptorProto.Type> types =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    Map<String, FieldDescriptorProto.Type> expectedTypes =
        BASE_SCHEMA_PROTO.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedTypes, types);

    Map<String, String> nameMapping =
        BASE_SCHEMA.getFields().stream()
            .collect(Collectors.toMap(f -> f.getName().toLowerCase(), Field::getName));
    descriptor
        .getFieldList()
        .forEach(
            p -> {
              FieldType schemaFieldType =
                  BASE_SCHEMA.getField(nameMapping.get(p.getName())).getType();
              Label label =
                  schemaFieldType.getTypeName().isCollectionType()
                      ? Label.LABEL_REPEATED
                      : schemaFieldType.getNullable() ? Label.LABEL_OPTIONAL : Label.LABEL_REQUIRED;
              assertEquals(label, p.getLabel());
            });
  }

  @Test
  public void testNestedFromSchema() {
    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NESTED_SCHEMA), true, false);
    Map<String, FieldDescriptorProto.Type> expectedBaseTypes =
        BASE_SCHEMA_PROTO.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));

    Map<String, FieldDescriptorProto.Type> types =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    Map<String, String> typeNames =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getTypeName));
    Map<String, Label> typeLabels =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getLabel));

    assertEquals(4, types.size());

    Map<String, DescriptorProto> nestedTypes =
        descriptor.getNestedTypeList().stream()
            .collect(Collectors.toMap(DescriptorProto::getName, Functions.identity()));
    assertEquals(4, nestedTypes.size());
    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nested"));
    assertEquals(Label.LABEL_OPTIONAL, typeLabels.get("nested"));
    String nestedTypeName1 = typeNames.get("nested");
    Map<String, FieldDescriptorProto.Type> nestedTypes1 =
        nestedTypes.get(nestedTypeName1).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypes, nestedTypes1);

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedarray"));
    assertEquals(Label.LABEL_REPEATED, typeLabels.get("nestedarray"));
    String nestedTypeName2 = typeNames.get("nestedarray");
    Map<String, FieldDescriptorProto.Type> nestedTypes2 =
        nestedTypes.get(nestedTypeName2).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypes, nestedTypes2);

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestediterable"));
    assertEquals(Label.LABEL_REPEATED, typeLabels.get("nestediterable"));
    String nestedTypeName3 = typeNames.get("nestediterable");
    Map<String, FieldDescriptorProto.Type> nestedTypes3 =
        nestedTypes.get(nestedTypeName3).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypes, nestedTypes3);

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedmap"));
    assertEquals(Label.LABEL_REPEATED, typeLabels.get("nestedmap"));
    String nestedTypeName4 = typeNames.get("nestedmap");
    // expects 2 fields in the nested map, key and value
    assertEquals(2, nestedTypes.get(nestedTypeName4).getFieldList().size());
    Supplier<Stream<FieldDescriptorProto>> stream =
        () -> nestedTypes.get(nestedTypeName4).getFieldList().stream();
    assertTrue(stream.get().anyMatch(fdp -> fdp.getName().equals("key")));
    assertTrue(stream.get().anyMatch(fdp -> fdp.getName().equals("value")));

    Map<String, FieldDescriptorProto.Type> nestedTypes4 =
        nestedTypes.get(nestedTypeName4).getNestedTypeList().stream()
            .flatMap(vdesc -> vdesc.getFieldList().stream())
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypes, nestedTypes4);
  }

  @Test
  public void testParticularMapsFromSchemas() {
    Schema nestedMapSchemaVariations =
        Schema.builder()
            .addField(
                "nestedMultiMap",
                FieldType.map(FieldType.STRING, FieldType.array(FieldType.STRING)))
            .addField(
                "nestedMapNullable",
                FieldType.map(FieldType.STRING, FieldType.DOUBLE).withNullable(true))
            .build();

    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(nestedMapSchemaVariations),
            true,
            false);

    Map<String, FieldDescriptorProto.Type> types =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    Map<String, String> typeNames =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getTypeName));
    Map<String, Label> typeLabels =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getLabel));

    Map<String, DescriptorProto> nestedTypes =
        descriptor.getNestedTypeList().stream()
            .collect(Collectors.toMap(DescriptorProto::getName, Functions.identity()));
    assertEquals(2, nestedTypes.size());

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedmultimap"));
    assertEquals(Label.LABEL_REPEATED, typeLabels.get("nestedmultimap"));
    String nestedMultiMapName = typeNames.get("nestedmultimap");
    // expects 2 fields for the nested array of maps, key and value
    assertEquals(2, nestedTypes.get(nestedMultiMapName).getFieldList().size());
    Supplier<Stream<FieldDescriptorProto>> stream =
        () -> nestedTypes.get(nestedMultiMapName).getFieldList().stream();
    assertTrue(stream.get().filter(fdp -> fdp.getName().equals("key")).count() == 1);
    assertTrue(stream.get().filter(fdp -> fdp.getName().equals("value")).count() == 1);
    assertTrue(
        stream
                .get()
                .filter(fdp -> fdp.getName().equals("value"))
                .filter(fdp -> fdp.getLabel().equals(Label.LABEL_REPEATED))
                .count()
            == 1);

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedmapnullable"));
    // even though the field is marked as optional in the row we will should see repeated in proto
    assertEquals(Label.LABEL_REPEATED, typeLabels.get("nestedmapnullable"));
    String nestedMapNullableName = typeNames.get("nestedmapnullable");
    // expects 2 fields in the nullable maps, key and value
    assertEquals(2, nestedTypes.get(nestedMapNullableName).getFieldList().size());
    stream = () -> nestedTypes.get(nestedMapNullableName).getFieldList().stream();
    assertTrue(stream.get().filter(fdp -> fdp.getName().equals("key")).count() == 1);
    assertTrue(stream.get().filter(fdp -> fdp.getName().equals("value")).count() == 1);
  }

  private void assertBaseRecord(DynamicMessage msg) {
    Map<String, Object> recordFields =
        msg.getAllFields().entrySet().stream()
            .collect(Collectors.toMap(entry -> entry.getKey().getName(), Map.Entry::getValue));
    assertEquals(new HashMap<>(BASE_PROTO_EXPECTED_FIELDS), new HashMap<>(recordFields));
  }

  @Test
  public void testMessageFromTableRow() throws Exception {
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NESTED_SCHEMA), true, false);
    DynamicMessage msg =
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, NESTED_ROW, null, -1);
    assertEquals(4, msg.getAllFields().size());

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));
    DynamicMessage nestedMsg = (DynamicMessage) msg.getField(fieldDescriptors.get("nested"));
    assertBaseRecord(nestedMsg);
  }

  @Test
  public void testMessageFromTableRowForArraysAndMaps() throws Exception {
    Schema nestedMapSchemaVariations =
        Schema.builder()
            .addField("nestedArrayNullable", FieldType.array(FieldType.STRING).withNullable(true))
            .addField("nestedMap", FieldType.map(FieldType.STRING, FieldType.STRING))
            .addField(
                "nestedMultiMap",
                FieldType.map(FieldType.STRING, FieldType.iterable(FieldType.STRING)))
            .addField(
                "nestedMapNullable",
                FieldType.map(FieldType.STRING, FieldType.DOUBLE).withNullable(true))
            .build();

    Row nestedRow =
        Row.withSchema(nestedMapSchemaVariations)
            .withFieldValue("nestedArrayNullable", null)
            .withFieldValue("nestedMap", ImmutableMap.of("key1", "value1"))
            .withFieldValue(
                "nestedMultiMap",
                ImmutableMap.of("multikey1", ImmutableList.of("multivalue1", "multivalue2")))
            .withFieldValue("nestedMapNullable", null)
            .build();

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(nestedMapSchemaVariations),
            true,
            false);
    DynamicMessage msg =
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, nestedRow, null, -1);

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));

    DynamicMessage nestedMapEntryMsg =
        (DynamicMessage) msg.getRepeatedField(fieldDescriptors.get("nestedmap"), 0);
    String value =
        (String)
            nestedMapEntryMsg.getField(
                fieldDescriptors.get("nestedmap").getMessageType().findFieldByName("value"));
    assertEquals("value1", value);

    DynamicMessage nestedMultiMapEntryMsg =
        (DynamicMessage) msg.getRepeatedField(fieldDescriptors.get("nestedmultimap"), 0);
    List<String> values =
        (List<String>)
            nestedMultiMapEntryMsg.getField(
                fieldDescriptors.get("nestedmultimap").getMessageType().findFieldByName("value"));
    assertTrue(values.size() == 2);
    assertEquals("multivalue1", values.get(0));

    assertTrue(msg.getRepeatedFieldCount(fieldDescriptors.get("nestedarraynullable")) == 0);
    assertTrue(msg.getRepeatedFieldCount(fieldDescriptors.get("nestedmapnullable")) == 0);
  }

  @Test
  public void testCdcFields() throws Exception {
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NESTED_SCHEMA), true, true);
    assertNotNull(descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN));
    assertNotNull(descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN));
    DynamicMessage msg =
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, NESTED_ROW, "UPDATE", 42);
    assertEquals(6, msg.getAllFields().size());

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));
    DynamicMessage nestedMsg = (DynamicMessage) msg.getField(fieldDescriptors.get("nested"));
    assertBaseRecord(nestedMsg);
    assertEquals(
        "UPDATE", msg.getField(descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN)));
    assertEquals(
        Long.toHexString(42L),
        msg.getField(descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN)));
  }

  @Test
  public void testScalarToProtoValue() {
    Map<FieldType, Iterable<Pair<Object, Object>>> testCases =
        ImmutableMap.<FieldType, Iterable<Pair<Object, Object>>>builder()
            .put(
                FieldType.BYTES,
                ImmutableList.of(
                    Pair.create(BYTES, ByteString.copyFrom(BYTES)),
                    Pair.create(ByteBuffer.wrap(BYTES), ByteString.copyFrom(BYTES)),
                    Pair.create(
                        new String(BYTES, StandardCharsets.UTF_8), ByteString.copyFrom(BYTES))))
            .build();
    for (Map.Entry<FieldType, Iterable<Pair<Object, Object>>> entry : testCases.entrySet()) {
      entry
          .getValue()
          .forEach(
              p -> {
                assertEquals(
                    p.getValue(),
                    BeamRowToStorageApiProto.scalarToProtoValue(null, entry.getKey(), p.getKey()));
              });
    }
  }

  @Test
  public void testTimestampNanosSchema() {
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(TIMESTAMP_NANOS_SCHEMA);

    assertEquals(1, protoSchema.getFieldsCount());
    TableFieldSchema field = protoSchema.getFields(0);
    assertEquals(TableFieldSchema.Type.TIMESTAMP, field.getType());
    assertEquals(12L, field.getTimestampPrecision().getValue());
  }

  @Test
  public void testTimestampNanosArraySchema() {
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(TIMESTAMP_NANOS_ARRAY_SCHEMA);

    assertEquals(1, protoSchema.getFieldsCount());
    TableFieldSchema field = protoSchema.getFields(0);
    assertEquals(TableFieldSchema.Type.TIMESTAMP, field.getType());
    assertEquals(
        com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REPEATED, field.getMode());
    assertEquals(12L, field.getTimestampPrecision().getValue());
  }

  @Test
  public void testTimestampNanosDescriptor() throws Exception {
    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(TIMESTAMP_NANOS_SCHEMA),
            true,
            false);

    FieldDescriptorProto field = descriptor.getField(0);
    assertEquals("timestampnanos", field.getName());
    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, field.getType());
    assertEquals("TimestampPicos", field.getTypeName());
  }

  @Test
  public void testTimestampNanosMessage() throws Exception {
    Row row =
        Row.withSchema(TIMESTAMP_NANOS_SCHEMA)
            .withFieldValue("timestampNanos", TEST_INSTANT_NANOS)
            .build();

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(TIMESTAMP_NANOS_SCHEMA),
            true,
            false);

    DynamicMessage msg = BeamRowToStorageApiProto.messageFromBeamRow(descriptor, row, null, -1);

    FieldDescriptor field = descriptor.findFieldByName("timestampnanos");
    DynamicMessage picos = (DynamicMessage) msg.getField(field);
    Descriptor picosDesc = field.getMessageType();

    assertEquals(
        TEST_INSTANT_NANOS.getEpochSecond(), picos.getField(picosDesc.findFieldByName("seconds")));
    assertEquals(
        TEST_INSTANT_NANOS.getNano() * 1000L,
        picos.getField(picosDesc.findFieldByName("picoseconds")));
  }

  @Test
  public void testNanosInstantSchema() {
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NANOS_INSTANT_SCHEMA);

    assertEquals(1, protoSchema.getFieldsCount());
    TableFieldSchema field = protoSchema.getFields(0);
    assertEquals(TableFieldSchema.Type.TIMESTAMP, field.getType());
    assertEquals(12L, field.getTimestampPrecision().getValue());
  }

  @Test
  public void testNanosInstantArraySchema() {
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NANOS_INSTANT_ARRAY_SCHEMA);

    assertEquals(1, protoSchema.getFieldsCount());
    TableFieldSchema field = protoSchema.getFields(0);
    assertEquals(TableFieldSchema.Type.TIMESTAMP, field.getType());
    assertEquals(
        com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REPEATED, field.getMode());
    assertEquals(12L, field.getTimestampPrecision().getValue());
  }

  @Test
  public void testNanosInstantDescriptor() throws Exception {
    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NANOS_INSTANT_SCHEMA),
            true,
            false);

    FieldDescriptorProto field = descriptor.getField(0);
    assertEquals("nanosinstant", field.getName());
    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, field.getType());
    assertEquals("TimestampPicos", field.getTypeName());
  }

  @Test
  public void testNanosInstantMessage() throws Exception {
    Row row =
        Row.withSchema(NANOS_INSTANT_SCHEMA)
            .withFieldValue("nanosInstant", TEST_INSTANT_NANOS)
            .build();

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NANOS_INSTANT_SCHEMA),
            true,
            false);

    DynamicMessage msg = BeamRowToStorageApiProto.messageFromBeamRow(descriptor, row, null, -1);

    FieldDescriptor field = descriptor.findFieldByName("nanosinstant");
    DynamicMessage picos = (DynamicMessage) msg.getField(field);
    Descriptor picosDesc = field.getMessageType();

    assertEquals(
        TEST_INSTANT_NANOS.getEpochSecond(), picos.getField(picosDesc.findFieldByName("seconds")));
    assertEquals(
        TEST_INSTANT_NANOS.getNano() * 1000L,
        picos.getField(picosDesc.findFieldByName("picoseconds")));
  }

  private static void assertMessagesEqualIgnoringMapOrder(
      Schema schema, DynamicMessage expected, DynamicMessage actual) {
    assertEquals(expected.getDescriptorForType(), actual.getDescriptorForType());
    Map<String, Field> beamFieldsByLowerName = new HashMap<>();
    for (Field f : schema.getFields()) {
      beamFieldsByLowerName.put(f.getName().toLowerCase(Locale.ROOT), f);
    }
    assertEquals(expected.getAllFields().keySet(), actual.getAllFields().keySet());
    for (Map.Entry<FieldDescriptor, Object> entry : expected.getAllFields().entrySet()) {
      FieldDescriptor fd = entry.getKey();
      Object expectedVal = entry.getValue();
      Object actualVal = actual.getField(fd);
      Field beamField = beamFieldsByLowerName.get(fd.getName().toLowerCase(Locale.ROOT));
      if (beamField != null && beamField.getType().getTypeName() == Schema.TypeName.MAP) {
        List<?> expectedEntries = (List<?>) expectedVal;
        List<?> actualEntries = (List<?>) actualVal;
        assertEquals(expectedEntries.size(), actualEntries.size());
        assertEquals(new HashSet<>(expectedEntries), new HashSet<>(actualEntries));
      } else if (beamField != null
          && beamField.getType().getTypeName() == Schema.TypeName.ROW
          && beamField.getType().getRowSchema() != null) {
        assertMessagesEqualIgnoringMapOrder(
            beamField.getType().getRowSchema(),
            (DynamicMessage) expectedVal,
            (DynamicMessage) actualVal);
      } else {
        assertEquals("Mismatch for field " + fd.getName(), expectedVal, actualVal);
      }
    }
  }

  @Test
  public void testCompiledRowSerializerMatchesDynamicMessage() throws Exception {
    // Base schema (all primitive types, logical types, arrays)
    Descriptor baseDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(BASE_SCHEMA), true, false);
    CompiledBeamRowSerializer baseSerializer =
        CompiledBeamRowSerializer.compile(BASE_SCHEMA, baseDescriptor);
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(baseDescriptor, BASE_ROW, null, -1),
        DynamicMessage.parseFrom(baseDescriptor, baseSerializer.serialize(BASE_ROW, null, null)));

    // Nested schema
    Descriptor nestedDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NESTED_SCHEMA), true, false);
    CompiledBeamRowSerializer nestedSerializer =
        CompiledBeamRowSerializer.compile(NESTED_SCHEMA, nestedDescriptor);
    assertMessagesEqualIgnoringMapOrder(
        NESTED_SCHEMA,
        BeamRowToStorageApiProto.messageFromBeamRow(nestedDescriptor, NESTED_ROW, null, -1),
        DynamicMessage.parseFrom(
            nestedDescriptor, nestedSerializer.serialize(NESTED_ROW, null, null)));

    // Nested arrays and maps (including map of iterables)
    Schema nestedMapSchemaVariations =
        Schema.builder()
            .addField("nestedArrayNullable", FieldType.array(FieldType.STRING).withNullable(true))
            .addField("nestedMap", FieldType.map(FieldType.STRING, FieldType.STRING))
            .addField(
                "nestedMultiMap",
                FieldType.map(FieldType.STRING, FieldType.iterable(FieldType.STRING)))
            .addField(
                "nestedMapNullable",
                FieldType.map(FieldType.STRING, FieldType.DOUBLE).withNullable(true))
            .build();
    Row nestedMapRow =
        Row.withSchema(nestedMapSchemaVariations)
            .withFieldValue("nestedArrayNullable", null)
            .withFieldValue("nestedMap", ImmutableMap.of("key1", "value1"))
            .withFieldValue(
                "nestedMultiMap",
                ImmutableMap.of("multikey1", ImmutableList.of("multivalue1", "multivalue2")))
            .withFieldValue("nestedMapNullable", null)
            .build();
    Descriptor mapDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(nestedMapSchemaVariations),
            true,
            false);
    CompiledBeamRowSerializer mapSerializer =
        CompiledBeamRowSerializer.compile(nestedMapSchemaVariations, mapDescriptor);
    assertMessagesEqualIgnoringMapOrder(
        nestedMapSchemaVariations,
        BeamRowToStorageApiProto.messageFromBeamRow(mapDescriptor, nestedMapRow, null, -1),
        DynamicMessage.parseFrom(mapDescriptor, mapSerializer.serialize(nestedMapRow, null, null)));

    // CDC columns
    Descriptor cdcDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NESTED_SCHEMA), true, true);
    CompiledBeamRowSerializer cdcSerializer =
        CompiledBeamRowSerializer.compile(NESTED_SCHEMA, cdcDescriptor);
    assertMessagesEqualIgnoringMapOrder(
        NESTED_SCHEMA,
        BeamRowToStorageApiProto.messageFromBeamRow(cdcDescriptor, NESTED_ROW, "UPDATE", 42),
        DynamicMessage.parseFrom(
            cdcDescriptor, cdcSerializer.serialize(NESTED_ROW, "UPDATE", Long.toHexString(42L))));

    // Timestamp.NANOS and NanosInstant
    Descriptor picosDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(TIMESTAMP_NANOS_SCHEMA),
            true,
            false);
    Row picosRow =
        Row.withSchema(TIMESTAMP_NANOS_SCHEMA)
            .withFieldValue("timestampNanos", TEST_INSTANT_NANOS)
            .build();
    CompiledBeamRowSerializer picosSerializer =
        CompiledBeamRowSerializer.compile(TIMESTAMP_NANOS_SCHEMA, picosDescriptor);
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(picosDescriptor, picosRow, null, -1),
        DynamicMessage.parseFrom(picosDescriptor, picosSerializer.serialize(picosRow, null, null)));

    Descriptor nanosInstantDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(NANOS_INSTANT_SCHEMA),
            true,
            false);
    Row nanosInstantRow =
        Row.withSchema(NANOS_INSTANT_SCHEMA)
            .withFieldValue("nanosInstant", TEST_INSTANT_NANOS)
            .build();
    CompiledBeamRowSerializer nanosInstantSerializer =
        CompiledBeamRowSerializer.compile(NANOS_INSTANT_SCHEMA, nanosInstantDescriptor);
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(
            nanosInstantDescriptor, nanosInstantRow, null, -1),
        DynamicMessage.parseFrom(
            nanosInstantDescriptor, nanosInstantSerializer.serialize(nanosInstantRow, null, null)));

    // ARRAY<ROW> (Collection<Row>)
    Schema arrayOfRowSchema =
        Schema.builder().addArrayField("rows", FieldType.row(BASE_SCHEMA)).build();
    Row arrayOfRow =
        Row.withSchema(arrayOfRowSchema)
            .withFieldValue("rows", ImmutableList.of(BASE_ROW, BASE_ROW))
            .build();
    Descriptor arrayOfRowDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(arrayOfRowSchema), true, false);
    CompiledBeamRowSerializer arrayOfRowSerializer =
        CompiledBeamRowSerializer.compile(arrayOfRowSchema, arrayOfRowDescriptor);
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(arrayOfRowDescriptor, arrayOfRow, null, -1),
        DynamicMessage.parseFrom(
            arrayOfRowDescriptor, arrayOfRowSerializer.serialize(arrayOfRow, null, null)));
  }

  @Test
  public void testCompiledRowSerializerTypeExhaustiveness() {
    for (Schema.TypeName typeName : BeamRowToStorageApiProto.PRIMITIVE_TYPES.keySet()) {
      assertTrue(
          "BASE_SCHEMA must cover primitive type " + typeName,
          BASE_SCHEMA.getFields().stream()
              .anyMatch(f -> f.getType().getTypeName().equals(typeName)));
    }
    for (String logicalId : BeamRowToStorageApiProto.LOGICAL_TYPES.keySet()) {
      assertTrue(
          "BASE_SCHEMA must cover logical type " + logicalId,
          BASE_SCHEMA.getFields().stream()
              .anyMatch(
                  f ->
                      f.getType().getLogicalType() != null
                          && f.getType().getLogicalType().getIdentifier().equals(logicalId)));
    }
  }

  @Test
  public void testCompiledRowSerializerAllNullableOmittedFields() throws Exception {
    Schema allNullable =
        Schema.builder()
            .addNullableField("a", FieldType.STRING)
            .addNullableField("b", FieldType.INT64)
            .build();
    Row emptyRow = Row.withSchema(allNullable).build();
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(allNullable), true, false);
    CompiledBeamRowSerializer serializer =
        CompiledBeamRowSerializer.compile(allNullable, descriptor);
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, emptyRow, null, -1),
        DynamicMessage.parseFrom(descriptor, serializer.serialize(emptyRow, null, null)));
  }

  @Test
  @SuppressWarnings("JdkObsolete")
  public void testCompiledRowSerializerEdgeCases() throws Exception {
    // ByteBuffer non-destructive, LinkedList (non-RandomAccess), single-use Iterable, negative
    // Instant
    Schema edgeSchema =
        Schema.builder()
            .addField("buf", FieldType.BYTES)
            .addField("linked", FieldType.array(FieldType.STRING))
            .addField("singleUse", FieldType.iterable(FieldType.STRING))
            .addField("negTs", FieldType.logicalType(SqlTypes.TIMESTAMP))
            .build();
    ByteBuffer buf = ByteBuffer.wrap(BYTES);
    List<String> linked = new LinkedList<>(Arrays.asList("a", "b", "c"));
    AtomicBoolean consumed = new AtomicBoolean(false);
    Iterable<String> singleUse =
        () -> {
          if (!consumed.compareAndSet(false, true)) {
            throw new IllegalStateException("Iterable iterated more than once!");
          }
          return Arrays.asList("x", "y").iterator();
        };
    java.time.Instant negTs = java.time.Instant.parse("1969-12-31T23:59:59.123456Z");
    Row edgeRow =
        Row.withSchema(edgeSchema).attachValues(Arrays.asList(buf, linked, singleUse, negTs));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(edgeSchema), true, false);
    CompiledBeamRowSerializer serializer =
        CompiledBeamRowSerializer.compile(edgeSchema, descriptor);

    byte[] serialized = serializer.serialize(edgeRow, null, null);
    assertEquals(BYTES.length, buf.remaining());

    // Re-create single-use iterable for baseline comparison
    Row expectedRow =
        Row.withSchema(edgeSchema)
            .withFieldValue("buf", ByteBuffer.wrap(BYTES))
            .withFieldValue("linked", linked)
            .withFieldValue("singleUse", Arrays.asList("x", "y"))
            .withFieldValue("negTs", negTs)
            .build();
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, expectedRow, null, -1),
        DynamicMessage.parseFrom(descriptor, serialized));
  }

  @Test
  public void testCompiledRowSerializerNullValidation() throws Exception {
    // Non-nullable field null
    Schema reqSchema = Schema.builder().addField("req", FieldType.STRING).build();
    Row nullReqRow = Row.withSchema(reqSchema).attachValues(Collections.singletonList(null));
    Descriptor reqDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(reqSchema), true, false);
    CompiledBeamRowSerializer reqSer = CompiledBeamRowSerializer.compile(reqSchema, reqDesc);
    assertThrows(IllegalArgumentException.class, () -> reqSer.serialize(nullReqRow, null, null));

    // Null element in repeated field
    Schema arrSchema = Schema.builder().addArrayField("arr", FieldType.STRING).build();
    Row nullElemRow =
        Row.withSchema(arrSchema)
            .attachValues(Collections.singletonList(Arrays.asList("ok", null)));
    Descriptor arrDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(arrSchema), true, false);
    CompiledBeamRowSerializer arrSer = CompiledBeamRowSerializer.compile(arrSchema, arrDesc);
    assertThrows(NullPointerException.class, () -> arrSer.serialize(nullElemRow, null, null));

    // Null value in non-nullable map
    Schema mapSchema =
        Schema.builder().addMapField("mp", FieldType.STRING, FieldType.STRING).build();
    Map<String, String> mapWithNull = Collections.singletonMap("k", null);
    Row nullMapValRow =
        Row.withSchema(mapSchema).attachValues(Collections.singletonList(mapWithNull));
    Descriptor mapDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(mapSchema), true, false);
    CompiledBeamRowSerializer mapSer = CompiledBeamRowSerializer.compile(mapSchema, mapDesc);
    assertThrows(IllegalArgumentException.class, () -> mapSer.serialize(nullMapValRow, null, null));

    // Null key in non-nullable map
    Map<String, String> mapWithNullKey = Collections.singletonMap(null, "v");
    Row nullMapKeyRow =
        Row.withSchema(mapSchema).attachValues(Collections.singletonList(mapWithNullKey));
    assertThrows(IllegalArgumentException.class, () -> mapSer.serialize(nullMapKeyRow, null, null));

    // CDC error branches: missing CDC columns on non-CDC descriptor, and null changeSequenceNum
    assertThrows(
        IllegalStateException.class,
        () ->
            reqSer.serialize(
                Row.withSchema(reqSchema).attachValues(Collections.singletonList("ok")),
                "UPDATE",
                "01"));
    Descriptor cdcDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(reqSchema), true, true);
    CompiledBeamRowSerializer cdcSer = CompiledBeamRowSerializer.compile(reqSchema, cdcDesc);
    assertThrows(
        IllegalStateException.class,
        () ->
            cdcSer.serialize(
                Row.withSchema(reqSchema).attachValues(Collections.singletonList("ok")),
                "UPDATE",
                null));
  }

  @Test
  public void testCompiledRowSerializerNestedNonCollectionIterables() throws Exception {
    Schema innerSchema =
        Schema.builder().addField("innerItems", FieldType.iterable(FieldType.STRING)).build();
    Schema outerSchema =
        Schema.builder()
            .addField("outerRows", FieldType.iterable(FieldType.row(innerSchema)))
            .build();

    Iterable<String> inner1 = () -> Arrays.asList("a", "b").iterator();
    Iterable<String> inner2 = () -> Arrays.asList("c").iterator();
    Row r1 = Row.withSchema(innerSchema).attachValues(Collections.singletonList(inner1));
    Row r2 = Row.withSchema(innerSchema).attachValues(Collections.singletonList(inner2));
    Iterable<Row> outer = () -> Arrays.asList(r1, r2).iterator();
    Row outerRow = Row.withSchema(outerSchema).attachValues(Collections.singletonList(outer));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(outerSchema), true, false);
    CompiledBeamRowSerializer serializer =
        CompiledBeamRowSerializer.compile(outerSchema, descriptor);

    byte[] bytes = serializer.serialize(outerRow, null, null);

    Row expectedR1 =
        Row.withSchema(innerSchema).withFieldValue("innerItems", Arrays.asList("a", "b")).build();
    Row expectedR2 =
        Row.withSchema(innerSchema).withFieldValue("innerItems", Arrays.asList("c")).build();
    Row expectedOuter =
        Row.withSchema(outerSchema)
            .withFieldValue("outerRows", Arrays.asList(expectedR1, expectedR2))
            .build();
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, expectedOuter, null, -1),
        DynamicMessage.parseFrom(descriptor, bytes));
  }

  @Test
  public void testCompiledRowSerializerManyNestedRowsDecimalsAndIterables() throws Exception {
    Schema childSchema =
        Schema.builder().addField("v", FieldType.INT64).addField("pad", FieldType.STRING).build();
    // >128-byte nested ROW exercises ProtoWireBuffer.endSubMessage multi-byte length varint shift
    StringBuilder longPad = new StringBuilder();
    for (int i = 0; i < 150; i++) {
      longPad.append('x');
    }
    Row childRow =
        Row.withSchema(childSchema)
            .withFieldValue("v", 123L)
            .withFieldValue("pad", longPad.toString())
            .build();

    // >8 nested ROW/MAP entries (10 nested ROWs + 2 MAP entries = 12), >4 DECIMALs (6), and >4
    // non-Collection Iterables (6)
    Schema.Builder builder = Schema.builder();
    List<Object> values = new java.util.ArrayList<>();
    List<Object> expectedValues = new java.util.ArrayList<>();
    for (int i = 0; i < 10; i++) {
      builder.addField("r" + i, FieldType.row(childSchema));
      values.add(childRow);
      expectedValues.add(childRow);
    }
    builder.addField("mp", FieldType.map(FieldType.STRING, FieldType.INT64));
    Map<String, Long> mp = ImmutableMap.of("a", 1L, "b", 2L);
    values.add(mp);
    expectedValues.add(mp);

    for (int i = 0; i < 6; i++) {
      builder.addField("d" + i, FieldType.DECIMAL);
      BigDecimal bd = BigDecimal.valueOf(100 + i);
      values.add(bd);
      expectedValues.add(bd);
    }
    for (int i = 0; i < 6; i++) {
      builder.addField("it" + i, FieldType.iterable(FieldType.STRING));
      List<String> items = Arrays.asList("s" + i, "t" + i);
      Iterable<String> singleUse = () -> items.iterator();
      values.add(singleUse);
      expectedValues.add(items);
    }

    Schema bigSchema = builder.build();
    Row bigRow = Row.withSchema(bigSchema).attachValues(values);
    Row expectedBigRow = Row.withSchema(bigSchema).attachValues(expectedValues);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(bigSchema), true, false);
    CompiledBeamRowSerializer serializer = CompiledBeamRowSerializer.compile(bigSchema, descriptor);

    assertMessagesEqualIgnoringMapOrder(
        bigSchema,
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, expectedBigRow, null, -1),
        DynamicMessage.parseFrom(descriptor, serializer.serialize(bigRow, null, null)));
  }

  @Test
  public void testCompiledRowSerializerBytesStringAndUnsupportedType() throws Exception {
    Schema bytesSchema = Schema.builder().addField("b", FieldType.BYTES).build();
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(bytesSchema), true, false);
    CompiledBeamRowSerializer serializer =
        CompiledBeamRowSerializer.compile(bytesSchema, descriptor);

    Row stringBytesRow =
        Row.withSchema(bytesSchema).attachValues(Collections.singletonList("hello-bytes"));
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, stringBytesRow, null, -1),
        DynamicMessage.parseFrom(descriptor, serializer.serialize(stringBytesRow, null, null)));

    Row badBytesRow = Row.withSchema(bytesSchema).attachValues(Collections.singletonList(42));
    assertThrows(ClassCastException.class, () -> serializer.serialize(badBytesRow, null, null));
  }

  @Test
  public void testCompiledRowSerializerEmptyCollectionsNullableMapAndPartialRow() throws Exception {
    Schema schema =
        Schema.builder()
            .addArrayField("emptyArr", FieldType.STRING)
            .addIterableField("emptyIter", FieldType.INT64)
            .addMapField("emptyMap", FieldType.STRING, FieldType.INT64)
            .addMapField("nullableValMap", FieldType.STRING, FieldType.STRING.withNullable(true))
            .build();
    Map<String, String> mapWithNullVal = new HashMap<>();
    mapWithNullVal.put("k1", null);
    mapWithNullVal.put("k2", "v2");
    Row row =
        Row.withSchema(schema)
            .withFieldValue("emptyArr", Collections.emptyList())
            .withFieldValue("emptyIter", Collections.emptyList())
            .withFieldValue("emptyMap", Collections.emptyMap())
            .withFieldValue("nullableValMap", mapWithNullVal)
            .build();

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(schema), true, false);
    CompiledBeamRowSerializer serializer = CompiledBeamRowSerializer.compile(schema, descriptor);
    assertNotNull(serializer);
    assertMessagesEqualIgnoringMapOrder(
        schema,
        BeamRowToStorageApiProto.messageFromBeamRow(descriptor, row, null, -1),
        DynamicMessage.parseFrom(descriptor, serializer.serialize(row, null, null)));

    // Partial Row (row.getFieldCount() < fields.length) hitting trailing non-nullable check
    Schema partialTargetSchema =
        Schema.builder()
            .addNullableField("opt", FieldType.STRING)
            .addField("req", FieldType.INT64)
            .build();
    Schema shorterSchema = Schema.builder().addNullableField("opt", FieldType.STRING).build();
    Row partialRow = Row.withSchema(shorterSchema).withFieldValue("opt", "ok").build();
    Descriptor partialDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(partialTargetSchema),
            true,
            false);
    CompiledBeamRowSerializer partialSerializer =
        CompiledBeamRowSerializer.compile(partialTargetSchema, partialDesc);
    assertNotNull(partialSerializer);
    assertThrows(
        IllegalArgumentException.class, () -> partialSerializer.serialize(partialRow, null, null));

    // Non-proto-compatible field name returns null from compile() rather than throwing
    Schema nonProtoSchema = Schema.builder().addField("bad-name!", FieldType.STRING).build();
    Descriptor nonProtoDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(nonProtoSchema), true, false);
    assertNull(CompiledBeamRowSerializer.compile(nonProtoSchema, nonProtoDesc));

    // Nested ROW, ARRAY, ITERABLE, MAP key, and MAP value with incompatible nested fields also
    // return null from compile()
    List<Schema> nestedIncompatibleSchemas =
        Arrays.asList(
            Schema.builder().addField("nested", FieldType.row(nonProtoSchema)).build(),
            Schema.builder().addArrayField("arr", FieldType.row(nonProtoSchema)).build(),
            Schema.builder().addIterableField("iter", FieldType.row(nonProtoSchema)).build(),
            Schema.builder()
                .addMapField("mapKey", FieldType.row(nonProtoSchema), FieldType.STRING)
                .build(),
            Schema.builder()
                .addMapField("mapVal", FieldType.STRING, FieldType.row(nonProtoSchema))
                .build());
    for (Schema nestedIncompatible : nestedIncompatibleSchemas) {
      Descriptor desc =
          TableRowToStorageApiProto.getDescriptorFromTableSchema(
              BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(nestedIncompatible),
              true,
              false);
      assertNull(
          "Expected compile() to return null for " + nestedIncompatible,
          CompiledBeamRowSerializer.compile(nestedIncompatible, desc));
    }
  }

  @Test
  public void testCompiledRowSerializerNegativeIntegersAndNullableMapKey() throws Exception {
    Schema intSchema =
        Schema.builder()
            .addField("b", FieldType.BYTE)
            .addField("s", FieldType.INT16)
            .addField("i", FieldType.INT32)
            .addField("l", FieldType.INT64)
            .build();
    Descriptor intDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(intSchema), true, false);
    CompiledBeamRowSerializer intSerializer = CompiledBeamRowSerializer.compile(intSchema, intDesc);
    assertNotNull(intSerializer);

    for (Row negRow :
        Arrays.asList(
            Row.withSchema(intSchema).attachValues((byte) -1, (short) -1, -1, -1L),
            Row.withSchema(intSchema)
                .attachValues(
                    Byte.MIN_VALUE, Short.MIN_VALUE, Integer.MIN_VALUE, Long.MIN_VALUE))) {
      byte[] serialized = intSerializer.serialize(negRow, null, null);
      DynamicMessage expectedMsg =
          BeamRowToStorageApiProto.messageFromBeamRow(intDesc, negRow, null, -1);
      // Each negative int64 encodes as 1-byte tag + 10-byte two's-complement varint = 44 bytes
      assertEquals(44, serialized.length);
      assertArrayEquals(expectedMsg.toByteArray(), serialized);
      assertEquals(expectedMsg, DynamicMessage.parseFrom(intDesc, serialized));
    }

    // MAP entry with a null key when keyField.isOptional
    Schema nullableKeyMapSchema =
        Schema.builder()
            .addMapField("nullableKeyMap", FieldType.STRING.withNullable(true), FieldType.STRING)
            .build();
    Map<String, String> mapWithNullKey = new HashMap<>();
    mapWithNullKey.put(null, "v1");
    mapWithNullKey.put("k2", "v2");
    Row mapRow =
        Row.withSchema(nullableKeyMapSchema)
            .withFieldValue("nullableKeyMap", mapWithNullKey)
            .build();
    Descriptor mapDesc =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            BeamRowToStorageApiProto.protoTableSchemaFromBeamSchema(nullableKeyMapSchema),
            true,
            false);
    CompiledBeamRowSerializer mapSerializer =
        CompiledBeamRowSerializer.compile(nullableKeyMapSchema, mapDesc);
    assertNotNull(mapSerializer);
    assertMessagesEqualIgnoringMapOrder(
        nullableKeyMapSchema,
        BeamRowToStorageApiProto.messageFromBeamRow(mapDesc, mapRow, null, -1),
        DynamicMessage.parseFrom(mapDesc, mapSerializer.serialize(mapRow, null, null)));
  }
}
