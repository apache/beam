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

import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.common.io.BaseEncoding;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TimestampPicos;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.ErrorCollector;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.LazyUnknownFields;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaDoesntMatchException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaInformation;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaMissingRequiredFieldException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaTooNarrowException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Differential parity, temporal parser, Base64, and concurrency tests for {@link
 * TableRowProtoEncoder}, {@link ProtoWireBuffer}, and {@link FastTemporalParsers} against {@link
 * TableRowToStorageApiProto#messageFromTableRow}.
 */
@RunWith(JUnit4.class)
@SuppressWarnings("nullness")
public class TableRowProtoEncoderTest {

  private static TableSchema allTypesSchema() {
    List<TableFieldSchema> nestedFields =
        Arrays.asList(
            new TableFieldSchema().setName("inner_str").setType("STRING").setMode("NULLABLE"),
            new TableFieldSchema().setName("inner_int").setType("INT64").setMode("NULLABLE"),
            new TableFieldSchema().setName("inner_req").setType("STRING").setMode("REQUIRED"));

    return new TableSchema()
        .setFields(
            Arrays.asList(
                new TableFieldSchema().setName("str_col").setType("STRING").setMode("NULLABLE"),
                new TableFieldSchema().setName("json_col").setType("JSON").setMode("NULLABLE"),
                new TableFieldSchema().setName("geo_col").setType("GEOGRAPHY").setMode("NULLABLE"),
                new TableFieldSchema().setName("int_col").setType("INT64").setMode("NULLABLE"),
                new TableFieldSchema().setName("int_neg").setType("INT64").setMode("NULLABLE"),
                new TableFieldSchema().setName("dbl_col").setType("FLOAT64").setMode("NULLABLE"),
                new TableFieldSchema()
                    .setName("dbl_neg_zero")
                    .setType("FLOAT64")
                    .setMode("NULLABLE"),
                new TableFieldSchema().setName("bool_true").setType("BOOL").setMode("NULLABLE"),
                new TableFieldSchema().setName("bool_false").setType("BOOL").setMode("NULLABLE"),
                new TableFieldSchema().setName("bytes_b64").setType("BYTES").setMode("NULLABLE"),
                new TableFieldSchema().setName("bytes_arr").setType("BYTES").setMode("NULLABLE"),
                new TableFieldSchema().setName("bytes_bs").setType("BYTES").setMode("NULLABLE"),
                new TableFieldSchema().setName("ts_iso").setType("TIMESTAMP").setMode("NULLABLE"),
                new TableFieldSchema().setName("ts_neg").setType("TIMESTAMP").setMode("NULLABLE"),
                new TableFieldSchema().setName("ts_space").setType("TIMESTAMP").setMode("NULLABLE"),
                new TableFieldSchema()
                    .setName("ts_millis")
                    .setType("TIMESTAMP")
                    .setMode("NULLABLE"),
                new TableFieldSchema()
                    .setName("ts_instant")
                    .setType("TIMESTAMP")
                    .setMode("NULLABLE"),
                new TableFieldSchema()
                    .setName("ts_picos")
                    .setType("TIMESTAMP")
                    .setMode("NULLABLE")
                    .setTimestampPrecision(12L),
                new TableFieldSchema()
                    .setName("ts_picos_zero")
                    .setType("TIMESTAMP")
                    .setMode("NULLABLE")
                    .setTimestampPrecision(12L),
                new TableFieldSchema().setName("date_pos").setType("DATE").setMode("NULLABLE"),
                new TableFieldSchema().setName("date_neg").setType("DATE").setMode("NULLABLE"),
                new TableFieldSchema().setName("date_obj").setType("DATE").setMode("NULLABLE"),
                new TableFieldSchema().setName("dt_iso").setType("DATETIME").setMode("NULLABLE"),
                new TableFieldSchema().setName("dt_space").setType("DATETIME").setMode("NULLABLE"),
                new TableFieldSchema().setName("dt_obj").setType("DATETIME").setMode("NULLABLE"),
                new TableFieldSchema().setName("time_str").setType("TIME").setMode("NULLABLE"),
                new TableFieldSchema().setName("time_obj").setType("TIME").setMode("NULLABLE"),
                new TableFieldSchema().setName("num_col").setType("NUMERIC").setMode("NULLABLE"),
                new TableFieldSchema()
                    .setName("bignum_col")
                    .setType("BIGNUMERIC")
                    .setMode("NULLABLE"),
                new TableFieldSchema().setName("rep_str").setType("STRING").setMode("REPEATED"),
                new TableFieldSchema().setName("rep_int").setType("INT64").setMode("REPEATED"),
                new TableFieldSchema()
                    .setName("nested_struct")
                    .setType("STRUCT")
                    .setMode("NULLABLE")
                    .setFields(nestedFields),
                new TableFieldSchema()
                    .setName("empty_struct")
                    .setType("STRUCT")
                    .setMode("NULLABLE")
                    .setFields(
                        Collections.singletonList(
                            new TableFieldSchema()
                                .setName("opt")
                                .setType("STRING")
                                .setMode("NULLABLE"))),
                new TableFieldSchema()
                    .setName("rep_struct")
                    .setType("STRUCT")
                    .setMode("REPEATED")
                    .setFields(nestedFields),
                new TableFieldSchema()
                    .setName("123_illegal-name")
                    .setType("STRING")
                    .setMode("NULLABLE"),
                new TableFieldSchema()
                    .setName("MixedCaseCol")
                    .setType("STRING")
                    .setMode("REQUIRED")));
  }

  private static void assertParity(
      TableSchema tableSchema,
      TableRow row,
      boolean respectRequired,
      boolean usesCdc,
      boolean ignoreUnknown,
      boolean allowMissingRequired,
      boolean collectUnknowns,
      String changeType,
      String changeSqn)
      throws Exception {
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(tableSchema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            protoSchema, respectRequired, usesCdc);
    CompiledMessageSchema compiled =
        CompiledMessageSchema.compile(tableSchema, schemaInfo, descriptor);

    TableRow expectedUnknown = collectUnknowns ? new TableRow() : null;
    DynamicMessage expected =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            row,
            ignoreUnknown,
            allowMissingRequired,
            expectedUnknown,
            changeType,
            changeSqn,
            ErrorCollector.DONT_COLLECT);
    if (expectedUnknown != null && TableRowToStorageApiProto.isUnknownMapEmpty(expectedUnknown)) {
      expectedUnknown = null;
    }
    // Round-trip expected through protobuf wire bytes so UTF-8 encoding (e.g. unpaired surrogates)
    // is compared on exact serialized wire semantics.
    DynamicMessage expectedRoundTripped =
        DynamicMessage.parseFrom(descriptor, expected.toByteArray());

    LazyUnknownFields pwbUnknown = collectUnknowns ? new LazyUnknownFields() : null;
    byte[] pwbBytes =
        TableRowProtoEncoder.encode(
            compiled,
            row,
            ignoreUnknown,
            allowMissingRequired,
            pwbUnknown,
            changeType,
            changeSqn,
            ErrorCollector.DONT_COLLECT);
    DynamicMessage actualPwb = DynamicMessage.parseFrom(descriptor, pwbBytes);
    assertEquals("ProtoWireBuffer message mismatch", expectedRoundTripped, actualPwb);
    assertEquals(
        "ProtoWireBuffer unknownFields mismatch",
        expectedUnknown,
        pwbUnknown != null ? pwbUnknown.row : null);
  }

  @Test
  public void testAllTypesAndBoundaryValuesParity() throws Exception {
    TableSchema schema = allTypesSchema();
    StringBuilder largeAscii = new StringBuilder(20_000);
    for (int i = 0; i < 20_000; i++) {
      largeAscii.append((char) ('a' + (i % 26)));
    }
    // UTF-8 string that crosses 127 -> >128 byte varint length boundary (100 2-byte chars = 200 B).
    StringBuilder utf8Boundary = new StringBuilder();
    for (int i = 0; i < 100; i++) {
      utf8Boundary.append('\u00E9'); // é (2 UTF-8 bytes)
    }
    utf8Boundary.append("🚀日本語"); // 4-byte surrogate pair + 3-byte CJK

    TableRow row =
        new TableRow()
            .set("str_col", utf8Boundary.toString())
            .set("json_col", "{\"a\":1}")
            .set("geo_col", "POINT(1 2)")
            .set("int_col", Long.MAX_VALUE)
            .set("int_neg", Long.MIN_VALUE)
            .set("dbl_col", -1234.5678)
            .set("dbl_neg_zero", -0.0d)
            .set("bool_true", true)
            .set("bool_false", "false")
            .set(
                "bytes_b64", BaseEncoding.base64().encode("hello".getBytes(StandardCharsets.UTF_8)))
            .set("bytes_arr", new byte[] {0, 1, 2, (byte) 0xFF})
            .set("bytes_bs", ByteString.copyFromUtf8("bytestring"))
            .set("ts_iso", "2024-06-15T12:34:56.123456Z")
            .set("ts_neg", "1969-12-31T23:59:59.000001Z")
            .set("ts_space", "2024-06-15 12:34:56.654321")
            .set("ts_millis", "1718454840123")
            .set("ts_instant", Instant.ofEpochSecond(1700000000L, 123456000))
            .set("ts_picos", "2024-01-15T10:30:45.123456789012Z")
            .set("ts_picos_zero", Instant.EPOCH)
            .set("date_pos", "2024-06-15")
            .set("date_neg", "1969-12-31")
            .set("date_obj", LocalDate.of(1900, 1, 1))
            .set("dt_iso", "2024-06-15T12:34:56.123456")
            .set("dt_space", "2024-06-15 12:34:56.654321")
            .set("dt_obj", LocalDateTime.of(2024, 6, 15, 12, 34, 56, 123000))
            .set("time_str", "23:59:59.999999")
            .set("time_obj", LocalTime.of(0, 0, 1, 5000))
            .set("num_col", new BigDecimal("12345.6789"))
            .set("bignum_col", "123456789012345678901234567890.123456789")
            .set("rep_str", Arrays.asList("a", null, "", "🚀", largeAscii.toString()))
            .set("rep_int", Arrays.asList(1, 2L, "3", BigDecimal.valueOf(4), BigInteger.valueOf(5)))
            .set(
                "nested_struct",
                new TableRow()
                    .set("inner_str", largeAscii.toString()) // triggers > 16KB struct backpatch
                    .set("inner_int", -42L)
                    .set("inner_req", "ok"))
            .set("empty_struct", new TableRow())
            .set(
                "rep_struct",
                Arrays.asList(
                    new TableRow().set("inner_str", "s0").set("inner_req", "r0"),
                    null,
                    new TableRow().set("inner_str", "s1").set("inner_req", "r1")))
            .set("123_illegal-name", "special")
            .set("MIXEDCASECOL", "mixed_value");

    assertParity(schema, row, true, false, false, false, false, null, null);
    assertParity(schema, row, true, true, false, false, false, "UPSERT", "deadbeef");
  }

  @Test
  public void testUnpairedSurrogateStringParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema().setName("s").setType("STRING").setMode("NULLABLE")));
    // Unpaired high surrogate surrounded by ASCII.
    TableRow row = new TableRow().set("s", "prefix\uD800suffix");
    assertParity(schema, row, true, false, false, false, false, null, null);
  }

  @Test
  public void testPositionalCellListAndUnknownsParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema().setName("a").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("STRUCT")
                        .setMode("NULLABLE")
                        .setFields(
                            Collections.singletonList(
                                new TableFieldSchema()
                                    .setName("k")
                                    .setType("INT64")
                                    .setMode("NULLABLE")))));
    TableRow row =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("k", 7L).set("nested_unknown", "u1")),
                    new TableCell().setV("trailing_unknown")));

    assertParity(schema, row, false, false, true, true, true, null, null);
  }

  @Test
  public void testRepeatedStructUnknownFieldsPositionalAlignmentParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema()
                        .setName("records")
                        .setType("STRUCT")
                        .setMode("REPEATED")
                        .setFields(
                            Collections.singletonList(
                                new TableFieldSchema()
                                    .setName("known")
                                    .setType("STRING")
                                    .setMode("NULLABLE")))));

    TableRow noUnknowns =
        new TableRow()
            .set(
                "records",
                Arrays.asList(new TableRow().set("known", "a"), new TableRow().set("known", "b")));
    assertParity(schema, noUnknowns, false, false, true, true, true, null, null);

    TableRow middleUnknown =
        new TableRow()
            .set(
                "records",
                Arrays.asList(
                    new TableRow().set("known", "a"),
                    new TableRow().set("known", "b").set("added", "new"),
                    new TableRow().set("known", "c")));
    assertParity(schema, middleUnknown, false, false, true, true, true, null, null);
  }

  @Test
  public void testDuplicateCaseCollidingKeysParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema().setName("scalar").setType("STRING").setMode("NULLABLE"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("STRUCT")
                        .setMode("NULLABLE")
                        .setFields(
                            Arrays.asList(
                                new TableFieldSchema().setName("a").setType("STRING"),
                                new TableFieldSchema().setName("b").setType("STRING"))),
                    new TableFieldSchema().setName("arr").setType("INT64").setMode("REPEATED")));

    LinkedHashMap<String, Object> backing = new LinkedHashMap<>();
    backing.put("scalar", "first");
    backing.put("SCALAR", "second");
    backing.put("nested", new TableRow().set("a", "1"));
    backing.put("NESTED", new TableRow().set("b", "2"));
    backing.put("arr", Arrays.asList(1L, 2L));
    backing.put("ARR", Collections.singletonList(3L));
    TableRow row = new TableRow();
    row.setUnknownKeys(backing);

    assertParity(schema, row, true, false, false, false, false, null, null);

    // Scalar-only case-colliding keys stay on the direct ProtoWireBuffer path without fallback.
    LinkedHashMap<String, Object> scalarOnlyBacking = new LinkedHashMap<>();
    scalarOnlyBacking.put("scalar", "first");
    scalarOnlyBacking.put("SCALAR", "second");
    TableRow scalarOnlyRow = new TableRow();
    scalarOnlyRow.setUnknownKeys(scalarOnlyBacking);

    assertParity(schema, scalarOnlyRow, true, false, false, false, false, null, null);

    // Duplicate composite key after a collected error rolls back ErrorCollector before fallback so
    // exceptions are not duplicated (while preserving any pre-existing entries in the collector).
    LinkedHashMap<String, Object> errorBeforeDupBacking = new LinkedHashMap<>();
    errorBeforeDupBacking.put("unknown_col", "extra");
    errorBeforeDupBacking.put("nested", new TableRow().set("a", "1"));
    errorBeforeDupBacking.put("NESTED", new TableRow().set("b", "2"));
    TableRow errorBeforeDupRow = new TableRow();
    errorBeforeDupRow.setUnknownKeys(errorBeforeDupBacking);

    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    ErrorCollector expectedCollector = UpgradeTableSchema.newErrorCollector();
    expectedCollector.collect(
        new SchemaTooNarrowException("pre_existing", "pre-existing error", false, false));
    DynamicMessage expectedFallback =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            errorBeforeDupRow,
            false,
            false,
            null,
            null,
            null,
            expectedCollector);
    assertNull(expectedFallback);

    ErrorCollector actualCollector = UpgradeTableSchema.newErrorCollector();
    actualCollector.collect(
        new SchemaTooNarrowException("pre_existing", "pre-existing error", false, false));
    byte[] actualFallback =
        TableRowProtoEncoder.encode(
            compiled, errorBeforeDupRow, false, false, null, null, null, actualCollector);
    assertNull(actualFallback);
    assertEquals(expectedCollector.getExceptions().size(), actualCollector.getExceptions().size());
    assertEquals(2, actualCollector.getExceptions().size());
    for (int i = 0; i < expectedCollector.getExceptions().size(); i++) {
      assertEquals(
          expectedCollector.getExceptions().get(i).getMessage(),
          actualCollector.getExceptions().get(i).getMessage());
    }
  }

  @Test
  public void testMoreThan64RequiredAndCompositeFields() throws Exception {
    List<TableFieldSchema> fields = new ArrayList<>();
    TableRow completeRow = new TableRow();
    TableRow missingLastRow = new TableRow();
    for (int i = 0; i < 70; i++) {
      String reqName = "req_" + i;
      fields.add(new TableFieldSchema().setName(reqName).setType("INT64").setMode("REQUIRED"));
      completeRow.set(reqName, (long) i);
      if (i < 69) {
        missingLastRow.set(reqName, (long) i);
      }
      String repName = "rep_" + i;
      fields.add(new TableFieldSchema().setName(repName).setType("STRING").setMode("REPEATED"));
      completeRow.set(repName, Collections.singletonList("v" + i));
      missingLastRow.set(repName, Collections.singletonList("v" + i));
    }
    TableSchema schema = new TableSchema().setFields(fields);
    assertParity(schema, completeRow, true, false, false, false, false, null, null);

    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    SchemaMissingRequiredFieldException pwbEx =
        assertThrows(
            SchemaMissingRequiredFieldException.class,
            () ->
                TableRowProtoEncoder.encode(
                    compiled,
                    missingLastRow,
                    false,
                    false,
                    null,
                    null,
                    null,
                    ErrorCollector.DONT_COLLECT));
    assertEquals(Collections.singleton("req_69"), pwbEx.getMissingFields());
  }

  @Test
  public void testErrorCollectorSchemaUpdateDiscovery() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema().setName("req").setType("STRING").setMode("REQUIRED")));
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    TableRow row = new TableRow().set("new_struct", new TableRow().set("deep_col", "val"));

    ErrorCollector expectedCollector = UpgradeTableSchema.newErrorCollector();
    assertNull(
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo, descriptor, row, false, false, null, null, null, expectedCollector));

    ErrorCollector pwbCollector = UpgradeTableSchema.newErrorCollector();
    assertNull(
        TableRowProtoEncoder.encode(compiled, row, false, false, null, null, null, pwbCollector));
    assertEquals(expectedCollector.getExceptions().size(), pwbCollector.getExceptions().size());
    assertEquals(
        UpgradeTableSchema.getIncrementalSchema(expectedCollector, protoSchema),
        UpgradeTableSchema.getIncrementalSchema(pwbCollector, protoSchema));
  }

  @Test
  public void testInvalidValuesThrowSameExceptionHierarchy() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema().setName("int_col").setType("INT64"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("STRUCT")
                        .setFields(
                            Collections.singletonList(
                                new TableFieldSchema().setName("k").setType("STRING")))));
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    assertThrows(
        SchemaDoesntMatchException.class,
        () ->
            TableRowProtoEncoder.encode(
                compiled,
                new TableRow().set("int_col", "not_a_number"),
                false,
                false,
                null,
                null,
                null,
                ErrorCollector.DONT_COLLECT));
    assertThrows(
        SchemaDoesntMatchException.class,
        () ->
            TableRowProtoEncoder.encode(
                compiled,
                new TableRow().set("nested", "not_a_map"),
                false,
                false,
                null,
                null,
                null,
                ErrorCollector.DONT_COLLECT));
    assertThrows(
        SchemaTooNarrowException.class,
        () ->
            TableRowProtoEncoder.encode(
                compiled,
                new TableRow().set("unknown", "x"),
                false,
                false,
                null,
                null,
                null,
                ErrorCollector.DONT_COLLECT));
  }

  @Test
  public void testConcurrentEncodingAcrossThreadsWithOversizedRows() throws Exception {
    TableSchema schema = allTypesSchema();
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    StringBuilder huge = new StringBuilder(100_000);
    for (int i = 0; i < 100_000; i++) {
      huge.append('x');
    }
    String hugeStr = huge.toString();

    int numThreads = 16;
    int rowsPerThread = 200;
    ExecutorService pool = Executors.newFixedThreadPool(numThreads);
    try {
      List<Callable<Void>> tasks = new ArrayList<>();
      for (int t = 0; t < numThreads; t++) {
        final int tid = t;
        tasks.add(
            () -> {
              for (int i = 0; i < rowsPerThread; i++) {
                String val = (i % 50 == 0) ? (hugeStr + tid + "_" + i) : ("row_" + tid + "_" + i);
                TableRow row =
                    new TableRow()
                        .set("str_col", val)
                        .set("int_col", (long) (tid * 1000 + i))
                        .set("MixedCaseCol", "req_" + tid)
                        .set(
                            "nested_struct",
                            new TableRow().set("inner_str", val).set("inner_req", "ok"));
                byte[] bytes =
                    TableRowProtoEncoder.encode(
                        compiled, row, false, false, null, null, null, ErrorCollector.DONT_COLLECT);
                assertNotNull(bytes);
                DynamicMessage parsed = DynamicMessage.parseFrom(descriptor, bytes);
                assertEquals(val, parsed.getField(descriptor.findFieldByName("str_col")));
                assertEquals(
                    (long) (tid * 1000 + i),
                    parsed.getField(descriptor.findFieldByName("int_col")));
              }
              return null;
            });
      }
      for (Future<Void> f : pool.invokeAll(tasks)) {
        f.get();
      }
      assertTrue(ProtoWireBuffer.POOL.pooledCount() <= ProtoWireBuffer.POOL.slotCount());
    } finally {
      pool.shutdownNow();
    }
  }

  private static long referenceParseTimestampMicros(String value) {
    DateTimeFormatter utcFormatter = BigQueryUtils.TIMESTAMP_FORMATTER.withZone(ZoneOffset.UTC);
    try {
      Instant ts = Instant.from(BigQueryUtils.TIMESTAMP_FORMATTER.parse(value));
      return TableRowToStorageApiProto.toEpochMicros(ts);
    } catch (DateTimeException e) {
      try {
        Instant ts = Instant.from(utcFormatter.parse(value));
        return TableRowToStorageApiProto.toEpochMicros(ts);
      } catch (DateTimeParseException err) {
        return TableRowToStorageApiProto.toEpochMicros(Instant.ofEpochMilli(Long.parseLong(value)));
      }
    }
  }

  @Test
  public void testFastDateEpochDayParity() {
    // Exhaustively check leap/century/epoch boundaries plus daily sweep across 10 years.
    int[] years = {0, 1, 4, 100, 400, 1600, 1900, 1969, 1970, 1999, 2000, 2024, 2100, 2400, 9999};
    for (int y : years) {
      for (int m = 1; m <= 12; m++) {
        LocalDate first = LocalDate.of(y, m, 1);
        LocalDate last = first.withDayOfMonth(first.lengthOfMonth());
        assertEquals(
            first.toString(),
            first.toEpochDay(),
            FastTemporalParsers.parseDateEpochDay(first.toString()));
        assertEquals(
            last.toString(),
            last.toEpochDay(),
            FastTemporalParsers.parseDateEpochDay(last.toString()));
      }
    }
    LocalDate cursor = LocalDate.of(1968, 1, 1);
    LocalDate end = LocalDate.of(1975, 1, 1);
    while (!cursor.isAfter(end)) {
      String s = cursor.toString();
      assertEquals(s, cursor.toEpochDay(), FastTemporalParsers.parseDateEpochDay(s));
      cursor = cursor.plusDays(1);
    }
    for (String bad :
        new String[] {"1900-02-29", "2024-02-30", "2024-13-01", "2024-00-10", "bad"}) {
      assertThrows(
          bad, DateTimeParseException.class, () -> FastTemporalParsers.parseDateEpochDay(bad));
    }
  }

  @Test
  public void testFastTimestampMicrosParity() {
    String[] valid = {
      "1970-01-01T00:00:00Z",
      "1970-01-01T00:00:00.000043Z",
      "1969-12-31T23:59:59.000001Z",
      "1969-12-31T23:59:59.999999Z",
      "1969-12-31T23:59:59.000000100Z",
      "2024-06-15T12:34:56.1Z",
      "2024-06-15T12:34:56.123Z",
      "2024-06-15T12:34:56.123456Z",
      "2024-06-15T12:34:56.123456789Z",
      "2024-06-15T12:34Z",
      "2024-06-15 12:34:56.654321 UTC",
      "2024-06-15 12:34:56 UTC",
      "2024-06-15 12:34:56.000123",
      "2024-06-15T12:34:56",
      "2024-06-15T12:34",
      "1970-01-01T00:00:00.000+01:00",
      "1970-01-01T00:00:00.000+01",
      "1970-01-01T00:00:00.000-07:30",
      "1970-01-01T00:00:00.000+05:30:15",
      "1970-01-01T00:00:00-00:00",
      "2024-06-15T12:34:56+18:00",
      "2024-06-15T12:34:56-18:00",
      "1970-01-01 00:00:00.123456 America/New_York",
      "0",
      "-0",
      "1718454840123",
      "-12345",
      "2024-02-30T00:00:00Z", // SMART resolver fallback parity (clamps to 2024-02-29)
      "9999-12-31T23:59:59.999999Z",
      "0001-01-01T00:00:00Z"
    };
    for (String s : valid) {
      assertEquals(
          s, referenceParseTimestampMicros(s), FastTemporalParsers.parseTimestampMicros(s));
    }

    String[] invalid = {
      "",
      "not-a-timestamp",
      "2024-06-15T12:34.123Z",
      "2024-13-01T00:00:00Z",
      "2024-06-15T12:34:56+18:01",
      "2024-06-15T12:34:56.1234567890Z"
    };
    for (String s : invalid) {
      assertThrows(s, RuntimeException.class, () -> FastTemporalParsers.parseTimestampMicros(s));
    }
  }

  @Test
  public void testFastDatetimeAndTimeMicrosParity() {
    String[] datetimes = {
      "2024-06-15T12:34",
      "2024-06-15 12:34",
      "2024-06-15T12:34:56",
      "2024-06-15 12:34:56",
      "2024-06-15T12:34:56.1",
      "2024-06-15T12:34:56.123",
      "2024-06-15T12:34:56.123456",
      "2024-06-15 12:34:56.123456000",
      "0001-01-01T00:00:00",
      "9999-12-31 23:59:59.999999"
    };
    for (String s : datetimes) {
      LocalDateTime ldt =
          s.charAt(10) == ' '
              ? LocalDateTime.parse(s, BigQueryUtils.DATETIME_SPACE_FORMATTER)
              : LocalDateTime.parse(s);
      assertEquals(
          s,
          CivilTimeEncoder.encodePacked64DatetimeMicros(ldt),
          FastTemporalParsers.parseDatetimeMicros(s));
    }
    // SMART resolver fallback parity for out-of-month day via DATETIME_SPACE_FORMATTER.
    assertEquals(
        CivilTimeEncoder.encodePacked64DatetimeMicros(
            LocalDateTime.parse("2024-02-30T12:34:56", BigQueryUtils.DATETIME_SPACE_FORMATTER)),
        FastTemporalParsers.parseDatetimeMicros("2024-02-30T12:34:56"));
    assertThrows(
        IllegalArgumentException.class,
        () -> FastTemporalParsers.parseDatetimeMicros("2024-06-15T12:34:56.1234567"));
    assertThrows(
        DateTimeParseException.class,
        () -> FastTemporalParsers.parseDatetimeMicros("2024-13-01T12:34:56"));

    String[] times = {
      "00:00",
      "23:59",
      "00:00:00",
      "12:34:56",
      "12:34:56.1",
      "12:34:56.123",
      "12:34:56.123456",
      "23:59:59.999999000"
    };
    for (String s : times) {
      assertEquals(
          s,
          CivilTimeEncoder.encodePacked64TimeMicros(LocalTime.parse(s)),
          FastTemporalParsers.parseTimeMicros(s));
    }
    assertThrows(
        IllegalArgumentException.class,
        () -> FastTemporalParsers.parseTimeMicros("12:34:56.123456789"));
    assertThrows(
        DateTimeParseException.class, () -> FastTemporalParsers.parseTimeMicros("25:00:00"));
  }

  @Test
  public void testFastTimestampPicosParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema()
                        .setName("ts_picos")
                        .setType("TIMESTAMP")
                        .setMode("NULLABLE")
                        .setTimestampPrecision(12L)));
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    String[] valid = {
      "1970-01-01T00:00:00Z",
      "1969-12-31T23:59:59.000000000001Z",
      "2024-01-15T10:30:45Z",
      "2024-01-15T10:30:45.1Z",
      "2024-01-15T10:30:45.123Z",
      "2024-01-15T10:30:45.123456789Z",
      "2024-01-15T10:30:45.123456789012Z",
      "2024-01-15 10:30:45 UTC",
      "2024-01-15 10:30:45.123456789 UTC",
      "2024-01-15T10:30:45.123 UTC"
    };
    for (String s : valid) {
      TableRow row = new TableRow().set("ts_picos", s);
      assertParity(schema, row, true, false, false, false, false, null, null);
      // Verify direct TimestampPicos.fromString matches decoded fields.
      TimestampPicos ref = TimestampPicos.fromString(s);
      byte[] bytes =
          TableRowProtoEncoder.encode(
              compiled, row, false, false, null, null, null, ErrorCollector.DONT_COLLECT);
      DynamicMessage parsed = DynamicMessage.parseFrom(descriptor, bytes);
      DynamicMessage nested =
          (DynamicMessage) parsed.getField(descriptor.findFieldByName("ts_picos"));
      assertEquals(
          s,
          ref.seconds,
          nested.getField(nested.getDescriptorForType().findFieldByName("seconds")));
      assertEquals(
          s,
          ref.picoseconds,
          nested.getField(nested.getDescriptorForType().findFieldByName("picoseconds")));
    }

    String[] invalid = {
      "2024-01-15 10:30:45Z",
      "2024-01-15T10:30:45.1234567890Z",
      "2024-01-15T10:30:45.12345678901Z",
      "2024-01-15 10:30:45.123456789012 UTC"
    };
    for (String s : invalid) {
      assertThrows(
          s,
          SchemaDoesntMatchException.class,
          () ->
              TableRowProtoEncoder.encode(
                  compiled,
                  new TableRow().set("ts_picos", s),
                  false,
                  false,
                  null,
                  null,
                  null,
                  ErrorCollector.DONT_COLLECT));
    }
  }

  @Test
  public void testBase64DirectEncodingParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema().setName("b").setType("BYTES").setMode("NULLABLE")));
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);

    int[] lengths = {0, 1, 2, 3, 4, 5, 15, 16, 17, 63, 64, 65, 256, 1024};
    for (int len : lengths) {
      byte[] raw = new byte[len];
      for (int i = 0; i < len; i++) {
        raw[i] = (byte) ((i * 31 + 7) & 0xFF);
      }
      String b64 = BaseEncoding.base64().encode(raw);
      assertArrayEquals(raw, TableRowToStorageApiProto.decodeBase64Bytes(b64));
      TableRow row = new TableRow().set("b", b64);
      assertParity(schema, row, true, false, false, false, false, null, null);

      // Also verify unpadded base64 falls back cleanly.
      String unpadded = BaseEncoding.base64().omitPadding().encode(raw);
      assertArrayEquals(raw, TableRowToStorageApiProto.decodeBase64Bytes(unpadded));
      assertParity(
          schema, new TableRow().set("b", unpadded), true, false, false, false, false, null, null);
    }

    // Invalid base64 must still fail with SchemaDoesntMatchException.
    for (String bad : new String[] {"not!base64!", "A", "===="}) {
      assertThrows(
          bad,
          SchemaDoesntMatchException.class,
          () ->
              TableRowProtoEncoder.encode(
                  compiled,
                  new TableRow().set("b", bad),
                  false,
                  false,
                  null,
                  null,
                  null,
                  ErrorCollector.DONT_COLLECT));
    }
  }

  @Test
  @SuppressWarnings("JdkObsolete")
  public void testNonRandomAccessListParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema().setName("tags").setType("STRING").setMode("REPEATED"),
                    new TableFieldSchema()
                        .setName("records")
                        .setType("STRUCT")
                        .setMode("REPEATED")
                        .setFields(
                            Collections.singletonList(
                                new TableFieldSchema()
                                    .setName("k")
                                    .setType("STRING")
                                    .setMode("NULLABLE")))));

    LinkedList<Object> tags = new LinkedList<>(Arrays.asList("t1", null, "t2", "t3"));
    LinkedList<Object> records =
        new LinkedList<>(
            Arrays.asList(
                new TableRow().set("k", "a"),
                null,
                new TableRow().set("k", "b").set("extra", "u"),
                new TableRow().set("k", "c")));

    TableRow mapRow = new TableRow().set("tags", tags).set("records", records);
    assertParity(schema, mapRow, false, false, true, true, true, null, null);
    assertParity(schema, mapRow, false, false, true, true, false, null, null);

    LinkedList<TableCell> cells =
        new LinkedList<>(
            Arrays.asList(
                new TableCell().setV(tags),
                new TableCell().setV(records),
                new TableCell().setV("trailing")));
    TableRow cellRow = new TableRow().setF(cells);
    assertParity(schema, cellRow, false, false, true, true, true, null, null);

    // Also verify positional repeated STRUCT unknowns preserve per-element List<TableRow> entries
    // rather than merging across elements.
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(protoSchema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, false, false);
    CompiledMessageSchema compiled = CompiledMessageSchema.compile(schema, schemaInfo, descriptor);
    LazyUnknownFields lazyUnknown = new LazyUnknownFields();
    TableRowProtoEncoder.encode(
        compiled, cellRow, true, true, lazyUnknown, null, null, ErrorCollector.DONT_COLLECT);
    assertNotNull(lazyUnknown.row);
    @SuppressWarnings("unchecked")
    List<TableRow> repUnknowns = (List<TableRow>) lazyUnknown.row.getF().get(1).getV();
    assertEquals(3, repUnknowns.size());
    assertTrue(repUnknowns.get(0).isEmpty());
    assertEquals(new TableRow().set("extra", "u"), repUnknowns.get(1));
    assertTrue(repUnknowns.get(2).isEmpty());
    assertEquals("trailing", lazyUnknown.row.getF().get(2).getV());
  }

  @Test
  public void testUnknownFieldsEdgeCaseParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema().setName("foo").setType("STRING").setMode("NULLABLE"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setMode("NULLABLE")
                        .setFields(
                            Collections.singletonList(
                                new TableFieldSchema()
                                    .setName("a")
                                    .setType("INT64")
                                    .setMode("NULLABLE"))),
                    new TableFieldSchema()
                        .setName("repeated_nested")
                        .setType("RECORD")
                        .setMode("REPEATED")
                        .setFields(
                            Arrays.asList(
                                new TableFieldSchema()
                                    .setName("k")
                                    .setType("STRING")
                                    .setMode("NULLABLE"),
                                new TableFieldSchema()
                                    .setName("inner_rep")
                                    .setType("RECORD")
                                    .setMode("REPEATED")
                                    .setFields(
                                        Collections.singletonList(
                                            new TableFieldSchema()
                                                .setName("x")
                                                .setType("INT64")
                                                .setMode("NULLABLE")))))));

    // 1. Unknown "F" / "f" -> null at top level, nested single STRUCT, and repeated STRUCT.
    LinkedHashMap<String, Object> nestedNullF = new LinkedHashMap<>();
    nestedNullF.put("a", 7L);
    nestedNullF.put("f", null);
    LinkedHashMap<String, Object> repNullF = new LinkedHashMap<>();
    repNullF.put("k", "v1");
    repNullF.put("f", null);
    TableRow nullFRow =
        new TableRow()
            .set("foo", "hello")
            .set("F", null)
            .set("nested", nestedNullF)
            .set("repeated_nested", Collections.singletonList(repNullF));
    assertParity(schema, nullFRow, false, false, true, true, true, null, null);

    // 2. Clean positional row with STRUCT and REPEATED STRUCT produces no unknown fields.
    TableRow cleanPositionalRow =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("a", 7L)),
                    new TableCell()
                        .setV(Collections.singletonList(new TableRow().set("k", "v1")))));
    assertParity(schema, cleanPositionalRow, false, false, true, true, true, null, null);

    // 3. Clean positional STRUCT + clean repeated STRUCT alongside a trailing unknown cell.
    TableRow cleanStructsTrailingRow =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("a", 7L)),
                    new TableCell().setV(Collections.singletonList(new TableRow().set("k", "v1"))),
                    new TableCell().setV("trailing_extra")));
    assertParity(schema, cleanStructsTrailingRow, false, false, true, true, true, null, null);

    // 4. Clean nested positional STRUCT inside a map row alongside another unknown key.
    TableRow cleanNestedPosInMap =
        new TableRow()
            .set("foo", "hello")
            .set("nested", new TableRow().setF(Collections.singletonList(new TableCell().setV(7L))))
            .set("top_unk", "u");
    assertParity(schema, cleanNestedPosInMap, false, false, true, true, true, null, null);

    // 5. Positional repeated STRUCT with overlapping unknown keys, 2-level nested repeated STRUCT,
    // and a positional item carrying trailing unknowns.
    TableRow nestedPosItem =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("v4"),
                    new TableCell()
                        .setV(
                            Arrays.asList(
                                new TableRow().set("x", 1L),
                                new TableRow().set("x", 2L).set("deep_u", "d"))),
                    new TableCell().setV("pos_extra")));
    TableRow positionalRepeatedRow =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("a", 7L)),
                    new TableCell()
                        .setV(
                            Arrays.asList(
                                new TableRow().set("k", "v1"),
                                new TableRow().set("k", "v2").set("u1", "first"),
                                new TableRow().set("k", "v3").set("u1", "second").set("u2", "o"),
                                nestedPosItem))));
    assertParity(schema, positionalRepeatedRow, false, false, true, true, true, null, null);
  }
}
