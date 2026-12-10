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

import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.common.io.BaseEncoding;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.CreateDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDynamicDestinations.MessageConverter;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.ErrorCollector;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * JMH benchmarks for BigQuery Storage Write API {@link TableRow} to protobuf conversion through
 * {@link StorageApiDynamicDestinationsTableRow} and {@link TableRowToStorageApiProto}.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(2)
public class TableRowToStorageApiProtoBenchmark {

  private static final int ROW_POOL_SIZE = 64;
  private static final int ROW_POOL_MASK = ROW_POOL_SIZE - 1;

  private static final class StaticDynamicDestinations
      extends DynamicDestinations<TableRow, TableDestination> {
    private final TableDestination destination;
    private final TableSchema schema;

    StaticDynamicDestinations(String tableSpec, TableSchema schema) {
      this.destination = new TableDestination(tableSpec, null);
      this.schema = schema;
    }

    @Override
    public TableDestination getDestination(@Nullable ValueInSingleWindow<TableRow> element) {
      return destination;
    }

    @Override
    public TableDestination getTable(TableDestination destination) {
      return destination;
    }

    @Override
    public TableSchema getSchema(TableDestination destination) {
      return schema;
    }
  }

  private static MessageConverter<TableRow> createConverter(
      String tableSpec, TableSchema schema, boolean usesCdc, boolean autoSchemaUpdates) {
    PipelineOptions options = PipelineOptionsFactory.create();
    StorageApiDynamicDestinationsTableRow<TableRow, TableDestination> dynamicDestinations =
        new StorageApiDynamicDestinationsTableRow<>(
            new StaticDynamicDestinations(tableSpec, schema),
            BigQueryIO.TableRowFormatFunction.fromSerializableFunction(row -> row),
            null,
            usesCdc,
            CreateDisposition.CREATE_NEVER,
            false,
            autoSchemaUpdates,
            false);
    return dynamicDestinations.getMessageConverter(
        new TableDestination(tableSpec, null), options, null, null);
  }

  private static TableFieldSchema field(String name, String type) {
    return new TableFieldSchema().setName(name).setType(type).setMode("NULLABLE");
  }

  private static TableFieldSchema requiredField(String name, String type) {
    return new TableFieldSchema().setName(name).setType(type).setMode("REQUIRED");
  }

  private static TableFieldSchema repeatedField(String name, String type) {
    return new TableFieldSchema().setName(name).setType(type).setMode("REPEATED");
  }

  private static TableSchema buildFlatWideSchema() {
    List<TableFieldSchema> fields = new ArrayList<>();
    fields.add(requiredField("id", "STRING"));
    fields.add(requiredField("event_seq", "INT64"));
    for (int i = 0; i < 10; i++) {
      fields.add(field("str_col_" + i, "STRING"));
    }
    for (int i = 0; i < 8; i++) {
      fields.add(field("int_col_" + i, "INT64"));
    }
    for (int i = 0; i < 6; i++) {
      fields.add(field("dbl_col_" + i, "FLOAT64"));
    }
    for (int i = 0; i < 4; i++) {
      fields.add(field("bool_col_" + i, "BOOL"));
    }
    fields.add(field("ts_iso_z", "TIMESTAMP"));
    fields.add(field("ts_space_utc", "TIMESTAMP"));
    fields.add(field("ts_space_nozone", "TIMESTAMP"));
    fields.add(field("ts_epoch_millis", "TIMESTAMP"));
    fields.add(field("date_col", "DATE"));
    fields.add(field("datetime_iso", "DATETIME"));
    fields.add(field("datetime_space", "DATETIME"));
    fields.add(field("time_col", "TIME"));
    fields.add(field("bytes_col", "BYTES"));
    fields.add(field("numeric_col", "NUMERIC"));
    fields.add(field("123_col", "STRING"));
    return new TableSchema().setFields(fields);
  }

  private static TableRow buildFlatWideRow(int seed, boolean allStrings, boolean linkedMap) {
    TableRow row = new TableRow();
    if (linkedMap) {
      row.setUnknownKeys(new LinkedHashMap<>());
    }
    row.set("id", "evt-0000-1111-2222-" + seed);
    row.set("event_seq", allStrings ? Long.toString(100000L + seed) : (100000L + seed));
    for (int i = 0; i < 10; i++) {
      row.set("str_col_" + i, "payload_value_" + i + "_" + seed);
    }
    for (int i = 0; i < 8; i++) {
      long v = 1000L * i + seed;
      row.set("int_col_" + i, allStrings ? Long.toString(v) : v);
    }
    for (int i = 0; i < 6; i++) {
      double v = 3.14159 * (i + 1) + seed * 0.01;
      row.set("dbl_col_" + i, allStrings ? Double.toString(v) : v);
    }
    for (int i = 0; i < 4; i++) {
      boolean v = ((seed + i) & 1) == 0;
      row.set("bool_col_" + i, allStrings ? Boolean.toString(v) : v);
    }
    int sec = seed % 60;
    String secStr = sec < 10 ? "0" + sec : Integer.toString(sec);
    row.set("ts_iso_z", "2024-06-15T12:34:" + secStr + ".123456Z");
    row.set("ts_space_utc", "2024-06-15 12:34:" + secStr + ".654321 UTC");
    row.set("ts_space_nozone", "2024-06-15 12:34:" + secStr + ".000123");
    row.set("ts_epoch_millis", Long.toString(1718454840000L + seed));
    row.set(
        "date_col",
        "2024-06-" + ((seed % 28) + 1 < 10 ? "0" + ((seed % 28) + 1) : ((seed % 28) + 1)));
    row.set("datetime_iso", "2024-06-15T12:34:" + secStr + ".123456");
    row.set("datetime_space", "2024-06-15 12:34:" + secStr + ".123456");
    row.set("time_col", "12:34:" + secStr + ".123456");
    byte[] raw = ("binary-payload-" + seed).getBytes(StandardCharsets.UTF_8);
    row.set("bytes_col", allStrings ? BaseEncoding.base64().encode(raw) : raw);
    row.set("numeric_col", allStrings ? "12345.6789" : new BigDecimal("12345.6789"));
    row.set("123_col", "special_name_" + seed);
    return row;
  }

  private static TableRow buildFlatWideCellListRow(TableSchema schema, TableRow mapRow) {
    List<TableFieldSchema> fields = schema.getFields();
    List<TableCell> cells = new ArrayList<>(fields.size());
    for (TableFieldSchema f : fields) {
      cells.add(new TableCell().setV(mapRow.get(f.getName())));
    }
    return new TableRow().setF(cells);
  }

  private static TableSchema buildNestedRepeatedSchema() {
    List<TableFieldSchema> nestedUserFields =
        Arrays.asList(
            requiredField("user_id", "STRING"),
            field("country", "STRING"),
            field("tier", "INT64"),
            field("score", "FLOAT64"),
            field("active", "BOOL"),
            field("signup_date", "DATE"),
            field("last_seen", "TIMESTAMP"),
            field("locale", "STRING"));

    List<TableFieldSchema> itemFields =
        Arrays.asList(
            requiredField("sku", "STRING"),
            field("category", "STRING"),
            field("qty", "INT64"),
            field("price", "FLOAT64"),
            field("discounted", "BOOL"),
            field("added_at", "TIMESTAMP"));

    List<TableFieldSchema> fields =
        Arrays.asList(
            requiredField("order_id", "STRING"),
            field("session_id", "STRING"),
            field("created_at", "TIMESTAMP"),
            field("updated_at", "DATETIME"),
            field("total_cents", "INT64"),
            field("tax_rate", "FLOAT64"),
            field("currency", "STRING"),
            field("is_test", "BOOL"),
            field("raw_hash", "BYTES"),
            field("region", "STRING"),
            repeatedField("tags", "STRING"),
            new TableFieldSchema()
                .setName("user")
                .setType("STRUCT")
                .setMode("NULLABLE")
                .setFields(nestedUserFields),
            new TableFieldSchema()
                .setName("items")
                .setType("STRUCT")
                .setMode("REPEATED")
                .setFields(itemFields));
    return new TableSchema().setFields(fields);
  }

  private static TableRow buildNestedRepeatedRow(int seed) {
    int sec = seed % 60;
    String secStr = sec < 10 ? "0" + sec : Integer.toString(sec);
    TableRow user =
        new TableRow()
            .set("user_id", "usr_" + seed)
            .set("country", "US")
            .set("tier", (long) (seed % 5))
            .set("score", 98.5 - (seed % 10) * 0.25)
            .set("active", true)
            .set("signup_date", "2022-03-14")
            .set("last_seen", "2024-06-15T12:34:" + secStr + ".000123Z")
            .set("locale", "en_US");

    List<TableRow> items = new ArrayList<>(10);
    for (int i = 0; i < 10; i++) {
      items.add(
          new TableRow()
              .set("sku", "SKU-" + seed + "-" + i)
              .set("category", "cat_" + (i % 4))
              .set("qty", (long) (i + 1))
              .set("price", 19.99 + i)
              .set("discounted", (i & 1) == 0)
              .set("added_at", "2024-06-15 12:34:" + secStr + ".123456 UTC"));
    }

    List<String> tags = new ArrayList<>(10);
    for (int i = 0; i < 10; i++) {
      tags.add("tag_" + i + "_" + (seed % 8));
    }

    return new TableRow()
        .set("order_id", "ord_" + seed)
        .set("session_id", "sess_" + (seed * 31))
        .set("created_at", "2024-06-15T12:34:" + secStr + ".500000Z")
        .set("updated_at", "2024-06-15 12:34:" + secStr + ".500000")
        .set("total_cents", 10000L + seed * 100L)
        .set("tax_rate", 0.0825)
        .set("currency", "USD")
        .set("is_test", false)
        .set(
            "raw_hash",
            BaseEncoding.base64().encode(("hash-" + seed).getBytes(StandardCharsets.UTF_8)))
        .set("region", "us-central1")
        .set("tags", tags)
        .set("user", user)
        .set("items", items);
  }

  private static TableSchema buildWideSparseSchema() {
    List<TableFieldSchema> fields = new ArrayList<>(150);
    fields.add(requiredField("pk", "STRING"));
    for (int i = 1; i < 150; i++) {
      String type;
      switch (i % 4) {
        case 0:
          type = "STRING";
          break;
        case 1:
          type = "INT64";
          break;
        case 2:
          type = "FLOAT64";
          break;
        default:
          type = "BOOL";
          break;
      }
      fields.add(field("col_" + i, type));
    }
    return new TableSchema().setFields(fields);
  }

  private static TableRow buildWideSparseRow(int seed) {
    TableRow row = new TableRow();
    row.set("pk", "pk_" + seed);
    for (int k = 0; k < 14; k++) {
      int idx = 1 + ((seed * 7 + k * 11) % 149);
      String name = "col_" + idx;
      switch (idx % 4) {
        case 0:
          row.set(name, "v_" + seed + "_" + k);
          break;
        case 1:
          row.set(name, (long) (seed + k));
          break;
        case 2:
          row.set(name, (double) seed + k * 0.5);
          break;
        default:
          row.set(name, ((seed + k) & 1) == 0);
          break;
      }
    }
    return row;
  }

  private static TableSchema buildTemporalHeavySchema() {
    return new TableSchema()
        .setFields(
            Arrays.asList(
                field("ts_iso_z", "TIMESTAMP"),
                field("ts_iso_offset", "TIMESTAMP"),
                field("ts_space_utc", "TIMESTAMP"),
                field("ts_space_nozone", "TIMESTAMP"),
                field("ts_epoch_millis", "TIMESTAMP"),
                field("dt_iso", "DATETIME"),
                field("dt_space", "DATETIME"),
                field("date_col", "DATE"),
                field("time_col", "TIME"),
                new TableFieldSchema()
                    .setName("ts_picos")
                    .setType("TIMESTAMP")
                    .setMode("NULLABLE")
                    .setTimestampPrecision(12L),
                field("bytes_b64", "BYTES")));
  }

  private static TableRow buildTemporalHeavyRow(int seed) {
    int sec = seed % 60;
    String secStr = sec < 10 ? "0" + sec : Integer.toString(sec);
    int day = (seed % 28) + 1;
    String dayStr = day < 10 ? "0" + day : Integer.toString(day);
    return new TableRow()
        .set("ts_iso_z", "2024-06-" + dayStr + "T10:15:" + secStr + ".123456Z")
        .set("ts_iso_offset", "2024-06-" + dayStr + "T10:15:" + secStr + ".123456+02:00")
        .set("ts_space_utc", "2024-06-" + dayStr + " 10:15:" + secStr + ".654321 UTC")
        .set("ts_space_nozone", "2024-06-" + dayStr + " 10:15:" + secStr + ".000999")
        .set("ts_epoch_millis", Long.toString(1718454840000L + seed * 1000L))
        .set("dt_iso", "2024-06-" + dayStr + "T10:15:" + secStr + ".123456")
        .set("dt_space", "2024-06-" + dayStr + " 10:15:" + secStr + ".123456")
        .set("date_col", "2024-06-" + dayStr)
        .set("time_col", "10:15:" + secStr + ".123456")
        .set("ts_picos", "2024-06-" + dayStr + "T10:15:" + secStr + ".123456789012Z")
        .set(
            "bytes_b64",
            BaseEncoding.base64()
                .encode(("0123456789abcdef-payload-" + seed).getBytes(StandardCharsets.UTF_8)));
  }

  @State(Scope.Benchmark)
  public static class BenchmarkState {
    MessageConverter<TableRow> flatWideConverter;
    MessageConverter<TableRow> flatWideCdcConverter;
    MessageConverter<TableRow> nestedConverter;
    MessageConverter<TableRow> nestedAutoUpdateConverter;
    MessageConverter<TableRow> wideSparseConverter;
    MessageConverter<TableRow> temporalHeavyConverter;

    TableRow[] flatWideTypedRows;
    TableRow[] flatWideJsonStringRows;
    TableRow[] flatWideCellListRows;
    TableRow[] nestedRows;
    TableRow[] wideSparseRows;
    TableRow[] temporalHeavyRows;
    RowMutationInformation cdcInfo;

    @Setup(Level.Trial)
    public void setup() {
      TableSchema flatWideSchema = buildFlatWideSchema();
      TableSchema nestedSchema = buildNestedRepeatedSchema();
      TableSchema wideSparseSchema = buildWideSparseSchema();
      TableSchema temporalSchema = buildTemporalHeavySchema();

      flatWideConverter = createConverter("proj:ds.flat_wide", flatWideSchema, false, false);
      flatWideCdcConverter = createConverter("proj:ds.flat_wide_cdc", flatWideSchema, true, false);
      nestedConverter = createConverter("proj:ds.nested", nestedSchema, false, false);
      nestedAutoUpdateConverter =
          createConverter("proj:ds.nested_autoupdate", nestedSchema, false, true);
      wideSparseConverter = createConverter("proj:ds.wide_sparse", wideSparseSchema, false, false);
      temporalHeavyConverter =
          createConverter("proj:ds.temporal_heavy", temporalSchema, false, false);

      flatWideTypedRows = new TableRow[ROW_POOL_SIZE];
      flatWideJsonStringRows = new TableRow[ROW_POOL_SIZE];
      flatWideCellListRows = new TableRow[ROW_POOL_SIZE];
      nestedRows = new TableRow[ROW_POOL_SIZE];
      wideSparseRows = new TableRow[ROW_POOL_SIZE];
      temporalHeavyRows = new TableRow[ROW_POOL_SIZE];

      for (int i = 0; i < ROW_POOL_SIZE; i++) {
        flatWideTypedRows[i] = buildFlatWideRow(i, false, false);
        flatWideJsonStringRows[i] = buildFlatWideRow(i, true, true);
        flatWideCellListRows[i] = buildFlatWideCellListRow(flatWideSchema, flatWideTypedRows[i]);
        nestedRows[i] = buildNestedRepeatedRow(i);
        wideSparseRows[i] = buildWideSparseRow(i);
        temporalHeavyRows[i] = buildTemporalHeavyRow(i);
      }

      cdcInfo = RowMutationInformation.of(RowMutationInformation.MutationType.UPSERT, "1a2b3c4d");
    }
  }

  @State(Scope.Thread)
  public static class Cursor {
    int idx;

    int next() {
      return idx++ & ROW_POOL_MASK;
    }
  }

  @Benchmark
  public StorageApiWritePayload flatWideTyped(BenchmarkState s, Cursor c) throws Exception {
    return s.flatWideConverter.toMessage(
        s.flatWideTypedRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload flatWideJsonStrings(BenchmarkState s, Cursor c) throws Exception {
    return s.flatWideConverter.toMessage(
        s.flatWideJsonStringRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload nestedRepeatedStructs(BenchmarkState s, Cursor c) throws Exception {
    return s.nestedConverter.toMessage(s.nestedRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload autoSchemaUpdatesNoUnknowns(BenchmarkState s, Cursor c)
      throws Exception {
    return s.nestedAutoUpdateConverter.toMessage(
        s.nestedRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload wideSparse(BenchmarkState s, Cursor c) throws Exception {
    return s.wideSparseConverter.toMessage(
        s.wideSparseRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload positionalCellListF(BenchmarkState s, Cursor c) throws Exception {
    return s.flatWideConverter.toMessage(
        s.flatWideCellListRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload flatWideCdc(BenchmarkState s, Cursor c) throws Exception {
    return s.flatWideCdcConverter.toMessage(
        s.flatWideTypedRows[c.next()], s.cdcInfo, ErrorCollector.DONT_COLLECT);
  }

  @Benchmark
  public StorageApiWritePayload temporalHeavy(BenchmarkState s, Cursor c) throws Exception {
    return s.temporalHeavyConverter.toMessage(
        s.temporalHeavyRows[c.next()], null, ErrorCollector.DONT_COLLECT);
  }
}
