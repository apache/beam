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
package org.apache.beam.sdk.io.iceberg;

import static java.util.Arrays.asList;
import static org.apache.beam.sdk.io.iceberg.IcebergWriteSchemaTransformProvider.Configuration;
import static org.apache.beam.sdk.io.iceberg.IcebergWriteSchemaTransformProvider.INPUT_TAG;
import static org.apache.beam.sdk.io.iceberg.IcebergWriteSchemaTransformProvider.SNAPSHOTS_TAG;
import static org.apache.iceberg.util.DateTimeUtil.dateFromDays;
import static org.apache.iceberg.util.DateTimeUtil.timestampFromMicros;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.UncheckedIOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.RowFilter;
import org.apache.beam.sdk.util.RowStringInterpolator;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.hamcrest.Matchers;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.yaml.snakeyaml.Yaml;

/** Tests for {@link IcebergWriteSchemaTransformProvider}. */
@RunWith(Parameterized.class)
public class IcebergWriteSchemaTransformProviderTest {
  @Parameterized.Parameters
  public static Iterable<Object[]> data() {
    return asList(new Object[][] {{DistributionMode.NONE}, {DistributionMode.HASH}});
  }

  @Parameterized.Parameter(0)
  public DistributionMode distributionMode;

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public transient TestPipeline testPipeline = TestPipeline.create();

  @Test
  public void testBuildTransformWithRow() {
    Map<String, String> properties = new HashMap<>();
    properties.put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP);
    properties.put("warehouse", "test_location");

    Row transformConfigRow =
        Row.withSchema(new IcebergWriteSchemaTransformProvider().configurationSchema())
            .withFieldValue("table", "test_table_identifier")
            .withFieldValue("catalog_name", "test-name")
            .withFieldValue("catalog_properties", properties)
            .build();

    new IcebergWriteSchemaTransformProvider().from(transformConfigRow);
  }

  @Test
  public void testBuildTransformWithRowAndSideInputCache() {
    Map<String, String> properties = new HashMap<>();
    properties.put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP);
    properties.put("warehouse", "test_location");

    Row transformConfigRow =
        Row.withSchema(new IcebergWriteSchemaTransformProvider().configurationSchema())
            .withFieldValue("table", "test_table_identifier")
            .withFieldValue("catalog_name", "test-name")
            .withFieldValue("catalog_properties", properties)
            .withFieldValue("use_side_input_table_cache", true)
            .withFieldValue("table_cache_refresh_interval_seconds", 60)
            .withFieldValue("maximum_table_cache_size", 100)
            .withFieldValue("table_cache_polling_buckets", 2)
            .build();

    new IcebergWriteSchemaTransformProvider().from(transformConfigRow);
  }

  @Test
  public void testMergeOnReadRejectsSideInputCacheOptionsWithSchemaNames() {
    IcebergWriteSchemaTransformProvider provider = new IcebergWriteSchemaTransformProvider();
    Map<String, Object> options =
        ImmutableMap.of(
            "use_side_input_table_cache", true,
            "table_cache_refresh_interval_seconds", 60,
            "maximum_table_cache_size", 100,
            "table_cache_polling_buckets", 2);
    for (Map.Entry<String, Object> option : options.entrySet()) {
      Row config =
          Row.withSchema(provider.configurationSchema())
              .withFieldValue("table", "default.table")
              .withFieldValue("mode", "merge-on-read")
              .withFieldValue(option.getKey(), option.getValue())
              .build();
      IllegalArgumentException error =
          assertThrows(IllegalArgumentException.class, () -> provider.from(config));
      assertEquals(
          "The following options are not supported in 'merge-on-read' mode yet: ["
              + option.getKey()
              + "]",
          error.getMessage());
    }
  }

  @Test
  public void testOverwriteModeIsRejected() {
    IcebergWriteSchemaTransformProvider provider = new IcebergWriteSchemaTransformProvider();
    for (String mode : asList("overwrite", "OVERWRITE")) {
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  provider.from(
                      Configuration.builder()
                          .setTable("default.table")
                          .setMode(mode)
                          .setOverwriteFilter("id = 1")
                          .build()));
      assertEquals(
          "Unknown mode '"
              + mode
              + "'; expected 'append', 'overwrite-by-filter', or 'merge-on-read'.",
          error.getMessage());
    }
  }

  @Test
  public void testOverwritePipelineValidation() {
    IcebergWriteSchemaTransformProvider provider = new IcebergWriteSchemaTransformProvider();
    Configuration.Builder requiredOptions =
        Configuration.builder().setTable("default.table").setMode("overwrite-by-filter");
    // Overwrite requires a filter, but a baseline snapshot is optional
    assertThrows(IllegalArgumentException.class, () -> provider.from(requiredOptions.build()));
    assertNotNull(provider.from(requiredOptions.setOverwriteFilter("id = 1").build()));
    // A baseline snapshot without a filter is invalid
    assertThrows(
        IllegalArgumentException.class,
        () ->
            provider.from(
                Configuration.builder()
                    .setTable("default.table")
                    .setMode("overwrite-by-filter")
                    .setValidateFromSnapshotId(123L)
                    .build()));
    for (String blank : asList("", " ", "\t\n")) {
      // Empty or whitespace-only filters are invalid even with a baseline snapshot
      assertThrows(
          IllegalArgumentException.class,
          () ->
              provider.from(
                  requiredOptions
                      .setOverwriteFilter(blank)
                      .setValidateFromSnapshotId(123L)
                      .build()));
    }
    assertNotNull(provider.from(requiredOptions.setOverwriteFilter("id = 1").build()));
    for (String mode : asList("append", "merge-on-read")) {
      Configuration.Builder builder =
          Configuration.builder().setTable("default.table").setMode(mode);
      // Overwrite filters are not supported in append or merge-on-read mode
      IllegalArgumentException filterError =
          assertThrows(
              IllegalArgumentException.class,
              () -> provider.from(builder.setOverwriteFilter("id = 1").build()));
      assertThat(filterError.getMessage(), Matchers.containsString("overwrite_filter"));
      // Overwrite baseline snapshots are not supported in append or merge-on-read mode
      IllegalArgumentException snapshotError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  provider.from(
                      Configuration.builder()
                          .setTable("default.table")
                          .setMode(mode)
                          .setValidateFromSnapshotId(123L)
                          .build()));
      assertThat(snapshotError.getMessage(), Matchers.containsString("validate_from_snapshot_id"));
    }
    // Omitting the mode defaults to append, which rejects overwrite options
    assertThrows(
        IllegalArgumentException.class,
        () ->
            provider.from(
                Configuration.builder()
                    .setTable("default.table")
                    .setOverwriteFilter("id = 1")
                    .setValidateFromSnapshotId(123L)
                    .build()));
    for (String table :
        asList(
            "default.table_{id}",
            "default.{nested.id}",
            "default.table_{$YYYY}",
            "{db}.{table}",
            "{table}",
            "{\"namespace\":[\"default\"],\"name\":\"table_{id}\"}")) {
      // Overwrite does not support dynamic destinations
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new IcebergWriteSchemaTransformProvider()
                      .from(
                          Configuration.builder()
                              .setTable(table)
                              .setMode("overwrite-by-filter")
                              .setOverwriteFilter("id = 1")
                              .setValidateFromSnapshotId(123L)
                              .build()));
      assertThat(error.getMessage(), Matchers.containsString("fixed table identifier"));
    }
    Configuration.Builder builder =
        Configuration.builder()
            .setTable("default.table")
            .setMode("OVERWRITE-BY-FILTER")
            .setOverwriteFilter("id = 1")
            .setValidateFromSnapshotId(123L)
            .setDistributionMode("hash")
            .setAutosharding(true)
            .setWriteProperties(ImmutableMap.of("write.parquet.compression-codec", "gzip"))
            .setUseSideInputTableCache(true)
            .setMaximumTableCacheSize(100)
            .setTableCachePollingBuckets(2);
    new IcebergWriteSchemaTransformProvider().from(builder.build());
    // Overwrite accepts shared writer options but rejects CDC-only options
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new IcebergWriteSchemaTransformProvider()
                    .from(builder.setUpsert(true).setNumShards(4).setSinkId("sink").build()));
    assertThat(error.getMessage(), Matchers.containsString("[upsert, num_shards, sink_id]"));
  }

  @Test
  public void testOverwriteRejectsTableCreationOptions() {
    IcebergWriteSchemaTransformProvider provider = new IcebergWriteSchemaTransformProvider();
    for (boolean empty : asList(false, true)) {
      Map<String, Object> options =
          ImmutableMap.of(
              "partition_fields",
              empty ? Collections.emptyList() : asList("id"),
              "sort_fields",
              empty ? Collections.emptyList() : asList("id desc"),
              "table_properties",
              empty ? Collections.emptyMap() : ImmutableMap.of("format-version", "2"));
      for (Map.Entry<String, Object> option : options.entrySet()) {
        Row config =
            Row.withSchema(provider.configurationSchema())
                .withFieldValue("table", "default.table")
                .withFieldValue("mode", "overwrite-by-filter")
                .withFieldValue("overwrite_filter", "id = 1")
                .withFieldValue(option.getKey(), option.getValue())
                .build();
        IllegalArgumentException error =
            assertThrows(IllegalArgumentException.class, () -> provider.from(config));
        assertThat(error.getMessage(), Matchers.containsString(option.getKey()));
      }
    }
  }

  @Test
  public void testAppendAndMergeOnReadRetainSharedOptions() {
    for (String mode : asList("append", "merge-on-read")) {
      assertNotNull(
          new IcebergWriteSchemaTransformProvider()
              .from(
                  Configuration.builder()
                      .setTable("default.table")
                      .setMode(mode)
                      .setPartitionFields(asList("id"))
                      .setSortFields(asList("id desc"))
                      .setTableProperties(ImmutableMap.of("format-version", "2"))
                      .setTriggeringFrequencySeconds(60)
                      .build()));
    }
  }

  @Test
  public void testOverwriteAcceptsJsonTableIdentifiers() {
    Map<String, TableIdentifier> identifiers =
        ImmutableMap.of(
            "{\"namespace\":[\"default\"],\"name\":\"table\"}",
            TableIdentifier.of("default", "table"),
            " \n{ \n\"namespace\": [\"db.with.dots\"], \"name\": \"table.with.dots\"} \r\t",
            TableIdentifier.of("db.with.dots", "table.with.dots"));
    Schema schema = Schema.builder().addInt64Field("id").build();
    Row row = Row.withSchema(schema).addValues(1L).build();
    for (Map.Entry<String, TableIdentifier> table : identifiers.entrySet()) {
      Pipeline pipeline = Pipeline.create();
      PCollectionRowTuple.of(INPUT_TAG, pipeline.apply(Create.of(row).withRowSchema(schema)))
          .apply(
              new IcebergWriteSchemaTransformProvider()
                  .from(
                      Configuration.builder()
                          .setTable(table.getKey())
                          .setMode("overwrite-by-filter")
                          .setOverwriteFilter("id = 1")
                          .setDistributionMode(distributionMode.name())
                          .build()));
      List<TableIdentifier> actual = new ArrayList<>();
      pipeline.traverseTopologically(
          new Pipeline.PipelineVisitor.Defaults() {
            @Override
            public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
              if (node.getTransform() instanceof IcebergIO.WriteRows) {
                actual.add(((IcebergIO.WriteRows) node.getTransform()).getTableIdentifier());
              }
              return CompositeBehavior.ENTER_TRANSFORM;
            }
          });
      assertEquals(Collections.singletonList(table.getValue()), actual);
    }
  }

  @Test
  public void testOverwriteRejectsTrailingJsonContent() {
    for (String suffix : asList(" trailing", "_{col}", " {}", " true")) {
      UncheckedIOException error =
          assertThrows(
              UncheckedIOException.class,
              () ->
                  new IcebergWriteSchemaTransformProvider()
                      .from(
                          Configuration.builder()
                              .setTable("{\"namespace\":[\"default\"],\"name\":\"table\"}" + suffix)
                              .setMode("overwrite-by-filter")
                              .setOverwriteFilter("id = 1")
                              .build()));
      assertThat(error.getCause(), Matchers.instanceOf(JsonProcessingException.class));
    }
  }

  @Test
  public void testOverwriteReportsTruncatedJsonParseFailure() {
    UncheckedIOException error =
        assertThrows(
            UncheckedIOException.class,
            () ->
                new IcebergWriteSchemaTransformProvider()
                    .from(
                        Configuration.builder()
                            .setTable("{\"namespace\":[\"default\"],\"name\":\"table\"")
                            .setMode("overwrite-by-filter")
                            .setOverwriteFilter("id = 1")
                            .build()));
    assertThat(error.getCause(), Matchers.instanceOf(JsonParseException.class));
    assertThat(error.getCause().getMessage(), Matchers.containsString("end-of-input"));
  }

  @Test
  public void testOverwriteRejectsNonpositiveValidationSnapshots() {
    for (long snapshot : asList(Long.MIN_VALUE, -1L, 0L)) {
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new IcebergWriteSchemaTransformProvider()
                      .from(
                          Configuration.builder()
                              .setTable("default.table")
                              .setMode("overwrite-by-filter")
                              .setOverwriteFilter("id = 1")
                              .setValidateFromSnapshotId(snapshot)
                              .build()));
      assertThat(error.getMessage(), Matchers.containsString("validate_from_snapshot_id"));
    }
  }

  @Test
  public void testOverwriteRejectsStreamingWriterOptions() {
    for (int value : asList(-1, 0, 1024)) {
      IllegalArgumentException triggeringError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new IcebergWriteSchemaTransformProvider()
                      .from(
                          Configuration.builder()
                              .setTable("default.table")
                              .setMode("overwrite-by-filter")
                              .setOverwriteFilter("id = 1")
                              .setTriggeringFrequencySeconds(value)
                              .build()));
      assertThat(
          triggeringError.getMessage(), Matchers.containsString("triggering_frequency_seconds"));
      IllegalArgumentException directWriteError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new IcebergWriteSchemaTransformProvider()
                      .from(
                          Configuration.builder()
                              .setTable("default.table")
                              .setMode("overwrite-by-filter")
                              .setOverwriteFilter("id = 1")
                              .setDirectWriteByteLimit(value)
                              .build()));
      assertThat(directWriteError.getMessage(), Matchers.containsString("direct_write_byte_limit"));
      IllegalArgumentException refreshError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new IcebergWriteSchemaTransformProvider()
                      .from(
                          Configuration.builder()
                              .setTable("default.table")
                              .setMode("overwrite-by-filter")
                              .setOverwriteFilter("id = 1")
                              .setUseSideInputTableCache(true)
                              .setTableCacheRefreshIntervalSeconds(value)
                              .build()));
      assertThat(
          refreshError.getMessage(),
          Matchers.containsString("table_cache_refresh_interval_seconds"));
    }
  }

  @Test
  public void testWriteModesRejectConflictingProjections() {
    Schema schema = Schema.builder().addInt64Field("id").addStringField("extra").build();
    Row row = Row.withSchema(schema).addValues(1L, "discard").build();
    for (String mode : asList("append", "overwrite-by-filter")) {
      for (Configuration.Builder projection :
          asList(
              Configuration.builder().setDrop(asList("extra")).setKeep(asList("id")),
              Configuration.builder().setDrop(asList("extra")).setOnly("extra"),
              Configuration.builder().setKeep(asList("id")).setOnly("extra"))) {
        Configuration.Builder config = projection.setTable("default.table").setMode(mode);
        if ("overwrite-by-filter".equals(mode)) {
          config.setOverwriteFilter("id = 1");
        }
        PCollectionRowTuple input =
            PCollectionRowTuple.of(
                INPUT_TAG, Pipeline.create().apply(Create.of(row).withRowSchema(schema)));
        IllegalStateException error =
            assertThrows(
                IllegalStateException.class,
                () -> input.apply(new IcebergWriteSchemaTransformProvider().from(config.build())));
        assertThat(
            error.getMessage(), Matchers.containsString("only one of 'keep', 'drop', or 'only'"));
      }
    }
  }

  @Test
  public void testOverwriteUsingManagedTransform() throws Exception {
    writeOverwriteUsingManagedTransform(null);
  }

  @Test
  public void testOverwriteWithDrop() throws Exception {
    writeOverwriteUsingManagedTransform("drop");
  }

  @Test
  public void testOverwriteWithKeep() throws Exception {
    writeOverwriteUsingManagedTransform("keep");
  }

  @Test
  public void testOverwriteWithOnly() throws Exception {
    writeOverwriteUsingManagedTransform("only");
  }

  @Test
  public void testOverwriteWithoutBaselineUsingManagedTransform() throws Exception {
    writeOverwriteUsingManagedTransform(null, false);
  }

  @Test
  public void testMissingOverwriteFilterFieldsMatchesCaseAndNestedPaths() {
    Schema schema =
        Schema.builder()
            .addInt64Field("Id")
            .addRowField(
                "Metadata",
                Schema.builder()
                    .addRowField("Details", Schema.builder().addStringField("Source").build())
                    .build())
            .build();
    String filter = "id IN (1, 2) AND metadata.details.source = 'replacement'";
    assertThat(
        IcebergWriteSchemaTransformProvider.missingOverwriteFilterFields(schema, filter),
        Matchers.empty());

    for (Schema projected :
        asList(
            Schema.builder()
                .addInt64Field("Id")
                .addRowField(
                    "Metadata",
                    Schema.builder()
                        .addRowField("Details", Schema.builder().addStringField("Other").build())
                        .build())
                .build(),
            Schema.builder().addInt64Field("Id").addStringField("Metadata").build())) {
      assertThat(
          IcebergWriteSchemaTransformProvider.missingOverwriteFilterFields(projected, filter),
          Matchers.contains("METADATA.DETAILS.SOURCE"));
    }
  }

  @Test
  public void testMissingOverwriteFilterFieldsMatchesLiteralDottedNames() {
    Schema schema =
        Schema.builder()
            .addInt64Field("Id")
            .addStringField("Metadata.Source")
            .addStringField("Metadata")
            .addRowField(
                "Record",
                Schema.builder().addStringField("Inner.Value").addStringField("Inner").build())
            .build();
    String filter =
        "\"metadata.source\" = 'replacement' AND id > 0"
            + " AND \"Record\".\"inner.value\" IN ('a', 'b')";
    assertThat(
        IcebergWriteSchemaTransformProvider.missingOverwriteFilterFields(schema, filter),
        Matchers.empty());
    assertThat(
        IcebergWriteSchemaTransformProvider.missingOverwriteFilterFields(
            Schema.builder().addInt64Field("Id").build(), filter),
        Matchers.contains("metadata.source", "Record.inner.value"));
  }

  @Test
  public void testMissingOverwriteFilterFieldsMatchesCollectionPaths() {
    Schema elementSchema = Schema.builder().addInt64Field("Id").build();
    Schema schema =
        Schema.builder()
            .addArrayField("Items", Schema.FieldType.row(elementSchema))
            .addIterableField("Events", Schema.FieldType.row(elementSchema))
            .addMapField("ByKey", Schema.FieldType.STRING, Schema.FieldType.row(elementSchema))
            .build();
    String filter =
        "\"Items\".\"element\".\"Id\" = 1 AND items.id = 1"
            + " AND \"Events\".\"element\".\"Id\" = 1 AND events.id = 1"
            + " AND \"ByKey\".\"key\" = 'k' AND \"ByKey\".\"value\".\"Id\" = 1 AND bykey.id = 1";
    assertThat(
        IcebergWriteSchemaTransformProvider.missingOverwriteFilterFields(schema, filter),
        Matchers.empty());
    assertThat(
        IcebergWriteSchemaTransformProvider.missingOverwriteFilterFields(
            schema,
            "items.missing = 1 AND bykey.\"VALUE\".missing = 1"
                + " AND events.\"ELEMENT\".missing = 1"),
        Matchers.contains("BYKEY.VALUE.MISSING", "EVENTS.ELEMENT.MISSING", "ITEMS.MISSING"));
  }

  @Test
  public void testOverwriteRejectsProjectionsRemovingFilterColumn() throws Exception {
    for (String projection : asList("drop", "keep", "only")) {
      writeOverwriteWithMissingFilterColumn(projection, false);
    }
  }

  @Test
  public void testOverwriteWithEmptyProjectionsRemovingFilterColumn() throws Exception {
    for (String projection : asList("drop", "keep", "only")) {
      writeOverwriteWithMissingFilterColumn(projection, true);
    }
  }

  private void writeOverwriteWithMissingFilterColumn(String projection, boolean empty)
      throws Exception {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);
    Table table = warehouse.createTable(TableIdentifier.parse(identifier), TestFixtures.SCHEMA);
    table
        .newAppend()
        .appendFile(
            warehouse.writeRecords(
                projection + "-original.parquet", table.schema(), TestFixtures.FILE1SNAPSHOT1))
        .commit();
    long baseSnapshot = table.currentSnapshot().snapshotId();
    Map<String, Object> config = new HashMap<>();
    config.put("table", identifier);
    config.put(
        "catalog_properties", ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location));
    config.put("mode", "overwrite-by-filter");
    config.put("overwrite_filter", "id < 3");
    config.put("validate_from_snapshot_id", baseSnapshot);
    config.put("distribution_mode", distributionMode.name());

    Row input;
    if ("only".equals(projection)) {
      Schema dataSchema = Schema.builder().addNullableStringField("data").build();
      Row record = Row.withSchema(dataSchema).addValues("replacement").build();
      Schema inputSchema =
          Schema.builder().addInt64Field("id").addRowField("record", dataSchema).build();
      input = Row.withSchema(inputSchema).addValues(0L, record).build();
      config.put("only", "record");
    } else {
      Schema inputSchema = IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA);
      input = Row.withSchema(inputSchema).addValues(0L, "replacement").build();
      config.put(projection, "drop".equals(projection) ? asList("id") : asList("data"));
    }
    Pipeline pipeline = Pipeline.create();
    PCollection<Row> snapshots =
        pipeline
            .apply(
                Create.of(empty ? Collections.<Row>emptyList() : Collections.singletonList(input))
                    .withRowSchema(input.getSchema()))
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);

    if (empty) {
      PAssert.that(snapshots)
          .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "delete"));
      pipeline.run().waitUntilFinish();

      table.refresh();
      assertEquals(projection, baseSnapshot, table.currentSnapshot().parentId().longValue());
      assertEquals(projection, "delete", table.currentSnapshot().operation());
      assertThat(
          projection, ImmutableList.copyOf(IcebergGenerics.read(table).build()), Matchers.empty());
    } else {
      RuntimeException failure =
          assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
      Throwable cause = Throwables.getRootCause(failure);
      assertThat(projection, cause, Matchers.instanceOf(IllegalArgumentException.class));
      assertEquals(
          projection,
          "Projected replacement rows are missing columns referenced by overwrite_filter: [ID]",
          cause.getMessage());

      table.refresh();
      assertEquals(projection, baseSnapshot, table.currentSnapshot().snapshotId());
      assertThat(
          projection,
          ImmutableList.copyOf(IcebergGenerics.read(table).build()),
          Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
    }
  }

  private void writeOverwriteUsingManagedTransform(@Nullable String projection) throws Exception {
    writeOverwriteUsingManagedTransform(projection, true);
  }

  private void writeOverwriteUsingManagedTransform(@Nullable String projection, boolean validate)
      throws Exception {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);
    Table table = warehouse.createTable(TableIdentifier.parse(identifier), TestFixtures.SCHEMA);
    table
        .newAppend()
        .appendFile(
            warehouse.writeRecords("replace.parquet", table.schema(), TestFixtures.FILE1SNAPSHOT1))
        .appendFile(
            warehouse.writeRecords("retain.parquet", table.schema(), TestFixtures.FILE1SNAPSHOT2))
        .commit();
    long baseSnapshot = table.currentSnapshot().snapshotId();
    Map<String, Object> config = new HashMap<>();
    config.put("table", identifier);
    config.put(
        "catalog_properties", ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location));
    config.put("mode", "overwrite-by-filter");
    config.put("overwrite_filter", "id < 3");
    if (validate) {
      config.put("validate_from_snapshot_id", baseSnapshot);
    }
    config.put("distribution_mode", distributionMode.name());
    config.put("use_side_input_table_cache", true);
    config.put("maximum_table_cache_size", 10);
    config.put("write_properties", ImmutableMap.of("write.parquet.compression-codec", "gzip"));
    Schema dataSchema = IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA);
    Row replacement = Row.withSchema(dataSchema).addValues(0L, "replacement").build();
    Row input = replacement;
    if ("only".equals(projection)) {
      Schema inputSchema =
          Schema.builder().addRowField("record", dataSchema).addStringField("extra").build();
      input = Row.withSchema(inputSchema).addValues(replacement, "discard").build();
      config.put("only", "record");
    } else if (projection != null) {
      Schema inputSchema =
          Schema.builder().addFields(dataSchema.getFields()).addStringField("extra").build();
      input = Row.withSchema(inputSchema).addValues(0L, "replacement", "discard").build();
      config.put(projection, "drop".equals(projection) ? asList("extra") : asList("id", "data"));
    }
    PCollection<Row> snapshots =
        testPipeline
            .apply(Create.of(input).withRowSchema(input.getSchema()))
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);
    int[] fieldFilters = {0};
    testPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
            if (node.getFullName().endsWith("/Filter overwrite fields")) {
              fieldFilters[0]++;
            }
            return CompositeBehavior.ENTER_TRANSFORM;
          }
        });
    assertEquals(projection == null ? 0 : 1, fieldFilters[0]);
    PAssert.that(snapshots)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "overwrite"));
    testPipeline.run().waitUntilFinish();

    table.refresh();
    List<Record> expected = new ArrayList<>(TestFixtures.FILE1SNAPSHOT2);
    expected.add(IcebergUtils.beamRowToIcebergRecord(table.schema(), replacement));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(table).build()),
        Matchers.containsInAnyOrder(expected.toArray()));
    assertEquals(baseSnapshot, table.currentSnapshot().parentId().longValue());
  }

  @Test
  public void testSimpleAppend() {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);

    Map<String, String> properties = new HashMap<>();
    properties.put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP);
    properties.put("warehouse", warehouse.location);

    Configuration config =
        Configuration.builder()
            .setTable(identifier)
            .setCatalogName("name")
            .setCatalogProperties(properties)
            .setDistributionMode(distributionMode.name())
            .build();

    PCollectionRowTuple input =
        PCollectionRowTuple.of(
            INPUT_TAG,
            testPipeline
                .apply(
                    "Records To Add", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT1)))
                .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA)));

    PCollection<Row> result =
        input
            .apply("Append To Table", new IcebergWriteSchemaTransformProvider().from(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));

    testPipeline.run().waitUntilFinish();

    TableIdentifier tableId = TableIdentifier.parse(identifier);
    Table table = warehouse.loadTable(tableId);

    List<Record> writtenRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());

    assertThat(writtenRecords, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testSimpleAppendWithSideInputCache() {
    String identifier =
        "default.table_side_input_" + Long.toString(UUID.randomUUID().hashCode(), 16);

    Map<String, String> properties = new HashMap<>();
    properties.put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP);
    properties.put("warehouse", warehouse.location);

    Configuration config =
        Configuration.builder()
            .setTable(identifier)
            .setCatalogName("name")
            .setCatalogProperties(properties)
            .setDistributionMode(distributionMode.name())
            .setUseSideInputTableCache(true)
            .setTableCacheRefreshIntervalSeconds(60)
            .setTableCachePollingBuckets(1)
            .build();

    PCollectionRowTuple input =
        PCollectionRowTuple.of(
            INPUT_TAG,
            testPipeline
                .apply(
                    "Records To Add", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT1)))
                .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA)));

    PCollection<Row> result =
        input
            .apply(
                "Append To Table With Cache",
                new IcebergWriteSchemaTransformProvider().from(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));

    testPipeline.run().waitUntilFinish();

    TableIdentifier tableId = TableIdentifier.parse(identifier);
    Table table = warehouse.loadTable(tableId);

    List<Record> writtenRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());

    assertThat(writtenRecords, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testWriteUsingManagedTransform() {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);

    String yamlConfig =
        String.format(
            "table: %s\n"
                + "catalog_name: test-name\n"
                + "distribution_mode: %s\n"
                + "catalog_properties: \n"
                + "  type: %s\n"
                + "  warehouse: %s",
            identifier,
            distributionMode.name(),
            CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
            warehouse.location);
    Map<String, Object> configMap = new Yaml().load(yamlConfig);

    PCollection<Row> inputRows =
        testPipeline
            .apply("Records To Add", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT1)))
            .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA));
    PCollection<Row> result =
        inputRows.apply(Managed.write(Managed.ICEBERG).withConfig(configMap)).get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));

    testPipeline.run().waitUntilFinish();

    Table table = warehouse.loadTable(TableIdentifier.parse(identifier));
    List<Record> writtenRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());
    assertThat(writtenRecords, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testWriteUsingManagedTransformWithSideInputCache() {
    String identifier =
        "default.table_managed_cache_" + Long.toString(UUID.randomUUID().hashCode(), 16);

    String yamlConfig =
        String.format(
            "table: %s\n"
                + "catalog_name: test-name\n"
                + "distribution_mode: %s\n"
                + "use_side_input_table_cache: true\n"
                + "table_cache_refresh_interval_seconds: 60\n"
                + "maximum_table_cache_size: 50\n"
                + "table_cache_polling_buckets: 1\n"
                + "catalog_properties: \n"
                + "  type: %s\n"
                + "  warehouse: %s",
            identifier,
            distributionMode.name(),
            CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
            warehouse.location);
    Map<String, Object> configMap = new Yaml().load(yamlConfig);

    PCollection<Row> inputRows =
        testPipeline
            .apply("Records To Add", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT1)))
            .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA));

    Managed.ManagedTransform writeTransform = Managed.write(Managed.ICEBERG).withConfig(configMap);
    PCollectionRowTuple output = PCollectionRowTuple.of(INPUT_TAG, inputRows).apply(writeTransform);

    PAssert.that(output.get(SNAPSHOTS_TAG))
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));

    testPipeline.run().waitUntilFinish();

    Table table = warehouse.loadTable(TableIdentifier.parse(identifier));
    List<Record> writtenRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());

    assertThat(writtenRecords, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testSideInputCacheSubOptionsRequireExplicitEnablement() {
    IcebergWriteSchemaTransformProvider provider = new IcebergWriteSchemaTransformProvider();
    Pipeline p = Pipeline.create();
    PCollectionRowTuple dummyInput =
        PCollectionRowTuple.of(
            INPUT_TAG,
            p.apply("DummyInput", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT1)))
                .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA)));

    String expectedMessage =
        "Cannot specify side-input cache sub-options (table_cache_refresh_interval_seconds, "
            + "maximum_table_cache_size, table_cache_polling_buckets) without explicitly setting "
            + "use_side_input_table_cache to true.";

    // Setting sub-options when use_side_input_table_cache is not set (null) must throw
    // IllegalArgumentException
    Configuration configWithMaxCacheSizeOnly =
        Configuration.builder()
            .setTable("default.table_max_cache")
            .setCatalogName("name")
            .setCatalogProperties(Collections.singletonMap("type", "hadoop"))
            .setMaximumTableCacheSize(50)
            .build();
    assertEquals(
        expectedMessage,
        assertThrows(
                IllegalArgumentException.class,
                () -> dummyInput.apply(provider.from(configWithMaxCacheSizeOnly)))
            .getMessage());

    Configuration configWithRefreshIntervalOnly =
        Configuration.builder()
            .setTable("default.table_refresh")
            .setCatalogName("name")
            .setCatalogProperties(Collections.singletonMap("type", "hadoop"))
            .setTableCacheRefreshIntervalSeconds(60)
            .build();
    assertEquals(
        expectedMessage,
        assertThrows(
                IllegalArgumentException.class,
                () -> dummyInput.apply(provider.from(configWithRefreshIntervalOnly)))
            .getMessage());

    Configuration configWithPollingBucketsOnly =
        Configuration.builder()
            .setTable("default.table_buckets")
            .setCatalogName("name")
            .setCatalogProperties(Collections.singletonMap("type", "hadoop"))
            .setTableCachePollingBuckets(2)
            .build();
    assertEquals(
        expectedMessage,
        assertThrows(
                IllegalArgumentException.class,
                () -> dummyInput.apply(provider.from(configWithPollingBucketsOnly)))
            .getMessage());

    // Setting use_side_input_table_cache to false while setting sub-options must throw
    // IllegalArgumentException
    Configuration invalidConfigWithFalse =
        Configuration.builder()
            .setTable("default.table_invalid")
            .setCatalogName("name")
            .setCatalogProperties(Collections.singletonMap("type", "hadoop"))
            .setUseSideInputTableCache(false)
            .setMaximumTableCacheSize(50)
            .build();
    assertEquals(
        expectedMessage,
        assertThrows(
                IllegalArgumentException.class,
                () -> dummyInput.apply(provider.from(invalidConfigWithFalse)))
            .getMessage());

    // Explicitly setting use_side_input_table_cache to true with sub-options succeeds
    Configuration validConfig =
        Configuration.builder()
            .setTable("default.table_valid")
            .setCatalogName("name")
            .setCatalogProperties(Collections.singletonMap("type", "hadoop"))
            .setUseSideInputTableCache(true)
            .setMaximumTableCacheSize(50)
            .setTableCacheRefreshIntervalSeconds(60)
            .setTableCachePollingBuckets(2)
            .build();
    assertNotNull(dummyInput.apply(provider.from(validConfig)));
  }

  /**
   * @param operation if null, just perform a normal dynamic destination write test; otherwise,
   *     performs a simple filter on the record before writing. Valid options are "keep", "drop",
   *     and "only"
   */
  private void writeToDynamicDestinationsAndFilter(@Nullable String operation, boolean streaming) {
    String salt = Long.toString(UUID.randomUUID().hashCode(), 16);

    Schema nestedSchema =
        Schema.builder().addNullableStringField("str").addInt64Field("long").build();
    Schema beamSchema =
        Schema.builder()
            .addNullableInt32Field("id")
            .addStringField("name")
            .addFloatField("cost")
            .addRowField("nested", nestedSchema)
            .build();

    String destinationTemplate = "default.table_{id}_{name}_";
    // for streaming, test substitution works for windowing
    if (streaming) {
      destinationTemplate += "{$DD}_";
    }
    destinationTemplate += salt;

    Map<String, Object> writeConfig =
        new HashMap<>(
            ImmutableMap.<String, Object>builder()
                .put("table", destinationTemplate)
                .put("catalog_name", "test-name")
                .put("distribution_mode", distributionMode.name())
                .put(
                    "catalog_properties",
                    ImmutableMap.<String, String>builder()
                        .put("type", "hadoop")
                        .put("warehouse", warehouse.location)
                        .build())
                .build());

    if (streaming) {
      writeConfig.put("triggering_frequency_seconds", 100);
    }

    // (drop) we drop these fields from our iceberg table, so we drop them from our input rows
    // (keep) we want to include only these fields in our iceberg table, so we keep them and drop
    // everything else
    // (only) we unnest and write this single record field.
    List<String> filteredFields = Arrays.asList("nested", "id");
    RowFilter filter = new RowFilter(beamSchema);
    if (operation != null) {
      switch (operation) {
        case "drop":
          filter = filter.drop(filteredFields);
          writeConfig.put(operation, filteredFields);
          break;
        case "keep":
          filter = filter.keep(filteredFields);
          writeConfig.put(operation, filteredFields);
          break;
        case "only":
          filter = filter.only(filteredFields.get(0));
          writeConfig.put(operation, filteredFields.get(0));
          break;
        default:
          throw new UnsupportedOperationException("Unknown operation: " + operation);
      }
    }

    List<Row> rows =
        Arrays.asList(
            Row.withSchema(beamSchema)
                .addValues(0, "a", 1.23f, Row.withSchema(nestedSchema).addValues("x", 1L).build())
                .build(),
            Row.withSchema(beamSchema)
                .addValues(1, "b", 4.56f, Row.withSchema(nestedSchema).addValues("y", 2L).build())
                .build(),
            Row.withSchema(beamSchema)
                .addValues(2, "c", 7.89f, Row.withSchema(nestedSchema).addValues("z", 3L).build())
                .build());

    // use interpolator to fetch destinations identifiers. create iceberg tables beforehand
    RowStringInterpolator interpolator = new RowStringInterpolator(destinationTemplate, beamSchema);
    Instant first = new Instant(0);
    Instant second = first.plus(Duration.standardDays(1));
    Instant third = second.plus(Duration.standardDays(1));
    String identifier0 =
        interpolator.interpolate(
            ValueInSingleWindow.of(rows.get(0), first, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING));
    String identifier1 =
        interpolator.interpolate(
            ValueInSingleWindow.of(rows.get(1), second, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING));
    String identifier2 =
        interpolator.interpolate(
            ValueInSingleWindow.of(rows.get(2), third, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING));

    org.apache.iceberg.Schema icebergSchema =
        IcebergUtils.beamSchemaToIcebergSchema(filter.outputSchema());

    TestStream<Row> stream =
        TestStream.create(beamSchema)
            .advanceWatermarkTo(first)
            .addElements(rows.get(0))
            .advanceProcessingTime(Duration.standardDays(1))
            .advanceWatermarkTo(second)
            .addElements(rows.get(1))
            .advanceProcessingTime(Duration.standardDays(1))
            .advanceWatermarkTo(third)
            .addElements(rows.get(2))
            .advanceProcessingTime(Duration.standardDays(1))
            .advanceWatermarkToInfinity();

    PCollection<Row> inputRows;
    if (streaming) {
      inputRows =
          testPipeline
              .apply(stream)
              .apply(
                  Window.<Row>into(FixedWindows.of(Duration.standardMinutes(5)))
                      .accumulatingFiredPanes());
    } else {
      inputRows = testPipeline.apply(Create.of(rows).withRowSchema(beamSchema));
    }

    PCollection<Row> result =
        inputRows
            .apply("Write records", Managed.write(Managed.ICEBERG).withConfig(writeConfig))
            .getSinglePCollection();

    PAssert.that(result)
        .satisfies(
            new VerifyOutputs(Arrays.asList(identifier0, identifier1, identifier2), "append"));

    testPipeline.run().waitUntilFinish();

    Table table0 = warehouse.loadTable(TableIdentifier.parse(identifier0));
    Table table1 = warehouse.loadTable(TableIdentifier.parse(identifier1));
    Table table2 = warehouse.loadTable(TableIdentifier.parse(identifier2));
    List<Record> table0Records = ImmutableList.copyOf(IcebergGenerics.read(table0).build());
    List<Record> table1Records = ImmutableList.copyOf(IcebergGenerics.read(table1).build());
    List<Record> table2Records = ImmutableList.copyOf(IcebergGenerics.read(table2).build());

    assertThat(
        table0Records,
        Matchers.contains(
            IcebergUtils.beamRowToIcebergRecord(icebergSchema, filter.filter(rows.get(0)))));
    assertThat(
        table1Records,
        Matchers.contains(
            IcebergUtils.beamRowToIcebergRecord(icebergSchema, filter.filter(rows.get(1)))));
    assertThat(
        table2Records,
        Matchers.contains(
            IcebergUtils.beamRowToIcebergRecord(icebergSchema, filter.filter(rows.get(2)))));
  }

  @Test
  public void testWriteToDynamicDestinations() {
    writeToDynamicDestinationsAndFilter(null, false);
  }

  @Test
  public void testWriteToDynamicDestinationsAndDropFields() {
    writeToDynamicDestinationsAndFilter("drop", false);
  }

  @Test
  public void testWriteToDynamicDestinationsAndKeepFields() {
    writeToDynamicDestinationsAndFilter("keep", false);
  }

  @Test
  public void testWriteToDynamicDestinationsAndWriteOnlyRecord() {
    writeToDynamicDestinationsAndFilter("only", false);
  }

  @Test
  public void testStreamToDynamicDestinationsAndKeepFields() {
    writeToDynamicDestinationsAndFilter("keep", true);
  }

  private static class VerifyOutputs implements SerializableFunction<Iterable<Row>, Void> {
    private final List<String> tableIds;
    private final String operation;

    public VerifyOutputs(List<String> identifier, String operation) {
      this.tableIds = identifier;
      this.operation = operation;
    }

    @Override
    public Void apply(Iterable<Row> input) {
      Row row = input.iterator().next();

      assertThat(tableIds, Matchers.hasItem(row.getString("table")));
      assertNull(row.getValue("table_identifier_string"));
      assertEquals(operation, row.getString("operation"));
      return null;
    }
  }

  @Test
  public void testWritePartitionedDataWithAutosharding() {
    assumeTrue(distributionMode.equals(DistributionMode.HASH));
    writePartitionedData(true);
  }

  @Test
  public void testWritePartitionedData() {
    writePartitionedData(false);
  }

  public void writePartitionedData(boolean autosharding) {
    Schema schema =
        Schema.builder()
            .addStringField("str")
            .addInt32Field("int")
            .addLogicalTypeField("y_date", SqlTypes.DATE)
            .addLogicalTypeField("y_datetime", SqlTypes.DATETIME)
            .addDateTimeField("y_datetime_tz")
            .addLogicalTypeField("m_date", SqlTypes.DATE)
            .addLogicalTypeField("m_datetime", SqlTypes.DATETIME)
            .addDateTimeField("m_datetime_tz")
            .addLogicalTypeField("d_date", SqlTypes.DATE)
            .addLogicalTypeField("d_datetime", SqlTypes.DATETIME)
            .addDateTimeField("d_datetime_tz")
            .addLogicalTypeField("h_datetime", SqlTypes.DATETIME)
            .addDateTimeField("h_datetime_tz")
            .build();
    org.apache.iceberg.Schema icebergSchema = IcebergUtils.beamSchemaToIcebergSchema(schema);
    PartitionSpec spec =
        PartitionSpec.builderFor(icebergSchema)
            .identity("str")
            .bucket("int", 5)
            .year("y_date")
            .year("y_datetime")
            .year("y_datetime_tz")
            .month("m_date")
            .month("m_datetime")
            .month("m_datetime_tz")
            .day("d_date")
            .day("d_datetime")
            .day("d_datetime_tz")
            .hour("h_datetime")
            .hour("h_datetime_tz")
            .build();
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);

    warehouse.createTable(TableIdentifier.parse(identifier), icebergSchema, spec);
    Map<String, Object> config =
        ImmutableMap.of(
            "table",
            identifier,
            "catalog_properties",
            ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location),
            "distribution_mode",
            distributionMode.name(),
            "autosharding",
            autosharding);

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      long millis = i * 100_00_000_000L;
      LocalDate localDate = dateFromDays(i * 100);
      LocalDateTime localDateTime = timestampFromMicros(millis * 1000);
      DateTime dateTime = new DateTime(millis).withZone(DateTimeZone.forOffsetHoursMinutes(3, 25));
      Row row =
          Row.withSchema(schema)
              .addValues(
                  "str_" + i,
                  i,
                  localDate,
                  localDateTime,
                  dateTime,
                  localDate,
                  localDateTime,
                  dateTime,
                  localDate,
                  localDateTime,
                  dateTime,
                  localDateTime,
                  dateTime)
              .build();
      rows.add(row);
    }

    PCollection<Row> result =
        testPipeline
            .apply("Records To Add", Create.of(rows))
            .setRowSchema(schema)
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));
    testPipeline.run().waitUntilFinish();

    // This table has timestamptz columns written as joda DateTime. Pin an older update
    // compatibility version so the read keeps the legacy DATETIME mapping and matches the written
    // rows
    PipelineOptions readOptions = TestPipeline.testingPipelineOptions();
    readOptions.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.75.0");
    Pipeline p = Pipeline.create(readOptions);
    PCollection<Row> readRows =
        p.apply(Managed.read(Managed.ICEBERG).withConfig(config)).getSinglePCollection();
    PAssert.that(readRows).containsInAnyOrder(rows);
    p.run();
  }

  @Test
  public void testWriteCreateTableWithPartitionSpec() {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);
    Schema schema =
        Schema.builder()
            .addStringField("i_str")
            .addStringField("t_str")
            .addInt32Field("b_int")
            .addNullableStringField("n_str")
            .addLogicalTypeField("y_datetime", SqlTypes.DATETIME)
            .addLogicalTypeField("m_date", SqlTypes.DATE)
            .addLogicalTypeField("d_date", SqlTypes.DATE)
            .addDateTimeField("h_datetimetz")
            .build();

    Map<String, Object> config =
        ImmutableMap.of(
            "table",
            identifier,
            "catalog_properties",
            ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location),
            "partition_fields",
            Arrays.asList(
                "i_str",
                "truncate(t_str, 5)",
                "bucket(b_int, 3)",
                "void(n_str)",
                "year(y_datetime)",
                "month(m_date)",
                "day(d_date)",
                "hour(h_datetimetz)"),
            "distribution_mode",
            distributionMode.name());

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      long millis = i * 10_000_000_000L;
      Row row =
          Row.withSchema(schema)
              .addValues(
                  "identity_" + i,
                  i + "_truncate",
                  i,
                  "always_null?",
                  timestampFromMicros(millis * 1000),
                  dateFromDays(i * 100),
                  dateFromDays(i * 100),
                  new DateTime(millis).withZone(DateTimeZone.forOffsetHoursMinutes(3, 25)))
              .build();
      rows.add(row);
    }

    PCollection<Row> result =
        testPipeline
            .apply("Records To Add", Create.of(rows))
            .setRowSchema(schema)
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));
    testPipeline.run().waitUntilFinish();

    PipelineOptions readOptions = TestPipeline.testingPipelineOptions();
    readOptions.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.75.0");
    Pipeline p = Pipeline.create(readOptions);
    PCollection<Row> readRows =
        p.apply(Managed.read(Managed.ICEBERG).withConfig(config)).getSinglePCollection();
    PAssert.that(readRows).containsInAnyOrder(rows);
    p.run().waitUntilFinish();

    org.apache.iceberg.Schema icebergSchema = IcebergUtils.beamSchemaToIcebergSchema(schema);
    PartitionSpec expectedSpec =
        PartitionSpec.builderFor(icebergSchema)
            .identity("i_str")
            .truncate("t_str", 5)
            .bucket("b_int", 3)
            .alwaysNull("n_str")
            .year("y_datetime")
            .month("m_date")
            .day("d_date")
            .hour("h_datetimetz")
            .build();
    Table table = warehouse.loadTable(TableIdentifier.parse(identifier));
    assertEquals(expectedSpec, table.spec());
  }

  @Test
  public void testWriteCreateTableWithTablePropertiesSpec() {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);
    Schema schema = Schema.builder().addStringField("str").addInt32Field("int").build();

    // Use real Iceberg table property keys
    Map<String, String> tableProperties =
        ImmutableMap.of(
            "write.format.default", "orc",
            "commit.retry.num-retries", "5",
            "read.split.target-size", "134217728");

    Map<String, Object> config =
        ImmutableMap.of(
            "table",
            identifier,
            "catalog_properties",
            ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location),
            "table_properties",
            tableProperties,
            "distribution_mode",
            distributionMode.name());

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      Row row = Row.withSchema(schema).addValues("str_" + i, i).build();
      rows.add(row);
    }

    PCollection<Row> result =
        testPipeline
            .apply("Records To Add", Create.of(rows))
            .setRowSchema(schema)
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));
    testPipeline.run().waitUntilFinish();

    // Read back and check records are correct
    Pipeline p = Pipeline.create(TestPipeline.testingPipelineOptions());
    PCollection<Row> readRows =
        p.apply(Managed.read(Managed.ICEBERG).withConfig(config)).getSinglePCollection();
    PAssert.that(readRows).containsInAnyOrder(rows);
    p.run().waitUntilFinish();

    Table table = warehouse.loadTable(TableIdentifier.parse(identifier));
    // Assert that the table properties are set on the Iceberg table
    assertEquals("orc", table.properties().get("write.format.default"));
    assertEquals("5", table.properties().get("commit.retry.num-retries"));
    assertEquals("134217728", table.properties().get("read.split.target-size"));
  }

  @Test
  public void testWriteCreateTableWithTableProperties() {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);
    Schema schema = Schema.builder().addStringField("str").addInt32Field("int").build();
    org.apache.iceberg.Schema icebergSchema = IcebergUtils.beamSchemaToIcebergSchema(schema);
    PartitionSpec spec = PartitionSpec.unpartitioned();
    Map<String, String> tableProperties =
        ImmutableMap.of(
            "write.format.default", "orc",
            "commit.retry.num-retries", "5",
            "read.split.target-size", "134217728");

    // Create the table with properties
    warehouse.createTable(TableIdentifier.parse(identifier), icebergSchema, spec, tableProperties);

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      Row row = Row.withSchema(schema).addValues("str_" + i, i).build();
      rows.add(row);
    }

    Map<String, Object> config =
        ImmutableMap.of(
            "table",
            identifier,
            "catalog_properties",
            ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location),
            "distribution_mode",
            distributionMode.name());

    PCollection<Row> result =
        testPipeline
            .apply("Records To Add", Create.of(rows))
            .setRowSchema(schema)
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));
    testPipeline.run().waitUntilFinish();

    // Read back and check records are correct
    Pipeline p = Pipeline.create(TestPipeline.testingPipelineOptions());
    PCollection<Row> readRows =
        p.apply(Managed.read(Managed.ICEBERG).withConfig(config)).getSinglePCollection();
    PAssert.that(readRows).containsInAnyOrder(rows);
    p.run().waitUntilFinish();

    Table table = warehouse.loadTable(TableIdentifier.parse(identifier));
    // Assert that the table properties are set on the Iceberg table
    assertEquals("orc", table.properties().get("write.format.default"));
    assertEquals("5", table.properties().get("commit.retry.num-retries"));
    assertEquals("134217728", table.properties().get("read.split.target-size"));
  }

  @Test
  public void testDynamicWriteCreateTableWithTableProperties() {
    String identifier = "default.table_" + Long.toString(UUID.randomUUID().hashCode(), 16);
    Schema schema = Schema.builder().addStringField("str").addInt32Field("int").build();

    String customDataPath = warehouse.location + "/custom_data_path";

    Map<String, Object> config =
        ImmutableMap.of(
            "table",
            identifier,
            "catalog_properties",
            ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location),
            "table_properties",
            ImmutableMap.of(
                "write.data.path",
                customDataPath,
                "write.parquet.bloom-filter-enabled.column.int",
                "true"),
            "sort_fields",
            Collections.singletonList("str desc"),
            "partition_fields",
            Collections.singletonList("int"));

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      Row row = Row.withSchema(schema).addValues("str_" + i, i).build();
      rows.add(row);
    }

    PCollection<Row> result =
        testPipeline
            .apply("Records To Add", Create.of(rows))
            .setRowSchema(schema)
            .apply(Managed.write(Managed.ICEBERG).withConfig(config))
            .get(SNAPSHOTS_TAG);

    PAssert.that(result)
        .satisfies(new VerifyOutputs(Collections.singletonList(identifier), "append"));
    testPipeline.run().waitUntilFinish();

    Table table = warehouse.loadTable(TableIdentifier.parse(identifier));

    PartitionSpec spec = table.spec();
    assertTrue(spec.isPartitioned());
    assertEquals(1, spec.fields().size());
    assertEquals("int", spec.fields().get(0).name());

    SortOrder sortOrder = table.sortOrder();
    assertTrue(sortOrder.isSorted());
    assertEquals(1, sortOrder.fields().size());
    assertEquals(SortDirection.DESC, sortOrder.fields().get(0).direction());

    assertEquals(customDataPath, table.properties().get("write.data.path"));
    assertEquals("true", table.properties().get("write.parquet.bloom-filter-enabled.column.int"));

    List<Record> writtenRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());
    assertEquals(10, writtenRecords.size());
  }
}
