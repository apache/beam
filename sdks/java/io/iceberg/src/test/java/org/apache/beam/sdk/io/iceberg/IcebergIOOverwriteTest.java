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

import static org.apache.beam.sdk.transforms.display.DisplayDataMatchers.hasDisplayItem;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.beam.runners.core.metrics.DistributionData;
import org.apache.beam.runners.core.metrics.MetricsContainerImpl;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.MetricsEnvironment;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.ExpectedLogs;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reify;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.junit.runners.Parameterized;

@RunWith(Enclosed.class)
public class IcebergIOOverwriteTest {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "category", Types.StringType.get()));
  private static final org.apache.beam.sdk.schemas.Schema ROW_SCHEMA =
      IcebergUtils.icebergSchemaToBeamSchema(SCHEMA);
  private static final TableIdentifier TABLE_ID =
      TableIdentifier.of("default", "replacement.with.dots");
  private static final String FILTER = "category IN ('a', 'b')";
  private static final IcebergCatalogConfig VALIDATION_CATALOG =
      IcebergCatalogConfig.builder().setCatalogName("overwrite-validation").build();

  @RunWith(Parameterized.class)
  public static class PipelineWrites {
    @Parameterized.Parameters(name = "distribution={0}, autosharding={1}, validate={2}")
    public static Iterable<Object[]> parameters() {
      return Arrays.asList(
          new Object[][] {
            {DistributionMode.NONE, false, true},
            {DistributionMode.HASH, false, true},
            {DistributionMode.HASH, true, true},
            {DistributionMode.NONE, false, false},
            {DistributionMode.HASH, false, false},
            {DistributionMode.HASH, true, false}
          });
    }

    @Parameterized.Parameter(0)
    public DistributionMode distributionMode;

    @Parameterized.Parameter(1)
    public boolean autosharding;

    @Parameterized.Parameter(2)
    public boolean validate;

    @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

    @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

    @Test
    public void replacesMultiplePartitionsInOneSnapshot() throws Exception {
      Table table = initialTable();
      long baseline = table.currentSnapshot().snapshotId();
      List<Row> replacement =
          Arrays.asList(
              Row.withSchema(ROW_SCHEMA).addValues(10L, "a").build(),
              Row.withSchema(ROW_SCHEMA).addValues(11L, "a").build(),
              Row.withSchema(ROW_SCHEMA).addValues(20L, "b").build());

      runReplacement(replacement, baseline);

      table.refresh();
      assertEquals(2, Iterables.size(table.snapshots()));
      assertEquals(Long.valueOf(baseline), table.currentSnapshot().parentId());
      assertEquals("overwrite", table.currentSnapshot().operation());
      assertTrue(Iterables.size(table.currentSnapshot().addedDataFiles(table.io())) >= 2);
      assertRows(table, record(10L, "a"), record(11L, "a"), record(20L, "b"), record(3L, "c"));
    }

    @Test
    public void overwriteWithExistingPositionAndEqualityDeletes() throws Exception {
      Table table =
          warehouse.createTable(
              TABLE_ID,
              SCHEMA,
              PartitionSpec.unpartitioned(),
              ImmutableMap.of("format-version", "2"));
      DataFile overwritten =
          warehouse.writeRecords(
              "overwritten.parquet",
              SCHEMA,
              ImmutableList.of(record(1L, "a"), record(2L, "a"), record(3L, "a")));
      DataFile retained =
          warehouse.writeRecords(
              "retained.parquet",
              SCHEMA,
              ImmutableList.of(record(4L, "c"), record(5L, "c"), record(6L, "c")));
      table.newAppend().appendFile(overwritten).appendFile(retained).commit();
      Schema deleteSchema = table.schema().select("id");
      DeleteFile equalityDeletes =
          warehouse.writeEqualityDeletes(
              table,
              "equality-deletes.parquet",
              deleteSchema,
              null,
              ImmutableList.of(
                  GenericRecord.create(deleteSchema).copy("id", 2L),
                  GenericRecord.create(deleteSchema).copy("id", 5L)));
      table
          .newRowDelta()
          .addDeletes(
              warehouse.writePositionDeletes(
                  table, "overwritten-position-deletes.parquet", overwritten, 0L))
          .addDeletes(
              warehouse.writePositionDeletes(
                  table, "retained-position-deletes.parquet", retained, 0L))
          .addDeletes(equalityDeletes)
          .commit();
      assertRows(table, record(3L, "a"), record(6L, "c"));
      long baseline = table.currentSnapshot().snapshotId();

      runReplacement(
          ImmutableList.of(
              Row.withSchema(ROW_SCHEMA).addValues(1L, "a").build(),
              Row.withSchema(ROW_SCHEMA).addValues(2L, "a").build(),
              Row.withSchema(ROW_SCHEMA).addValues(10L, "a").build()),
          baseline);

      table.refresh();
      assertRows(table, record(1L, "a"), record(2L, "a"), record(10L, "a"), record(6L, "c"));
    }

    @Test
    public void emptyReplacementClearsSelectedPartitions() throws Exception {
      Table table = initialTable();
      long baseline = table.currentSnapshot().snapshotId();

      runReplacement(Collections.emptyList(), baseline);

      table.refresh();
      assertEquals(2, Iterables.size(table.snapshots()));
      assertEquals(Long.valueOf(baseline), table.currentSnapshot().parentId());
      assertEquals(2, Iterables.size(table.currentSnapshot().removedDataFiles(table.io())));
      assertRows(table, record(3L, "c"));
    }

    @Test
    public void nonemptyReplacementDoesNotCreateMissingTable() {
      assertMissingTableIsNotCreated(
          Collections.singletonList(Row.withSchema(ROW_SCHEMA).addValues(10L, "a").build()));
    }

    @Test
    public void emptyReplacementDoesNotCreateMissingTable() {
      assertMissingTableIsNotCreated(Collections.emptyList());
    }

    @Test
    public void rejectsInvalidFilterForNonEmptyReplacement() throws Exception {
      assertInvalidFilterDoesNotWrite(
          initialTable(),
          Collections.singletonList(Row.withSchema(ROW_SCHEMA).addValues(10L, "a").build()),
          "id = 'not-a-long'",
          "not-a-long");
    }

    @Test
    public void rejectsInvalidFilterForEmptyReplacement() throws Exception {
      Table table = initialTable();
      for (String filter : Arrays.asList("missing IS NULL", "id = 'not-a-long'")) {
        assertInvalidFilterDoesNotWrite(
            table,
            Collections.emptyList(),
            filter,
            filter.startsWith("missing") ? "MISSING" : "not-a-long");
      }
    }

    private void assertInvalidFilterDoesNotWrite(
        Table table, List<Row> rows, String filter, String diagnostic) throws Exception {
      long baseline = table.currentSnapshot().snapshotId();
      Set<Path> originalDataFiles = physicalDataFiles();
      assertEquals(3, originalDataFiles.size());
      for (boolean sideInputCache : Arrays.asList(false, true)) {
        Pipeline pipeline = Pipeline.create();
        pipeline
            .apply(Create.of(rows).withRowSchema(ROW_SCHEMA))
            .apply(replacementWrite(baseline, sideInputCache, filter));

        RuntimeException failure =
            assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());

        assertTrue(
            Throwables.getCausalChain(failure).stream()
                .map(Throwable::getMessage)
                .anyMatch(message -> message != null && message.contains(diagnostic)));
        table.refresh();
        assertEquals(baseline, table.currentSnapshot().snapshotId());
        assertEquals(1, Iterables.size(table.snapshots()));
        assertRows(table, record(1L, "a"), record(2L, "b"), record(3L, "c"));
        assertEquals(originalDataFiles, physicalDataFiles());
      }
    }

    private Set<Path> physicalDataFiles() throws IOException {
      try (Stream<Path> paths = Files.walk(Paths.get(URI.create(warehouse.location)))) {
        return paths
            .filter(Files::isRegularFile)
            .filter(path -> path.getFileName().toString().endsWith(".parquet"))
            .collect(Collectors.toSet());
      }
    }

    private void assertMissingTableIsNotCreated(List<Row> rows) {
      SupportsNamespaces namespaces = (SupportsNamespaces) warehouse.catalog;
      assertFalse(namespaces.namespaceExists(TABLE_ID.namespace()));
      for (boolean sideInputCache : Arrays.asList(false, true)) {
        Pipeline pipeline = Pipeline.create();
        pipeline
            .apply(Create.of(rows).withRowSchema(ROW_SCHEMA))
            .apply(replacementWrite(123L, sideInputCache, FILTER));
        RuntimeException failure =
            assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        assertTrue(
            Throwables.getCausalChain(failure).stream()
                .anyMatch(NoSuchTableException.class::isInstance));
        assertFalse(warehouse.catalog.tableExists(TABLE_ID));
        assertFalse(namespaces.namespaceExists(TABLE_ID.namespace()));
      }
    }

    private void runReplacement(List<Row> rows, long baseline) {
      runReplacement(rows, baseline, false);
    }

    private IcebergIO.WriteRows replacementWrite(
        long baseline, boolean sideInputCache, String filter) {
      IcebergCatalogConfig catalog =
          IcebergCatalogConfig.builder()
              .setCatalogProperties(
                  ImmutableMap.of(
                      "type",
                      CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                      "warehouse",
                      warehouse.location))
              .build();
      IcebergIO.WriteRows write =
          IcebergIO.writeRows(catalog)
              .to(TABLE_ID)
              .withDistributionMode(distributionMode)
              .overwriteByFilter(filter);
      if (validate) {
        write = write.withValidateFromSnapshot(baseline);
      }
      if (autosharding) {
        write = write.withAutosharding();
      }
      if (sideInputCache) {
        write = write.withSideInputTableCache();
      }
      return write;
    }

    private void runReplacement(List<Row> rows, long baseline, boolean sideInputCache) {
      IcebergIO.WriteRows write = replacementWrite(baseline, sideInputCache, FILTER);
      IcebergCatalogConfig catalog = write.getCatalogConfig();
      Pipeline pipeline = Pipeline.create();
      IcebergWriteResult result =
          pipeline.apply(Create.of(rows).withRowSchema(ROW_SCHEMA)).apply(write);
      PAssert.that(result.getSnapshots())
          .satisfies(
              snapshots -> {
                KV<String, SnapshotInfo> emitted = Iterables.getOnlyElement(snapshots);
                assertEquals(IcebergUtils.tableIdentifierToString(TABLE_ID), emitted.getKey());
                assertNull(emitted.getValue().getTableIdentifierString());
                assertEquals(
                    rows.isEmpty() ? "delete" : "overwrite", emitted.getValue().getOperation());
                assertNotNull(emitted.getValue().getSummary());
                String operationId =
                    emitted.getValue().getSummary().get(OverwriteFilesToTable.OPERATION_ID);
                assertNotNull(operationId);
                assertFalse(operationId.isEmpty());
                Snapshot committed =
                    catalog
                        .catalog()
                        .loadTable(TABLE_ID)
                        .snapshot(emitted.getValue().getSnapshotId());
                assertNotNull(committed);
                assertEquals(SnapshotInfo.fromSnapshot(committed), emitted.getValue());
                return null;
              });
      pipeline.run().waitUntilFinish();
    }

    private Table initialTable() throws Exception {
      PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("category").build();
      Table table = warehouse.createTable(TABLE_ID, SCHEMA, spec, null);
      AppendFiles append = table.newAppend();
      for (Record record : Arrays.asList(record(1L, "a"), record(2L, "b"), record(3L, "c"))) {
        PartitionKey partition = new PartitionKey(spec, SCHEMA);
        partition.partition(record);
        append.appendFile(
            warehouse.writeRecords(
                record.getField("category") + ".parquet",
                SCHEMA,
                spec,
                partition,
                ImmutableList.of(record)));
      }
      append.commit();
      return table;
    }

    private static Record record(long id, String category) {
      Record record = GenericRecord.create(SCHEMA);
      record.setField("id", id);
      record.setField("category", category);
      return record;
    }

    private static void assertRows(Table table, Record... expected) throws Exception {
      try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
        // Position-delete reads may include Iceberg's internal row-position field.
        List<Record> actual = new ArrayList<>();
        for (Record row : records) {
          actual.add(record((Long) row.getField("id"), (String) row.getField("category")));
        }
        assertThat(actual, containsInAnyOrder(expected));
      }
    }
  }

  @RunWith(JUnit4.class)
  public static class WriteOptions {
    @Test
    public void existingDestinationPreservesDelegateBehavior() {
      DynamicDestinations delegate =
          new PortableIcebergDestinations(
              "default.table_{category}",
              "AVRO",
              ROW_SCHEMA,
              ImmutableList.of("id"),
              ImmutableList.of("id desc"),
              ImmutableMap.of("format-version", "2"),
              null,
              ImmutableList.of("id"),
              null);
      DynamicDestinations wrapped = DynamicDestinations.existingDestination(delegate);
      Row row = Row.withSchema(ROW_SCHEMA).addValues(1L, "a").build();
      ValueInSingleWindow<Row> element =
          ValueInSingleWindow.of(row, Instant.EPOCH, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING);
      String destination = "default.table_a";
      IcebergDestination original = delegate.instantiateDestination(destination);

      for (DynamicDestinations routing :
          ImmutableList.of(wrapped, SerializableUtils.clone(wrapped))) {
        assertEquals(delegate.getDataSchema(), routing.getDataSchema());
        assertEquals(
            Row.withSchema(delegate.getDataSchema()).addValue(1L).build(), routing.getData(row));
        assertEquals(destination, routing.getTableStringIdentifier(element));
        IcebergDestination resolved = routing.instantiateDestination(destination);
        assertEquals(original.getTableIdentifier(), resolved.getTableIdentifier());
        assertEquals(FileFormat.AVRO, resolved.getFileFormat());
        assertEquals(original.getTableCreateConfig(), resolved.getTableCreateConfig());
        assertTrue(resolved.getRequireExistingTable());
      }
      assertFalse(original.getRequireExistingTable());
    }

    @Test
    public void appendIsTheDefault() {
      IcebergIO.WriteRows write = IcebergIO.writeRows(VALIDATION_CATALOG).to(TABLE_ID);
      assertNull(write.getOverwriteFilter());
      assertNull(write.getValidateFromSnapshot());
      DisplayData displayData = DisplayData.from(write);
      assertThat(displayData, not(hasDisplayItem("overwriteFilter")));
      assertThat(displayData, not(hasDisplayItem("validateFromSnapshot")));
    }

    @Test
    public void overwriteOptionsSurviveBuilderCopies() {
      IcebergIO.WriteRows write = overwrite().withDistributionMode(DistributionMode.HASH);
      assertEquals("id = 1", write.getOverwriteFilter());
      assertEquals(Long.valueOf(123L), write.getValidateFromSnapshot());
    }

    @Test
    public void rejectsInvalidOverwriteOptions() {
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergIO.writeRows(VALIDATION_CATALOG).overwriteByFilter(null));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergIO.writeRows(VALIDATION_CATALOG).overwriteByFilter(""));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergIO.writeRows(VALIDATION_CATALOG).overwriteByFilter(" \t\n"));

      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergIO.writeRows(VALIDATION_CATALOG).withValidateFromSnapshot(0L));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergIO.writeRows(VALIDATION_CATALOG).withValidateFromSnapshot(-1L));
    }

    @Test
    public void acceptsDocumentedOverwriteFilter() {
      String filter = "event_date = DATE '2026-12-11'";
      assertEquals(
          filter,
          IcebergIO.writeRows(VALIDATION_CATALOG).overwriteByFilter(filter).getOverwriteFilter());
    }

    @Test
    public void rejectsTableCreationOptionsForOverwrite() {
      for (List<String> fields :
          Arrays.asList(Collections.<String>emptyList(), ImmutableList.of("id"))) {
        assertRejected(boundedInput(), overwrite().withPartitionFields(fields), "partition fields");
        assertRejected(boundedInput(), overwrite().withSortOrder(fields), "sort fields");
      }
    }

    @Test
    public void rejectsStreamingOptionsForOverwrite() {
      for (int limit : Arrays.asList(Integer.MIN_VALUE, -1, 0, 1024)) {
        assertRejected(
            boundedInput(), overwrite().withDirectWriteByteLimit(limit), "direct write byte limit");
      }
      assertRejected(
          boundedInput(),
          overwrite()
              .withSideInputTableCache()
              .withTableCacheRefreshInterval(Duration.standardSeconds(1)),
          "table cache refresh interval");
    }

    @Test
    public void displaysOverwriteFilterWithoutValidationSnapshot() {
      DisplayData displayData =
          DisplayData.from(IcebergIO.writeRows(VALIDATION_CATALOG).overwriteByFilter("id = 1"));
      assertThat(displayData, hasDisplayItem("overwriteFilter", "id = 1"));
      assertThat(displayData, not(hasDisplayItem("validateFromSnapshot")));
    }

    @Test
    public void displaysOverwriteValidationSnapshot() {
      DisplayData displayData = DisplayData.from(overwrite());
      assertThat(displayData, hasDisplayItem("overwriteFilter", "id = 1"));
      assertThat(displayData, hasDisplayItem("validateFromSnapshot", 123L));
    }

    @Test
    public void selectsCommitterForWriteMode() {
      assertCommitter(
          IcebergIO.writeRows(VALIDATION_CATALOG).to(TABLE_ID).overwriteByFilter("id = 1"),
          OverwriteFilesToTable.class);

      assertCommitter(overwrite(), OverwriteFilesToTable.class);

      assertCommitter(
          overwrite().withDistributionMode(DistributionMode.HASH), OverwriteFilesToTable.class);

      assertCommitter(
          overwrite().withDistributionMode(DistributionMode.HASH).withAutosharding(),
          OverwriteFilesToTable.class);

      assertCommitter(
          IcebergIO.writeRows(VALIDATION_CATALOG).to(TABLE_ID), AppendFilesToTables.class);

      assertCommitter(
          IcebergIO.writeRows(VALIDATION_CATALOG)
              .to(TABLE_ID)
              .withDistributionMode(DistributionMode.HASH),
          AppendFilesToTables.class);
    }

    @Test
    public void testOverwritePipelineValidation() {
      // A baseline snapshot requires an overwrite filter.
      assertRejected(
          boundedInput(),
          IcebergIO.writeRows(VALIDATION_CATALOG).to(TABLE_ID).withValidateFromSnapshot(123L),
          "requires overwriteByFilter");
      // Overwrite requires a fixed table rather than dynamic destinations.
      assertRejected(
          boundedInput(),
          IcebergIO.writeRows(VALIDATION_CATALOG)
              .to(DynamicDestinations.singleTable(TABLE_ID, ROW_SCHEMA, null, null))
              .overwriteByFilter("id = 1")
              .withValidateFromSnapshot(123L),
          "static table identifier");
      // An unbounded collection cannot provide a complete replacement.
      PCollection<Row> unbounded =
          Pipeline.create()
              .apply(TestStream.create(RowCoder.of(ROW_SCHEMA)).advanceWatermarkToInfinity())
              .setRowSchema(ROW_SCHEMA);
      assertRejected(unbounded, overwrite(), "bounded input");
      // Overwrite does not support non-global windows.
      assertRejected(
          boundedInput().apply(Window.into(FixedWindows.of(Duration.standardMinutes(1)))),
          overwrite(),
          "GlobalWindows");
      // Custom triggers could produce incomplete replacement panes.
      assertRejected(
          boundedInput()
              .apply(
                  Window.<Row>into(new GlobalWindows())
                      .triggering(AfterPane.elementCountAtLeast(1))
                      .discardingFiredPanes()),
          overwrite(),
          "DefaultTrigger");
      // Replacement input cannot allow late elements.
      assertRejected(
          boundedInput()
              .apply(
                  Window.<Row>into(new GlobalWindows())
                      .withAllowedLateness(Duration.standardSeconds(1))
                      .discardingFiredPanes()),
          overwrite(),
          "zero allowed lateness");
      // Periodic commits are incompatible with one complete replacement.
      assertRejected(
          boundedInput(),
          overwrite().withTriggeringFrequency(Duration.standardSeconds(1)),
          "does not support a triggering frequency");
    }

    private static IcebergIO.WriteRows overwrite() {
      return IcebergIO.writeRows(VALIDATION_CATALOG)
          .to(TABLE_ID)
          .overwriteByFilter("id = 1")
          .withValidateFromSnapshot(123L);
    }

    private static PCollection<Row> boundedInput() {
      return Pipeline.create()
          .apply(Create.empty(RowCoder.of(ROW_SCHEMA)))
          .setRowSchema(ROW_SCHEMA);
    }

    private static void assertRejected(
        PCollection<Row> input, IcebergIO.WriteRows write, String message) {
      IllegalArgumentException error =
          assertThrows(IllegalArgumentException.class, () -> input.apply(write));
      assertTrue(error.getMessage(), error.getMessage().contains(message));
    }

    private static void assertCommitter(IcebergIO.WriteRows write, Class<?> expectedCommitter) {
      PCollection<Row> input = boundedInput();
      IcebergWriteResult result = input.apply(write);
      assertNotNull(result.getSnapshots());
      assertSame(input.getPipeline(), result.getSnapshots().getPipeline());
      int[] committers = {0};
      input
          .getPipeline()
          .traverseTopologically(
              new Pipeline.PipelineVisitor.Defaults() {
                @Override
                public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
                  PTransform<?, ?> transform = node.getTransform();
                  if (transform instanceof AppendFilesToTables
                      || transform instanceof OverwriteFilesToTable) {
                    assertTrue(expectedCommitter.isInstance(transform));
                    committers[0]++;
                  }
                  return CompositeBehavior.ENTER_TRANSFORM;
                }
              });
      assertEquals(1, committers[0]);
    }
  }

  @RunWith(JUnit4.class)
  public static class Committer {
    private static final Schema SCHEMA =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "category", Types.StringType.get()));
    private static final TableIdentifier TABLE_ID = TableIdentifier.of("default", "overwrite");
    private static final String FILTER = "category = 'a'";

    @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

    @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

    @Rule public ExpectedLogs logs = ExpectedLogs.none(OverwriteFilesToTable.class);

    private Table table;
    private DataFile original;
    private DataFile untouched;
    private long baseline;

    @Before
    public void setUp() {
      table =
          warehouse.createTable(
              TABLE_ID, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("category").build());
      original = file(table.spec(), "a", 1);
      untouched = file(table.spec(), "b", 2);
      table.newAppend().appendFile(original).appendFile(untouched).commit();
      baseline = table.currentSnapshot().snapshotId();
    }

    @Test
    public void replacesOnlyMatchingPartition() throws IOException {
      DataFile replacement = file(table.spec(), "a", 3);
      Snapshot snapshot = commit("replace", replacement);

      assertEquals("replace", snapshot.summary().get(OverwriteFilesToTable.OPERATION_ID));
      assertEquals(Long.valueOf(baseline), snapshot.parentId());
      assertFiles(replacement, untouched);
      assertEquals(2, ImmutableList.copyOf(table.snapshots()).size());
    }

    @Test
    public void commitsFilesInSinglePassAndReportsMetricsOnce() throws IOException {
      DataFile first = file(table.spec(), "a", 3);
      DataFile second =
          DataFiles.builder(table.spec())
              .copy(file(table.spec(), "a", 4))
              .withFileSizeInBytes(200)
              .withRecordCount(7)
              .build();
      List<FileWriteResult> files = results(first, second);
      AtomicInteger iterations = new AtomicInteger();
      Iterable<FileWriteResult> replacements =
          () -> {
            assertEquals(1, iterations.incrementAndGet());
            return files.iterator();
          };
      MetricsContainerImpl metrics = new MetricsContainerImpl("overwrite");
      try (Closeable scope = MetricsEnvironment.scopedMetricsContainer(metrics)) {
        Snapshot committed =
            OverwriteFilesToTable.commit(table, FILTER, baseline, "metrics", replacements);
        table.newAppend().appendFile(file(table.spec(), "b", 5)).commit();
        assertEquals(
            committed.snapshotId(),
            OverwriteFilesToTable.commit(table, FILTER, baseline, "metrics", replacements)
                .snapshotId());
        assertEquals(1, iterations.get());
        assertEquals(
            Long.valueOf(1),
            metrics
                .getCounter(MetricName.named(OverwriteFilesToTable.class, "snapshotsCreated"))
                .getCumulative());
        assertEquals(
            DistributionData.create(300, 2, 100, 200),
            metrics
                .getDistribution(MetricName.named(RecordWriter.class, "committedDataFileByteSize"))
                .getCumulative());
        assertEquals(
            DistributionData.create(8, 2, 1, 7),
            metrics
                .getDistribution(
                    MetricName.named(RecordWriter.class, "committedDataFileRecordCount"))
                .getCumulative());
      }
      logs.verifyInfo("Created overwrite snapshot");
      logs.verifyInfo("Recovered overwrite snapshot");
    }

    @Test
    public void failedOverwriteDoesNotReportCommittedFiles() throws IOException {
      MetricsContainerImpl metrics = new MetricsContainerImpl("overwrite");
      try (Closeable scope = MetricsEnvironment.scopedMetricsContainer(metrics)) {
        assertCommitRejected("failed-metrics", baseline, file(table.spec(), "b", 3));
        assertEquals(
            Long.valueOf(0),
            metrics
                .getCounter(MetricName.named(OverwriteFilesToTable.class, "snapshotsCreated"))
                .getCumulative());
        assertEquals(
            DistributionData.EMPTY,
            metrics
                .getDistribution(MetricName.named(RecordWriter.class, "committedDataFileByteSize"))
                .getCumulative());
        assertEquals(
            DistributionData.EMPTY,
            metrics
                .getDistribution(
                    MetricName.named(RecordWriter.class, "committedDataFileRecordCount"))
                .getCumulative());
      }
    }

    @Test
    public void reconciledCommitDoesNotDoubleCountMetrics() throws IOException {
      MetricsContainerImpl metrics = new MetricsContainerImpl("overwrite");
      try (Closeable scope = MetricsEnvironment.scopedMetricsContainer(metrics)) {
        reconcileSuccessfulCommit(
            new CommitStateUnknownException(new IOException("lost response")));
        assertEquals(
            Long.valueOf(1),
            metrics
                .getCounter(MetricName.named(OverwriteFilesToTable.class, "snapshotsCreated"))
                .getCumulative());
        assertEquals(
            DistributionData.singleton(100),
            metrics
                .getDistribution(MetricName.named(RecordWriter.class, "committedDataFileByteSize"))
                .getCumulative());
      }
      logs.verifyInfo("after a commit failure");
    }

    @Test
    public void emptyInputDeletesMatchingPartition() throws IOException {
      commit("delete");
      assertFiles(untouched);
    }

    @Test
    public void noMatchingFilesAndNoAdditionsStillCreatesRetryableMarker() throws IOException {
      Snapshot snapshot =
          OverwriteFilesToTable.commit(
              table, "category = 'missing'", baseline, "no-op", ImmutableList.of());
      assertNotEquals(baseline, snapshot.snapshotId());
      assertEquals("no-op", snapshot.summary().get(OverwriteFilesToTable.OPERATION_ID));
      assertEquals(
          snapshot.snapshotId(),
          OverwriteFilesToTable.commit(
                  table, "category = 'missing'", baseline, "no-op", ImmutableList.of())
              .snapshotId());
      assertFiles(original, untouched);
      assertEquals(2, ImmutableList.copyOf(table.snapshots()).size());
    }

    @Test
    public void validatesOverwriteFileContainment() throws IOException {
      // Replacement files outside the filter are rejected with or without conflict validation.
      DataFile outside = file(table.spec(), "b", 3);
      assertCommitRejected("outside", baseline, outside);
      assertCommitRejected("outside-unchecked", null, outside);

      // An added file cannot contain both matching and nonmatching rows.
      table.updateSpec().removeField("category").commit();
      assertCommitRejected("mixed-rows", baseline, unpartitionedFile("a", "b"));

      // Existing files must also be wholly contained, including files written after spec evolution.
      DataFile mixed = unpartitionedFile("a", "b");
      table.newAppend().appendFile(mixed).commit();
      assertCommitRejected("partial-existing", table.currentSnapshot().snapshotId());
      assertFiles(original, untouched, mixed);
    }

    @Test
    public void allowsUnpartitionedFileProvenContainedByMetrics() throws IOException {
      table.updateSpec().removeField("category").commit();
      DataFile addition = unpartitionedFile("a", "a");
      commit("metrics", addition);
      assertFiles(addition, untouched);
    }

    @Test
    public void allowsOneHistoricalAdditionSpecAfterEvolution() throws IOException {
      PartitionSpec historical = table.spec();
      table.updateSpec().addField("id").commit();
      DataFile replacement = file(historical, "a", 3);
      commit("historical", replacement);
      assertFiles(replacement, untouched);
    }

    @Test
    public void rejectsMixedAdditionSpecsBeforeCommit() throws IOException {
      DataFile historical = file(table.spec(), "a", 3);
      table.updateSpec().addField("id").commit();
      DataFile current = file(table.spec(), "a", 4);
      IllegalArgumentException failure =
          assertThrows(
              IllegalArgumentException.class, () -> commit("mixed-specs", historical, current));
      assertThat(
          failure.getMessage(), org.hamcrest.Matchers.containsString("mixed addition spec IDs"));
      assertEquals(baseline, table.currentSnapshot().snapshotId());
      assertFiles(original, untouched);
    }

    @Test
    public void validatesConcurrentChanges() throws IOException {
      // Matching appends conflict with an overwrite based on an earlier snapshot.
      DataFile concurrent = file(table.spec(), "a", 5);
      table.newAppend().appendFile(concurrent).commit();
      assertCommitRejected("append-conflict", baseline, file(table.spec(), "a", 3));
      assertFiles(original, untouched, concurrent);

      // A fresh baseline isolates the file-delete conflict from the earlier append.
      baseline = table.currentSnapshot().snapshotId();
      table.newDelete().deleteFile(original).commit();
      assertCommitRejected("delete-conflict", baseline, file(table.spec(), "a", 3));
      assertFiles(untouched, concurrent);

      // Another fresh baseline isolates the row-delete conflict from the earlier file delete.
      baseline = table.currentSnapshot().snapshotId();
      DeleteFile delete =
          FileMetadata.deleteFileBuilder(table.spec())
              .ofEqualityDeletes(1)
              .withPath("delete.parquet")
              .withPartition(concurrent.partition())
              .withRecordCount(1)
              .withFileSizeInBytes(100)
              .build();
      table.newRowDelta().addDeletes(delete).commit();
      assertCommitRejected("row-delete-conflict", baseline, file(table.spec(), "a", 3));
      assertFiles(untouched, concurrent);
    }

    @Test
    public void uncheckedOverwriteReplacesOverlappingAppendAndWarns() throws IOException {
      table.newAppend().appendFile(file(table.spec(), "a", 5)).commit();
      DataFile replacement = file(table.spec(), "a", 3);

      OverwriteFilesToTable.commit(table, FILTER, null, "unchecked", results(replacement));

      assertFiles(replacement, untouched);
      logs.verifyWarn("without a validation snapshot");
    }

    @Test
    public void uncheckedOverwriteAllowsOverlappingDelete() throws IOException {
      table.newDelete().deleteFile(original).commit();
      DataFile replacement = file(table.spec(), "a", 3);

      OverwriteFilesToTable.commit(table, FILTER, null, "unchecked-delete", results(replacement));

      assertFiles(replacement, untouched);
    }

    @Test
    public void uncheckedEmptyOverwriteRetryPreservesLaterMatchingAppend() throws IOException {
      Snapshot committed =
          OverwriteFilesToTable.commit(table, FILTER, null, "unchecked-empty", ImmutableList.of());
      DataFile foreign = file(table.spec(), "a", 4);
      table.newAppend().appendFile(foreign).commit();
      long foreignSnapshot = table.currentSnapshot().snapshotId();

      assertEquals(
          committed.snapshotId(),
          OverwriteFilesToTable.commit(table, FILTER, null, "unchecked-empty", ImmutableList.of())
              .snapshotId());

      assertEquals(foreignSnapshot, table.currentSnapshot().snapshotId());
      assertFiles(untouched, foreign);
    }

    @Test
    public void uncheckedRetryFailsClosedWhenHistoryGapHidesRetainedMarker() throws IOException {
      DataFile replacement = file(table.spec(), "a", 3);
      Snapshot committed =
          OverwriteFilesToTable.commit(table, FILTER, null, "history-gap", results(replacement));
      DataFile middle = file(table.spec(), "b", 4);
      table.newAppend().appendFile(middle).commit();
      long expired = table.currentSnapshot().snapshotId();
      DataFile laterMatching = file(table.spec(), "a", 5);
      table.newAppend().appendFile(laterMatching).commit();
      long current = table.currentSnapshot().snapshotId();
      table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).commit();
      assertNull(table.snapshot(expired));
      assertNotNull(table.snapshot(committed.snapshotId()));

      ValidationException failure =
          assertThrows(
              ValidationException.class,
              () ->
                  OverwriteFilesToTable.commit(
                      table, FILTER, null, "history-gap", results(replacement)));

      assertThat(failure.getMessage(), org.hamcrest.Matchers.containsString("not contiguous"));
      assertEquals(current, table.currentSnapshot().snapshotId());
      assertFiles(replacement, untouched, middle, laterMatching);
    }

    @Test
    public void uncheckedOverwriteAllowsExpiredHistory() throws IOException {
      table.newAppend().appendFile(file(table.spec(), "a", 5)).commit();
      table.expireSnapshots().expireSnapshotId(baseline).cleanExpiredFiles(false).commit();
      DataFile replacement = file(table.spec(), "a", 3);

      OverwriteFilesToTable.commit(table, FILTER, null, "unchecked-expired", results(replacement));

      assertFiles(replacement, untouched);
    }

    @Test
    public void uncheckedOverwriteOnSnapshotlessTableCreatesRetryableMarker() {
      Table empty = warehouse.createTable(TableIdentifier.of("default", "unchecked-empty"), SCHEMA);
      Snapshot committed =
          OverwriteFilesToTable.commit(empty, FILTER, null, "snapshotless", ImmutableList.of());

      assertEquals(
          committed.snapshotId(),
          OverwriteFilesToTable.commit(empty, FILTER, null, "snapshotless", ImmutableList.of())
              .snapshotId());
      assertEquals(1, ImmutableList.copyOf(empty.snapshots()).size());
    }

    @Test
    public void allowsDisjointAppendSinceBaseline() throws IOException {
      DataFile concurrent = file(table.spec(), "b", 5);
      table.newAppend().appendFile(concurrent).commit();
      DataFile replacement = file(table.spec(), "a", 3);
      commit("disjoint", replacement);
      assertFiles(replacement, untouched, concurrent);
    }

    @Test
    public void retryFindsMarkerAfterForeignCommit() throws IOException {
      DataFile replacement = file(table.spec(), "a", 3);
      Snapshot committed = commit("retry", replacement);
      DataFile foreign = file(table.spec(), "b", 4);
      table.newAppend().appendFile(foreign).commit();
      long foreignSnapshot = table.currentSnapshot().snapshotId();

      assertEquals(committed.snapshotId(), commit("retry", replacement).snapshotId());
      assertEquals(foreignSnapshot, table.currentSnapshot().snapshotId());
      assertFiles(replacement, untouched, foreign);
      assertEquals(3, ImmutableList.copyOf(table.snapshots()).size());
    }

    @Test
    public void retryFindsMarkerAfterBaselineExpires() throws IOException {
      DataFile replacement = file(table.spec(), "a", 3);
      Snapshot committed = commit("expired-retry", replacement);
      DataFile foreign = file(table.spec(), "b", 4);
      table.newAppend().appendFile(foreign).commit();
      long foreignSnapshot = table.currentSnapshot().snapshotId();
      table.expireSnapshots().expireSnapshotId(baseline).cleanExpiredFiles(false).commit();
      assertNull(table.snapshot(baseline));

      assertEquals(committed.snapshotId(), commit("expired-retry", replacement).snapshotId());

      assertEquals(foreignSnapshot, table.currentSnapshot().snapshotId());
      assertEquals(2, Iterables.size(table.snapshots()));
      assertFiles(replacement, untouched, foreign);
    }

    @Test
    public void ancestryScanToleratesNullSummary() throws IOException {
      Snapshot withoutSummary = spy(table.currentSnapshot());
      doReturn(null).when(withoutSummary).summary();
      table.newAppend().appendFile(file(table.spec(), "b", 4)).commit();
      Table legacy = spy(table);
      doReturn(withoutSummary).when(legacy).snapshot(baseline);
      DataFile replacement = file(table.spec(), "a", 3);

      Snapshot committed =
          OverwriteFilesToTable.commit(
              legacy, FILTER, baseline, "null-summary", results(replacement));

      assertEquals("null-summary", committed.summary().get(OverwriteFilesToTable.OPERATION_ID));
      table.refresh();
      assertEquals(3, Iterables.size(table.snapshots()));
    }

    @Test
    public void concurrentDuplicateWriteReconcilesAfterInitialMarkerScan() throws IOException {
      duplicateAfterMarkerScan(file(table.spec(), "a", 3));
    }

    @Test
    public void concurrentDuplicateDeleteReconcilesAfterInitialMarkerScan() throws IOException {
      duplicateAfterMarkerScan();
    }

    private void duplicateAfterMarkerScan(DataFile... additions) throws IOException {
      Table racing = spy(table);
      doAnswer(
              invocation -> {
                commit("duplicate", additions);
                return table.newOverwrite();
              })
          .when(racing)
          .newOverwrite();
      Snapshot result =
          OverwriteFilesToTable.commit(racing, FILTER, baseline, "duplicate", results(additions));
      assertEquals(table.currentSnapshot().snapshotId(), result.snapshotId());
      List<DataFile> expected = new ArrayList<>(ImmutableList.copyOf(additions));
      expected.add(untouched);
      assertFiles(expected.toArray(new DataFile[0]));
      assertEquals(2, ImmutableList.copyOf(table.snapshots()).size());
    }

    @Test
    public void reconcilesCommitStateUnknownAfterSuccessfulCommit() throws IOException {
      reconcileSuccessfulCommit(new CommitStateUnknownException(new IOException("lost response")));
    }

    @Test
    public void reconcilesCommitFailedAfterSuccessfulCommit() throws IOException {
      reconcileSuccessfulCommit(new CommitFailedException("lost response"));
    }

    @Test
    public void reconcilesValidationFailureAfterSuccessfulCommit() throws IOException {
      reconcileSuccessfulCommit(new ValidationException("lost response"));
    }

    @Test
    public void reconcilesSuccessfulCommitAfterBaselineExpires() throws IOException {
      reconcileSuccessfulCommit(
          new CommitStateUnknownException(new IOException("lost response")), true);
    }

    @Test
    public void returnsSuccessfulCommitAfterBaselineExpiresBeforePostCommitScan()
        throws IOException {
      reconcileSuccessfulCommit(null, true);
    }

    private void reconcileSuccessfulCommit(RuntimeException failure) throws IOException {
      reconcileSuccessfulCommit(failure, false);
    }

    private void reconcileSuccessfulCommit(
        @Nullable RuntimeException failure, boolean expireBaseline) throws IOException {
      Table failing = spy(table);
      DataFile replacement = file(table.spec(), "a", 3);
      DataFile foreign = file(table.spec(), "b", 4);
      OverwriteFiles overwrite = mock(OverwriteFiles.class, RETURNS_SELF);
      doReturn(overwrite).when(overwrite).set(OverwriteFilesToTable.OPERATION_ID, "reconcile");
      doAnswer(
              invocation -> {
                commit("reconcile", replacement);
                table.newAppend().appendFile(foreign).commit();
                if (expireBaseline) {
                  table
                      .expireSnapshots()
                      .expireSnapshotId(baseline)
                      .cleanExpiredFiles(false)
                      .commit();
                  assertNull(table.snapshot(baseline));
                }
                if (failure != null) {
                  throw failure;
                }
                return null;
              })
          .when(overwrite)
          .commit();
      doAnswer(invocation -> overwrite).when(failing).newOverwrite();

      Snapshot snapshot =
          OverwriteFilesToTable.commit(
              failing, FILTER, baseline, "reconcile", results(replacement));
      assertEquals("reconcile", snapshot.summary().get(OverwriteFilesToTable.OPERATION_ID));
      assertNotEquals(table.currentSnapshot().snapshotId(), snapshot.snapshotId());
      assertFiles(replacement, untouched, foreign);
      assertEquals(expireBaseline ? 2 : 3, Iterables.size(table.snapshots()));
    }

    @Test
    public void propagatesUnknownStateWithoutVisibleMarker() throws IOException {
      Table failing = spy(table);
      OverwriteFiles overwrite = mock(OverwriteFiles.class, RETURNS_SELF);
      doReturn(overwrite).when(overwrite).set(OverwriteFilesToTable.OPERATION_ID, "unknown");
      CommitStateUnknownException failure =
          new CommitStateUnknownException(new IOException("not committed"));
      doAnswer(
              invocation -> {
                throw failure;
              })
          .when(overwrite)
          .commit();
      doAnswer(invocation -> overwrite).when(failing).newOverwrite();
      assertEquals(
          failure,
          assertThrows(
              CommitStateUnknownException.class,
              () ->
                  OverwriteFilesToTable.commit(
                      failing, FILTER, baseline, "unknown", results(file(table.spec(), "a", 3)))));
      assertFiles(original, untouched);
    }

    @Test
    public void validatesBaselineSnapshot() throws IOException {
      // A baseline must exist in the current table's ancestry.
      assertCommitRejected("missing", -1L);
      table.newAppend().appendFile(file(table.spec(), "b", 4)).commit();
      long abandoned = table.currentSnapshot().snapshotId();
      table.manageSnapshots().rollbackTo(baseline).commit();
      assertCommitRejected("non-ancestor", abandoned);
      assertEquals(baseline, table.currentSnapshot().snapshotId());

      // A supplied baseline cannot refer to an expired snapshot.
      DataFile concurrent = file(table.spec(), "b", 5);
      table.newAppend().appendFile(concurrent).commit();
      table.expireSnapshots().expireSnapshotId(baseline).cleanExpiredFiles(false).commit();
      assertCommitRejected("expired", baseline);
      assertFiles(original, untouched, concurrent);

      // A table with no snapshots cannot satisfy an explicit validation baseline.
      Table empty = warehouse.createTable(TableIdentifier.of("default", "empty"), SCHEMA);
      assertThrows(
          ValidationException.class,
          () -> OverwriteFilesToTable.commit(empty, FILTER, baseline, "empty", ImmutableList.of()));
    }

    @Test
    public void rejectsUnboundFilter() {
      assertThrows(
          RuntimeException.class,
          () ->
              OverwriteFilesToTable.commit(
                  table, "missing = 1", baseline, "unbound", ImmutableList.of()));
      assertEquals(baseline, table.currentSnapshot().snapshotId());
    }

    @Test
    public void boundedEmptyInputStillCommitsAndOutputsSnapshot() throws IOException {
      runPipeline(ImmutableList.of());
      assertFiles(untouched);
    }

    @Test
    public void boundedInputCommitsAllFilesInOneSnapshot() throws IOException {
      DataFile first = file(table.spec(), "a", 3);
      DataFile second = file(table.spec(), "a", 4);
      runPipeline(results(first, second));
      assertFiles(first, second, untouched);
    }

    @Test
    public void pipelineRetryRecoversSnapshotAfterFilterColumnIsRenamed() throws IOException {
      DataFile replacement = file(table.spec(), "a", 3);
      Snapshot committed = commit("pipeline", replacement);
      table.updateSchema().renameColumn("category", "renamed_category").commit();
      assertNull(table.schema().findField("category"));

      runPipeline(ImmutableList.of(), committed.snapshotId());

      assertEquals(committed.snapshotId(), table.currentSnapshot().snapshotId());
      assertFiles(replacement, untouched);
      assertEquals(2, Iterables.size(table.snapshots()));
    }

    private void runPipeline(List<FileWriteResult> files) {
      runPipeline(files, null);
    }

    private void runPipeline(List<FileWriteResult> files, @Nullable Long recoveredSnapshotId) {
      IcebergCatalogConfig config =
          IcebergCatalogConfig.builder()
              .setCatalogName("overwrite-test")
              .setCatalogProperties(
                  ImmutableMap.of(
                      "type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                      "warehouse", warehouse.location))
              .build();
      Pipeline pipeline = Pipeline.create();
      PCollection<String> validatedTarget =
          pipeline
              .apply("Overwrite target", Create.of(IcebergUtils.tableIdentifierToString(TABLE_ID)))
              .apply(
                  "Validate overwrite filter",
                  ParDo.of(
                      new OverwriteFilesToTable.ValidateFilter(
                          config, FILTER, baseline, "pipeline")));
      PCollection<KV<String, SnapshotInfo>> output =
          pipeline
              .apply(Create.of(files).withType(TypeDescriptor.of(FileWriteResult.class)))
              .apply(
                  new OverwriteFilesToTable(config, validatedTarget, FILTER, baseline, "pipeline"));
      String expectedOperation =
          recoveredSnapshotId != null
              ? table.snapshot(recoveredSnapshotId).operation()
              : files.isEmpty() ? "delete" : "overwrite";
      PAssert.that(output.apply(Reify.timestamps()))
          .satisfies(
              snapshots -> {
                TimestampedValue<KV<String, SnapshotInfo>> snapshot =
                    Iterables.getOnlyElement(snapshots);
                assertEquals(GlobalWindow.INSTANCE.maxTimestamp(), snapshot.getTimestamp());
                KV<String, SnapshotInfo> result = snapshot.getValue();
                assertNull(result.getValue().getTableIdentifierString());
                assertEquals(IcebergUtils.tableIdentifierToString(TABLE_ID), result.getKey());
                assertEquals(expectedOperation, result.getValue().getOperation());
                if (recoveredSnapshotId != null) {
                  assertEquals(recoveredSnapshotId.longValue(), result.getValue().getSnapshotId());
                }
                assertEquals(
                    "pipeline",
                    result.getValue().getSummary().get(OverwriteFilesToTable.OPERATION_ID));
                return null;
              });
      pipeline.run().waitUntilFinish();
      table.refresh();
      assertEquals(2, ImmutableList.copyOf(table.snapshots()).size());
    }

    private void assertCommitRejected(
        String operationId, @Nullable Long validationBaseline, DataFile... additions) {
      long currentSnapshot = table.currentSnapshot().snapshotId();
      assertThrows(
          operationId,
          ValidationException.class,
          () ->
              OverwriteFilesToTable.commit(
                  table, FILTER, validationBaseline, operationId, results(additions)));
      assertEquals(operationId, currentSnapshot, table.currentSnapshot().snapshotId());
    }

    private Snapshot commit(String operationId, DataFile... additions) {
      return OverwriteFilesToTable.commit(table, FILTER, baseline, operationId, results(additions));
    }

    private List<FileWriteResult> results(DataFile... additions) {
      List<FileWriteResult> files = new ArrayList<>();
      for (DataFile addition : additions) {
        files.add(
            FileWriteResult.builder()
                .setTableIdentifier(TABLE_ID)
                .setSerializableDataFile(SerializableDataFile.from(addition, table.specs()))
                .build());
      }
      return files;
    }

    private DataFile unpartitionedFile(String lower, String upper) {
      return DataFiles.builder(table.spec())
          .withPath(UUID.randomUUID() + ".parquet")
          .withFileSizeInBytes(100)
          .withMetrics(
              new Metrics(
                  2L,
                  null,
                  ImmutableMap.of(2, 2L),
                  ImmutableMap.of(2, 0L),
                  null,
                  ImmutableMap.of(2, Conversions.toByteBuffer(Types.StringType.get(), lower)),
                  ImmutableMap.of(2, Conversions.toByteBuffer(Types.StringType.get(), upper))))
          .build();
    }

    private static DataFile file(PartitionSpec spec, String category, int id) {
      PartitionKey partition = new PartitionKey(spec, SCHEMA);
      partition.partition(record(category, id));
      return DataFiles.builder(spec)
          .withPath(UUID.randomUUID() + ".parquet")
          .withPartition(partition)
          .withRecordCount(1)
          .withFileSizeInBytes(100)
          .build();
    }

    private static Record record(String category, int id) {
      GenericRecord record = GenericRecord.create(SCHEMA);
      record.setField("id", id);
      record.setField("category", category);
      return record;
    }

    private void assertFiles(DataFile... expected) throws IOException {
      List<String> paths = new ArrayList<>();
      try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
        for (FileScanTask task : tasks) {
          paths.add(task.file().location());
        }
      }
      assertThat(
          paths,
          containsInAnyOrder(
              java.util.Arrays.stream(expected).map(DataFile::location).toArray(String[]::new)));
    }
  }
}
