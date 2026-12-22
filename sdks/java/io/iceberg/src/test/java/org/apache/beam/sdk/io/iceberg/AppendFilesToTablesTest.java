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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.DistributionResult;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.hamcrest.Matchers;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class AppendFilesToTablesTest implements Serializable {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private IcebergCatalogConfig catalogConfig() {
    Map<String, String> catalogProps =
        ImmutableMap.<String, String>builder()
            .put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP)
            .put("warehouse", warehouse.location)
            .build();
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(catalogProps)
        .build();
  }

  private FileWriteResult writeFile(Table table, TableIdentifier tableId, List<Record> records)
      throws IOException {
    RecordWriter writer =
        new RecordWriter(table, FileFormat.PARQUET, "data_" + UUID.randomUUID(), null);
    for (Record record : records) {
      writer.write(record);
    }
    writer.close();
    DataFile dataFile = writer.getDataFile();
    return FileWriteResult.builder()
        .setTableIdentifier(tableId)
        .setSerializableDataFile(SerializableDataFile.from(dataFile, table.specs()))
        .build();
  }

  private FileWriteResult writePartitionedFile(Table table, TableIdentifier tableId, Record record)
      throws IOException {
    PartitionKey pk = new PartitionKey(table.spec(), table.schema());
    pk.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(record));
    RecordWriter partitionedWriter =
        new RecordWriter(table, FileFormat.PARQUET, "data_" + UUID.randomUUID(), pk);
    partitionedWriter.write(record);
    partitionedWriter.close();
    return FileWriteResult.builder()
        .setTableIdentifier(tableId)
        .setSerializableDataFile(
            SerializableDataFile.from(partitionedWriter.getDataFile(), table.specs()))
        .build();
  }

  private TableIdentifier uniqueTableId(String prefix) {
    return TableIdentifier.of(
        "default", prefix + "_" + UUID.randomUUID().toString().replace("-", ""));
  }

  private static Map<String, FileWriteResult> byPath(FileWriteResult... results) {
    Map<String, FileWriteResult> map = new LinkedHashMap<>();
    for (FileWriteResult r : results) {
      map.putIfAbsent(r.getSerializableDataFile().getPath(), r);
    }
    return map;
  }

  private static @Nullable String digestOf(
      AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcome) {
    return outcome.committedPaths != null ? outcome.committedPaths.digest() : null;
  }

  private static String commitDigest(FileWriteResult... results) {
    return IdempotentCommits.digestForPaths(
        Arrays.stream(results)
            .map(r -> r.getSerializableDataFile().getPath())
            .collect(Collectors.toList()));
  }

  private static long counter(PipelineResult result, Class<?> namespace, String name) {
    long total = 0L;
    for (MetricResult<Long> m :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(namespace, name))
                    .build())
            .getCounters()) {
      total += m.getAttempted();
    }
    return total;
  }

  private static long distributionCount(PipelineResult result, Class<?> namespace, String name) {
    long total = 0L;
    for (MetricResult<DistributionResult> m :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(namespace, name))
                    .build())
            .getDistributions()) {
      total += m.getAttempted().getCount();
    }
    return total;
  }

  @Test
  public void testAppendAfterDelete() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    IcebergCatalogConfig catalog = catalogConfig();

    // 1. Create table and write some data using first pipeline
    Pipeline p1 = Pipeline.create(PipelineOptionsFactory.create());
    p1.apply("Records To Add", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT1)))
        .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA))
        .apply("Append To Table", IcebergIO.writeRows(catalog).to(tableId));

    p1.run().waitUntilFinish();

    // 2. Delete the data
    Table table = warehouse.loadTable(tableId);
    DeleteFiles delete = table.newDelete();
    // Delete all data files in the current snapshot
    table.currentSnapshot().addedDataFiles(table.io()).forEach(delete::deleteFile);
    delete.commit();

    // 3. Write more data using a fresh second pipeline
    Pipeline p2 = Pipeline.create(PipelineOptionsFactory.create());
    p2.apply("More Records To Add", Create.of(TestFixtures.asRows(TestFixtures.FILE1SNAPSHOT2)))
        .setRowSchema(IcebergUtils.icebergSchemaToBeamSchema(TestFixtures.SCHEMA))
        .apply("Append More To Table", IcebergIO.writeRows(catalog).to(tableId));

    p2.run().waitUntilFinish();

    // Verify data - after delete and append, only FILE1SNAPSHOT2 should be present
    table.refresh();
    List<Record> writtenRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());
    assertThat(writtenRecords, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT2.toArray()));
  }

  @Test
  public void testRetryAfterInterveningCommitIsSkipped() throws Exception {
    TableIdentifier tableId = uniqueTableId("retry");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult fileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(table, tableId, TestFixtures.FILE2SNAPSHOT1);
    FileWriteResult intervening = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    Pipeline p1 = Pipeline.create(PipelineOptionsFactory.create());
    p1.apply(Create.of(fileA, fileB)).apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    p1.run().waitUntilFinish();

    // Another writer advances HEAD so batch 1 is no longer currentSnapshot().
    table.refresh();
    table.newAppend().appendFile(intervening.getDataFile(table.specs())).commit();

    // Retry batch 1 (reversed order) must skip, emit no SnapshotInfo, and record 0 committed files.
    Pipeline p2 = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<KV<String, SnapshotInfo>> retrySnapshots =
        p2.apply(Create.of(fileB, fileA))
            .apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    PAssert.that(retrySnapshots).empty();
    PipelineResult retryResult = p2.run();
    retryResult.waitUntilFinish();

    assertThat(counter(retryResult, AppendFilesToTables.class, "snapshotsCreated"), equalTo(0L));
    assertThat(
        distributionCount(retryResult, RecordWriter.class, "committedDataFileRecordCount"),
        equalTo(0L));

    table.refresh();
    assertThat(Lists.newArrayList(table.snapshots()), hasSize(2));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(table).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE2SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  @Test
  public void testConcurrentDuplicateOnStaleMetadataIsSkipped() throws Exception {
    TableIdentifier tableId = uniqueTableId("stale");
    IcebergCatalogConfig catalog = catalogConfig();
    Table workerA =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());
    Table workerB = catalog.catalog().loadTable(tableId); // stale handle before Worker A commits

    FileWriteResult fileA = writeFile(workerA, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(workerA, tableId, TestFixtures.FILE2SNAPSHOT1);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcomeA =
        doFn.commitRemaining(workerA, byPath(fileA, fileB));
    assertThat(digestOf(outcomeA), equalTo(commitDigest(fileA, fileB)));
    assertThat(outcomeA.committedFiles, hasSize(2));

    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcomeB =
        doFn.commitRemaining(workerB, byPath(fileB, fileA));
    assertThat(outcomeB.committedPaths, nullValue());

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(1));
    assertThat(
        verified.currentSnapshot().summary().get(AppendCommitTracker.COMMIT_DIGEST_KEY),
        equalTo(commitDigest(fileA, fileB)));
  }

  /**
   * When a retry bundle grows larger than the original committed batch (e.g. new files entered the
   * GBK bag before retry), only the uncommitted remainder must be committed and counted in metrics.
   */
  @Test
  public void testSupersetRetryCommitsOnlyUncommittedRemainder() throws Exception {
    TableIdentifier tableId = uniqueTableId("superset");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult fileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(table, tableId, TestFixtures.FILE2SNAPSHOT1);
    FileWriteResult fileC = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    // Attempt 1 commits [fileA, fileB].
    Pipeline p1 = Pipeline.create(PipelineOptionsFactory.create());
    p1.apply(Create.of(fileA, fileB)).apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    p1.run().waitUntilFinish();

    // Retry delivers a larger batch [fileA, fileB, fileC]; must commit and count only [fileC].
    Pipeline p2 = Pipeline.create(PipelineOptionsFactory.create());
    p2.apply(Create.of(fileA, fileB, fileC))
        .apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    PipelineResult retryResult = p2.run();
    retryResult.waitUntilFinish();

    assertThat(counter(retryResult, AppendFilesToTables.class, "snapshotsCreated"), equalTo(1L));
    assertThat(
        distributionCount(retryResult, RecordWriter.class, "committedDataFileRecordCount"),
        equalTo(1L));

    table.refresh();
    assertThat(Lists.newArrayList(table.snapshots()), hasSize(2));
    assertThat(
        table.currentSnapshot().summary().get(AppendCommitTracker.COMMIT_DIGEST_KEY),
        equalTo(commitDigest(fileC)));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(table).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE2SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  /**
   * When a retry bundle is split smaller than the original committed batch, every subset must be
   * skipped without duplicating data.
   */
  @Test
  public void testSubsetRetryIsSkipped() throws Exception {
    TableIdentifier tableId = uniqueTableId("subset");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult fileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(table, tableId, TestFixtures.FILE2SNAPSHOT1);

    Pipeline p1 = Pipeline.create(PipelineOptionsFactory.create());
    p1.apply(Create.of(fileA, fileB)).apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    p1.run().waitUntilFinish();

    // Split retry delivers only [fileA], then only [fileB].
    Pipeline p2 = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<KV<String, SnapshotInfo>> subsetA =
        p2.apply(Create.of(fileA)).apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    PAssert.that(subsetA).empty();
    p2.run().waitUntilFinish();

    Pipeline p3 = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<KV<String, SnapshotInfo>> subsetB =
        p3.apply(Create.of(fileB)).apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    PAssert.that(subsetB).empty();
    p3.run().waitUntilFinish();

    table.refresh();
    assertThat(Lists.newArrayList(table.snapshots()), hasSize(1));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(table).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE2SNAPSHOT1)
                .build()
                .toArray()));
  }

  /**
   * Concurrent partial overlap on stale metadata: Worker A commits [fileA, fileB] while Worker B
   * holds stale metadata and tries to commit [fileA, fileB, fileC]. Worker B must abort the full
   * batch inside SnapshotAncestryValidator, drop [fileA, fileB], and commit only [fileC].
   */
  @Test
  public void testConcurrentPartialOverlapOnStaleMetadataShrinksAndCommitsRemainder()
      throws Exception {
    TableIdentifier tableId = uniqueTableId("concurrent_partial");
    IcebergCatalogConfig catalog = catalogConfig();
    Table workerA =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());
    Table workerB = catalog.catalog().loadTable(tableId); // stale handle before Worker A commits

    FileWriteResult fileA = writeFile(workerA, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(workerA, tableId, TestFixtures.FILE2SNAPSHOT1);
    FileWriteResult fileC = writeFile(workerA, tableId, TestFixtures.FILE1SNAPSHOT2);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcomeA =
        doFn.commitRemaining(workerA, byPath(fileA, fileB));
    assertThat(digestOf(outcomeA), equalTo(commitDigest(fileA, fileB)));

    // Worker B enters on stale empty metadata with a larger batch [fileA, fileB, fileC].
    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcomeB =
        doFn.commitRemaining(workerB, byPath(fileA, fileB, fileC));
    assertThat(digestOf(outcomeB), equalTo(commitDigest(fileC)));
    assertThat(outcomeB.committedFiles, hasSize(1));
    assertThat(
        outcomeB.committedFiles.get(0).getSerializableDataFile().getPath(),
        equalTo(fileC.getSerializableDataFile().getPath()));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(2));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE2SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  /**
   * Mid-commit CAS conflict: attempt 1 passes validation on stale metadata, loses CAS to Worker A
   * committing [fileA], Iceberg retries attempt 2 which aborts via validator, and commitRemaining
   * shrinks to [fileB] and commits it cleanly.
   */
  @Test
  public void testMidCommitCasConflictShrinksAndCommitsRemainder() throws Exception {
    TableIdentifier tableId = uniqueTableId("cas_partial");
    IcebergCatalogConfig catalog = catalogConfig();
    Table workerA =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());
    Table baseWorkerB = catalog.catalog().loadTable(tableId);
    TableOperations realOps = ((HasTableOperations) baseWorkerB).operations();
    TableMetadata staleMetadata = realOps.current();

    FileWriteResult fileA = writeFile(workerA, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(workerA, tableId, TestFixtures.FILE1SNAPSHOT2);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    AtomicInteger commitCalls = new AtomicInteger(0);
    TableOperations racingOps = spy(realOps);
    doAnswer(inv -> commitCalls.get() == 0 ? staleMetadata : inv.callRealMethod())
        .when(racingOps)
        .refresh();
    doAnswer(
            inv -> {
              if (commitCalls.incrementAndGet() == 1) {
                doFn.commitRemaining(workerA, byPath(fileA));
                throw new CommitFailedException("simulated CAS conflict");
              }
              return inv.callRealMethod();
            })
        .when(racingOps)
        .commit(any(), any());
    Table workerB = new BaseTable(racingOps, baseWorkerB.name());

    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcomeB =
        doFn.commitRemaining(workerB, byPath(fileA, fileB));
    assertThat(digestOf(outcomeB), equalTo(commitDigest(fileB)));
    assertThat(outcomeB.committedFiles, hasSize(1));
    assertThat(commitCalls.get(), equalTo(2)); // 1 failed CAS + 1 shrunk commit

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(2));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  /**
   * Partial overlap spanning multiple prior snapshots (fileA in S1, fileB in S2, fileC new) must
   * skip both fileA and fileB and commit only fileC.
   */
  @Test
  public void testPartialOverlapAcrossMultiplePriorSnapshotsCommitsOnlyRemainder()
      throws Exception {
    TableIdentifier tableId = uniqueTableId("multi_snap_overlap");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult fileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(table, tableId, TestFixtures.FILE2SNAPSHOT1);
    FileWriteResult fileC = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");
    assertThat(doFn.commitRemaining(table, byPath(fileA)).committedPaths, notNullValue());
    assertThat(doFn.commitRemaining(table, byPath(fileB)).committedPaths, notNullValue());

    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcome =
        doFn.commitRemaining(table, byPath(fileA, fileB, fileC));
    assertThat(digestOf(outcome), equalTo(commitDigest(fileC)));
    assertThat(outcome.committedFiles, hasSize(1));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(3));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE2SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  /**
   * Retrying a file after it was deleted from the table must still skip it rather than resurrecting
   * deleted rows.
   */
  @Test
  public void testRetryAfterFileDeletedDoesNotResurrectRows() throws Exception {
    TableIdentifier tableId = uniqueTableId("no_resurrect");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult fileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");
    assertThat(doFn.commitRemaining(table, byPath(fileA)).committedPaths, notNullValue());

    // Delete fileA from the table.
    DeleteFiles delete = table.newDelete();
    delete.deleteFile(fileA.getDataFile(table.specs()));
    delete.commit();
    table.refresh();

    // Retry with [fileA, fileB] must NOT re-add fileA, and must commit only fileB.
    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcome =
        doFn.commitRemaining(table, byPath(fileA, fileB));
    assertThat(digestOf(outcome), equalTo(commitDigest(fileB)));
    assertThat(outcome.committedFiles, hasSize(1));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(TestFixtures.FILE1SNAPSHOT2.toArray()));
  }

  /**
   * Untagged foreign/legacy append snapshots are skipped without manifest reads, while snapshots
   * carrying {@code COMMIT_DIGEST_KEY} are verified against manifests on partial-overlap retry.
   */
  @Test
  public void testUntaggedAppendSkippedAndTaggedSnapshotVerifiedViaManifest() throws Exception {
    TableIdentifier tableId = uniqueTableId("untagged_and_tagged");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult foreignFile = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult taggedFile = writeFile(table, tableId, TestFixtures.FILE2SNAPSHOT1);
    FileWriteResult newFile = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    // Foreign/legacy APPEND without COMMIT_DIGEST_KEY is skipped during ancestry search.
    table.newAppend().appendFile(foreignFile.getDataFile(table.specs())).commit();
    // Beam-tagged snapshot with a different digest is checked via manifests on partial overlap.
    table
        .newAppend()
        .appendFile(taggedFile.getDataFile(table.specs()))
        .set(AppendCommitTracker.COMMIT_DIGEST_KEY, "other-commit-digest")
        .commit();
    table.refresh();

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");
    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcome =
        doFn.commitRemaining(table, byPath(taggedFile, newFile));
    assertThat(digestOf(outcome), equalTo(commitDigest(newFile)));
    assertThat(outcome.committedFiles, hasSize(1));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(3));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE2SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  @Test
  public void testMultiSpecConcurrentDuplicateAndSupersetRetryCleansUpManifests() throws Exception {
    TableIdentifier tableId = uniqueTableId("multispec");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult first = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);

    // Evolve partition spec and write two files under spec 1.
    table.updateSpec().addField("data").commit();
    table.refresh();
    Record partitionedRecord1 = TestFixtures.FILE1SNAPSHOT2.get(0);
    Record partitionedRecord2 = TestFixtures.FILE1SNAPSHOT2.get(1);
    FileWriteResult second = writePartitionedFile(table, tableId, partitionedRecord1);
    FileWriteResult third = writePartitionedFile(table, tableId, partitionedRecord2);

    Table workerA = catalog.catalog().loadTable(tableId);
    Table workerB = catalog.catalog().loadTable(tableId);
    Table workerC = catalog.catalog().loadTable(tableId);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    assertThat(doFn.commitRemaining(workerA, byPath(first, second)).committedPaths, notNullValue());
    File metadataDir = new File(URI.create(workerA.location()).getPath(), "metadata");
    Set<String> manifestsAfterWorkerA = listCustomManifests(metadataDir);
    assertThat(manifestsAfterWorkerA, hasSize(2));

    // Worker B enters on stale metadata with exact duplicate; aborts and deletes its temp
    // manifests.
    assertThat(doFn.commitRemaining(workerB, byPath(first, second)).committedPaths, nullValue());
    assertThat(listCustomManifests(metadataDir), equalTo(manifestsAfterWorkerA));

    // Worker C enters on stale metadata with superset [first, second, third]; aborts its multi-spec
    // attempt (cleaning up its temp manifests), drops [first, second] via v1 manifest verification,
    // and commits only [third] via single-spec appendDataFiles.
    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcomeC =
        doFn.commitRemaining(workerC, byPath(first, second, third));
    assertThat(digestOf(outcomeC), equalTo(commitDigest(third)));
    assertThat(outcomeC.committedFiles, hasSize(1));
    assertThat(listCustomManifests(metadataDir), equalTo(manifestsAfterWorkerA));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(2));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .add(partitionedRecord1)
                .add(partitionedRecord2)
                .build()
                .toArray()));
  }

  /**
   * When Iceberg throws {@link CommitStateUnknownException} during a multi-spec commit, caller-
   * written manifests must NOT be deleted because the commit may have landed on the catalog.
   */
  @Test
  public void testMultiSpecCommitStateUnknownPreservesManifestFiles() throws Exception {
    TableIdentifier tableId = uniqueTableId("multispec_unknown");
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult first = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    table.updateSpec().addField("data").commit();
    table.refresh();
    FileWriteResult second =
        writePartitionedFile(table, tableId, TestFixtures.FILE1SNAPSHOT2.get(0));

    Table loaded = catalog.catalog().loadTable(tableId);
    TableOperations failingOps = spy(((HasTableOperations) loaded).operations());
    doThrow(new CommitStateUnknownException(new RuntimeException("network timeout")))
        .when(failingOps)
        .commit(any(), any());
    Table failingTable = new BaseTable(failingOps, loaded.name());

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    assertThrows(
        CommitStateUnknownException.class,
        () -> doFn.commitRemaining(failingTable, byPath(first, second)));

    File metadataDir = new File(URI.create(loaded.location()).getPath(), "metadata");
    assertThat(listCustomManifests(metadataDir), hasSize(2));
  }

  /**
   * Encrypted v3 Iceberg tables encrypt both manifest lists and manifests; superset retry
   * verification must decrypt them through {@code EncryptingFileIO} and commit only the remainder.
   */
  @Test
  public void testEncryptedTableSupersetRetryDecryptsManifestsAndCommitsRemainder()
      throws Exception {
    TableIdentifier tableId = uniqueTableId("encrypted_retry");
    IcebergCatalogConfig encryptedCatalog =
        IcebergCatalogConfig.builder()
            .setCatalogName("encrypted")
            .setCatalogProperties(
                ImmutableMap.<String, String>builder()
                    .put(CatalogProperties.CATALOG_IMPL, EncryptedTestCatalog.class.getName())
                    .put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.location)
                    .put(CatalogProperties.ENCRYPTION_KMS_IMPL, TestKms.class.getName())
                    .build())
            .build();
    Table table =
        encryptedCatalog
            .catalog()
            .createTable(
                tableId,
                TestFixtures.SCHEMA,
                PartitionSpec.unpartitioned(),
                ImmutableMap.of(
                    TableProperties.FORMAT_VERSION,
                    "3",
                    TableProperties.ENCRYPTION_TABLE_KEY,
                    TestKms.MASTER_KEY_ID));

    FileWriteResult fileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(encryptedCatalog, "manifest-prefix");

    assertThat(digestOf(doFn.commitRemaining(table, byPath(fileA))), equalTo(commitDigest(fileA)));
    table.refresh();

    // Superset retry [fileA, fileB] triggers hash match on fileA -> encrypted manifest
    // verification.
    AppendFilesToTables.AppendFilesToTablesDoFn.CommitOutcome outcome =
        doFn.commitRemaining(table, byPath(fileA, fileB));
    assertThat(digestOf(outcome), equalTo(commitDigest(fileB)));
    assertThat(outcome.committedFiles, hasSize(1));

    Table verified = encryptedCatalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(2));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(
            ImmutableList.<Record>builder()
                .addAll(TestFixtures.FILE1SNAPSHOT1)
                .addAll(TestFixtures.FILE1SNAPSHOT2)
                .build()
                .toArray()));
  }

  private static Set<String> listCustomManifests(File metadataDir) {
    String[] files = metadataDir.list((dir, name) -> name.startsWith("manifest-prefix-"));
    if (files == null) {
      return Collections.emptySet();
    }
    return Arrays.stream(files).collect(Collectors.toSet());
  }
}
