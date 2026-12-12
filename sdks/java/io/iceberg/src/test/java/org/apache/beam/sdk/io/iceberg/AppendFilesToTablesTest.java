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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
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
    TableIdentifier tableId =
        TableIdentifier.of("default", "retry_" + UUID.randomUUID().toString().replace("-", ""));
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    FileWriteResult batch1FileA = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult batch1FileB = writeFile(table, tableId, TestFixtures.FILE2SNAPSHOT1);
    FileWriteResult interveningFile = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT2);

    // 1. Commit batch 1.
    Pipeline p1 = Pipeline.create(PipelineOptionsFactory.create());
    p1.apply(Create.of(batch1FileA, batch1FileB))
        .apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    p1.run().waitUntilFinish();

    // 2. Another writer commits an intervening snapshot so batch 1 is no longer currentSnapshot().
    table.refresh();
    table.newAppend().appendFile(interveningFile.getDataFile(table.specs())).commit();

    // 3. Retry batch 1 (even in reversed order); must skip and emit no SnapshotInfo.
    Pipeline p2 = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<KV<String, SnapshotInfo>> retrySnapshots =
        p2.apply(Create.of(batch1FileB, batch1FileA))
            .apply(new AppendFilesToTables(catalog, "manifest-prefix"));
    PAssert.that(retrySnapshots).empty();
    p2.run().waitUntilFinish();

    table.refresh();
    assertThat(Lists.newArrayList(table.snapshots()), hasSize(2));
    List<Record> expected =
        ImmutableList.<Record>builder()
            .addAll(TestFixtures.FILE1SNAPSHOT1)
            .addAll(TestFixtures.FILE2SNAPSHOT1)
            .addAll(TestFixtures.FILE1SNAPSHOT2)
            .build();
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(table).build()),
        containsInAnyOrder(expected.toArray()));
  }

  @Test
  public void testConcurrentDuplicateOnStaleMetadataIsSkipped() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "stale_" + UUID.randomUUID().toString().replace("-", ""));
    IcebergCatalogConfig catalog = catalogConfig();
    Table workerA =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());
    // Worker B loads the table before Worker A commits (stale metadata).
    Table workerB = catalog.catalog().loadTable(tableId);

    FileWriteResult fileA = writeFile(workerA, tableId, TestFixtures.FILE1SNAPSHOT1);
    FileWriteResult fileB = writeFile(workerA, tableId, TestFixtures.FILE2SNAPSHOT1);
    List<FileWriteResult> batch = Arrays.asList(fileA, fileB);
    String commitId =
        IdempotentCommits.commitIdForPaths(
            Arrays.asList(
                fileA.getSerializableDataFile().getPath(),
                fileB.getSerializableDataFile().getPath()));

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    assertTrue(doFn.appendDataFiles(workerA, batch, commitId));
    // Worker B still has stale metadata; Iceberg refreshes inside commit() and validator aborts.
    assertFalse(doFn.appendDataFiles(workerB, Arrays.asList(fileB, fileA), commitId));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(1));
    assertThat(
        verified.currentSnapshot().summary().get(AppendFilesToTables.COMMIT_ID_KEY),
        equalTo(commitId));
    List<Record> expected =
        ImmutableList.<Record>builder()
            .addAll(TestFixtures.FILE1SNAPSHOT1)
            .addAll(TestFixtures.FILE2SNAPSHOT1)
            .build();
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(expected.toArray()));
  }

  @Test
  public void testMultiSpecConcurrentDuplicateIsSkippedAndCleansUpManifests() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "multispec_" + UUID.randomUUID().toString().replace("-", ""));
    IcebergCatalogConfig catalog = catalogConfig();
    Table table =
        catalog.catalog().createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());

    // One file under spec 0 (unpartitioned)...
    FileWriteResult first = writeFile(table, tableId, TestFixtures.FILE1SNAPSHOT1);

    // ...evolve partition spec and write a second file under spec 1.
    table.updateSpec().addField("data").commit();
    table.refresh();
    // Write records sharing one partition value under the evolved spec.
    Record partitionedRecord = TestFixtures.FILE1SNAPSHOT2.get(0);
    PartitionKey pk = new PartitionKey(table.spec(), table.schema());
    pk.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(partitionedRecord));
    RecordWriter partitionedWriter =
        new RecordWriter(table, FileFormat.PARQUET, "data_" + UUID.randomUUID(), pk);
    partitionedWriter.write(partitionedRecord);
    partitionedWriter.close();
    FileWriteResult second =
        FileWriteResult.builder()
            .setTableIdentifier(tableId)
            .setSerializableDataFile(
                SerializableDataFile.from(partitionedWriter.getDataFile(), table.specs()))
            .build();

    Table workerA = catalog.catalog().loadTable(tableId);
    Table workerB = catalog.catalog().loadTable(tableId);

    List<FileWriteResult> batch = Arrays.asList(first, second);
    String commitId =
        IdempotentCommits.commitIdForPaths(
            Arrays.asList(
                first.getSerializableDataFile().getPath(),
                second.getSerializableDataFile().getPath()));

    AppendFilesToTables.AppendFilesToTablesDoFn doFn =
        new AppendFilesToTables.AppendFilesToTablesDoFn(catalog, "manifest-prefix");

    assertTrue(doFn.appendManifestFiles(workerA, batch, commitId));

    File metadataDir = new File(URI.create(workerA.location()).getPath(), "metadata");
    Set<String> manifestsAfterWorkerA = listCustomManifests(metadataDir);
    assertThat(manifestsAfterWorkerA, hasSize(2));

    // Worker B enters appendManifestFiles() on stale metadata; commit must abort and delete the
    // temporary manifests Worker B wrote.
    assertFalse(doFn.appendManifestFiles(workerB, batch, commitId));
    assertThat(listCustomManifests(metadataDir), equalTo(manifestsAfterWorkerA));

    Table verified = catalog.catalog().loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(1));
    List<Record> expected =
        ImmutableList.<Record>builder()
            .addAll(TestFixtures.FILE1SNAPSHOT1)
            .add(partitionedRecord)
            .build();
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(expected.toArray()));
  }

  private static Set<String> listCustomManifests(File metadataDir) {
    String[] files = metadataDir.list((dir, name) -> name.startsWith("manifest-prefix-"));
    if (files == null) {
      return Collections.emptySet();
    }
    return Arrays.stream(files).collect(Collectors.toSet());
  }
}
