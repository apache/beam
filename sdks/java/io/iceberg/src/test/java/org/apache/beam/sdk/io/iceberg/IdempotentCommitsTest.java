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
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link IdempotentCommits}. */
@RunWith(JUnit4.class)
public class IdempotentCommitsTest {

  private static final String COMMIT_ID_KEY = "beam.test-commit-id";

  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private HadoopCatalog catalog;
  private TableIdentifier tableId;

  @Before
  public void setUp() {
    catalog = new HadoopCatalog(new Configuration(), temp.getRoot().getAbsolutePath());
    tableId = TableIdentifier.of("db", "tbl_" + UUID.randomUUID().toString().replace("-", ""));
    catalog.createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());
  }

  private DataFile writeDataFile(Table table, List<Record> records) throws IOException {
    RecordWriter writer =
        new RecordWriter(table, FileFormat.PARQUET, "file_" + UUID.randomUUID(), null);
    for (Record record : records) {
      writer.write(record);
    }
    writer.close();
    return writer.getDataFile();
  }

  @Test
  public void testCommitIdForPathsIsOrderIndependentAndDelimiterSafe() {
    String id1 = IdempotentCommits.commitIdForPaths(Arrays.asList("a/b", "c/d"));
    String id2 = IdempotentCommits.commitIdForPaths(Arrays.asList("c/d", "a/b"));
    assertThat(id1, equalTo(id2));

    String split1 = IdempotentCommits.commitIdForPaths(Arrays.asList("ab", "c"));
    String split2 = IdempotentCommits.commitIdForPaths(Arrays.asList("a", "bc"));
    assertThat(split1, not(equalTo(split2)));
  }

  @Test
  public void testCommitIfAbsentSkipsDuplicateOnStaleTableHandle() throws IOException {
    Table workerA = catalog.loadTable(tableId);
    Table workerB = catalog.loadTable(tableId); // stale handle at empty table state

    DataFile file = writeDataFile(workerA, TestFixtures.FILE1SNAPSHOT1);
    String commitId = IdempotentCommits.commitIdForPaths(ImmutableList.of(file.location()));

    assertTrue(
        IdempotentCommits.commitIfAbsent(
            workerA.newAppend().appendFile(file), COMMIT_ID_KEY, commitId));

    // Worker B still sees no current snapshot before commit(); Iceberg refreshes inside commit()
    // and the ancestry validator aborts the duplicate.
    assertFalse(
        IdempotentCommits.commitIfAbsent(
            workerB.newAppend().appendFile(file), COMMIT_ID_KEY, commitId));

    Table verified = catalog.loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(1));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testCommitIfAbsentSkipsDuplicateAfterCasConflictRetry() throws IOException {
    Table workerA = catalog.loadTable(tableId);
    Table baseWorkerB = catalog.loadTable(tableId);
    TableOperations realOps = ((HasTableOperations) baseWorkerB).operations();
    TableMetadata staleMetadata = realOps.current();

    DataFile file = writeDataFile(workerA, TestFixtures.FILE1SNAPSHOT1);
    String commitId = IdempotentCommits.commitIdForPaths(ImmutableList.of(file.location()));

    // Simulate both workers entering apply() on the exact same base metadata:
    // attempt 1 sees stale metadata, Worker A wins the catalog CAS during Worker B's commit(),
    // and Worker B receives CommitFailedException; attempt 2 refreshes onto Worker A's snapshot
    // and aborts via SnapshotAncestryValidator.
    AtomicInteger commitAttempts = new AtomicInteger(0);
    TableOperations racingOps =
        new DelegatingTableOperations(realOps) {
          @Override
          public TableMetadata refresh() {
            if (commitAttempts.get() == 0) {
              return staleMetadata;
            }
            return super.refresh();
          }

          @Override
          public void commit(TableMetadata base, TableMetadata metadata) {
            if (commitAttempts.incrementAndGet() == 1) {
              assertTrue(
                  IdempotentCommits.commitIfAbsent(
                      workerA.newAppend().appendFile(file), COMMIT_ID_KEY, commitId));
              throw new CommitFailedException("simulated CAS conflict");
            }
            super.commit(base, metadata);
          }
        };
    Table workerB = new BaseTable(racingOps, baseWorkerB.name());

    assertFalse(
        IdempotentCommits.commitIfAbsent(
            workerB.newAppend().appendFile(file), COMMIT_ID_KEY, commitId));
    assertThat(commitAttempts.get(), equalTo(1));

    Table verified = catalog.loadTable(tableId);
    assertThat(Lists.newArrayList(verified.snapshots()), hasSize(1));
    assertThat(
        ImmutableList.copyOf(IcebergGenerics.read(verified).build()),
        containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testCommitIfAbsentSkipsDuplicateAfterInterveningCommit() throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile file1 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile file2 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);
    String commitId1 = IdempotentCommits.commitIdForPaths(ImmutableList.of(file1.location()));

    assertTrue(
        IdempotentCommits.commitIfAbsent(
            table.newAppend().appendFile(file1), COMMIT_ID_KEY, commitId1));

    // Unrelated intervening commit becomes the new currentSnapshot().
    table.newAppend().appendFile(file2).commit();

    // Retry of batch 1 must still be detected across the full ancestry.
    assertFalse(
        IdempotentCommits.commitIfAbsent(
            table.newAppend().appendFile(file1), COMMIT_ID_KEY, commitId1));

    table.refresh();
    assertThat(Lists.newArrayList(table.snapshots()), hasSize(2));
  }

  @Test
  public void testCommitValidatedRethrowsUnrelatedValidationException() throws IOException {
    Table baseTable = catalog.loadTable(tableId);
    TableOperations realOps = ((HasTableOperations) baseTable).operations();
    TableOperations failingOps =
        new DelegatingTableOperations(realOps) {
          @Override
          public TableMetadata refresh() {
            throw new ValidationException("unrelated metadata validation error");
          }
        };
    Table table = new BaseTable(failingOps, baseTable.name());
    AppendFiles update = table.newAppend();

    ValidationException thrown =
        assertThrows(
            ValidationException.class,
            () -> IdempotentCommits.commitValidated(update, ancestors -> true));
    assertThat(thrown.getMessage(), equalTo("unrelated metadata validation error"));
  }

  @Test
  public void testFindCommittedSnapshotIgnoresConcurrentForeignCommit() throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile file1 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile file2 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);
    String commitId1 = IdempotentCommits.commitIdForPaths(ImmutableList.of(file1.location()));

    assertTrue(
        IdempotentCommits.commitIfAbsent(
            table.newAppend().appendFile(file1), COMMIT_ID_KEY, commitId1));
    long ourSnapshotId = table.currentSnapshot().snapshotId();

    // Concurrent writer commits another snapshot on top.
    table.newAppend().appendFile(file2).commit();
    assertThat(table.currentSnapshot().snapshotId(), not(equalTo(ourSnapshotId)));

    Snapshot found = IdempotentCommits.findCommittedSnapshot(table, COMMIT_ID_KEY, commitId1);
    assertThat(found.snapshotId(), equalTo(ourSnapshotId));
  }

  @Test
  public void testFindCommittedSnapshotRefreshesWhenTableIsStale() throws IOException {
    Table writer = catalog.loadTable(tableId);
    Table staleReader = catalog.loadTable(tableId); // still at empty table state

    DataFile file = writeDataFile(writer, TestFixtures.FILE1SNAPSHOT1);
    String commitId = IdempotentCommits.commitIdForPaths(ImmutableList.of(file.location()));
    assertTrue(
        IdempotentCommits.commitIfAbsent(
            writer.newAppend().appendFile(file), COMMIT_ID_KEY, commitId));
    long committedId = writer.currentSnapshot().snapshotId();

    Snapshot found = IdempotentCommits.findCommittedSnapshot(staleReader, COMMIT_ID_KEY, commitId);
    assertThat(found.snapshotId(), equalTo(committedId));
  }

  @Test
  public void testFindCommittedSnapshotThrowsWhenMissing() throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile file = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    // Commit an unrelated snapshot so currentSnapshot() is non-null, yet lacks our commit ID.
    table.newAppend().appendFile(file).commit();

    assertThrows(
        IllegalStateException.class,
        () -> IdempotentCommits.findCommittedSnapshot(table, COMMIT_ID_KEY, "missing-commit-id"));
  }

  private abstract static class DelegatingTableOperations implements TableOperations {
    private final TableOperations delegate;

    DelegatingTableOperations(TableOperations delegate) {
      this.delegate = delegate;
    }

    @Override
    public TableMetadata current() {
      return delegate.current();
    }

    @Override
    public TableMetadata refresh() {
      return delegate.refresh();
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      delegate.commit(base, metadata);
    }

    @Override
    public FileIO io() {
      return delegate.io();
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return delegate.metadataFileLocation(fileName);
    }

    @Override
    public LocationProvider locationProvider() {
      return delegate.locationProvider();
    }

    @Override
    public EncryptionManager encryption() {
      return delegate.encryption();
    }

    @Override
    public TableOperations temp(TableMetadata uncommittedMetadata) {
      return delegate.temp(uncommittedMetadata);
    }

    @Override
    public long newSnapshotId() {
      return delegate.newSnapshotId();
    }
  }
}
