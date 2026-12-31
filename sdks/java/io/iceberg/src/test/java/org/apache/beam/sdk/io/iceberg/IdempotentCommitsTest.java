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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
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
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopCatalog;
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

  private static boolean commitWithId(Table table, DataFile file, String commitId) {
    AppendFiles append = table.newAppend().appendFile(file).set(COMMIT_ID_KEY, commitId);
    return IdempotentCommits.commitIf(
        append,
        ancestors ->
            IdempotentCommits.findSnapshotWithProperty(ancestors, COMMIT_ID_KEY, commitId) == null);
  }

  @Test
  public void testDigestForPathsIsOrderIndependentDeduplicatedAndDelimiterSafe() {
    assertThat(
        IdempotentCommits.digestForPaths(Arrays.asList("a/b", "c/d")),
        equalTo(IdempotentCommits.digestForPaths(Arrays.asList("c/d", "a/b"))));
    assertThat(
        IdempotentCommits.digestForPaths(Arrays.asList("a/b", "a/b", "c/d")),
        equalTo(IdempotentCommits.digestForPaths(Arrays.asList("a/b", "c/d"))));
    assertThat(
        IdempotentCommits.digestForPaths(Arrays.asList("ab", "c")),
        not(equalTo(IdempotentCommits.digestForPaths(Arrays.asList("a", "bc")))));
    assertThrows(
        IllegalArgumentException.class,
        () -> IdempotentCommits.digestForPaths(Collections.emptyList()));
  }

  @Test
  public void testCommitIfSkipsDuplicateOnStaleHandleAndAfterInterveningCommit()
      throws IOException {
    Table workerA = catalog.loadTable(tableId);
    Table workerB = catalog.loadTable(tableId); // stale handle at empty table state

    DataFile file1 = writeDataFile(workerA, TestFixtures.FILE1SNAPSHOT1);
    DataFile file2 = writeDataFile(workerA, TestFixtures.FILE1SNAPSHOT2);
    String commitId1 = IdempotentCommits.digestForPaths(ImmutableList.of(file1.location()));

    assertTrue(commitWithId(workerA, file1, commitId1));
    // Stale worker refreshes inside commit() and aborts via SnapshotAncestryValidator.
    assertFalse(commitWithId(workerB, file1, commitId1));

    // Unrelated commit becomes HEAD; retry of batch 1 still skips across ancestry.
    workerA.newAppend().appendFile(file2).commit();
    assertFalse(commitWithId(workerA, file1, commitId1));

    Table verified = catalog.loadTable(tableId);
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

  @Test
  public void testCommitIfSkipsDuplicateAfterCasConflictRetry() throws IOException {
    Table workerA = catalog.loadTable(tableId);
    Table baseWorkerB = catalog.loadTable(tableId);
    TableOperations realOps = ((HasTableOperations) baseWorkerB).operations();
    TableMetadata staleMetadata = realOps.current();

    DataFile file = writeDataFile(workerA, TestFixtures.FILE1SNAPSHOT1);
    String commitId = IdempotentCommits.digestForPaths(ImmutableList.of(file.location()));

    // Attempt 1 sees stale metadata and loses CAS to Worker A; attempt 2 refreshes onto Worker A's
    // snapshot and aborts via SnapshotAncestryValidator.
    AtomicInteger commitAttempts = new AtomicInteger(0);
    TableOperations racingOps = spy(realOps);
    doAnswer(inv -> commitAttempts.get() == 0 ? staleMetadata : inv.callRealMethod())
        .when(racingOps)
        .refresh();
    doAnswer(
            inv -> {
              if (commitAttempts.incrementAndGet() == 1) {
                assertTrue(commitWithId(workerA, file, commitId));
                throw new CommitFailedException("simulated CAS conflict");
              }
              return inv.callRealMethod();
            })
        .when(racingOps)
        .commit(any(), any());
    Table workerB = new BaseTable(racingOps, baseWorkerB.name());

    assertFalse(commitWithId(workerB, file, commitId));
    assertThat(commitAttempts.get(), equalTo(1));
    assertThat(Lists.newArrayList(catalog.loadTable(tableId).snapshots()), hasSize(1));
  }

  @Test
  public void testCommitIfRethrowsUnrelatedValidationException() {
    Table baseTable = catalog.loadTable(tableId);
    TableOperations failingOps = spy(((HasTableOperations) baseTable).operations());
    doThrow(new ValidationException("unrelated metadata validation error"))
        .when(failingOps)
        .refresh();
    Table table = new BaseTable(failingOps, baseTable.name());

    ValidationException thrown =
        assertThrows(
            ValidationException.class,
            () -> IdempotentCommits.commitIf(table.newAppend(), ancestors -> true));
    assertThat(thrown.getMessage(), equalTo("unrelated metadata validation error"));
  }

  @Test
  public void testLoadSnapshotWithPropertyHandlesForeignCommitStaleTableRollbackAndMissing()
      throws IOException {
    Table writer = catalog.loadTable(tableId);
    Table staleReader = catalog.loadTable(tableId);

    DataFile file0 = writeDataFile(writer, TestFixtures.FILE1SNAPSHOT1);
    DataFile file1 = writeDataFile(writer, TestFixtures.FILE2SNAPSHOT1);
    DataFile file2 = writeDataFile(writer, TestFixtures.FILE1SNAPSHOT2);

    writer.newAppend().appendFile(file0).commit();
    long rollbackTargetId = writer.currentSnapshot().snapshotId();

    String commitId1 = IdempotentCommits.digestForPaths(ImmutableList.of(file1.location()));
    assertTrue(commitWithId(writer, file1, commitId1));
    long ourSnapshotId = writer.currentSnapshot().snapshotId();

    // Stale handle refreshes once and finds the snapshot.
    Snapshot fromStale =
        IdempotentCommits.loadSnapshotWithProperty(staleReader, COMMIT_ID_KEY, commitId1);
    assertThat(fromStale.snapshotId(), equalTo(ourSnapshotId));

    // Foreign commit advances HEAD; lookup still returns our snapshot, not HEAD.
    writer.newAppend().appendFile(file2).commit();
    assertThat(writer.currentSnapshot().snapshotId(), not(equalTo(ourSnapshotId)));
    assertThat(
        IdempotentCommits.loadSnapshotWithProperty(writer, COMMIT_ID_KEY, commitId1).snapshotId(),
        equalTo(ourSnapshotId));

    // Concurrent rollback detaches our snapshot from current ancestry; fallback still finds it.
    writer.manageSnapshots().rollbackTo(rollbackTargetId).commit();
    assertThat(
        IdempotentCommits.loadSnapshotWithProperty(writer, COMMIT_ID_KEY, commitId1).snapshotId(),
        equalTo(ourSnapshotId));

    // Missing commit ID throws rather than falling back to currentSnapshot().
    assertThrows(
        IllegalStateException.class,
        () ->
            IdempotentCommits.loadSnapshotWithProperty(writer, COMMIT_ID_KEY, "missing-commit-id"));
  }
}
