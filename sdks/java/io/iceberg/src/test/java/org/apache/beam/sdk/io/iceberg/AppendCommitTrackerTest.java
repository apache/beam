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
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.util.SnapshotUtil;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link AppendCommitTracker}. */
@RunWith(JUnit4.class)
public class AppendCommitTrackerTest {

  private static final String COMMIT_DIGEST_KEY = "beam.test-commit-digest";

  @Rule public TemporaryFolder temp = new TemporaryFolder();

  private HadoopCatalog catalog;
  private TableIdentifier tableId;
  private AppendCommitTracker tracker;

  @Before
  public void setUp() {
    AppendCommitTracker.invalidateCache();
    catalog = new HadoopCatalog(new Configuration(), temp.getRoot().getAbsolutePath());
    tableId = TableIdentifier.of("db", "tbl_" + UUID.randomUUID().toString().replace("-", ""));
    catalog.createTable(tableId, TestFixtures.SCHEMA, PartitionSpec.unpartitioned());
    tracker = new AppendCommitTracker(COMMIT_DIGEST_KEY, 128);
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
  public void testCreateUsesExpectedKey() {
    AppendCommitTracker appendTracker = AppendCommitTracker.create();
    assertThat(appendTracker.commitDigestKey(), equalTo(AppendCommitTracker.COMMIT_DIGEST_KEY));

    AppendCommitTracker.PendingCommitPaths pending =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList("gs://b/a.parquet"));
    assertThat(
        appendTracker.summaryPropertiesFor(pending),
        equalTo(ImmutableMap.of(AppendCommitTracker.COMMIT_DIGEST_KEY, pending.digest())));
  }

  @Test
  public void testPendingCommitPathsAndIntersectsSorted() {
    assertThrows(
        IllegalArgumentException.class,
        () -> AppendCommitTracker.PendingCommitPaths.of(Collections.emptyList()));

    List<String> mutablePaths =
        new ArrayList<>(Arrays.asList("gs://b/a.parquet", "gs://b/c.parquet", "gs://b/b.parquet"));
    AppendCommitTracker.PendingCommitPaths pending =
        AppendCommitTracker.PendingCommitPaths.of(mutablePaths);
    mutablePaths.clear(); // verify defensive copy

    Map<String, String> summaryProperties = tracker.summaryPropertiesFor(pending);
    assertThat(summaryProperties, equalTo(ImmutableMap.of(COMMIT_DIGEST_KEY, pending.digest())));

    // Order-independent and deduplicated.
    AppendCommitTracker.PendingCommitPaths reordered =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(
                "gs://b/b.parquet", "gs://b/a.parquet", "gs://b/c.parquet", "gs://b/a.parquet"));
    assertThat(reordered.digest(), equalTo(pending.digest()));
    assertThat(tracker.summaryPropertiesFor(reordered), equalTo(summaryProperties));

    // Summary properties map is immutable.
    assertThrows(
        UnsupportedOperationException.class, () -> summaryProperties.put("extra", "value"));

    int[] withNegatives = new int[] {Integer.MIN_VALUE, -42, 0, 17, Integer.MAX_VALUE};
    assertTrue(AppendCommitTracker.intersectsSorted(withNegatives, new int[] {Integer.MIN_VALUE}));
    assertTrue(AppendCommitTracker.intersectsSorted(withNegatives, new int[] {-42}));
    assertFalse(AppendCommitTracker.intersectsSorted(withNegatives, new int[] {-41, 1}));
  }

  @Test
  public void testFindAlreadyCommittedVerifiesExactPathsOnHashCollision() throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile committedFile = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile otherFile = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);

    // Commit committedFile, then seed the cache with otherFile's 32-bit hash for that snapshot
    // to simulate a 32-bit hash collision.
    table
        .newAppend()
        .appendFile(committedFile)
        .set(COMMIT_DIGEST_KEY, "other-commit-digest")
        .commit();
    AppendCommitTracker.PendingCommitPaths otherPending =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(otherFile.location()));
    tracker.cacheCommittedSnapshot(table, table.currentSnapshot(), otherPending);

    AppendCommitTracker.SearchResult result = tracker.findAlreadyCommitted(table, otherPending);

    // Exact manifest verification proves otherFile was NOT actually committed.
    assertThat(result.committedPaths(), empty());
    assertThat(
        result.searchedThrough(), not(equalTo(AppendCommitTracker.SnapshotCursor.EMPTY_TABLE)));
  }

  @Test
  public void testFindAlreadyCommittedReadsManifestsAndAvoidsIoOnWarmCacheHit() throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile file1 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile file2 = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);
    DataFile file3 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);

    AppendCommitTracker.PendingCommitPaths batch12 =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(file1.location(), file2.location()));
    AppendFiles append = table.newAppend().appendFile(file1).appendFile(file2);
    tracker.summaryPropertiesFor(batch12).forEach(append::set);
    append.commit();

    assertThat(AppendCommitTracker.cacheSize(), equalTo(0L));

    // Query with partial overlap (file2 committed, file3 new) populates the manifest cache.
    AppendCommitTracker.PendingCommitPaths batch23 =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(file2.location(), file3.location()));
    AppendCommitTracker.SearchResult firstScan = tracker.findAlreadyCommitted(table, batch23);

    assertThat(firstScan.committedPaths(), containsInAnyOrder(file2.location()));
    assertThat(AppendCommitTracker.cacheSize(), equalTo(1L));

    // Second query for disjoint file3 hits the warm cache with zero FileIO calls.
    FileIO spyIo = spy(table.io());
    Table spyTable = spy(table);
    org.mockito.Mockito.when(spyTable.io()).thenReturn(spyIo);
    org.mockito.Mockito.when(spyTable.encryption()).thenReturn(null);

    AppendCommitTracker.PendingCommitPaths batch3 =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(file3.location()));
    AppendCommitTracker.SearchResult secondScan = tracker.findAlreadyCommitted(spyTable, batch3);
    assertThat(secondScan.committedPaths(), empty());
    verifyNoMoreInteractions(spyIo);
  }

  /**
   * When MergeAppend merges older manifests into a new snapshot's manifest, the hash cache must
   * index only the files ADDED by that snapshot rather than EXISTING entries from earlier commits.
   */
  @Test
  public void testManifestScanOnMergedManifestCachesOnlyAddedFiles() throws IOException {
    TableIdentifier mergedTableId =
        TableIdentifier.of("db", "merged_" + UUID.randomUUID().toString().replace("-", ""));
    Table table =
        catalog.createTable(
            mergedTableId,
            TestFixtures.SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));

    DataFile file1 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile file2 = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);
    DataFile file3 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);

    AppendCommitTracker.PendingCommitPaths pending1 =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(file1.location()));
    AppendFiles append1 = table.newAppend().appendFile(file1);
    tracker.summaryPropertiesFor(pending1).forEach(append1::set);
    append1.commit();

    // Second append triggers MergeAppend to merge file1's manifest (EXISTING) with file2 (ADDED).
    AppendCommitTracker.PendingCommitPaths pending2 =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(file2.location()));
    AppendFiles append2 = table.newAppend().appendFile(file2);
    tracker.summaryPropertiesFor(pending2).forEach(append2::set);
    append2.commit();
    Snapshot mergedSnapshot = table.currentSnapshot();

    AppendCommitTracker.SearchResult result =
        tracker.findAlreadyCommitted(
            table,
            AppendCommitTracker.PendingCommitPaths.of(
                Arrays.asList(file2.location(), file3.location())));

    assertThat(result.committedPaths(), containsInAnyOrder(file2.location()));
    // Cached hashes for the merged snapshot should contain only file2 (1 entry), not file1.
    int[] cached = AppendCommitTracker.cachedHashes(table, mergedSnapshot);
    assertThat(cached, notNullValue());
    assertThat(cached.length, equalTo(1));
  }

  @Test
  public void testUntaggedSnapshotsSkippedWithoutIo() throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile untaggedFile = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile taggedFile = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);

    // Untagged foreign/legacy APPEND snapshot without COMMIT_DIGEST_KEY.
    table.newAppend().appendFile(untaggedFile).commit();

    FileIO spyIo = spy(table.io());
    Table spyTable = spy(table);
    org.mockito.Mockito.when(spyTable.io()).thenReturn(spyIo);
    org.mockito.Mockito.when(spyTable.encryption()).thenReturn(null);

    AppendCommitTracker.SearchResult untaggedResult =
        tracker.findAlreadyCommitted(
            spyTable,
            AppendCommitTracker.PendingCommitPaths.of(
                Collections.singletonList(untaggedFile.location())));
    assertThat(untaggedResult.committedPaths(), empty());
    assertThat(AppendCommitTracker.cacheSize(), equalTo(0L));
    verifyNoMoreInteractions(spyIo);

    // Tagged snapshot carrying COMMIT_DIGEST_KEY is checked and detects committed files.
    table.newAppend().appendFile(taggedFile).set(COMMIT_DIGEST_KEY, "other-commit-digest").commit();

    AppendCommitTracker.SearchResult taggedResult =
        tracker.findAlreadyCommitted(
            table,
            AppendCommitTracker.PendingCommitPaths.of(
                Arrays.asList(untaggedFile.location(), taggedFile.location())));
    assertThat(taggedResult.committedPaths(), containsInAnyOrder(taggedFile.location()));
    assertThat(AppendCommitTracker.cacheSize(), equalTo(1L));
  }

  @Test
  public void testMaxManifestLookbackCapsHashChecksWhileKeepingWholeSnapshotDigestUncapped()
      throws IOException {
    Table table = catalog.loadTable(tableId);
    AppendCommitTracker boundedTracker =
        new AppendCommitTracker(COMMIT_DIGEST_KEY, /* maxManifestLookbackSnapshots= */ 1);

    DataFile digestFileA = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);
    DataFile digestFileB = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);
    DataFile oldFileA = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile oldFileB = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);
    DataFile newFileA = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);
    DataFile newFileB = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile uncommitted = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);

    // s1 (oldest): tracked snapshot behind two newer snapshots.
    AppendCommitTracker.PendingCommitPaths pendingDigest =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(digestFileA.location(), digestFileB.location()));
    AppendFiles append1 = table.newAppend().appendFile(digestFileA).appendFile(digestFileB);
    boundedTracker.summaryPropertiesFor(pendingDigest).forEach(append1::set);
    append1.commit();

    // s2: older tracked snapshot (beyond maxManifestLookbackSnapshots = 1).
    AppendCommitTracker.PendingCommitPaths pendingOld =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(oldFileA.location(), oldFileB.location()));
    AppendFiles append2 = table.newAppend().appendFile(oldFileA).appendFile(oldFileB);
    boundedTracker.summaryPropertiesFor(pendingOld).forEach(append2::set);
    append2.commit();

    // s3 (newest): consumes the 1 manifest lookback slot.
    AppendCommitTracker.PendingCommitPaths pendingNew =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(newFileA.location(), newFileB.location()));
    AppendFiles append3 = table.newAppend().appendFile(newFileA).appendFile(newFileB);
    boundedTracker.summaryPropertiesFor(pendingNew).forEach(append3::set);
    append3.commit();

    // Partial overlap against s2 is skipped because s3 already used the 1 lookback slot.
    AppendCommitTracker.SearchResult cappedResult =
        boundedTracker.findAlreadyCommitted(
            table,
            AppendCommitTracker.PendingCommitPaths.of(
                Arrays.asList(oldFileA.location(), uncommitted.location())));
    assertThat(cappedResult.committedPaths(), empty());
    assertThat(AppendCommitTracker.cacheSize(), equalTo(1L));

    // Partial overlap against s3 (within the cap) is detected.
    AppendCommitTracker.SearchResult withinCapResult =
        boundedTracker.findAlreadyCommitted(
            table,
            AppendCommitTracker.PendingCommitPaths.of(
                Arrays.asList(newFileA.location(), uncommitted.location())));
    assertThat(withinCapResult.committedPaths(), containsInAnyOrder(newFileA.location()));

    // Exact whole-snapshot digest match on s1 (behind s3 and s2) remains uncapped.
    AppendCommitTracker.SearchResult digestResult =
        boundedTracker.findAlreadyCommitted(table, pendingDigest);
    assertThat(
        digestResult.committedPaths(),
        containsInAnyOrder(digestFileA.location(), digestFileB.location()));
    assertThat(AppendCommitTracker.cacheSize(), equalTo(1L));
  }

  @Test
  public void testCacheCommittedSnapshotSeedsCacheWithoutIo() throws IOException {
    Table table = catalog.loadTable(tableId);

    DataFile committed1 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile committed2 = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);
    DataFile disjoint = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);

    AppendCommitTracker.PendingCommitPaths pending =
        AppendCommitTracker.PendingCommitPaths.of(
            Arrays.asList(committed1.location(), committed2.location()));
    AppendFiles append = table.newAppend().appendFile(committed1).appendFile(committed2);
    tracker.summaryPropertiesFor(pending).forEach(append::set);
    append.commit();
    Snapshot snapshot = table.currentSnapshot();
    tracker.cacheCommittedSnapshot(table, snapshot, pending);

    assertThat(AppendCommitTracker.cacheSize(), equalTo(1L));
    assertThat(
        AppendCommitTracker.cachedHashes(table, snapshot),
        equalTo(
            AppendCommitTracker.sortedHashes(
                ImmutableSet.of(committed1.location(), committed2.location()))));

    // Disjoint query hits the seeded cache with zero FileIO reads.
    FileIO spyIo = spy(table.io());
    Table spyTable = spy(table);
    org.mockito.Mockito.when(spyTable.io()).thenReturn(spyIo);
    org.mockito.Mockito.when(spyTable.encryption()).thenReturn(null);

    AppendCommitTracker.SearchResult disjointResult =
        tracker.findAlreadyCommitted(
            spyTable,
            AppendCommitTracker.PendingCommitPaths.of(
                Collections.singletonList(disjoint.location())));
    assertThat(disjointResult.committedPaths(), empty());
    verifyNoMoreInteractions(spyIo);

    // Overlapping query against the seeded snapshot detects committed2 via manifest verification.
    AppendCommitTracker.SearchResult overlapResult =
        tracker.findAlreadyCommitted(
            table,
            AppendCommitTracker.PendingCommitPaths.of(
                Arrays.asList(committed2.location(), disjoint.location())));
    assertThat(overlapResult.committedPaths(), containsInAnyOrder(committed2.location()));
  }

  @Test
  public void testFindAlreadyCommittedAfterStopsAtCursorAndPreservesCursorOnEarlyExit()
      throws IOException {
    Table table = catalog.loadTable(tableId);
    DataFile file1 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT1);
    DataFile file2 = writeDataFile(table, TestFixtures.FILE1SNAPSHOT2);
    DataFile file3 = writeDataFile(table, TestFixtures.FILE2SNAPSHOT1);

    AppendCommitTracker.PendingCommitPaths pending1 =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(file1.location()));
    AppendFiles append1 = table.newAppend().appendFile(file1);
    tracker.summaryPropertiesFor(pending1).forEach(append1::set);
    append1.commit();

    // Pre-check for uncommitted file3 advances cursor to s1.
    AppendCommitTracker.PendingCommitPaths pending3 =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(file3.location()));
    AppendCommitTracker.SearchResult scanAtS1 = tracker.findAlreadyCommitted(table, pending3);
    assertThat(scanAtS1.committedPaths(), empty());
    AppendCommitTracker.SnapshotCursor cursorAtS1 = scanAtS1.searchedThrough();

    // Commit file2 as s2 on top of s1.
    AppendCommitTracker.PendingCommitPaths pending2 =
        AppendCommitTracker.PendingCommitPaths.of(Collections.singletonList(file2.location()));
    AppendFiles append2 = table.newAppend().appendFile(file2);
    tracker.summaryPropertiesFor(pending2).forEach(append2::set);
    append2.commit();

    // Incremental lookup stopping at cursorAtS1 only inspects s2, so file1 (in s1) is not scanned
    // and the cursor advances past cursorAtS1 to s2.
    AppendCommitTracker.SearchResult deltaScan =
        tracker.findAlreadyCommittedAfter(
            table, SnapshotUtil.currentAncestors(table), pending1, cursorAtS1);
    assertThat(deltaScan.committedPaths(), empty());
    assertThat(deltaScan.searchedThrough(), not(equalTo(cursorAtS1)));

    // Exact match on s2 exits early and preserves prior cursor rather than advancing it.
    AppendCommitTracker.SearchResult earlyExit =
        tracker.findAlreadyCommittedAfter(
            table, SnapshotUtil.currentAncestors(table), pending2, cursorAtS1);
    assertThat(earlyExit.committedPaths(), containsInAnyOrder(file2.location()));
    assertThat(earlyExit.searchedThrough(), equalTo(cursorAtS1));
  }
}
