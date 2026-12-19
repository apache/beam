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
package org.apache.beam.sdk.io.iceberg.maintenance;

import static org.apache.beam.sdk.io.iceberg.TestFixtures.SCHEMA;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.values.Row;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class CommitRewriteFnTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private static final Map<String, String> REWRITE_ALL =
      ImmutableMap.of(SizeBasedFileRewritePlanner.REWRITE_ALL, "true");

  @Before
  @After
  public void reset() {
    TestFileIO.reset();
    TestCatalog.reset();
  }

  private IcebergCatalogConfig catalogConfig() {
    return TestCatalog.config(warehouse.location);
  }

  private Table createTable(String name, Map<String, String> properties) {
    return warehouse.createTable(TableIdentifier.of("default", name), SCHEMA, null, properties);
  }

  private Table createTable(String name) {
    return createTable(name, ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
  }

  private PlanRewriteFn.Planned plan(
      String name, Map<String, String> options, Expression... filters) {
    return new PlanRewriteFn(catalogConfig(), ImmutableList.of(), Arrays.asList(filters), options)
        .plan("default." + name, options);
  }

  /** Rewrites every chunk. Returns planning's result, then the chunks' results. */
  private List<RewriteResult> rewrite(PlanRewriteFn.Planned planned, Map<String, String> options) {
    List<RewriteResult> results = new ArrayList<>();
    results.add(planned.count);
    RewriteChunkFn rewriteChunk = new RewriteChunkFn(catalogConfig(), options);
    for (PlannedChunk chunk : planned.chunks) {
      results.add(rewriteChunk.rewrite(chunk, checkStateNotNull(planned.spec)));
    }
    return results;
  }

  private List<RewriteResult> rewrite(String name, Map<String, String> options) {
    return rewrite(plan(name, options), options);
  }

  private Row commit(String name, Map<String, String> options, List<RewriteResult> results) {
    return new CommitRewriteFn(catalogConfig(), options, ImmutableMap.of())
        .commit("default." + name, results.get(0).getRunId(), results);
  }

  private static List<Snapshot> stamped(Table table, String runId) {
    table.refresh();
    List<Snapshot> stamped = new ArrayList<>();
    for (Snapshot snapshot : table.snapshots()) {
      if (runId.equals(snapshot.summary().get(RewriteOptions.RUN_ID_PROPERTY))) {
        stamped.add(snapshot);
      }
    }
    return stamped;
  }

  static Set<String> locations(Iterable<? extends ContentFile<?>> files) {
    Set<String> locations = new HashSet<>();
    files.forEach(file -> locations.add(file.location()));
    return locations;
  }

  /** The planned files that the results read, each once. */
  private static List<DataFile> planned(List<RewriteResult> results) {
    Map<String, DataFile> planned = new HashMap<>();
    for (RewriteResult result : results) {
      result.getInputs().forEach(input -> planned.put(input.getFile().location(), input.getFile()));
    }
    return new ArrayList<>(planned.values());
  }

  private static Set<String> outputs(List<RewriteResult> results) {
    return locations(Iterables.concat(Iterables.transform(results, RewriteResult::getOutputs)));
  }

  /**
   * Checks what changed (M6) and the row's counts (M25). Exactly one snapshot carries the run id.
   * It's a replace that removed the planned files and no others. The row's file counts match its
   * summary, and the row's bytes are the planned files' total size. The delete count is compared
   * only with {@code compareDeletes}, since removing dangling deletes adds to it.
   */
  static Snapshot assertRewrote(
      Table table, Row row, List<DataFile> planned, boolean compareDeletes) {
    table.refresh();
    Snapshot snapshot = table.snapshot(checkStateNotNull(row.getInt64("snapshot_id")));
    String runId = checkStateNotNull(snapshot.summary().get(RewriteOptions.RUN_ID_PROPERTY));
    assertEquals(1, stamped(table, runId).size());
    assertEquals(DataOperations.REPLACE, snapshot.operation());
    assertEquals(locations(planned), locations(snapshot.removedDataFiles(table.io())));
    Map<String, String> summary = snapshot.summary();
    assertEquals(
        summary.getOrDefault(SnapshotSummary.DELETED_FILES_PROP, "0"),
        String.valueOf(row.getInt64("rewritten_data_files_count")));
    assertEquals(
        summary.getOrDefault(SnapshotSummary.ADDED_FILES_PROP, "0"),
        String.valueOf(row.getInt64("added_data_files_count")));
    assertEquals(
        planned.stream().mapToLong(DataFile::fileSizeInBytes).sum(),
        (long) checkStateNotNull(row.getInt64("rewritten_bytes_count")));
    if (compareDeletes) {
      assertEquals(
          summary.getOrDefault(SnapshotSummary.REMOVED_DELETE_FILES_PROP, "0"),
          String.valueOf(row.getInt64("removed_delete_files_count")));
    }
    return snapshot;
  }

  /**
   * Checks that the step failed with a message that names the run, and that its commit didn't land.
   * Every file the run wrote must still be there.
   */
  private static void assertKeptFiles(
      Table table, List<RewriteResult> results, Throwable failure, String... parts) {
    RewriteResult count = results.get(0);
    for (String part :
        Iterables.concat(
            ImmutableList.of(count.getTable(), count.getRunId()), Arrays.asList(parts))) {
      assertThat(String.valueOf(failure.getMessage()), containsString(part));
    }
    assertTrue(stamped(table, count.getRunId()).isEmpty());
    Set<String> outputs = outputs(results);
    assertFalse(outputs.isEmpty());
    for (String output : outputs) {
      assertTrue(output, Files.exists(Paths.get(URI.create(output))));
    }
  }

  private static <T extends Throwable> T assertCause(Throwable failure, Class<T> type) {
    return Iterables.getOnlyElement(Iterables.filter(Throwables.getCausalChain(failure), type));
  }

  private static RewriteResult withInputs(
      RewriteResult result, int groupIndex, List<RewriteResult.Input> inputs) {
    return RewriteResult.builder()
        .setTable(result.getTable())
        .setRunId(result.getRunId())
        .setGroupIndex(groupIndex)
        .setChunkIndex(result.getChunkIndex())
        .setInputs(inputs)
        .setOutputs(result.getOutputs())
        .build();
  }

  /** The results with one chunk's input {@code input} replaced, or removed when it's null. */
  private static List<RewriteResult> replace(
      List<RewriteResult> results, int[] at, RewriteResult.@Nullable Input input) {
    List<RewriteResult> replaced = new ArrayList<>(results);
    RewriteResult chunk = results.get(at[0]);
    List<RewriteResult.Input> inputs = new ArrayList<>(chunk.getInputs());
    if (input == null) {
      inputs.remove(at[1]);
    } else {
      inputs.set(at[1], input);
    }
    replaced.set(at[0], withInputs(chunk, chunk.getGroupIndex(), inputs));
    return replaced;
  }

  private static RewriteResult.Input range(RewriteResult.Input input, long start, long length) {
    return RewriteResult.Input.of(input.getFile(), input.getDvs(), start, length);
  }

  private static RewriteResult.Input input(List<RewriteResult> results, int[] at) {
    return results.get(at[0]).getInputs().get(at[1]);
  }

  /**
   * M12, M13 and M26. The step fails before it commits anything when planning's result or a chunk's
   * result is lost or repeated, or when chunk results arrive for a run that planned nothing. It
   * also fails when a file is lost or read twice. So does a split file whose ranges overlap, leave
   * a gap or come from two groups. The run's own results, with a file split across chunks, then
   * land. The commit carries the user's summary key. It also drops the whole file's DV, and the row
   * counts that DV.
   */
  @Test
  public void testChecks() throws Exception {
    Table table = createTable("checks", ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));
    RowModel model = new RowModel(warehouse, table);
    DataFile whole = model.append("checks-whole.parquet", 0, 20, false);
    model.deletePositions("checks-dv", whole, 3);
    DataFile split = model.append("checks-split.parquet", 100, 300, true);
    Map<String, String> options =
        ImmutableMap.of(
            SizeBasedFileRewritePlanner.REWRITE_ALL,
            "true",
            SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES,
            Long.toString(split.fileSizeInBytes() / 4));
    List<RewriteResult> results = rewrite("checks", options);
    RewriteResult count = results.get(0);
    int chunks = results.size() - 1;

    // Where the whole file and each range of the split file sit, as {result, input}
    List<int[]> wholeAt = new ArrayList<>();
    List<int[]> splitAt = new ArrayList<>();
    for (int i = 1; i < results.size(); i++) {
      List<RewriteResult.Input> inputs = results.get(i).getInputs();
      for (int j = 0; j < inputs.size(); j++) {
        boolean isWhole = inputs.get(j).getFile().location().equals(whole.location());
        (isWhole ? wholeAt : splitAt).add(new int[] {i, j});
      }
    }
    splitAt.sort(Comparator.comparingLong(at -> input(results, at).getStart()));
    assertTrue(splitAt.size() >= 2 && splitAt.get(0)[0] != splitAt.get(1)[0]);
    int[] wholeInput = Iterables.getOnlyElement(wholeAt);
    RewriteResult.Input second = input(results, splitAt.get(1));
    // The chunk that reads the split file's second range, labeled with another group
    List<RewriteResult> regrouped = new ArrayList<>(results);
    RewriteResult tail = results.get(splitAt.get(1)[0]);
    regrouped.set(splitAt.get(1)[0], withInputs(tail, tail.getGroupIndex() + 1, tail.getInputs()));
    RewriteResult nothingPlanned =
        RewriteResult.builder()
            .setTable(count.getTable())
            .setRunId(count.getRunId())
            .setGroupIndex(-1)
            .build();
    RewriteResult other = results.get(wholeInput[0] == 1 ? 2 : 1);
    List<RewriteResult> shared = new ArrayList<>(results);
    List<RewriteResult.Input> sharedInputs = new ArrayList<>(other.getInputs());
    sharedInputs.add(input(results, wholeInput));
    shared.set(results.indexOf(other), withInputs(other, other.getGroupIndex(), sharedInputs));

    String splitRanges = split.location() + " don't cover it once";
    ListMultimap<String, List<RewriteResult>> refusals =
        ImmutableListMultimap.<String, List<RewriteResult>>builder()
            .put("planning's result arrived 0 times", results.subList(1, results.size()))
            .put(
                "planning's result arrived 2 times",
                ImmutableList.<RewriteResult>builder().add(count).addAll(results).build())
            .put(
                (chunks - 1) + " chunk results arrived, but planning cut " + chunks,
                results.subList(0, chunks))
            .put(
                (chunks + 1) + " chunk results arrived, but planning cut " + chunks,
                ImmutableList.<RewriteResult>builder().addAll(results).add(results.get(1)).build())
            .put("0 chunk results arrived, but planning cut " + chunks, ImmutableList.of(count))
            .put(
                chunks + " chunk results arrived, but planning cut 0",
                ImmutableList.<RewriteResult>builder()
                    .add(nothingPlanned)
                    .addAll(results.subList(1, results.size()))
                    .build())
            .put(whole.location() + " don't cover it once", shared)
            .put(
                splitRanges,
                replace(
                    results,
                    splitAt.get(1),
                    range(second, second.getStart() - 1, second.getLength() + 1)))
            .put(
                splitRanges,
                replace(
                    results,
                    splitAt.get(1),
                    range(second, second.getStart() + 1, second.getLength() - 1)))
            .put(splitRanges, replace(results, splitAt.get(0), null))
            .put(split.location() + " don't cover it once, in one group", regrouped)
            .put(splitRanges, replace(results, splitAt.get(splitAt.size() - 1), null))
            .put(
                "1 input files arrived, but planning planned 2", replace(results, wholeInput, null))
            .build();
    for (Map.Entry<String, List<RewriteResult>> refusal : refusals.entries()) {
      IllegalStateException e =
          assertThrows(
              refusal.getKey(),
              IllegalStateException.class,
              () -> commit("checks", options, refusal.getValue()));
      for (String part :
          ImmutableList.of(
              refusal.getKey(),
              count.getTable(),
              count.getRunId(),
              RewriteOptions.RUN_ID_PROPERTY,
              "orphan file removal")) {
        assertThat(refusal.getKey(), String.valueOf(e.getMessage()), containsString(part));
      }
    }
    assertTrue(stamped(table, count.getRunId()).isEmpty());

    Row row =
        new CommitRewriteFn(catalogConfig(), options, ImmutableMap.of("owner", "maintenance"))
            .commit("default.checks", count.getRunId(), results);
    Snapshot landed = assertRewrote(table, row, planned(results), true);
    assertEquals(Long.valueOf(1), row.getInt64("removed_delete_files_count"));
    assertEquals("maintenance", landed.summary().get("owner"));
    model.check();
  }

  /**
   * M7, M8, M10, M17 and M28. The step fails and keeps every file the run wrote when its commit
   * fails, loses its request or returns without writing anything. It does the same on an expired
   * starting snapshot, and when another writer's equality delete conflicts at {@code
   * use-starting-sequence-number=false}. At the default, the same results then land, and the delete
   * still hides its row. When the commit lands and then the connection drops or the lookup for its
   * stamp fails, the step's error says the rewrite may have landed. Once the failure clears, a
   * rerun lands or finds the stamp, including after core's false refusal.
   */
  @Test
  public void testFailedCommitKeepsItsFiles() throws Exception {
    for (TestCatalog.Fault fault :
        ImmutableList.of(
            TestCatalog.Fault.FAIL,
            TestCatalog.Fault.LOSE_REQUEST,
            TestCatalog.Fault.LOSE_CONNECTION,
            TestCatalog.Fault.FALSE_SUCCESS,
            TestCatalog.Fault.FAIL_REFRESH)) {
      String name = "fault_" + fault.name().toLowerCase();
      Table table = createTable(name);
      RowModel model = new RowModel(warehouse, table);
      model.append(name + "-a.parquet", 0, 20, false);
      model.append(name + "-b.parquet", 20, 40, false);
      List<RewriteResult> results = rewrite(name, REWRITE_ALL);

      TestCatalog.fault = fault;
      RuntimeException e =
          assertThrows(name, RuntimeException.class, () -> commit(name, REWRITE_ALL, results));
      if (fault == TestCatalog.Fault.FALSE_SUCCESS) {
        // M28
        assertKeptFiles(table, results, e, "may have landed");
        assertEquals(IllegalStateException.class, e.getClass());
      } else if (fault == TestCatalog.Fault.FAIL_REFRESH) {
        // The commit landed, and then the lookup for its stamp failed
        for (String part :
            ImmutableList.of(
                name,
                results.get(0).getRunId(),
                "lookup for this run's id failed",
                "may have landed")) {
          assertThat(String.valueOf(e.getMessage()), containsString(part));
        }
        assertEquals("Injected refresh failure", checkStateNotNull(e.getCause()).getMessage());
      } else if (fault == TestCatalog.Fault.LOSE_CONNECTION) {
        // The commit landed, and then the connection dropped
        assertThat(String.valueOf(e.getMessage()), containsString("outcome is unknown"));
        assertCause(e, RESTException.class);
      } else {
        assertKeptFiles(
            table,
            results,
            e,
            fault == TestCatalog.Fault.FAIL ? "the commit failed" : "outcome is unknown",
            "orphan file removal");
        Class<? extends RuntimeException> cause =
            fault == TestCatalog.Fault.FAIL
                ? CommitFailedException.class
                : CommitStateUnknownException.class;
        assertCause(e, cause);
      }

      TestCatalog.fault = TestCatalog.Fault.NONE;
      assertRewrote(table, commit(name, REWRITE_ALL, results), planned(results), true);
      model.check();
    }

    // M8. The starting snapshot expired after another commit
    Table expired = createTable("expired");
    RowModel expiredModel = new RowModel(warehouse, expired);
    expiredModel.append("expired-a.parquet", 0, 20, false);
    expiredModel.append("expired-b.parquet", 20, 40, false);
    List<RewriteResult> expiring = rewrite("expired", REWRITE_ALL);
    long start = checkStateNotNull(expiring.get(0).getStartingSnapshotId());
    expiredModel.append("expired-c.parquet", 40, 60, false);
    expired.expireSnapshots().expireSnapshotId(start).commit();
    RuntimeException gone =
        assertThrows(RuntimeException.class, () -> commit("expired", REWRITE_ALL, expiring));
    assertKeptFiles(expired, expiring, gone, "orphan file removal");
    assertThat(
        assertCause(gone, ValidationException.class).getMessage(),
        containsString("starting snapshot " + start));

    // M7 and M17. Another writer commits an equality delete on a replaced file mid-run. At
    // use-starting-sequence-number=false, core refuses the commit as a conflict
    Table late = createTable("late_delete");
    RowModel lateModel = new RowModel(warehouse, late);
    lateModel.append("late_delete-a.parquet", 0, 20, false);
    Map<String, String> ownSequenceNumber =
        ImmutableMap.of(
            SizeBasedFileRewritePlanner.REWRITE_ALL,
            "true",
            RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER,
            "false");
    List<RewriteResult> lateResults = rewrite("late_delete", ownSequenceNumber);
    lateModel.deleteIds("late_delete-eq.parquet", 5);
    RuntimeException refused =
        assertThrows(
            RuntimeException.class, () -> commit("late_delete", ownSequenceNumber, lateResults));
    assertKeptFiles(
        late,
        lateResults,
        refused,
        "this attempt committed nothing",
        "Run the job again",
        "narrower filter",
        "orphan file removal");
    assertThat(
        assertCause(refused, ValidationException.class).getMessage(),
        containsString("found new delete for replaced data file"));
    // At the default, outputs get the starting sequence number, so the delete still hides row 5
    assertRewrote(
        late, commit("late_delete", REWRITE_ALL, lateResults), planned(lateResults), true);
    lateModel.check();

    // M10. The first attempt drops a delete file that applied only to the planned file. Another
    // commit then merges that file's manifest, and core's retry counts it as a required delete
    // that it can't find, so core refuses. A rerun lands, and its row counts that delete file.
    Table sticky =
        createTable(
            "sticky",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION,
                "2",
                TableProperties.MANIFEST_MIN_MERGE_COUNT,
                "2"));
    RowModel stickyModel = new RowModel(warehouse, sticky);
    DataFile planned = stickyModel.append("sticky-b.parquet", 100, 110, false);
    stickyModel.deletePositions("sticky-pos.parquet", planned, 0);
    DataFile other = stickyModel.append("sticky-c.parquet", 200, 210, false);
    List<RewriteResult> stickyResults =
        rewrite(
            plan(
                "sticky",
                REWRITE_ALL,
                Expressions.greaterThanOrEqual("id", 100),
                Expressions.lessThan("id", 200)),
            REWRITE_ALL);
    TestCatalog.raceBefore(
        1,
        () -> {
          try {
            stickyModel.deletePositions("sticky-race.parquet", other, 0);
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        });
    RuntimeException falselyRefused =
        assertThrows(RuntimeException.class, () -> commit("sticky", REWRITE_ALL, stickyResults));
    assertKeptFiles(sticky, stickyResults, falselyRefused, "this attempt committed nothing");
    assertThat(
        assertCause(falselyRefused, ValidationException.class).getMessage(),
        containsString("Missing required files to delete"));
    TestCatalog.reset();
    Row stickyRow = commit("sticky", REWRITE_ALL, stickyResults);
    assertRewrote(sticky, stickyRow, planned(stickyResults), true);
    assertEquals(Long.valueOf(1), stickyRow.getInt64("removed_delete_files_count"));
    stickyModel.check();
  }

  /**
   * M9. A rerun of a landed commit finds its stamp before committing, and outputs the same row. It
   * does so after a response lost once the commit landed, after another writer replaced the
   * outputs, and after the starting snapshot expired. If main is rolled back between attempts, the
   * rerun lands again and its row names the new snapshot. When two attempts commit at once, one
   * lands and the other finds its stamp.
   */
  @Test
  public void testRerunsOfALandedCommit() throws Exception {
    Table table = createTable("rerun");
    RowModel model = new RowModel(warehouse, table);
    model.append("rerun-a.parquet", 0, 20, false);
    model.append("rerun-b.parquet", 20, 40, false);
    List<RewriteResult> results = rewrite("rerun", REWRITE_ALL);

    TestCatalog.fault = TestCatalog.Fault.LOSE_RESPONSE;
    RuntimeException lost =
        assertThrows(RuntimeException.class, () -> commit("rerun", REWRITE_ALL, results));
    assertCause(lost, CommitStateUnknownException.class);
    TestCatalog.fault = TestCatalog.Fault.NONE;
    TestFileIO.reset();
    Row row = commit("rerun", REWRITE_ALL, results);
    // The rerun finds the stamp before it commits, so core doesn't re-read the manifests
    assertTrue(TestFileIO.OPENED.stream().noneMatch(path -> path.endsWith(".avro")));
    assertRewrote(table, row, planned(results), true);

    // After main is rolled back, the rerun lands again and names the new snapshot
    table
        .manageSnapshots()
        .rollbackTo(checkStateNotNull(results.get(0).getStartingSnapshotId()))
        .commit();
    row = commit("rerun", REWRITE_ALL, results);
    table.refresh();
    assertEquals(
        table.currentSnapshot().snapshotId(),
        (long) checkStateNotNull(row.getInt64("snapshot_id")));

    // Another writer replaces each output with a copy of it
    table.refresh();
    RewriteFiles replace = table.newRewrite();
    for (DataFile output :
        Iterables.concat(Iterables.transform(results, RewriteResult::getOutputs))) {
      Path copy = Paths.get(URI.create(output.location() + ".copy"));
      Files.copy(Paths.get(URI.create(output.location())), copy);
      replace.deleteFile(output);
      replace.addFile(
          DataFiles.builder(table.spec()).copy(output).withPath("file:" + copy).build());
    }
    replace.commit();
    assertEquals(row, commit("rerun", REWRITE_ALL, results));

    table
        .expireSnapshots()
        .expireSnapshotId(checkStateNotNull(results.get(0).getStartingSnapshotId()))
        .commit();
    assertEquals(row, commit("rerun", REWRITE_ALL, results));
    model.check();

    // Two attempts at once, on two instances: one lands and the other finds its stamp
    Table concurrent = createTable("concurrent");
    RowModel concurrentModel = new RowModel(warehouse, concurrent);
    concurrentModel.append("concurrent-a.parquet", 0, 20, false);
    concurrentModel.append("concurrent-b.parquet", 20, 40, false);
    List<RewriteResult> concurrentResults = rewrite("concurrent", REWRITE_ALL);
    String runId = concurrentResults.get(0).getRunId();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch go = new CountDownLatch(1);
    List<Future<Row>> rows = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      CommitRewriteFn commitFn =
          new CommitRewriteFn(catalogConfig(), REWRITE_ALL, ImmutableMap.of());
      rows.add(
          executor.submit(
              () -> {
                go.await();
                return commitFn.commit("default.concurrent", runId, concurrentResults);
              }));
    }
    go.countDown();
    Row first;
    try {
      first = rows.get(0).get();
      assertEquals(first, rows.get(1).get());
    } finally {
      executor.shutdownNow();
    }
    assertRewrote(concurrent, first, planned(concurrentResults), true);
    concurrentModel.check();
  }

  /**
   * M23. Once the rewrite lands, removing dangling deletes drops the position delete file that no
   * live file needs. When another writer commits between the finder's scan and the removal's
   * commit, the step fails and says the rewrite landed. The rerun finds the stamp and removes the
   * file, and a rerun after that removes nothing. A later run that plans nothing still removes a
   * new position delete for the replaced file.
   */
  @Test
  public void testDanglingDeleteRemoval() throws Exception {
    Table table = createTable("dangling");
    RowModel model = new RowModel(warehouse, table);
    DataFile file = model.append("dangling-a.parquet", 0, 20, false);
    model.deletePositions("dangling-pos.parquet", file, 3, 4);
    Map<String, String> options =
        ImmutableMap.of(
            SizeBasedFileRewritePlanner.REWRITE_ALL,
            "true",
            RewriteDataFiles.REMOVE_DANGLING_DELETES,
            "true");
    List<RewriteResult> results = rewrite("dangling", options);

    TestCatalog.raceBefore(
        2,
        () -> {
          try {
            model.append("dangling-b.parquet", 20, 40, false);
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        });
    RuntimeException raced =
        assertThrows(RuntimeException.class, () -> commit("dangling", options, results));
    Snapshot landed = Iterables.getOnlyElement(stamped(table, results.get(0).getRunId()));
    for (String part :
        ImmutableList.of(
            results.get(0).getRunId(),
            "landed in snapshot " + landed.snapshotId(),
            "Running the job again retries")) {
      assertThat(String.valueOf(raced.getMessage()), containsString(part));
    }
    assertThat(
        assertCause(raced, ValidationException.class).getMessage(),
        containsString("Cannot remove dangling deletes"));

    Row row = commit("dangling", options, results);
    assertEquals(Long.valueOf(landed.snapshotId()), row.getInt64("snapshot_id"));
    assertEquals(Long.valueOf(1), row.getInt64("removed_delete_files_count"));
    Row again = commit("dangling", options, results);
    assertEquals(
        Arrays.asList(row.getInt64("snapshot_id"), 0L),
        Arrays.asList(again.getInt64("snapshot_id"), again.getInt64("removed_delete_files_count")));

    // A position delete for the replaced file applies to nothing
    table
        .newRowDelta()
        .addDeletes(warehouse.writePositionDeletes(table, "dangling-late.parquet", file, 5))
        .commit();
    Map<String, String> removeOnly =
        ImmutableMap.of(RewriteDataFiles.REMOVE_DANGLING_DELETES, "true");
    Row nothing = commit("dangling", removeOnly, rewrite("dangling", removeOnly));
    assertNull(nothing.getInt64("snapshot_id"));
    assertEquals(Long.valueOf(1), nothing.getInt64("removed_delete_files_count"));
    model.check();
  }

  /** M32. The commit drops its own run's cached delete sets, and keeps another run's. */
  @Test
  public void testDropsItsRunsCacheEntries() throws Exception {
    Table table = createTable("cache");
    RowModel model = new RowModel(warehouse, table);
    model.append("cache-a.parquet", 0, 20, false);
    model.deleteIds("cache-eq.parquet", 3, 7);
    Map<String, String> options =
        ImmutableMap.of(
            SizeBasedFileRewritePlanner.REWRITE_ALL,
            "true",
            RewriteOptions.CACHE_DELETE_FILES,
            "true");
    PlanRewriteFn.Planned committed = plan("cache", options);
    PlanRewriteFn.Planned other = plan("cache", options);
    List<RewriteResult> results = rewrite(committed, options);
    rewrite(other, options);
    commit("cache", options, results);

    TestFileIO.reset();
    rewrite(committed, options);
    assertEquals(
        1, TestFileIO.OPENED.stream().filter(path -> path.endsWith("cache-eq.parquet")).count());
    TestFileIO.reset();
    rewrite(other, options);
    assertEquals(
        0, TestFileIO.OPENED.stream().filter(path -> path.endsWith("cache-eq.parquet")).count());
  }
}
