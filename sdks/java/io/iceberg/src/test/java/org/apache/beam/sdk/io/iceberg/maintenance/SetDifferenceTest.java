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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SetDifferenceTest {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  private static final String TABLE_A = "db.table_a";
  private static final String TABLE_B = "db.table_b";

  private static FileInfo reachable(String path, String table) {
    return FileInfo.of(path, FileCategory.DATA, true, table);
  }

  private static FileInfo candidate(String path, String table) {
    return FileInfo.of(path, FileCategory.DATA, false, table);
  }

  private PCollection<FileInfo> difference(FileInfo... files) {
    return pipeline
        .apply(Create.of(ImmutableList.copyOf(files)))
        .apply(SetDifference.exactLocations());
  }

  private static long counter(PipelineResult result, String name) {
    long total = 0;
    for (MetricResult<Long> counter :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(SetDifference.class, name))
                    .build())
            .getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  @Test
  public void testReachableFileProtectsCandidate() {
    PAssert.that(
            difference(
                candidate("s3://bucket/data/kept.parquet", TABLE_A),
                reachable("s3://bucket/data/kept.parquet", TABLE_A),
                candidate("s3://bucket/data/removed.parquet", TABLE_A),
                reachable("s3://bucket/data/live.parquet", TABLE_A)))
        .containsInAnyOrder(candidate("s3://bucket/data/removed.parquet", TABLE_A));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, SetDifference.CANDIDATES_EMITTED));
    assertEquals(1, counter(result, SetDifference.CANDIDATES_PROTECTED));
  }

  @Test
  public void testDuplicateCandidatesAreEmittedOnce() {
    // For example, a Puffin file holding deletion vectors for several data files.
    FileInfo puffin =
        FileInfo.of("s3://bucket/data/dvs.puffin", FileCategory.POSITION_DELETES, false, TABLE_A);
    PAssert.that(difference(puffin, puffin, puffin)).containsInAnyOrder(puffin);
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, SetDifference.CANDIDATES_EMITTED));
    assertEquals(0, counter(result, SetDifference.CANDIDATES_PROTECTED));
  }

  @Test
  public void testMatchingIsExact() {
    // As in Spark's ExpireSnapshots, different spellings of a location do not match.
    PAssert.that(
            difference(
                candidate("s3://bucket/data/file.parquet", TABLE_A),
                reachable("s3a://bucket/data/file.parquet", TABLE_A)))
        .containsInAnyOrder(candidate("s3://bucket/data/file.parquet", TABLE_A));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testMatchingIsPerTable() {
    // A reachable file of one table does not protect the same location in another table; running
    // tables together gives the same result as running each alone.
    PAssert.that(
            difference(
                candidate("s3://bucket/shared/file.parquet", TABLE_A),
                reachable("s3://bucket/shared/file.parquet", TABLE_B),
                candidate("s3://bucket/shared/other.parquet", TABLE_B),
                candidate("s3://bucket/shared/other.parquet", TABLE_A)))
        .containsInAnyOrder(
            candidate("s3://bucket/shared/file.parquet", TABLE_A),
            candidate("s3://bucket/shared/other.parquet", TABLE_A),
            candidate("s3://bucket/shared/other.parquet", TABLE_B));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testReachableOnlyGroupsEmitNothing() {
    PAssert.that(
            difference(
                reachable("s3://bucket/data/a.parquet", TABLE_A),
                reachable("s3://bucket/data/a.parquet", TABLE_A),
                reachable("s3://bucket/data/b.parquet", TABLE_A)))
        .empty();
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(0, counter(result, SetDifference.CANDIDATES_EMITTED));
    assertEquals(0, counter(result, SetDifference.CANDIDATES_PROTECTED));
  }

  @Test
  public void testEmptyInput() throws Exception {
    PCollection<FileInfo> output =
        pipeline
            .apply(Create.empty(SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class)))
            .apply(SetDifference.exactLocations());
    PAssert.that(output).empty();
    pipeline.run().waitUntilFinish();
  }

  /**
   * A test policy that collects every file of a key, and deletes the files {@link #choose} picks.
   */
  private abstract static class CollectingPolicy extends SetDifference.Policy<List<FileInfo>> {
    abstract List<FileInfo> choose(List<FileInfo> files);

    @Override
    public List<FileInfo> createAccumulator() {
      return new ArrayList<>();
    }

    @Override
    public List<FileInfo> addInput(List<FileInfo> accumulator, FileInfo file) {
      accumulator.add(file);
      return accumulator;
    }

    @Override
    public List<FileInfo> mergeAccumulators(Iterable<List<FileInfo>> accumulators) {
      List<FileInfo> merged = new ArrayList<>();
      for (List<FileInfo> accumulator : accumulators) {
        merged.addAll(accumulator);
      }
      return merged;
    }

    @Override
    public SetDifference.Decision extractOutput(List<FileInfo> files) {
      boolean hadCandidates = false;
      for (FileInfo file : files) {
        hadCandidates |= !file.getReachable();
      }
      return new SetDifference.Decision(choose(files), hadCandidates);
    }

    @Override
    public Coder<List<FileInfo>> getAccumulatorCoder(
        CoderRegistry registry, Coder<FileInfo> inputCoder) {
      return ListCoder.of(inputCoder);
    }
  }

  /**
   * A policy that ignores scheme and authority in the key, and deletes every candidate of a key
   * without reachable files.
   */
  private static class PathOnlyPolicy extends CollectingPolicy {
    @Override
    KV<String, String> key(FileInfo file) {
      return KV.of(file.getTableIdentifier(), URI.create(file.getPath()).getPath());
    }

    @Override
    List<FileInfo> choose(List<FileInfo> files) {
      for (FileInfo file : files) {
        if (file.getReachable()) {
          return ImmutableList.of();
        }
      }
      return files;
    }
  }

  @Test
  public void testPolicyCanEmitSeveralFilesPerKey() {
    FileInfo inBucketA = candidate("s3://a/data/x.parquet", TABLE_A);
    FileInfo inBucketB = candidate("s3://b/data/x.parquet", TABLE_A);
    PAssert.that(
            pipeline
                .apply(Create.of(inBucketA, inBucketB))
                .apply(SetDifference.withPolicy(new PathOnlyPolicy())))
        .containsInAnyOrder(inBucketA, inBucketB);
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(2, counter(result, SetDifference.CANDIDATES_EMITTED));
    assertEquals(0, counter(result, SetDifference.CANDIDATES_PROTECTED));
  }

  /** A broken policy that may choose a reachable file. */
  private static class ChooseFirstPolicy extends CollectingPolicy {
    @Override
    KV<String, String> key(FileInfo file) {
      return KV.of(file.getTableIdentifier(), file.getPath());
    }

    @Override
    List<FileInfo> choose(List<FileInfo> files) {
      return ImmutableList.of(files.get(0));
    }
  }

  @Test
  public void testRejectsPolicyThatChoosesReachableFile() {
    pipeline
        .apply(Create.of(reachable("s3://bucket/data/live.parquet", TABLE_A)))
        .apply(SetDifference.withPolicy(new ChooseFirstPolicy()));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalStateException);
    assertTrue(e.getCause().getMessage().contains("s3://bucket/data/live.parquet"));
  }

  /** A broken policy that reports a conflict without declaring {@code reportsConflicts()}. */
  private static class UndeclaredConflictPolicy extends CollectingPolicy {
    @Override
    KV<String, String> key(FileInfo file) {
      return KV.of(file.getTableIdentifier(), file.getPath());
    }

    @Override
    List<FileInfo> choose(List<FileInfo> files) {
      return ImmutableList.of();
    }

    @Override
    public SetDifference.Decision extractOutput(List<FileInfo> files) {
      return new SetDifference.Decision(
          ImmutableList.of(), !files.isEmpty(), ImmutableList.of("(a, b)"));
    }
  }

  @Test
  public void testRejectsPolicyThatReportsUndeclaredConflicts() {
    pipeline
        .apply(Create.of(candidate("s3://bucket/data/x.parquet", TABLE_A)))
        .apply(SetDifference.withPolicy(new UndeclaredConflictPolicy()));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalStateException);
    assertTrue(e.getCause().getMessage().contains("without declaring reportsConflicts()"));
  }

  @Test
  public void testWithConflictsAcceptsUndeclaredConflicts() {
    // withConflicts emits whatever conflicts a policy reports, declared or not.
    SetDifference.Result result =
        pipeline
            .apply(Create.of(candidate("s3://bucket/data/x.parquet", TABLE_A)))
            .apply(SetDifference.withConflicts(new UndeclaredConflictPolicy()));
    PAssert.that(result.deletions()).empty();
    PAssert.that(result.conflicts()).containsInAnyOrder(KV.of(TABLE_A, "(a, b)"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testRejectsNullPolicy() {
    assertThrows(IllegalArgumentException.class, () -> SetDifference.withPolicy(null));
    assertThrows(IllegalArgumentException.class, () -> SetDifference.withConflicts(null));
  }

  @Test
  public void testExactLocationKeyIsTableAndLocation() {
    SetDifference.ExactLocationPolicy policy = new SetDifference.ExactLocationPolicy();
    assertEquals(KV.of(TABLE_A, "p"), policy.key(candidate("p", TABLE_A)));
    assertEquals(policy.key(candidate("p", TABLE_A)), policy.key(reachable("p", TABLE_A)));
    assertNotEquals(policy.key(candidate("p", TABLE_A)), policy.key(candidate("p", TABLE_B)));
  }

  private static SetDifference.Decision decide(FileInfo... files) {
    return new SetDifference.ExactLocationPolicy().apply(ImmutableList.copyOf(files));
  }

  @Test
  public void testExactLocationPolicyDecisions() {
    FileInfo candidate = candidate("p", TABLE_A);
    FileInfo reachable = reachable("p", TABLE_A);

    SetDifference.Decision duplicates = decide(candidate, candidate);
    assertEquals(ImmutableList.of(candidate), duplicates.toDelete());
    assertTrue(duplicates.hadCandidates());

    SetDifference.Decision protectedAfter = decide(candidate, reachable);
    assertTrue(protectedAfter.toDelete().isEmpty());
    assertTrue(protectedAfter.hadCandidates());

    SetDifference.Decision protectedBefore = decide(reachable, candidate);
    assertTrue(protectedBefore.toDelete().isEmpty());
    assertTrue(protectedBefore.hadCandidates());

    SetDifference.Decision reachableOnly = decide(reachable, reachable);
    assertTrue(reachableOnly.toDelete().isEmpty());
    assertFalse(reachableOnly.hadCandidates());

    SetDifference.Decision empty = decide();
    assertTrue(empty.toDelete().isEmpty());
    assertFalse(empty.hadCandidates());
  }

  /**
   * Combines {@code files} the way a runner with combiner lifting might: each file into its own
   * accumulator, round-tripped through the accumulator coder, then merged in the given order.
   */
  private static SetDifference.Decision decideWithLifting(FileInfo... files) throws Exception {
    SetDifference.ExactLocationPolicy policy = new SetDifference.ExactLocationPolicy();
    Coder<SetDifference.ExactLocationPolicy.Accumulator> accumulatorCoder =
        policy.getAccumulatorCoder(
            CoderRegistry.createDefault(),
            SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class));
    List<SetDifference.ExactLocationPolicy.Accumulator> partials = new ArrayList<>();
    for (FileInfo file : files) {
      partials.add(
          CoderUtils.clone(accumulatorCoder, policy.addInput(policy.createAccumulator(), file)));
    }
    return policy.extractOutput(policy.mergeAccumulators(partials));
  }

  @Test
  public void testExactLocationPolicyMergesInAnyOrder() throws Exception {
    FileInfo candidate = candidate("p", TABLE_A);
    FileInfo reachable = reachable("p", TABLE_A);

    assertTrue(decideWithLifting(candidate, reachable).toDelete().isEmpty());
    assertTrue(decideWithLifting(reachable, candidate).toDelete().isEmpty());
    assertTrue(decideWithLifting(candidate, reachable, candidate).toDelete().isEmpty());
    assertTrue(decideWithLifting(reachable, candidate).hadCandidates());

    SetDifference.Decision candidatesOnly = decideWithLifting(candidate, candidate);
    assertEquals(ImmutableList.of(candidate), candidatesOnly.toDelete());
    assertTrue(candidatesOnly.hadCandidates());
  }

  @Test
  public void testExactLocationPolicyMergeEdgeCases() {
    SetDifference.ExactLocationPolicy policy = new SetDifference.ExactLocationPolicy();
    FileInfo candidate = candidate("p", TABLE_A);
    FileInfo reachable = reachable("p", TABLE_A);

    // Merging nothing gives the identity.
    SetDifference.Decision empty =
        policy.extractOutput(policy.mergeAccumulators(ImmutableList.of()));
    assertTrue(empty.toDelete().isEmpty());
    assertFalse(empty.hadCandidates());

    // Accumulators that already hold several inputs.
    SetDifference.ExactLocationPolicy.Accumulator candidates =
        policy.addInput(policy.addInput(policy.createAccumulator(), candidate), candidate);
    SetDifference.ExactLocationPolicy.Accumulator mixed =
        policy.addInput(policy.addInput(policy.createAccumulator(), candidate), reachable);
    SetDifference.Decision merged =
        policy.extractOutput(policy.mergeAccumulators(ImmutableList.of(candidates, mixed)));
    assertTrue(merged.toDelete().isEmpty());
    assertTrue(merged.hadCandidates());

    // Nested merges, with the reachable file in the innermost one.
    SetDifference.ExactLocationPolicy.Accumulator inner =
        policy.mergeAccumulators(
            ImmutableList.of(
                policy.addInput(policy.createAccumulator(), candidate),
                policy.addInput(policy.createAccumulator(), reachable)));
    SetDifference.ExactLocationPolicy.Accumulator outer =
        policy.mergeAccumulators(
            ImmutableList.of(policy.addInput(policy.createAccumulator(), candidate), inner));
    assertTrue(policy.extractOutput(outer).toDelete().isEmpty());

    // Nested merges of candidates only keep one candidate.
    SetDifference.ExactLocationPolicy.Accumulator candidatesOnly =
        policy.mergeAccumulators(
            ImmutableList.of(
                policy.mergeAccumulators(ImmutableList.of(candidates)),
                policy.addInput(policy.createAccumulator(), candidate)));
    assertEquals(ImmutableList.of(candidate), policy.extractOutput(candidatesOnly).toDelete());
  }

  @Test
  public void testDecisionCoderRoundTrip() throws Exception {
    Coder<SetDifference.Decision> coder =
        new SetDifference.ExactLocationPolicy()
            .getDefaultOutputCoder(
                CoderRegistry.createDefault(),
                SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class));
    SetDifference.Decision decision =
        new SetDifference.Decision(ImmutableList.of(candidate("p", TABLE_A)), true);
    SetDifference.Decision decoded = CoderUtils.clone(coder, decision);
    assertEquals(decision.toDelete(), decoded.toDelete());
    assertTrue(decoded.hadCandidates());
    assertTrue(decoded.conflicts().isEmpty());
  }

  @Test
  public void testExactLocationsReportNoConflicts() {
    SetDifference.Result result =
        pipeline
            .apply(
                Create.of(
                    candidate("s3://bucket/data/kept.parquet", TABLE_A),
                    reachable("s3://bucket/data/kept.parquet", TABLE_A),
                    candidate("s3a://bucket/data/kept.parquet", TABLE_A)))
            .apply(SetDifference.withConflicts(new SetDifference.ExactLocationPolicy()));
    PAssert.that(result.deletions())
        .containsInAnyOrder(candidate("s3a://bucket/data/kept.parquet", TABLE_A));
    PAssert.that(result.conflicts()).empty();
    PipelineResult pipelineResult = pipeline.run();
    pipelineResult.waitUntilFinish();

    assertEquals(0, counter(pipelineResult, SetDifference.CANDIDATES_CONFLICTING));
  }
}
