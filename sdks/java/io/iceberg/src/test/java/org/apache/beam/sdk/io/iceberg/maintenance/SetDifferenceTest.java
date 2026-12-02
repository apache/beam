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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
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
   * A policy that ignores scheme and authority in the key, and deletes every candidate of a group
   * without reachable files.
   */
  private static class PathOnlyPolicy implements SetDifference.Policy {
    @Override
    public String key(FileInfo file) {
      return URI.create(file.getPath()).getPath();
    }

    @Override
    public List<FileInfo> decide(Iterable<FileInfo> group) {
      List<FileInfo> candidates = new ArrayList<>();
      for (FileInfo file : group) {
        if (file.getReachable()) {
          return ImmutableList.of();
        }
        candidates.add(file);
      }
      return candidates;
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
  private static class ChooseFirstPolicy implements SetDifference.Policy {
    @Override
    public String key(FileInfo file) {
      return file.getPath();
    }

    @Override
    public List<FileInfo> decide(Iterable<FileInfo> group) {
      return ImmutableList.of(group.iterator().next());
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

  @Test
  public void testExactLocationKeysCannotCollide() {
    SetDifference.ExactLocationPolicy policy = new SetDifference.ExactLocationPolicy();
    // Without the length prefix, both would be "ab" + "c".
    assertNotEquals(policy.key(candidate("c", "ab")), policy.key(candidate("bc", "a")));
    assertEquals(policy.key(candidate("p", "t")), policy.key(reachable("p", "t")));
  }

  @Test
  public void testExactLocationPolicyDecisions() {
    SetDifference.ExactLocationPolicy policy = new SetDifference.ExactLocationPolicy();
    FileInfo candidate = candidate("p", TABLE_A);
    assertEquals(
        ImmutableList.of(candidate), policy.decide(ImmutableList.of(candidate, candidate)));
    assertTrue(policy.decide(ImmutableList.of(candidate, reachable("p", TABLE_A))).isEmpty());
    assertTrue(policy.decide(ImmutableList.of(reachable("p", TABLE_A), candidate)).isEmpty());
    assertTrue(policy.decide(ImmutableList.of()).isEmpty());
  }
}
