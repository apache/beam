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
import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class OrphanLocationPolicyTest {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  private static final String TABLE_A = "db.table_a";
  private static final String TABLE_B = "db.table_b";

  private static FileInfo reachable(String path) {
    return FileInfo.of(path, FileCategory.DATA, true, TABLE_A);
  }

  /** A listed file, which has no category. */
  private static FileInfo listed(String path) {
    return FileInfo.of(path, FileCategory.UNKNOWN, false, TABLE_A);
  }

  private static OrphanLocationPolicy policy(PrefixMismatchMode mode) {
    return OrphanLocationPolicy.of(mode, ImmutableMap.of(), ImmutableMap.of());
  }

  private static SetDifference.Decision decide(PrefixMismatchMode mode, FileInfo... files) {
    return decide(policy(mode), files);
  }

  /** Checks that every file has the same key, then combines them. */
  private static SetDifference.Decision decide(OrphanLocationPolicy policy, FileInfo... files) {
    for (FileInfo file : files) {
      assertEquals(file.getPath(), policy.key(files[0]), policy.key(file));
    }
    return policy.apply(ImmutableList.copyOf(files));
  }

  @Test
  public void testCandidateWithoutReachableFileIsDeleted() {
    FileInfo orphan = listed("s3://bucket/data/orphan.parquet");
    SetDifference.Decision decision = decide(PrefixMismatchMode.ERROR, orphan);
    assertEquals(ImmutableList.of(orphan), decision.toDelete());
    assertTrue(decision.hadCandidates());
    assertTrue(decision.conflicts().isEmpty());
  }

  @Test
  public void testDefaultEqualSchemes() {
    // s3a and s3n are the same as s3, in either direction.
    for (String[] pair :
        new String[][] {
          {"s3a://bucket/x", "s3://bucket/x"},
          {"s3://bucket/x", "s3n://bucket/x"},
          {"s3n://bucket/x", "s3a://bucket/x"}
        }) {
      SetDifference.Decision decision =
          decide(PrefixMismatchMode.ERROR, reachable(pair[0]), listed(pair[1]));
      assertTrue(pair[0], decision.toDelete().isEmpty());
      assertTrue(pair[0], decision.conflicts().isEmpty());
      assertTrue(decision.hadCandidates());
    }
  }

  @Test
  public void testAuthorityMismatchFollowsMode() {
    FileInfo reachable = reachable("hdfs://nn1/warehouse/x.parquet");
    FileInfo listed = listed("hdfs://nn2/warehouse/x.parquet");

    SetDifference.Decision error = decide(PrefixMismatchMode.ERROR, reachable, listed);
    assertTrue(error.toDelete().isEmpty());
    assertEquals(ImmutableList.of("(nn1, nn2)"), error.conflicts());

    SetDifference.Decision ignore = decide(PrefixMismatchMode.IGNORE, reachable, listed);
    assertTrue(ignore.toDelete().isEmpty());
    assertTrue(ignore.conflicts().isEmpty());

    SetDifference.Decision delete = decide(PrefixMismatchMode.DELETE, reachable, listed);
    assertEquals(ImmutableList.of(listed), delete.toDelete());
    assertTrue(delete.conflicts().isEmpty());
  }

  @Test
  public void testSchemeMismatchReportsConflict() {
    SetDifference.Decision decision =
        decide(
            PrefixMismatchMode.ERROR,
            reachable("hdfs:/warehouse/x.parquet"),
            listed("file:/warehouse/x.parquet"));
    assertTrue(decision.toDelete().isEmpty());
    assertEquals(ImmutableList.of("(hdfs, file)"), decision.conflicts());
  }

  @Test
  public void testEqualAuthorities() {
    OrphanLocationPolicy policy =
        OrphanLocationPolicy.of(
            PrefixMismatchMode.ERROR, ImmutableMap.of(), ImmutableMap.of("nn1, nn2", "nn"));
    SetDifference.Decision decision =
        decide(
            policy,
            reachable("hdfs://nn1/warehouse/x.parquet"),
            listed("hdfs://nn2/warehouse/x.parquet"));
    assertTrue(decision.toDelete().isEmpty());
    assertTrue(decision.conflicts().isEmpty());
  }

  @Test
  public void testEqualSchemesAddToDefaults() {
    OrphanLocationPolicy policy =
        OrphanLocationPolicy.of(
            PrefixMismatchMode.ERROR, ImmutableMap.of("gs", "gcs"), ImmutableMap.of());
    assertTrue(
        decide(policy, reachable("gs://bucket/x"), listed("gcs://bucket/x")).toDelete().isEmpty());
    assertTrue(
        decide(policy, reachable("gs://bucket/x"), listed("gcs://bucket/x")).conflicts().isEmpty());
    // The defaults still apply.
    assertTrue(
        decide(policy, reachable("s3a://bucket/x"), listed("s3://bucket/x")).conflicts().isEmpty());
  }

  @Test
  public void testEqualSchemesCanOverrideDefaults() {
    OrphanLocationPolicy policy =
        OrphanLocationPolicy.of(
            PrefixMismatchMode.ERROR, ImmutableMap.of("s3a", "s3a"), ImmutableMap.of());
    assertEquals(
        ImmutableList.of("(s3a, s3)"),
        decide(policy, reachable("s3a://bucket/x"), listed("s3://bucket/x")).conflicts());
  }

  @Test
  public void testReachableLocationWithoutSchemeOrAuthorityMatchesAny() {
    SetDifference.Decision noScheme =
        decide(
            PrefixMismatchMode.ERROR,
            reachable("/warehouse/x.parquet"),
            listed("hdfs://nn/warehouse/x.parquet"));
    assertTrue(noScheme.toDelete().isEmpty());
    assertTrue(noScheme.conflicts().isEmpty());

    SetDifference.Decision noAuthority =
        decide(
            PrefixMismatchMode.ERROR,
            reachable("hdfs:/warehouse/x.parquet"),
            listed("hdfs://nn/warehouse/x.parquet"));
    assertTrue(noAuthority.toDelete().isEmpty());
    assertTrue(noAuthority.conflicts().isEmpty());
  }

  @Test
  public void testListedLocationWithoutAuthorityConflictsWithReachableAuthority() {
    // The reachable file's authority must match; a listed location without one does not.
    SetDifference.Decision decision =
        decide(
            PrefixMismatchMode.ERROR,
            reachable("hdfs://nn/warehouse/x.parquet"),
            listed("hdfs:/warehouse/x.parquet"));
    assertTrue(decision.toDelete().isEmpty());
    assertEquals(ImmutableList.of("(nn, null)"), decision.conflicts());
  }

  @Test
  public void testComparisonIgnoresCase() {
    SetDifference.Decision decision =
        decide(PrefixMismatchMode.ERROR, reachable("S3://Bucket/x"), listed("s3://bucket/x"));
    assertTrue(decision.toDelete().isEmpty());
    assertTrue(decision.conflicts().isEmpty());
  }

  @Test
  public void testEqualSchemesAndAuthoritiesIgnoreCase() {
    // The default s3a -> s3 applies to S3A too.
    SetDifference.Decision defaults =
        decide(PrefixMismatchMode.DELETE, reachable("S3A://bucket/x"), listed("s3://bucket/x"));
    assertTrue(defaults.toDelete().isEmpty());
    // Mapped values are compared ignoring case, whatever case the maps use.
    OrphanLocationPolicy policy =
        OrphanLocationPolicy.of(
            PrefixMismatchMode.DELETE,
            ImmutableMap.of("GS", "GCS"),
            ImmutableMap.of("NN1,nn2", "NN"));
    assertTrue(
        decide(policy, reachable("gs://bucket/x"), listed("Gcs://bucket/x")).toDelete().isEmpty());
    assertTrue(
        decide(policy, reachable("hdfs://nn1/x"), listed("hdfs://NN2/x")).toDelete().isEmpty());
    // Conflicts are reported in lowercase.
    assertEquals(
        ImmutableList.of("(nn1, nn3)"),
        decide(PrefixMismatchMode.ERROR, reachable("hdfs://NN1/x"), listed("hdfs://nn3/x"))
            .conflicts());
    // Only ASCII letters are lowercased, so values that compare equal ignoring case still match.
    assertTrue(
        decide(PrefixMismatchMode.DELETE, reachable("hdfs://\u0130/x"), listed("hdfs://i/x"))
            .toDelete()
            .isEmpty());
  }

  @Test
  public void testLocalLocationSpellingsShareAKey() {
    // Hadoop listings render local files as file:/path, while metadata may use file:///path.
    SetDifference.Decision decision =
        decide(
            PrefixMismatchMode.ERROR,
            reachable("file:///warehouse/a b/x.parquet"),
            listed("file:/warehouse/a b/x.parquet"));
    assertTrue(decision.toDelete().isEmpty());
    assertTrue(decision.conflicts().isEmpty());
  }

  @Test
  public void testAnyMatchProtects() {
    FileInfo listed = listed("hdfs://nn1/warehouse/x.parquet");
    for (PrefixMismatchMode mode : PrefixMismatchMode.values()) {
      SetDifference.Decision decision =
          decide(
              mode,
              reachable("hdfs://nn2/warehouse/x.parquet"),
              listed,
              reachable("hdfs://nn1/warehouse/x.parquet"));
      assertTrue(mode.toString(), decision.toDelete().isEmpty());
      assertTrue(mode.toString(), decision.conflicts().isEmpty());
    }
  }

  @Test
  public void testCandidatesWithSamePathAreDecidedSeparately() {
    FileInfo matching = listed("hdfs://nn1/warehouse/x.parquet");
    FileInfo other = listed("hdfs://nn3/warehouse/x.parquet");
    FileInfo reachable = reachable("hdfs://nn1/warehouse/x.parquet");

    SetDifference.Decision delete = decide(PrefixMismatchMode.DELETE, matching, other, reachable);
    assertEquals(ImmutableList.of(other), delete.toDelete());

    SetDifference.Decision error =
        decide(PrefixMismatchMode.ERROR, matching, other, other, reachable);
    assertTrue(error.toDelete().isEmpty());
    assertEquals(ImmutableList.of("(nn1, nn3)"), error.conflicts());
  }

  @Test
  public void testConflictsAreDistinctAndSorted() {
    SetDifference.Decision decision =
        decide(
            PrefixMismatchMode.ERROR,
            reachable("hdfs://nn2/warehouse/x.parquet"),
            reachable("webhdfs://nn1/warehouse/x.parquet"),
            listed("hdfs://nn3/warehouse/x.parquet"));
    assertEquals(
        ImmutableList.of("(nn1, nn3)", "(nn2, nn3)", "(webhdfs, hdfs)"), decision.conflicts());
  }

  @Test
  public void testReachableOnlyHasNoCandidates() {
    SetDifference.Decision decision =
        decide(PrefixMismatchMode.ERROR, reachable("s3://bucket/x"), reachable("s3a://bucket/x"));
    assertTrue(decision.toDelete().isEmpty());
    assertFalse(decision.hadCandidates());
    assertTrue(decision.conflicts().isEmpty());
  }

  @Test
  public void testKeyIsNormalizedPath() {
    // SetDifference adds the table to the key, so files of different tables never share a key.
    OrphanLocationPolicy policy = policy(PrefixMismatchMode.ERROR);
    assertEquals("/data/x", policy.key(listed("s3://bucket/data/x")));
    assertEquals(
        policy.key(listed("s3://bucket/data/x")), policy.key(reachable("s3a://other/data/x")));
    // Repeated and trailing slashes are removed.
    assertEquals(policy.key(listed("s3://bucket/x")), policy.key(listed("s3://bucket//x/")));
    // Percent signs are kept literally, so an encoded and a decoded spelling differ.
    assertEquals("/a%20b", policy.key(listed("s3://bucket/a%20b")));
    assertNotEquals(policy.key(listed("s3://bucket/a%20b")), policy.key(listed("s3://bucket/a b")));
    // Dot segments are removed.
    assertEquals(
        policy.key(listed("s3://bucket/data/x")),
        policy.key(listed("s3://bucket/data/./tmp/../x")));
    // Paths are compared case-sensitively.
    assertNotEquals(
        policy.key(listed("s3://bucket/data/x")), policy.key(listed("s3://bucket/Data/x")));
  }

  @Test
  public void testKeyRejectsLocationsWithoutPath() {
    // Such locations fail the pipeline rather than being matched or deleted.
    OrphanLocationPolicy policy = policy(PrefixMismatchMode.ERROR);
    assertThrows(IllegalArgumentException.class, () -> policy.key(listed("")));
    assertThrows(IllegalArgumentException.class, () -> policy.key(listed("s3:")));
  }

  @Test
  public void testPercentEncodedLocationIsKept() {
    // Iceberg URL-encodes partition values in paths, as in this partition for "a%20b".
    String location = "s3://bucket/data/col=a%2520b/x.parquet";
    SetDifference.Decision decision =
        decide(PrefixMismatchMode.ERROR, reachable(location), listed(location));
    assertTrue(decision.toDelete().isEmpty());
    assertTrue(decision.conflicts().isEmpty());
  }

  @Test
  public void testFlatten() {
    assertEquals(
        ImmutableMap.of("s3a", "s3", "s3n", "s3", "gs", "gcs"),
        OrphanLocationPolicy.flatten(ImmutableMap.of(" s3a, s3n ,", " s3 ", "gs", "gcs")));
    // Keys and values are lowercased, and keys that differ only in case are the same key.
    assertEquals(
        ImmutableMap.of("s3a", "s3", "nn1", "nn"),
        OrphanLocationPolicy.flatten(ImmutableMap.of("S3A", "S3", "NN1", "nn")));
    assertThrows(
        IllegalArgumentException.class,
        () -> OrphanLocationPolicy.flatten(ImmutableMap.of("S3A", "s3", "s3a", "gs")));
    assertEquals(ImmutableMap.of(), OrphanLocationPolicy.flatten(ImmutableMap.of()));
    // The same split key may repeat with the same value, but not with another.
    assertEquals(
        ImmutableMap.of("a", "x", "b", "x"),
        OrphanLocationPolicy.flatten(ImmutableMap.of("a,b", "x", "b", "x")));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> OrphanLocationPolicy.flatten(ImmutableMap.of("a,b", "x", "b", "y")));
    assertTrue(e.getMessage().contains("b is mapped to both"));
  }

  @Test
  public void testFlattenRejectsInvalidMaps() {
    assertThrows(IllegalArgumentException.class, () -> OrphanLocationPolicy.flatten(null));
    Map<String, String> nullKey = new HashMap<>();
    nullKey.put(null, "s3");
    assertThrows(IllegalArgumentException.class, () -> OrphanLocationPolicy.flatten(nullKey));
    Map<String, String> nullValue = new HashMap<>();
    nullValue.put("s3a", null);
    assertThrows(IllegalArgumentException.class, () -> OrphanLocationPolicy.flatten(nullValue));
    for (Map<String, String> blank :
        ImmutableList.<Map<String, String>>of(
            ImmutableMap.of("", "s3"), ImmutableMap.of(" , ", "s3"), ImmutableMap.of("s3a", " "))) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> OrphanLocationPolicy.flatten(blank));
      assertTrue(e.getMessage(), e.getMessage().contains("must not be blank"));
    }
  }

  @Test
  public void testRejectsNullMode() {
    assertThrows(
        IllegalArgumentException.class,
        () -> OrphanLocationPolicy.of(null, ImmutableMap.of(), ImmutableMap.of()));
  }

  @Test
  public void testRejectsMappingsThatWouldNotMatch() {
    // Each scheme or authority is mapped once, so mapping s3 to s3a would swap s3 and s3a, given
    // the default s3a -> s3.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                OrphanLocationPolicy.of(
                    PrefixMismatchMode.ERROR, ImmutableMap.of("s3", "s3a"), ImmutableMap.of()));
    assertTrue(e.getMessage(), e.getMessage().contains("Equal schemes"));
    // Case does not hide an inversion.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            OrphanLocationPolicy.of(
                PrefixMismatchMode.ERROR, ImmutableMap.of("s3", "S3A"), ImmutableMap.of()));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            OrphanLocationPolicy.of(
                PrefixMismatchMode.ERROR, ImmutableMap.of("s3,s3n", "s3a"), ImmutableMap.of()));
    // Chains are rejected too.
    e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                OrphanLocationPolicy.of(
                    PrefixMismatchMode.ERROR,
                    ImmutableMap.of(),
                    ImmutableMap.of("a", "b", "b", "c")));
    assertTrue(e.getMessage(), e.getMessage().contains("Equal authorities map a to b"));

    // Mapping every equal value directly to one target, including itself, is allowed.
    OrphanLocationPolicy policy =
        OrphanLocationPolicy.of(
            PrefixMismatchMode.ERROR,
            ImmutableMap.of("s3,s3a,s3n", "s3a"),
            ImmutableMap.of("a,b,c", "c"));
    assertTrue(decide(policy, reachable("s3a://a/x"), listed("s3://c/x")).conflicts().isEmpty());
    assertTrue(decide(policy, reachable("s3n://b/x"), listed("s3a://a/x")).conflicts().isEmpty());
  }

  /**
   * Combines {@code files} the way a runner with combiner lifting might: each file into its own
   * accumulator, round-tripped through the accumulator coder, then merged in the given order.
   */
  private static SetDifference.Decision decideWithLifting(
      OrphanLocationPolicy policy, List<FileInfo> files) throws Exception {
    Coder<OrphanLocationPolicy.Accumulator> accumulatorCoder =
        policy.getAccumulatorCoder(
            CoderRegistry.createDefault(),
            SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class));
    List<OrphanLocationPolicy.Accumulator> partials = new ArrayList<>();
    for (FileInfo file : files) {
      partials.add(
          CoderUtils.clone(accumulatorCoder, policy.addInput(policy.createAccumulator(), file)));
    }
    OrphanLocationPolicy.Accumulator merged = policy.mergeAccumulators(partials);
    return policy.extractOutput(CoderUtils.clone(accumulatorCoder, merged));
  }

  @Test
  public void testMergesInAnyOrder() throws Exception {
    OrphanLocationPolicy policy = policy(PrefixMismatchMode.ERROR);
    FileInfo matching = listed("hdfs://nn1/warehouse/x.parquet");
    FileInfo other = listed("hdfs://nn3/warehouse/x.parquet");
    FileInfo reachable = reachable("hdfs://nn1/warehouse/x.parquet");
    FileInfo noAuthority = reachable("hdfs:/warehouse/x.parquet");

    List<List<FileInfo>> orders =
        ImmutableList.of(
            ImmutableList.of(matching, other, reachable),
            ImmutableList.of(reachable, other, matching, other),
            ImmutableList.of(other, reachable, matching));
    for (List<FileInfo> order : orders) {
      SetDifference.Decision decision = decideWithLifting(policy, order);
      assertTrue(decision.toDelete().isEmpty());
      assertEquals(ImmutableList.of("(nn1, nn3)"), decision.conflicts());
    }
    // A reachable file without an authority, in any position, protects every candidate.
    for (List<FileInfo> order :
        ImmutableList.of(
            ImmutableList.of(other, noAuthority, reachable),
            ImmutableList.of(noAuthority, other))) {
      SetDifference.Decision decision = decideWithLifting(policy, order);
      assertTrue(decision.toDelete().isEmpty());
      assertTrue(decision.conflicts().isEmpty());
    }
  }

  @Test
  public void testMergeEdgeCases() {
    OrphanLocationPolicy policy = policy(PrefixMismatchMode.DELETE);
    FileInfo orphan = listed("s3://bucket/x");

    SetDifference.Decision empty =
        policy.extractOutput(policy.mergeAccumulators(ImmutableList.of()));
    assertTrue(empty.toDelete().isEmpty());
    assertFalse(empty.hadCandidates());

    // Duplicate candidates in nested merges are emitted once.
    OrphanLocationPolicy.Accumulator inner =
        policy.mergeAccumulators(
            ImmutableList.of(
                policy.addInput(policy.createAccumulator(), orphan),
                policy.addInput(policy.createAccumulator(), orphan)));
    OrphanLocationPolicy.Accumulator outer =
        policy.mergeAccumulators(
            ImmutableList.of(inner, policy.addInput(policy.createAccumulator(), orphan)));
    assertEquals(ImmutableList.of(orphan), policy.extractOutput(outer).toDelete());
  }

  @Test
  public void testAccumulatorCoderRoundTrip() throws Exception {
    OrphanLocationPolicy policy = policy(PrefixMismatchMode.ERROR);
    Coder<OrphanLocationPolicy.Accumulator> coder =
        policy.getAccumulatorCoder(
            CoderRegistry.createDefault(),
            SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class));
    OrphanLocationPolicy.Accumulator accumulator = policy.createAccumulator();
    for (FileInfo file :
        ImmutableList.of(
            reachable("/warehouse/x"),
            reachable("hdfs:/warehouse/x"),
            reachable("hdfs://nn/warehouse/x"),
            listed("hdfs://nn2/warehouse/x"),
            listed("hdfs://nn3/warehouse/x"))) {
      policy.addInput(accumulator, file);
    }

    OrphanLocationPolicy.Accumulator decoded = CoderUtils.clone(coder, accumulator);
    assertEquals(accumulator.reachable, decoded.reachable);
    assertEquals(accumulator.candidates, decoded.candidates);
  }

  @Test
  public void testDecisionCoderRoundTripsConflicts() throws Exception {
    Coder<SetDifference.Decision> coder =
        policy(PrefixMismatchMode.ERROR)
            .getDefaultOutputCoder(
                CoderRegistry.createDefault(),
                SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class));
    SetDifference.Decision decision =
        new SetDifference.Decision(
            ImmutableList.of(listed("s3://bucket/x")), true, ImmutableList.of("(a, b)", "(c, d)"));
    SetDifference.Decision decoded = CoderUtils.clone(coder, decision);
    assertEquals(decision.toDelete(), decoded.toDelete());
    assertTrue(decoded.hadCandidates());
    assertEquals(decision.conflicts(), decoded.conflicts());
  }

  @Test
  public void testIsSerializable() {
    OrphanLocationPolicy policy =
        OrphanLocationPolicy.of(
            PrefixMismatchMode.IGNORE, ImmutableMap.of("gs", "gcs"), ImmutableMap.of("a", "b"));
    OrphanLocationPolicy copy = SerializableUtils.ensureSerializable(policy);
    assertEquals("OrphanLocationPolicy(IGNORE)", copy.toString());
    assertTrue(
        decide(copy, reachable("gs://bucket/x"), listed("gcs://bucket/x")).toDelete().isEmpty());
    // The equal authorities survive too: in DELETE mode an unmatched authority would be deleted.
    OrphanLocationPolicy deleting =
        SerializableUtils.ensureSerializable(
            OrphanLocationPolicy.of(
                PrefixMismatchMode.DELETE, ImmutableMap.of(), ImmutableMap.of("a", "b")));
    assertTrue(
        decide(deleting, reachable("hdfs://a/x"), listed("hdfs://b/x")).toDelete().isEmpty());
    assertEquals(
        1, decide(deleting, reachable("hdfs://a/x"), listed("hdfs://c/x")).toDelete().size());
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
  public void testWithConflictsEmitsDeletionsAndConflictsPerTable() {
    FileInfo orphan = listed("s3://bucket/data/orphan.parquet");
    FileInfo kept = listed("s3://bucket/data/kept.parquet");
    FileInfo conflicting = listed("hdfs://nn2/warehouse/x.parquet");
    FileInfo otherTableOrphan =
        FileInfo.of("hdfs://nn1/warehouse/x.parquet", FileCategory.UNKNOWN, false, TABLE_B);

    SetDifference.Result result =
        pipeline
            .apply(
                Create.of(
                    orphan,
                    kept,
                    reachable("s3a://bucket/data/kept.parquet"),
                    conflicting,
                    reachable("hdfs://nn1/warehouse/x.parquet"),
                    // The same path in another table is matched separately.
                    otherTableOrphan))
            .apply(SetDifference.withConflicts(policy(PrefixMismatchMode.ERROR)));

    PAssert.that(result.deletions()).containsInAnyOrder(orphan, otherTableOrphan);
    PAssert.that(result.conflicts()).containsInAnyOrder(KV.of(TABLE_A, "(nn1, nn2)"));
    PipelineResult pipelineResult = pipeline.run();
    pipelineResult.waitUntilFinish();

    assertEquals(2, counter(pipelineResult, SetDifference.CANDIDATES_EMITTED));
    assertEquals(1, counter(pipelineResult, SetDifference.CANDIDATES_PROTECTED));
    assertEquals(1, counter(pipelineResult, SetDifference.CANDIDATES_CONFLICTING));
  }

  @Test
  public void testWithPolicyRejectsPolicyThatReportsConflicts() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SetDifference.withPolicy(policy(PrefixMismatchMode.ERROR)));
    assertTrue(e.getMessage().contains("withConflicts"));
  }

  @Test
  public void testOnlyErrorModeReportsConflicts() {
    assertTrue(policy(PrefixMismatchMode.ERROR).reportsConflicts());
    assertFalse(policy(PrefixMismatchMode.IGNORE).reportsConflicts());
    assertFalse(policy(PrefixMismatchMode.DELETE).reportsConflicts());
    assertFalse(new SetDifference.ExactLocationPolicy().reportsConflicts());
  }

  @Test
  public void testSetDifferenceWithIgnoreMode() {
    PAssert.that(
            pipeline
                .apply(
                    Create.of(
                        reachable("hdfs://nn1/warehouse/x.parquet"),
                        listed("hdfs://nn2/warehouse/x.parquet"),
                        listed("hdfs://nn2/warehouse/orphan.parquet")))
                .apply(SetDifference.withPolicy(policy(PrefixMismatchMode.IGNORE))))
        .containsInAnyOrder(listed("hdfs://nn2/warehouse/orphan.parquet"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testSetDifferenceWithDeleteMode() {
    PAssert.that(
            pipeline
                .apply(
                    Create.of(
                        reachable("hdfs://nn1/warehouse/x.parquet"),
                        listed("hdfs://nn2/warehouse/x.parquet"),
                        listed("hdfs://nn1/warehouse/x.parquet"),
                        listed("hdfs://nn2/warehouse/orphan.parquet")))
                .apply(SetDifference.withPolicy(policy(PrefixMismatchMode.DELETE))))
        .containsInAnyOrder(
            listed("hdfs://nn2/warehouse/x.parquet"),
            listed("hdfs://nn2/warehouse/orphan.parquet"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testDistinctConflictsOfOneTableAreAllEmitted() {
    SetDifference.Result result =
        pipeline
            .apply(
                Create.of(
                    reachable("hdfs://nn1/warehouse/x.parquet"),
                    listed("hdfs://nn2/warehouse/x.parquet"),
                    reachable("hdfs://nn1/warehouse/y.parquet"),
                    listed("hdfs://nn3/warehouse/y.parquet"),
                    reachable("hdfs://nn1/warehouse/z.parquet"),
                    listed("webhdfs://nn2/warehouse/z.parquet")))
            .apply(SetDifference.withConflicts(policy(PrefixMismatchMode.ERROR)));
    PAssert.that(result.deletions()).empty();
    PAssert.that(result.conflicts())
        .containsInAnyOrder(
            KV.of(TABLE_A, "(nn1, nn2)"),
            KV.of(TABLE_A, "(nn1, nn3)"),
            KV.of(TABLE_A, "(hdfs, webhdfs)"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testTableWideConflictIsEmittedOnce() {
    // Every file of the table is listed under a different authority than its metadata uses.
    List<FileInfo> files = new ArrayList<>();
    for (int i = 0; i < 50; i++) {
      files.add(reachable("hdfs://nn1/warehouse/data/" + i + ".parquet"));
      files.add(listed("hdfs://nn2/warehouse/data/" + i + ".parquet"));
    }
    files.add(
        FileInfo.of("hdfs://nn2/warehouse/data/0.parquet", FileCategory.UNKNOWN, false, TABLE_B));
    files.add(FileInfo.of("hdfs://nn1/warehouse/data/0.parquet", FileCategory.DATA, true, TABLE_B));

    SetDifference.Result result =
        pipeline
            .apply(Create.of(files))
            .apply(SetDifference.withConflicts(policy(PrefixMismatchMode.ERROR)));

    PAssert.that(result.deletions()).empty();
    PAssert.that(result.conflicts())
        .containsInAnyOrder(KV.of(TABLE_A, "(nn1, nn2)"), KV.of(TABLE_B, "(nn1, nn2)"));
    PipelineResult pipelineResult = pipeline.run();
    pipelineResult.waitUntilFinish();

    assertEquals(51, counter(pipelineResult, SetDifference.CANDIDATES_CONFLICTING));
  }
}
