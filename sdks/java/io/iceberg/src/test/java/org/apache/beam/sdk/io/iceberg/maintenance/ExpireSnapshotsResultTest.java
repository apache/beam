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
import static org.junit.Assert.assertThrows;

import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ExpireSnapshotsResultTest {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  private static ExpireSnapshotsResult sample() {
    return ExpireSnapshotsResult.builder()
        .setExpiredSnapshotsCount(1L)
        .setDeletedDataFilesCount(2L)
        .setDeletedPositionDeleteFilesCount(3L)
        .setDeletedEqualityDeleteFilesCount(4L)
        .setDeletedManifestsCount(5L)
        .setDeletedManifestListsCount(6L)
        .setDeletedStatisticsFilesCount(7L)
        .build();
  }

  @Test
  public void testRoundTripsThroughSchemaCoder() throws Exception {
    ExpireSnapshotsResult result = sample();
    assertEquals(
        result,
        CoderUtils.clone(
            SchemaRegistry.createDefault().getSchemaCoder(ExpireSnapshotsResult.class), result));
  }

  @Test
  public void testFromCountsMapsEachCategory() {
    FileCategoryCounts counts =
        FileCategoryCounts.of(FileCategory.DATA, 2)
            .plus(FileCategoryCounts.of(FileCategory.POSITION_DELETES, 3))
            .plus(FileCategoryCounts.of(FileCategory.EQUALITY_DELETES, 4))
            .plus(FileCategoryCounts.of(FileCategory.MANIFEST, 5))
            .plus(FileCategoryCounts.of(FileCategory.MANIFEST_LIST, 6))
            .plus(FileCategoryCounts.of(FileCategory.STATISTICS, 7));
    assertEquals(
        sample().toBuilder().setExpiredSnapshotsCount(0L).build(),
        ExpireSnapshotsResult.fromCounts(counts));
  }

  @Test
  public void testFromCountsRejectsCategoriesThatExpirationNeverDeletes() {
    assertThrows(
        IllegalStateException.class,
        () ->
            ExpireSnapshotsResult.fromCounts(
                FileCategoryCounts.of(FileCategory.OTHER_METADATA, 1)));
    assertThrows(
        IllegalStateException.class,
        () -> ExpireSnapshotsResult.fromCounts(FileCategoryCounts.of(FileCategory.UNKNOWN, 1)));
  }

  @Test
  public void testOfExpiredSnapshots() {
    assertEquals(
        ExpireSnapshotsResult.zeros().toBuilder().setExpiredSnapshotsCount(9L).build(),
        ExpireSnapshotsResult.ofExpiredSnapshots(9L));
  }

  @Test
  public void testPlusIsAssociativeAndCommutativeWithZerosIdentity() {
    ExpireSnapshotsResult a = sample();
    ExpireSnapshotsResult b = ExpireSnapshotsResult.ofExpiredSnapshots(10L);
    ExpireSnapshotsResult c =
        ExpireSnapshotsResult.fromCounts(FileCategoryCounts.of(FileCategory.MANIFEST, 3));
    assertEquals(a, a.plus(ExpireSnapshotsResult.zeros()));
    assertEquals(a.plus(b), b.plus(a));
    assertEquals(a.plus(b).plus(c), a.plus(b.plus(c)));
    assertEquals(11L, a.plus(b).getExpiredSnapshotsCount());
    assertEquals(8L, a.plus(c).getDeletedManifestsCount());
  }

  @Test
  public void testSumCombinesGlobally() throws Exception {
    PCollection<ExpireSnapshotsResult> sum =
        pipeline
            .apply(
                Create.of(sample(), ExpireSnapshotsResult.ofExpiredSnapshots(1L))
                    .withCoder(
                        SchemaRegistry.createDefault().getSchemaCoder(ExpireSnapshotsResult.class)))
            .apply(Combine.globally(ExpireSnapshotsResult.sum()));
    PAssert.thatSingleton(sum).isEqualTo(sample().toBuilder().setExpiredSnapshotsCount(2L).build());
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testSumOfEmptyInputIsZeros() throws Exception {
    PCollection<ExpireSnapshotsResult> sum =
        pipeline
            .apply(
                Create.empty(
                    SchemaRegistry.createDefault().getSchemaCoder(ExpireSnapshotsResult.class)))
            .apply(Combine.globally(ExpireSnapshotsResult.sum()));
    PAssert.thatSingleton(sum).isEqualTo(ExpireSnapshotsResult.zeros());
    pipeline.run().waitUntilFinish();
  }
}
