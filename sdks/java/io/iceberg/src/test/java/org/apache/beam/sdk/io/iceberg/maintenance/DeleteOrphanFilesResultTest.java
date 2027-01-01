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

import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class DeleteOrphanFilesResultTest {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testRoundTripsThroughSchemaCoder() throws Exception {
    DeleteOrphanFilesResult result = DeleteOrphanFilesResult.ofOrphanFiles(7L);
    assertEquals(
        result,
        CoderUtils.clone(
            SchemaRegistry.createDefault().getSchemaCoder(DeleteOrphanFilesResult.class), result));
  }

  @Test
  public void testPlusIsAssociativeAndCommutativeWithZerosIdentity() {
    DeleteOrphanFilesResult a = DeleteOrphanFilesResult.ofOrphanFiles(1L);
    DeleteOrphanFilesResult b = DeleteOrphanFilesResult.ofOrphanFiles(2L);
    DeleteOrphanFilesResult c = DeleteOrphanFilesResult.ofOrphanFiles(4L);
    assertEquals(0L, DeleteOrphanFilesResult.zeros().getOrphanFilesCount());
    assertEquals(a, a.plus(DeleteOrphanFilesResult.zeros()));
    assertEquals(a.plus(b), b.plus(a));
    assertEquals(a.plus(b).plus(c), a.plus(b.plus(c)));
    assertEquals(7L, a.plus(b).plus(c).getOrphanFilesCount());
  }

  @Test
  public void testSumCombinesPerKey() throws Exception {
    PCollection<KV<String, DeleteOrphanFilesResult>> sums =
        pipeline
            .apply(
                Create.of(
                        KV.of("db.a", DeleteOrphanFilesResult.ofOrphanFiles(1L)),
                        KV.of("db.a", DeleteOrphanFilesResult.ofOrphanFiles(2L)),
                        KV.of("db.b", DeleteOrphanFilesResult.zeros()))
                    .withCoder(
                        KvCoder.of(
                            StringUtf8Coder.of(),
                            SchemaRegistry.createDefault()
                                .getSchemaCoder(DeleteOrphanFilesResult.class))))
            .apply(Combine.perKey(DeleteOrphanFilesResult.sum()));
    PAssert.that(sums)
        .containsInAnyOrder(
            KV.of("db.a", DeleteOrphanFilesResult.ofOrphanFiles(3L)),
            KV.of("db.b", DeleteOrphanFilesResult.zeros()));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testSumOfEmptyInputIsZeros() throws Exception {
    PCollection<DeleteOrphanFilesResult> sum =
        pipeline
            .apply(
                Create.empty(
                    SchemaRegistry.createDefault().getSchemaCoder(DeleteOrphanFilesResult.class)))
            .apply(Combine.globally(DeleteOrphanFilesResult.sum()));
    PAssert.thatSingleton(sum).isEqualTo(DeleteOrphanFilesResult.zeros());
    pipeline.run().waitUntilFinish();
  }
}
