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
package org.apache.beam.sdk.io.clickhouse;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Test;

/** Runtime planning keeps graph size independent of partition count. */
public class ClickHouseReadPartitionsTest {
  private static List<String> graph(int count) {
    Pipeline pipeline = Pipeline.create();
    ClickHouseIO.Read read =
        ClickHouseIO.read("http://unreachable.invalid", "default", new Properties())
            .withTable("events")
            .withSchema(Schema.builder().addInt64Field("id").build())
            .withPartitioning(
                ClickHouseIO.PartitionStrategy.longRange("id", 1, Long.MAX_VALUE)
                    .withNumPartitions(count));
    PCollection<ClickHouseReadPartition> work = pipeline.apply(new ClickHouseReadPartitions(read));
    assertEquals(ClickHouseReadPartitionCoder.of(), work.getCoder());
    List<String> nodes = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            nodes.add(node.getFullName());
          }
        });
    return nodes;
  }

  @Test
  public void largeAndSmallPartitionCountsHaveTheSameGraph() {
    List<String> small = graph(1);
    assertEquals(small, graph(Integer.MAX_VALUE));
    assertTrue(small.stream().anyMatch(name -> name.contains("PlanAndValidate")));
    assertTrue(small.stream().anyMatch(name -> name.contains("DistributePartitions")));
  }
}
