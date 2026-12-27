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
package org.apache.beam.runners.spark.structuredstreaming.translation.streaming;

import static org.junit.Assert.assertEquals;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.beam.runners.spark.StreamingTest;
import org.apache.beam.runners.spark.structuredstreaming.SparkSessionRule;
import org.apache.beam.runners.spark.structuredstreaming.SparkStructuredStreamingPipelineOptions;
import org.apache.beam.runners.spark.structuredstreaming.io.streaming.TestUnboundedSource;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Iterables;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Baseline streaming pipeline tests for stateless ParDo and Flatten. */
@RunWith(JUnit4.class)
@Category(StreamingTest.class)
public class StatelessParDoStreamingTest implements Serializable {

  @ClassRule public static final SparkSessionRule SESSION = new SparkSessionRule();

  @Rule public transient TemporaryFolder checkpointDir = new TemporaryFolder();

  private static class PassThroughFn extends DoFn<String, String> {
    @ProcessElement
    public void process(@Element String element, OutputReceiver<String> out) {
      out.output(element);
    }
  }

  @Test
  public void everyElementPassesThrough() throws Exception {
    String tag = "stateless-pardo";
    String collectorId = StreamingTestUtils.newCollectorId(tag);
    StreamingTestUtils.clear(collectorId);

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(checkpointDir);
    Pipeline pipeline = Pipeline.create(options);

    pipeline
        .apply("ReadUnbounded", Read.from(new TestUnboundedSource(tag, 1, 10)))
        .apply("PassThrough", ParDo.of(new PassThroughFn()))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    PipelineResult result = StreamingTestUtils.run(pipeline);

    Set<String> collected = StreamingTestUtils.collected(collectorId);
    Set<String> expected = TestUnboundedSource.elements(tag, 1, 10);
    assertEquals("pipeline state=" + result.getState(), expected, collected);
  }

  @Test
  public void flattenCombinesMultipleUnboundedSources() throws Exception {
    String tagA = "flatten-a";
    String tagB = "flatten-b";
    String collectorId = StreamingTestUtils.newCollectorId("flatten");
    StreamingTestUtils.clear(collectorId);

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(checkpointDir);
    Pipeline pipeline = Pipeline.create(options);

    PCollection<String> a = pipeline.apply("ReadA", Read.from(new TestUnboundedSource(tagA, 1, 5)));
    PCollection<String> b = pipeline.apply("ReadB", Read.from(new TestUnboundedSource(tagB, 1, 5)));

    PCollectionList.of(a)
        .and(b)
        .apply("Flatten", Flatten.pCollections())
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    PipelineResult result = StreamingTestUtils.run(pipeline);

    Set<String> collected = StreamingTestUtils.collected(collectorId);
    Set<String> expected = new HashSet<>();
    expected.addAll(TestUnboundedSource.elements(tagA, 1, 5));
    expected.addAll(TestUnboundedSource.elements(tagB, 1, 5));
    assertEquals("pipeline state=" + result.getState(), expected, collected);
  }

  @Test
  public void statelessParDoJoinsUnboundedMainWithBoundedMapSideInput() throws Exception {
    String tag = "stateless-side-map";
    String collectorId = StreamingTestUtils.newCollectorId(tag);
    StreamingTestUtils.clear(collectorId);

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(checkpointDir);
    Pipeline pipeline = Pipeline.create(options);

    PCollectionView<Map<Integer, String>> sideMap =
        pipeline
            .apply("CreateSide", Create.of(KV.of(0, "even"), KV.of(1, "odd")))
            .apply("CountViewBranch", ParDo.of(new CountViewElementsFn()))
            .apply("AsMap", View.asMap());

    pipeline
        .apply("ReadMain", Read.from(new TestUnboundedSource(tag, 1, 6)))
        .apply("JoinSide", ParDo.of(new JoinMapFn(sideMap)).withSideInputs(sideMap))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    PipelineResult result = StreamingTestUtils.run(pipeline);

    Set<String> expected = new HashSet<>();
    for (String element : TestUnboundedSource.elements(tag, 1, 6)) {
      String label = TestUnboundedSource.indexOf(element) % 2 == 0 ? "even" : "odd";
      expected.add(element + ":" + label);
    }
    assertEquals(
        "pipeline state=" + result.getState(), expected, StreamingTestUtils.collected(collectorId));
    MetricQueryResults metrics =
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(CountViewElementsFn.class, "seen"))
                    .build());
    assertEquals(2L, (long) Iterables.getOnlyElement(metrics.getCounters()).getAttempted());
  }

  @Test
  public void statelessParDoSharesBoundedAncestorBetweenViewAndMainInput() throws Exception {
    String tag = "stateless-shared-ancestor";
    String collectorId = StreamingTestUtils.newCollectorId(tag);
    StreamingTestUtils.clear(collectorId);

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(checkpointDir);
    Pipeline pipeline = Pipeline.create(options);

    PCollection<String> sharedBounded =
        pipeline.apply("CreateShared", Create.of("seed-a", "seed-b"));
    PCollectionView<Iterable<String>> sideView =
        sharedBounded
            .apply("FormatSide", ParDo.of(new PrefixFn("side:")))
            .apply("AsIterable", View.asIterable());
    PCollection<String> unboundedMain =
        pipeline.apply("ReadMain", Read.from(new TestUnboundedSource(tag, 1, 4)));

    PCollectionList.of(unboundedMain)
        .and(sharedBounded)
        .apply("FlattenMain", Flatten.pCollections())
        .apply("TagWithSideSize", ParDo.of(new AppendViewSizeFn(sideView)).withSideInputs(sideView))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    PipelineResult result = StreamingTestUtils.run(pipeline);

    Set<String> expected = new HashSet<>();
    expected.add("seed-a#2");
    expected.add("seed-b#2");
    for (String element : TestUnboundedSource.elements(tag, 1, 4)) {
      expected.add(element + "#2");
    }
    assertEquals(
        "pipeline state=" + result.getState(), expected, StreamingTestUtils.collected(collectorId));
  }

  private static final class CountViewElementsFn
      extends DoFn<KV<Integer, String>, KV<Integer, String>> {
    private final Counter seen = Metrics.counter(CountViewElementsFn.class, "seen");

    @ProcessElement
    public void process(
        @Element KV<Integer, String> element, OutputReceiver<KV<Integer, String>> out) {
      seen.inc();
      out.output(element);
    }
  }

  private static final class JoinMapFn extends DoFn<String, String> {
    private final PCollectionView<Map<Integer, String>> sideMap;

    JoinMapFn(PCollectionView<Map<Integer, String>> sideMap) {
      this.sideMap = sideMap;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      String elem = c.element();
      String label = c.sideInput(sideMap).get(TestUnboundedSource.indexOf(elem) % 2);
      c.output(elem + ":" + label);
    }
  }

  private static final class PrefixFn extends DoFn<String, String> {
    private final String prefix;

    PrefixFn(String prefix) {
      this.prefix = prefix;
    }

    @ProcessElement
    public void process(@Element String element, OutputReceiver<String> out) {
      out.output(prefix + element);
    }
  }

  private static final class AppendViewSizeFn extends DoFn<String, String> {
    private final PCollectionView<Iterable<String>> sideView;

    AppendViewSizeFn(PCollectionView<Iterable<String>> sideView) {
      this.sideView = sideView;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      c.output(c.element() + "#" + Iterables.size(c.sideInput(sideView)));
    }
  }
}
