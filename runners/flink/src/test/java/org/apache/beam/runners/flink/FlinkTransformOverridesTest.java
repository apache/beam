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
package org.apache.beam.runners.flink;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.Iterables;
import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.beam.runners.flink.FlinkStreamingPipelineTranslator.BatchAutoBalancedShardKeyShardingFunction;
import org.apache.beam.runners.flink.FlinkStreamingPipelineTranslator.StreamingShardedWriteFactory;
import org.apache.beam.runners.flink.adapter.FlinkKey;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.ShardedKeyCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.io.DynamicFileDestinations;
import org.apache.beam.sdk.io.FileBasedSink;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.ShardingFunction;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.WriteFiles;
import org.apache.beam.sdk.io.WriteFilesResult;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.SerializableFunctions;
import org.apache.beam.sdk.transforms.resourcehints.ResourceHints;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValues;
import org.apache.beam.sdk.values.ShardedKey;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Tests if overrides are properly applied. */
public class FlinkTransformOverridesTest {

  @Rule public transient TemporaryFolder tmpFolder = new TemporaryFolder();

  @Test
  public void testRunnerDeterminedSharding() {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setRunner(TestFlinkRunner.class);
    options.setFlinkMaster("[auto]");
    options.setParallelism(5);

    TestPipeline p = TestPipeline.fromOptions(options);

    StreamingShardedWriteFactory<Object, Void, Object> factory =
        new StreamingShardedWriteFactory<>(p.getOptions());

    WriteFiles<Object, Void, Object> original = WriteFiles.to(new TestSink(tmpFolder.toString()));
    @SuppressWarnings("unchecked")
    PCollection<Object> objs = (PCollection) p.apply(Create.empty(VoidCoder.of()));
    AppliedPTransform<PCollection<Object>, WriteFilesResult<Void>, WriteFiles<Object, Void, Object>>
        originalApplication =
            AppliedPTransform.of(
                "writefiles",
                PValues.expandInput(objs),
                Collections.emptyMap(),
                original,
                ResourceHints.create(),
                p);

    WriteFiles<Object, Void, Object> replacement =
        (WriteFiles<Object, Void, Object>)
            factory.getReplacementTransform(originalApplication).getTransform();

    assertThat(replacement, not(equalTo((Object) original)));
    assertThat(replacement.getNumShardsProvider().get(), is(10));
  }

  @Test
  public void testBatchAutoBalanceSpreadsShardsEvenlyAmongWorkers() throws Exception {
    assertThat(shardsPerWorker(7, 21), is(new int[] {3, 3, 3, 3, 3, 3, 3}));
  }

  @Test
  public void testBatchAutoBalanceSpreadsExtraShardsAmongNeighbouringWorkers() throws Exception {
    assertThat(shardsPerWorker(8, 12), is(new int[] {1, 2, 1, 2, 1, 2, 1, 2}));
  }

  @Test
  public void testBatchAutoBalanceWithFewerShardsThanWorkers() throws Exception {
    assertThat(shardsPerWorker(8, 4), is(new int[] {0, 1, 0, 1, 0, 1, 0, 1}));
  }

  @Test
  public void testBatchAutoBalanceSpreadsMultipleDestinationsAcrossWorkers() throws Exception {
    int parallelism = 8;
    BatchAutoBalancedShardKeyShardingFunction<String, String> shardingFunction =
        new BatchAutoBalancedShardKeyShardingFunction<>(
            parallelism, parallelism, StringUtf8Coder.of());

    Set<Integer> workers = new HashSet<>();
    for (int i = 0; i < 64; i++) {
      ShardedKey<Integer> shard = shardingFunction.assignShardKey("dest-" + i, "element", 1);
      FlinkKey key = FlinkKey.of(shard, ShardedKeyCoder.of(VarIntCoder.of()));
      workers.add(
          KeyGroupRangeAssignment.assignKeyToParallelOperator(key, parallelism, parallelism));
    }

    assertThat(workers.size(), is(parallelism));
  }

  @Test
  public void testBatchAutoBalanceHandlesVaryingShardCountsForSameDestination() throws Exception {
    int parallelism = 8;
    FlinkPipelineOptions options = batchOptions();
    options.setParallelism(parallelism);
    int maxParallelism =
        FlinkExecutionEnvironments.createStreamExecutionEnvironment(options).getMaxParallelism();
    ShardingFunction<?, ?> shardingFunction =
        overriddenWrite(options, w -> w.withNumShards(2)).getShardingFunction();

    // Growing shardCount (2 -> 4) must not miss shards 2 and 3 in the cache.
    assertThat(
        shardsPerWorker(shardingFunction, parallelism, maxParallelism, 2),
        is(new int[] {0, 1, 0, 0, 0, 1, 0, 0}));
    assertThat(
        shardsPerWorker(shardingFunction, parallelism, maxParallelism, 4),
        is(new int[] {0, 1, 0, 1, 0, 1, 0, 1}));

    // Shrinking shardCount (4 -> 2) on a fresh function must still spread the 2 shards across
    // partitions 1 and 5, not reuse the 4-shard partitions 1 and 3.
    ShardingFunction<?, ?> shrinkingFunction =
        overriddenWrite(options, w -> w.withNumShards(4)).getShardingFunction();
    assertThat(
        shardsPerWorker(shrinkingFunction, parallelism, maxParallelism, 4),
        is(new int[] {0, 1, 0, 1, 0, 1, 0, 1}));
    assertThat(
        shardsPerWorker(shrinkingFunction, parallelism, maxParallelism, 2),
        is(new int[] {0, 1, 0, 0, 0, 1, 0, 0}));
  }

  @Test
  public void testBatchAutoBalanceIgnoresRunnerDeterminedSharding() {
    WriteFiles<?, ?, ?> write = overriddenWrite(batchOptions(), w -> w);

    assertThat(write.getShardingFunction(), nullValue());
    assertThat(write.getNumShardsProvider(), nullValue());
  }

  @Test
  public void testBatchAutoBalanceIsOptIn() {
    FlinkPipelineOptions options = batchOptions();
    options.setAutoBalanceWriteFilesShardingEnabled(false);

    assertThat(
        overriddenWrite(options, w -> w.withNumShards(4)).getShardingFunction(), nullValue());
  }

  @Test
  public void testBatchAutoBalanceValidatesParallelism() {
    FlinkPipelineOptions invalidParallelism = batchOptions();
    invalidParallelism.setRunner(FlinkRunner.class);
    invalidParallelism.setParallelism(-1);
    invalidParallelism.setMaxParallelism(4);
    assertThrows(
        IllegalArgumentException.class,
        () -> overriddenWrite(invalidParallelism, w -> w.withNumShards(4)));

    FlinkPipelineOptions maxLessThanParallelism = batchOptions();
    maxLessThanParallelism.setParallelism(4);
    maxLessThanParallelism.setMaxParallelism(2);
    assertThrows(
        IllegalArgumentException.class,
        () -> overriddenWrite(maxLessThanParallelism, w -> w.withNumShards(4)));
  }

  @Test
  public void testBatchAutoBalanceWritesAllElements() throws Exception {
    List<String> lines =
        IntStream.range(0, 100).mapToObj(Integer::toString).collect(Collectors.toList());
    File output = tmpFolder.newFolder();

    Pipeline p = Pipeline.create(batchOptions());
    p.apply(Create.of(lines))
        .apply(TextIO.write().to(new File(output, "out").getPath()).withNumShards(4));
    p.run().waitUntilFinish();

    List<String> written = new ArrayList<>();
    File[] files = output.listFiles(File::isFile);
    for (File file : files) {
      written.addAll(Files.readAllLines(file.toPath()));
    }
    assertThat(files.length, is(4));
    assertThat(written, containsInAnyOrder(lines.toArray()));
  }

  private int[] shardsPerWorker(int parallelism, int numShards) throws Exception {
    FlinkPipelineOptions options = batchOptions();
    options.setParallelism(parallelism);
    int maxParallelism =
        FlinkExecutionEnvironments.createStreamExecutionEnvironment(options).getMaxParallelism();
    ShardingFunction<?, ?> shardingFunction =
        overriddenWrite(options, w -> w.withNumShards(numShards)).getShardingFunction();
    return shardsPerWorker(shardingFunction, parallelism, maxParallelism, numShards);
  }

  private static int[] shardsPerWorker(
      ShardingFunction<?, ?> shardingFunction, int parallelism, int maxParallelism, int numShards)
      throws Exception {
    int[] shardsPerWorker = new int[parallelism];
    for (int i = 0; i < numShards; i++) {
      ShardedKey<Integer> shard = shardingFunction.assignShardKey(null, null, numShards);
      FlinkKey key = FlinkKey.of(shard, ShardedKeyCoder.of(VarIntCoder.of()));
      shardsPerWorker[
          KeyGroupRangeAssignment.assignKeyToParallelOperator(key, maxParallelism, parallelism)]++;
    }
    return shardsPerWorker;
  }

  private static FlinkPipelineOptions batchOptions() {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setUseDataStreamForBatch(true);
    options.setRunner(TestFlinkRunner.class);
    options.setFlinkMaster("[auto]");
    options.setParallelism(2);
    options.setAutoBalanceWriteFilesShardingEnabled(true);
    return options;
  }

  /** Returns the {@link WriteFiles} left in the pipeline after applying the default overrides. */
  private WriteFiles<?, ?, ?> overriddenWrite(
      FlinkPipelineOptions options, UnaryOperator<TextIO.Write> configure) {
    Pipeline p = Pipeline.create(options);
    TextIO.Write write = TextIO.write().to(new File(tmpFolder.getRoot(), "out").getPath());
    p.apply(Create.of("element")).apply(configure.apply(write));
    p.replaceAll(FlinkTransformOverrides.getDefaultOverrides(options));

    List<WriteFiles<?, ?, ?>> writes = new ArrayList<>();
    p.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
            if (node.getTransform() instanceof WriteFiles) {
              writes.add((WriteFiles<?, ?, ?>) node.getTransform());
            }
            return CompositeBehavior.ENTER_TRANSFORM;
          }
        });
    return Iterables.getOnlyElement(writes);
  }

  private static class TestSink extends FileBasedSink<Object, Void, Object> {
    @Override
    public void validate(PipelineOptions options) {}

    private static final FilenamePolicy FILENAME_POLICY =
        new FilenamePolicy() {
          @Override
          public ResourceId windowedFilename(
              int shardNumber,
              int numShards,
              BoundedWindow window,
              PaneInfo paneInfo,
              OutputFileHints outputFileHints) {
            throw new UnsupportedOperationException("should not be called");
          }

          @Override
          public @Nullable ResourceId unwindowedFilename(
              int shardNumber, int numShards, OutputFileHints outputFileHints) {
            throw new UnsupportedOperationException("should not be called");
          }
        };

    TestSink(String tmpFolder) {
      super(
          ValueProvider.StaticValueProvider.of(FileSystems.matchNewResource(tmpFolder, true)),
          DynamicFileDestinations.constant(FILENAME_POLICY, SerializableFunctions.identity()));
    }

    @Override
    public WriteOperation<Void, Object> createWriteOperation() {
      throw new IllegalArgumentException("Should not be used");
    }
  }
}
