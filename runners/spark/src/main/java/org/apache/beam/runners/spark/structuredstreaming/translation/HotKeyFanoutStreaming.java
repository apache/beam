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
package org.apache.beam.runners.spark.structuredstreaming.translation;

import java.util.Arrays;
import org.apache.beam.sdk.coders.CannotProvideCoderException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.spark.TaskContext;

/**
 * Single-path replacement for {@link Combine.PerKeyWithHotKeyFanout} in streaming mode. Avoids the
 * hot/cold split that re-runs upstream transforms (https://github.com/apache/beam/issues/41198).
 */
class HotKeyFanoutStreaming<K, InputT, AccumT, OutputT>
    extends PTransform<PCollection<KV<K, InputT>>, PCollection<KV<K, OutputT>>> {
  private final CombineFn<InputT, AccumT, OutputT> fn;
  private final SerializableFunction<? super K, Integer> hotKeyFanout;

  HotKeyFanoutStreaming(
      CombineFn<InputT, AccumT, OutputT> fn,
      SerializableFunction<? super K, Integer> hotKeyFanout) {
    this.fn = fn;
    this.hotKeyFanout = hotKeyFanout;
  }

  @Override
  public PCollection<KV<K, OutputT>> expand(PCollection<KV<K, InputT>> input) {
    @SuppressWarnings("unchecked")
    KvCoder<K, InputT> inputCoder = (KvCoder<K, InputT>) input.getCoder();
    Coder<K> keyCoder = inputCoder.getKeyCoder();
    Coder<InputT> valueCoder = inputCoder.getValueCoder();
    Coder<AccumT> accumCoder;
    try {
      accumCoder = fn.getAccumulatorCoder(input.getPipeline().getCoderRegistry(), valueCoder);
    } catch (CannotProvideCoderException e) {
      throw new IllegalStateException("Unable to determine accumulator coder.", e);
    }

    // Only the final combine may fire empty panes or accumulate.
    WindowingStrategy<?, ?> preCombineStrategy =
        input
            .getWindowingStrategy()
            .withMode(WindowingStrategy.AccumulationMode.DISCARDING_FIRED_PANES)
            .withClosingBehavior(Window.ClosingBehavior.FIRE_IF_NON_EMPTY)
            .withOnTimeBehavior(Window.OnTimeBehavior.FIRE_IF_NON_EMPTY);

    return input
        .apply("AddShard", ParDo.of(new AddShardFn<>(hotKeyFanout)))
        .setCoder(KvCoder.of(KvCoder.of(keyCoder, VarIntCoder.of()), valueCoder))
        .setWindowingStrategyInternal(preCombineStrategy)
        .apply("PreCombine", Combine.perKey(new PreCombineFn<>(fn, accumCoder)))
        .apply("DropShard", ParDo.of(new DropShardFn<>()))
        .setCoder(KvCoder.of(keyCoder, accumCoder))
        .setWindowingStrategyInternal(input.getWindowingStrategy())
        .apply("PostCombine", Combine.perKey(new PostCombineFn<>(fn, valueCoder)));
  }

  private static final class AddShardFn<K, InputT>
      extends DoFn<KV<K, InputT>, KV<KV<K, Integer>, InputT>> {
    private final SerializableFunction<? super K, Integer> hotKeyFanout;

    AddShardFn(SerializableFunction<? super K, Integer> hotKeyFanout) {
      this.hotKeyFanout = hotKeyFanout;
    }

    @ProcessElement
    public void processElement(
        @Element KV<K, InputT> element, OutputReceiver<KV<KV<K, Integer>, InputT>> out) {
      K key = element.getKey();
      int spread = Math.max(1, hotKeyFanout.apply(key));
      // Stable when Spark recomputes the partition.
      int shard = TaskContext.getPartitionId() % spread;
      out.output(KV.of(KV.of(key, shard), element.getValue()));
    }
  }

  private static final class DropShardFn<K, AccumT>
      extends DoFn<KV<KV<K, Integer>, AccumT>, KV<K, AccumT>> {
    @ProcessElement
    public void processElement(
        @Element KV<KV<K, Integer>, AccumT> element, OutputReceiver<KV<K, AccumT>> out) {
      out.output(KV.of(element.getKey().getKey(), element.getValue()));
    }
  }

  private static final class PreCombineFn<InputT, AccumT, OutputT>
      extends CombineFn<InputT, AccumT, AccumT> {
    private final CombineFn<InputT, AccumT, OutputT> fn;
    private final Coder<AccumT> accumCoder;

    PreCombineFn(CombineFn<InputT, AccumT, OutputT> fn, Coder<AccumT> accumCoder) {
      this.fn = fn;
      this.accumCoder = accumCoder;
    }

    @Override
    public AccumT createAccumulator() {
      return fn.createAccumulator();
    }

    @Override
    public AccumT addInput(AccumT mutableAccumulator, InputT input) {
      return fn.addInput(mutableAccumulator, input);
    }

    @Override
    public AccumT mergeAccumulators(Iterable<AccumT> accumulators) {
      return fn.mergeAccumulators(accumulators);
    }

    @Override
    public AccumT extractOutput(AccumT accumulator) {
      return fn.compact(accumulator);
    }

    @Override
    public Coder<AccumT> getAccumulatorCoder(CoderRegistry registry, Coder<InputT> inputCoder) {
      return accumCoder;
    }
  }

  private static final class PostCombineFn<InputT, AccumT, OutputT>
      extends CombineFn<AccumT, AccumT, OutputT> {
    private final CombineFn<InputT, AccumT, OutputT> fn;
    private final Coder<InputT> inputValueCoder;

    PostCombineFn(CombineFn<InputT, AccumT, OutputT> fn, Coder<InputT> inputValueCoder) {
      this.fn = fn;
      this.inputValueCoder = inputValueCoder;
    }

    @Override
    public AccumT createAccumulator() {
      return fn.createAccumulator();
    }

    @Override
    public AccumT addInput(AccumT mutableAccumulator, AccumT input) {
      return fn.mergeAccumulators(Arrays.asList(mutableAccumulator, input));
    }

    @Override
    public AccumT mergeAccumulators(Iterable<AccumT> accumulators) {
      return fn.mergeAccumulators(accumulators);
    }

    @Override
    public OutputT extractOutput(AccumT accumulator) {
      return fn.extractOutput(accumulator);
    }

    @Override
    public OutputT defaultValue() {
      return fn.defaultValue();
    }

    @Override
    public Coder<OutputT> getDefaultOutputCoder(CoderRegistry registry, Coder<AccumT> inputCoder)
        throws CannotProvideCoderException {
      return fn.getDefaultOutputCoder(registry, inputValueCoder);
    }
  }
}
