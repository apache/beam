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
package org.apache.beam.runners.flink.translation.functions;

import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.math.IntMath;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.functions.Partitioner;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Round-robin redistribution with deterministic per-sender start channels.
 *
 * <p>Flink's {@link DataStream#rebalance()} starts each sender's round-robin at a random channel.
 * When senders emit only a few elements each (such as matched file names or Splittable DoFn
 * restrictions), random starts cluster unevenly, leaving some receivers empty and overloading
 * others.
 *
 * <p>Instead, sender {@code i} of {@code M} starts at channel {@code floor(slot * N / M)} and
 * round-robins from there, where {@code slot = (i * step) mod M} and {@code step} is coprime to
 * {@code M} near {@code M * (sqrt(5) - 1) / 2}. Being coprime makes {@code slot} a permutation of
 * {@code 0..M-1}, so balanced inputs stay balanced. Choosing {@code step} near the golden ratio
 * conjugate spreads consecutive senders far apart, so when only a block of consecutive subtasks has
 * elements (e.g. a small {@code Create} or a few file patterns), their round-robin ranges don't
 * pile up on the same receivers.
 *
 * <p>Flink's {@link Partitioner} does not expose the sender's subtask index or parallelism, so each
 * element is tagged with both (packed into a {@code long}) before partitioning and untagged after.
 * Both maps chain to their neighbors, so the only cost is the extra {@code long} in each serialized
 * record.
 */
public final class DeterministicRebalance {

  private DeterministicRebalance() {}

  /** Redistributes {@code input} round-robin from deterministic per-sender start channels. */
  public static <T> DataStream<T> apply(DataStream<T> input, String name) {
    TypeInformation<T> typeInfo = input.getType();
    TypeInformation<Tuple2<Long, T>> taggedTypeInfo =
        new TupleTypeInfo<>(BasicTypeInfo.LONG_TYPE_INFO, typeInfo);
    return input
        .map(new TagWithSender<T>())
        .name(name + "/TagWithSender")
        .returns(taggedTypeInfo)
        .partitionCustom(new DeterministicRoundRobinPartitioner(), tagged -> tagged.f0)
        .map(tagged -> tagged.f1)
        .name(name + "/StripSender")
        .returns(typeInfo);
  }

  /**
   * Encodes a sender's subtask index and the senders' parallelism in one key: the sender index in
   * the upper 32 bits, the number of senders in the lower 32 bits.
   */
  static final class SenderKey {

    private SenderKey() {}

    static long of(int senderIndex, int numSenders) {
      return ((long) senderIndex << 32) | (numSenders & 0xFFFFFFFFL);
    }

    static int senderIndex(long senderKey) {
      return (int) (senderKey >>> 32);
    }

    static int numSenders(long senderKey) {
      return (int) senderKey;
    }
  }

  /** Tags each element with its {@link SenderKey}, which is constant for a sender subtask. */
  static class TagWithSender<T> extends RichMapFunction<T, Tuple2<Long, T>> {

    // Transient fields are reset on deserialization, so the key is computed on first use.
    private transient boolean keyed;
    private transient long key;

    @Override
    public Tuple2<Long, T> map(T value) {
      if (!keyed) {
        TaskInfo taskInfo = getRuntimeContext().getTaskInfo();
        key =
            SenderKey.of(taskInfo.getIndexOfThisSubtask(), taskInfo.getNumberOfParallelSubtasks());
        keyed = true;
      }
      return Tuple2.of(key, value);
    }
  }

  /** {@code (sqrt(5) - 1) / 2}. Multiples of it are spread almost evenly modulo one. */
  private static final double GOLDEN_RATIO_CONJUGATE = 0.6180339887498949;

  /**
   * Stateful round-robin partitioner. Flink gives each sender subtask its own deserialized
   * instance, which computes its start channel on the first record and increments mod {@code
   * numPartitions} thereafter.
   */
  static class DeterministicRoundRobinPartitioner implements Partitioner<Long> {

    // Transient fields are reset on deserialization, so the start channel is set on first use.
    private transient boolean started;
    private transient int nextChannel;

    @Override
    public int partition(Long key, int numPartitions) {
      if (!started) {
        int senderIndex = SenderKey.senderIndex(key);
        int numSenders = Math.max(1, SenderKey.numSenders(key));
        int step = (int) Math.round(numSenders * GOLDEN_RATIO_CONJUGATE);
        while (step > 1 && IntMath.gcd(step, numSenders) != 1) {
          step--;
        }
        long slot = (long) senderIndex * step % numSenders;
        nextChannel = (int) (slot * numPartitions / numSenders);
        started = true;
      }
      int channel = nextChannel;
      nextChannel = (nextChannel + 1) % numPartitions;
      return channel;
    }
  }
}
