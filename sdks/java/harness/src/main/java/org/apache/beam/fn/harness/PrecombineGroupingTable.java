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
package org.apache.beam.fn.harness;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.RandomAccess;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.beam.fn.harness.Cache.Shrinkable;
import org.apache.beam.runners.core.GlobalCombineFnRunner;
import org.apache.beam.runners.core.GlobalCombineFnRunners;
import org.apache.beam.runners.core.NullSideInputReader;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.fn.data.FnDataReceiver;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.joda.time.Instant;

/**
 * Static utility methods that provide a grouping table implementation.
 *
 * <p>{@link NotThreadSafe} because the caller must use the bundle processing thread when invoking
 * {@link #put} and {@link #flush}. {@link #shrink} may be called from any thread.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
@NotThreadSafe
public class PrecombineGroupingTable<K, InputT, AccumT>
    implements Shrinkable<PrecombineGroupingTable<K, InputT, AccumT>>, Weighted {

  /**
   * Returns a grouping table that combines inputs into an accumulator. The grouping table uses the
   * cache to defer flushing output until the cache evicts the table.
   */
  public static <K, InputT, AccumT> PrecombineGroupingTable<K, InputT, AccumT> combining(
      PipelineOptions options,
      Cache<Object, Object> cache,
      CombineFn<InputT, AccumT, ?> combineFn,
      Coder<K> keyCoder,
      boolean isGloballyWindowed) {
    return new PrecombineGroupingTable<>(
        options,
        cache,
        keyCoder,
        GlobalCombineFnRunners.create(combineFn),
        Caches::weigh,
        isGloballyWindowed);
  }

  /**
   * Returns a grouping table that combines inputs into an accumulator with sampling {@link
   * SizeEstimator SizeEstimators}. The grouping table uses the cache to defer flushing output until
   * the cache evicts the table.
   */
  public static <K, InputT, AccumT> PrecombineGroupingTable<K, InputT, AccumT> combiningAndSampling(
      PipelineOptions options,
      Cache<Object, Object> cache,
      CombineFn<InputT, AccumT, ?> combineFn,
      Coder<K> keyCoder,
      double sizeEstimatorSampleRate,
      boolean isGloballyWindowed) {
    return new PrecombineGroupingTable<>(
        options,
        cache,
        keyCoder,
        GlobalCombineFnRunners.create(combineFn),
        new SamplingSizeEstimator(Caches::weigh, sizeEstimatorSampleRate, 1.0),
        isGloballyWindowed);
  }

  @Nullable
  @Override
  public PrecombineGroupingTable<K, InputT, AccumT> shrink() {
    long currentWeight = maxWeight.updateAndGet(operand -> operand >> 1);
    // It is possible that we are shrunk multiple times until the requested max weight is too small.
    // In this case we want to effectively stop shrinking since we can't effectively cache much
    // at this time and the next insertion will likely evict all records.
    if (currentWeight <= 100L) {
      return null;
    }
    return this;
  }

  @Override
  public long getWeight() {
    return maxWeight.get();
  }

  /** Provides client-specific operations for size estimates. */
  @FunctionalInterface
  public interface SizeEstimator {
    long estimateSize(Object element);
  }

  private final Coder<K> keyCoder;
  private final GlobalCombineFnRunner<InputT, AccumT, ?> combineFn;
  private final PipelineOptions options;
  private final SizeEstimator sizer;
  private final Cache<Key, PrecombineGroupingTable<K, InputT, AccumT>> cache;
  private final Groups<?> groups;
  private final AtomicLong maxWeight;
  private long weight;
  private final boolean isGloballyWindowed;
  private long lastWeightForFlush;

  // Prevent hashmap growing too large. Improves performance for too many Unique Keys cases.
  // Keep it less than (2^14)*loadFactor=(2^14)*0.75=12288
  // Note: (2^13)*0.75=6144 looks too small to consider as limit
  private static final int DEFAULT_MAX_GROUPING_TABLE_SIZE = 12_000;

  private static final class Key implements Weighted {
    private static final Key INSTANCE = new Key();

    @Override
    public long getWeight() {
      // Ignore the actual size of this singleton because it is trivial and because
      // the weight reported here will be counted many times as it is present in
      // many different state subcaches.
      return 0;
    }
  }

  private static final Collection<? extends BoundedWindow> GLOBAL_WINDOWS =
      Collections.singletonList(GlobalWindow.INSTANCE);

  PrecombineGroupingTable(
      PipelineOptions options,
      Cache<?, ?> cache,
      Coder<K> keyCoder,
      GlobalCombineFnRunner<InputT, AccumT, ?> combineFn,
      SizeEstimator sizer,
      boolean isGloballyWindowed) {
    this.options = options;
    this.cache = (Cache<Key, PrecombineGroupingTable<K, InputT, AccumT>>) cache;
    this.keyCoder = keyCoder;
    this.combineFn = combineFn;
    this.sizer = sizer;
    this.isGloballyWindowed = isGloballyWindowed;
    this.groups = isGloballyWindowed ? new GloballyWindowedGroups() : new WindowedGroups();
    this.maxWeight = new AtomicLong();
    this.weight = 0L;
    this.cache.put(Key.INSTANCE, this);
  }

  private static boolean windowsEqual(
      Collection<? extends BoundedWindow> a, Collection<? extends BoundedWindow> b) {
    if (a == b) {
      return true;
    }
    if (a.size() != b.size()) {
      return false;
    }
    if (a instanceof List
        && b instanceof List
        && a instanceof RandomAccess
        && b instanceof RandomAccess) {
      List<?> listA = (List<?>) a;
      List<?> listB = (List<?>) b;
      int size = listA.size();
      if (size == 1) {
        return Objects.equals(listA.get(0), listB.get(0));
      }
      for (int i = 0; i < size; i++) {
        if (!Objects.equals(listA.get(i), listB.get(i))) {
          return false;
        }
      }
      return true;
    }
    return Iterables.elementsEqual(a, b);
  }

  private static final class WindowedGroupingTableKey {
    // 12B object header + 2 compressed refs + 4B hashCode = 24B aligned on 64-bit JVMs.
    private static final long SHALLOW_SIZE_BYTES = 24L;
    // Approximate per-window overhead (e.g. IntervalWindow + collection entry) without invoking
    // JAMM reflection on the window collection.
    private static final long PER_WINDOW_OVERHEAD_BYTES = 32L;

    private Object structuralKey;
    private Collection<? extends BoundedWindow> windows;
    private int hashCode;

    private WindowedGroupingTableKey() {}

    private WindowedGroupingTableKey(
        Object structuralKey, Collection<? extends BoundedWindow> windows, int hashCode) {
      this.structuralKey = structuralKey;
      this.windows = windows;
      this.hashCode = hashCode;
    }

    private void setForLookup(
        Object structuralKey, Collection<? extends BoundedWindow> windows, int hashCode) {
      this.structuralKey = structuralKey;
      this.windows = windows;
      this.hashCode = hashCode;
    }

    private void clear() {
      this.structuralKey = null;
      this.windows = null;
      this.hashCode = 0;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof WindowedGroupingTableKey)) {
        return false;
      }
      WindowedGroupingTableKey that = (WindowedGroupingTableKey) o;
      return hashCode == that.hashCode
          && Objects.equals(structuralKey, that.structuralKey)
          && windowsEqual(windows, that.windows);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }

    @Override
    public String toString() {
      return "GroupingTableKey{" + "structuralKey=" + structuralKey + ", windows=" + windows + '}';
    }
  }

  @VisibleForTesting
  static class GroupingTableEntry<K, InputT, AccumT> implements Weighted {
    private final Collection<? extends BoundedWindow> windows;
    private final K userKey;
    // The PGBK output will inherit the timestamp of one of its inputs.
    private final Instant outputTimestamp;
    // Combined weight of the grouping key and user key reference(s).
    private final long keyWeight;
    private long accumulatorSize;
    private AccumT accumulator;
    private boolean dirty;

    private GroupingTableEntry(
        Collection<? extends BoundedWindow> windows,
        long groupingKeyWeight,
        Object structuralKey,
        Instant outputTimestamp,
        K userKey,
        InputT initialInputValue,
        GlobalCombineFnRunner<InputT, AccumT, ?> combineFn,
        PipelineOptions options,
        SizeEstimator sizer) {
      this.windows = windows;
      this.outputTimestamp = outputTimestamp;
      this.userKey = userKey;
      if (structuralKey == userKey) {
        // This object is only storing references to the same objects that are being stored
        // by the cache so the accounting of the size of the key is occurring already.
        this.keyWeight = groupingKeyWeight + Caches.REFERENCE_SIZE * 2;
      } else {
        this.keyWeight = groupingKeyWeight + Caches.REFERENCE_SIZE + sizer.estimateSize(userKey);
      }
      this.accumulator = combineFn.createAccumulator(options, NullSideInputReader.empty(), windows);
      add(initialInputValue, combineFn, options, sizer);
    }

    public Collection<? extends BoundedWindow> getWindows() {
      return windows;
    }

    public Instant getOutputTimestamp() {
      return outputTimestamp;
    }

    public K getKey() {
      return userKey;
    }

    public AccumT getAccumulator() {
      return accumulator;
    }

    @Override
    public long getWeight() {
      return keyWeight + accumulatorSize;
    }

    public void compact(
        GlobalCombineFnRunner<InputT, AccumT, ?> combineFn,
        PipelineOptions options,
        SizeEstimator sizer) {
      if (dirty) {
        accumulator = combineFn.compact(accumulator, options, NullSideInputReader.empty(), windows);
        accumulatorSize = sizer.estimateSize(accumulator);
        dirty = false;
      }
    }

    private void compactForOutput(
        GlobalCombineFnRunner<InputT, AccumT, ?> combineFn, PipelineOptions options) {
      if (dirty) {
        accumulator = combineFn.compact(accumulator, options, NullSideInputReader.empty(), windows);
        dirty = false;
      }
    }

    public void add(
        InputT value,
        GlobalCombineFnRunner<InputT, AccumT, ?> combineFn,
        PipelineOptions options,
        SizeEstimator sizer) {
      dirty = true;
      accumulator =
          combineFn.addInput(accumulator, value, options, NullSideInputReader.empty(), windows);
      accumulatorSize = sizer.estimateSize(accumulator);
    }

    @Override
    public String toString() {
      return "GroupingTableEntry{"
          + "windows="
          + windows
          + ", userKey="
          + userKey
          + ", keyWeight="
          + keyWeight
          + ", accumulatorSize="
          + accumulatorSize
          + ", accumulator="
          + accumulator
          + ", dirty="
          + dirty
          + '}';
    }
  }

  private abstract class Groups<GroupKeyT> {
    final LinkedHashMap<GroupKeyT, GroupingTableEntry<K, InputT, AccumT>> lruMap =
        new LinkedHashMap<>(16, 0.75f, true);

    abstract void put(WindowedValue<KV<K, InputT>> value);

    abstract long estimateGroupingKeyWeight(
        Object structuralKey, Collection<? extends BoundedWindow> windows);

    void clear() {
      lruMap.clear();
    }

    void addToEntry(GroupingTableEntry<K, InputT, AccumT> entry, InputT input) {
      long oldAccumulatorSize = entry.accumulatorSize;
      entry.add(input, combineFn, options, sizer);
      weight += entry.accumulatorSize - oldAccumulatorSize;
    }

    GroupingTableEntry<K, InputT, AccumT> createEntry(
        Object structuralKey,
        Collection<? extends BoundedWindow> windows,
        WindowedValue<KV<K, InputT>> value) {
      KV<K, InputT> kv = value.getValue();
      GroupingTableEntry<K, InputT, AccumT> entry =
          new GroupingTableEntry<>(
              windows,
              estimateGroupingKeyWeight(structuralKey, windows),
              structuralKey,
              value.getTimestamp(),
              kv.getKey(),
              kv.getValue(),
              combineFn,
              options,
              sizer);
      weight += entry.getWeight();
      return entry;
    }
  }

  // Coder.structuralValue returns Object and can differ in type from the user key K.
  private final class GloballyWindowedGroups extends Groups<Object>
      implements BiFunction<
          Object, GroupingTableEntry<K, InputT, AccumT>, GroupingTableEntry<K, InputT, AccumT>> {
    // Supply the current input to compute without allocating a function per put.
    private @Nullable WindowedValue<KV<K, InputT>> pendingValue;

    @Override
    void put(WindowedValue<KV<K, InputT>> value) {
      Object structuralKey = keyCoder.structuralValue(value.getValue().getKey());
      pendingValue = value;
      try {
        lruMap.compute(structuralKey, this);
      } finally {
        pendingValue = null;
      }
    }

    @Override
    long estimateGroupingKeyWeight(
        Object structuralKey, Collection<? extends BoundedWindow> windows) {
      return sizer.estimateSize(structuralKey);
    }

    @Override
    public GroupingTableEntry<K, InputT, AccumT> apply(
        Object structuralKey, @Nullable GroupingTableEntry<K, InputT, AccumT> entry) {
      if (entry == null) {
        return createEntry(structuralKey, GLOBAL_WINDOWS, pendingValue);
      }
      addToEntry(entry, pendingValue.getValue().getValue());
      return entry;
    }
  }

  private final class WindowedGroups extends Groups<WindowedGroupingTableKey> {
    // Only used for lookups on the bundle processing thread. Never insert this mutable key.
    private final WindowedGroupingTableKey lookupKey = new WindowedGroupingTableKey();
    private @Nullable Collection<? extends BoundedWindow> lastWindows;
    private int lastWindowsHash;

    @Override
    long estimateGroupingKeyWeight(
        Object structuralKey, Collection<? extends BoundedWindow> windows) {
      // Size structuralKey directly so Caches::weigh uses its O(1) fast paths instead of falling
      // back to deep reflection on WindowedGroupingTableKey.
      return sizer.estimateSize(structuralKey)
          + WindowedGroupingTableKey.SHALLOW_SIZE_BYTES
          + WindowedGroupingTableKey.PER_WINDOW_OVERHEAD_BYTES * windows.size();
    }

    @Override
    void put(WindowedValue<KV<K, InputT>> value) {
      KV<K, InputT> kv = value.getValue();
      Object structuralKey = keyCoder.structuralValue(kv.getKey());
      Collection<? extends BoundedWindow> windows = value.getWindows();
      int windowsHash;
      if (windows == lastWindows) {
        windowsHash = lastWindowsHash;
      } else {
        windowsHash = windows.hashCode();
        lastWindows = windows;
        lastWindowsHash = windowsHash;
      }
      int hash = (structuralKey != null ? structuralKey.hashCode() : 0) * 31 + windowsHash;
      GroupingTableEntry<K, InputT, AccumT> tableEntry;
      lookupKey.setForLookup(structuralKey, windows, hash);
      try {
        tableEntry = lruMap.get(lookupKey);
      } finally {
        lookupKey.clear();
      }
      if (tableEntry != null) {
        addToEntry(tableEntry, kv.getValue());
      } else {
        WindowedGroupingTableKey groupingKey =
            new WindowedGroupingTableKey(structuralKey, windows, hash);
        lruMap.put(groupingKey, createEntry(structuralKey, windows, value));
      }
    }

    @Override
    void clear() {
      super.clear();
      lastWindows = null;
    }
  }

  /**
   * Adds the key and value to this table, possibly flushing some entries to output if the table is
   * full.
   */
  @VisibleForTesting
  public void put(
      WindowedValue<KV<K, InputT>> value, FnDataReceiver<WindowedValue<KV<K, AccumT>>> receiver)
      throws Exception {
    groups.put(value);
    if (groups.lruMap.size() >= DEFAULT_MAX_GROUPING_TABLE_SIZE) {
      flush(receiver);
      lastWeightForFlush = weight;
    } else if (Caches.shouldUpdateOnSizeChange(lastWeightForFlush, weight)) {
      flushIfNeeded(receiver);
      lastWeightForFlush = weight;
    }
  }

  private void flushIfNeeded(FnDataReceiver<WindowedValue<KV<K, AccumT>>> receiver)
      throws Exception {
    // Increase the maximum only if we require it
    maxWeight.accumulateAndGet(weight, Math::max);

    // Update the cache to ensure that LRU is handled appropriately and for the cache to have an
    // opportunity to shrink the maxWeight if necessary.
    cache.put(Key.INSTANCE, this);

    // Get the updated weight now that the cache may have been shrunk and respect it
    long currentMax = maxWeight.get();

    // Only compact and output from the bundle processing thread that is inserting elements into the
    // grouping table. This ensures that we honor the guarantee that transforms for a single bundle
    // execute using the same thread.
    if (weight > currentMax) {
      // Try to compact as many the values as possible and only flush values if compaction wasn't
      // enough.
      for (GroupingTableEntry<K, InputT, AccumT> valueToCompact : groups.lruMap.values()) {
        long currentWeight = valueToCompact.getWeight();
        valueToCompact.compact(combineFn, options, sizer);
        weight += valueToCompact.getWeight() - currentWeight;
      }

      if (weight > currentMax) {
        Iterator<GroupingTableEntry<K, InputT, AccumT>> iterator =
            groups.lruMap.values().iterator();
        while (iterator.hasNext()) {
          GroupingTableEntry<K, InputT, AccumT> valueToFlush = iterator.next();
          weight -= valueToFlush.getWeight();
          iterator.remove();
          output(valueToFlush, receiver);
          if (weight <= currentMax) {
            break;
          }
        }
      }
    }
  }

  /**
   * Output the given entry. Does not actually remove it from the table or update this table's size.
   */
  private void output(
      GroupingTableEntry<K, InputT, AccumT> entry,
      FnDataReceiver<WindowedValue<KV<K, AccumT>>> receiver)
      throws Exception {
    entry.compactForOutput(combineFn, options);
    receiver.accept(
        isGloballyWindowed
            ? WindowedValues.valueInGlobalWindow(KV.of(entry.getKey(), entry.getAccumulator()))
            : WindowedValues.of(
                KV.of(entry.getKey(), entry.getAccumulator()),
                entry.getOutputTimestamp(),
                entry.getWindows(),
                // The PaneInfo will always be overwritten by the GBK.
                PaneInfo.NO_FIRING));
  }

  /** Flushes all entries in this table to output. */
  public void flush(FnDataReceiver<WindowedValue<KV<K, AccumT>>> receiver) throws Exception {
    cache.remove(Key.INSTANCE);
    for (GroupingTableEntry<K, InputT, AccumT> valueToFlush : groups.lruMap.values()) {
      output(valueToFlush, receiver);
    }
    groups.clear();
    weight = 0;
  }

  ////////////////////////////////////////////////////////////////////////////
  // Size sampling.

  /**
   * Implements size estimation by adaptively delegating to an underlying (potentially more
   * expensive) estimator for some elements and returning the average value for others.
   */
  @VisibleForTesting
  static class SamplingSizeEstimator implements SizeEstimator {

    /**
     * The degree of confidence required in our expected value predictions before we allow
     * under-sampling.
     *
     * <p>The value of 3.0 is a confidence interval of about 99.7% for a high-degree-of-freedom
     * t-distribution.
     */
    static final double CONFIDENCE_INTERVAL_SIGMA = 3;

    /**
     * The desired size of our confidence interval (relative to the measured expected value).
     *
     * <p>The value of 0.25 is plus or minus 25%.
     */
    static final double CONFIDENCE_INTERVAL_SIZE = 0.25;

    /** Default number of elements that must be measured before elements are skipped. */
    static final long DEFAULT_MIN_SAMPLED = 20;

    private final SizeEstimator underlying;
    private final double minSampleRate;
    private final double maxSampleRate;
    private final long minSampled;
    private final Random random;

    private long totalElements = 0;
    private long sampledElements = 0;
    private long sampledSum = 0;
    private double sampledSumSquares = 0;
    private long estimate;

    private long nextSample = 0;

    private SamplingSizeEstimator(
        SizeEstimator underlying, double minSampleRate, double maxSampleRate) {
      this(underlying, minSampleRate, maxSampleRate, DEFAULT_MIN_SAMPLED, new Random());
    }

    @VisibleForTesting
    SamplingSizeEstimator(
        SizeEstimator underlying,
        double minSampleRate,
        double maxSampleRate,
        long minSampled,
        Random random) {
      this.underlying = underlying;
      this.minSampleRate = minSampleRate;
      this.maxSampleRate = maxSampleRate;
      this.minSampled = minSampled;
      this.random = random;
    }

    @Override
    public long estimateSize(Object element) {
      if (sampleNow()) {
        return recordSample(underlying.estimateSize(element));
      } else {
        return estimate;
      }
    }

    private boolean sampleNow() {
      totalElements++;
      return --nextSample < 0;
    }

    private long recordSample(long value) {
      sampledElements += 1;
      sampledSum += value;
      sampledSumSquares += value * value;
      estimate = (long) Math.ceil((double) sampledSum / sampledElements);
      long target = desiredSampleSize();
      if (sampledElements < minSampled || sampledElements < target) {
        // Sample immediately.
        nextSample = 0;
      } else {
        double rate =
            cap(
                minSampleRate,
                maxSampleRate,
                Math.max(
                    1.0 / (totalElements - minSampled + 1), // slowly ramp down
                    target / (double) totalElements)); // "future" target
        // Uses the geometric distribution to return the likely distance between
        // successive independent trials of a fixed probability p. This gives the
        // same uniform distribution of branching on Math.random() < p, but with
        // one random number generation per success rather than one
        // per test, which can be a significant savings if p is small.
        nextSample =
            rate == 1.0 ? 0 : (long) Math.floor(Math.log(random.nextDouble()) / Math.log(1 - rate));
      }
      return value;
    }

    private static double cap(double min, double max, double value) {
      return Math.min(max, Math.max(min, value));
    }

    private long desiredSampleSize() {
      // We have no a-priori information on the actual distribution of data
      // sizes, so compute our desired sample as if it were normal.
      // Yes this formula is unstable for small stddev, but we only care about large stddev.
      double mean = sampledSum / (double) sampledElements;
      double sumSquareDiff =
          sampledSumSquares - (2 * mean * sampledSum) + (sampledElements * mean * mean);
      double stddev = Math.sqrt(sumSquareDiff / (sampledElements - 1));
      double sqrtDesiredSamples =
          (CONFIDENCE_INTERVAL_SIGMA * stddev) / (CONFIDENCE_INTERVAL_SIZE * mean);
      return (long) Math.ceil(sqrtDesiredSamples * sqrtDesiredSamples);
    }
  }
}
