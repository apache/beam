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
package org.apache.beam.runners.dataflow.worker.windmill.state;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.value.AutoBuilder;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheStats;
import com.google.common.collect.MapMaker;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiConsumer;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.*;
import org.apache.beam.runners.dataflow.worker.status.BaseStatusServlet;
import org.apache.beam.runners.dataflow.worker.status.StatusDataProvider;
import org.apache.beam.runners.dataflow.worker.streaming.ShardedKey;
import org.apache.beam.runners.dataflow.worker.util.SimpleByteHistogram;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.sdk.state.State;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * Process-wide cache of per-key state.
 *
 * <p>By default this is backed by a Guava {@link Cache} which is thread-safe; when {@link
 * #ENABLE_TIERED_CACHE_EXPERIMENT} is set it delegates to a key-owned, size-tiered global LRU
 * store. The entries are accessed often from multiple threads. Logical consistency of each entry
 * requires accessing each key (computation * processing key * state_family * namespace) by a single
 * thread at a time. {@link StreamingDataflowWorker} ensures that a single computation * processing
 * key is executing on one thread at a time, so this is safe.
 */
public class WindmillStateCache implements StatusDataProvider {

  /** Kill switch experiment disabling no-op write elisions across Windmill state cells. */
  public static final String DISABLE_WRITE_ELISION_EXPERIMENT =
      "disable_windmill_state_write_elision";

  /**
   * Kill switch experiment disabling per-cell cache budgets, expired empty-window eviction, and
   * per-work-item miss memoization.
   */
  public static final String DISABLE_CACHE_HYGIENE_EXPERIMENT =
      "disable_windmill_state_cache_hygiene";

  /**
   * Experiment sizing Guava cache segment count from cache capacity instead of vCPU count so
   * high-vCPU workers do not shrink {@code maxSegmentWeight}.
   */
  public static final String ENABLE_SIZED_SEGMENTS_EXPERIMENT =
      "enable_windmill_state_cache_sized_segments";

  /** Target megabytes per Guava segment when {@link #ENABLE_SIZED_SEGMENTS_EXPERIMENT} is set. */
  public static final String MB_PER_SEGMENT_EXPERIMENT = "windmill_state_cache_mb_per_segment";

  /**
   * Experiment carrying {@code is_new_key} emptiness forward across work items while a key remains
   * cached on this worker with an unchanged cache token (default off). Honored only by cache
   * backends that support tracked-key metadata (it is a no-op on the default Guava backend, where
   * sentinel entries would share the LRU with live windows).
   */
  public static final String ENABLE_TRACKED_NEW_KEYS_EXPERIMENT =
      "enable_windmill_tracked_new_keys";

  /**
   * Experiment replacing the Guava-backed {@link WindmillStateCache} with {@code
   * TieredWindmillStateCache} (key-owned hierarchy, compact small-cell groups, detached shrinkable
   * large cells, and a single global size-tiered LRU; default off).
   */
  public static final String ENABLE_TIERED_CACHE_EXPERIMENT = "enable_windmill_state_cache_tiered";

  /**
   * Threshold in bytes above which a cell is placed in the large tier when {@link
   * #ENABLE_TIERED_CACHE_EXPERIMENT} is enabled (default 4096). Non-positive or unparseable values
   * fall back to the default with a warning; positive values are clamped to a minimum of 64 bytes.
   */
  public static final String LARGE_CELL_THRESHOLD_EXPERIMENT =
      "windmill_state_cache_large_cell_bytes";

  /**
   * Share of the cache budget, in percent, below which small state is not evicted while a large
   * cell can be evicted instead, when {@link #ENABLE_TIERED_CACHE_EXPERIMENT} is enabled (default
   * 5). Zero disables this protection. Negative or unparseable values are ignored with a warning;
   * larger values are clamped to 50.
   */
  public static final String SMALL_PROTECT_PERCENT_EXPERIMENT =
      "windmill_state_cache_small_protect_pct";

  /**
   * Fixes the retention bonus, in bytes, given to small state that is read again when {@link
   * #ENABLE_TIERED_CACHE_EXPERIMENT} is enabled, instead of letting the cache choose it online.
   * Zero disables the bonus. Negative or unparseable values are ignored with a warning.
   */
  public static final String FIXED_BONUS_BYTES_EXPERIMENT =
      "windmill_state_cache_fixed_bonus_bytes";

  /**
   * Percentage of cache budget capping tracked-only keys when {@link
   * #ENABLE_TIERED_CACHE_EXPERIMENT} and {@link #ENABLE_TRACKED_NEW_KEYS_EXPERIMENT} are enabled
   * (default 10). Non-positive or unparseable values fall back to the default with a warning;
   * positive values are clamped to {@code [1, 50]}.
   */
  public static final String TRACKED_ONLY_CAP_PERCENT_EXPERIMENT =
      "windmill_state_cache_tracked_only_pct";

  public static final long DEFAULT_LARGE_CELL_THRESHOLD_BYTES = 4096L;
  public static final int DEFAULT_SMALL_PROTECT_PERCENT = 5;
  public static final int DEFAULT_TRACKED_ONLY_CAP_PERCENT = 10;

  /** Value of the fixed bonus that lets the cache choose the small-state bonus online. */
  public static final long ADAPTIVE_BONUS = -1L;

  static final long DEFAULT_MB_PER_SEGMENT = 16L;
  private static final int DEFAULT_HEAP_SAMPLE_SIZE = 256;

  // Sentinel stored in ForKeyAndFamily.localCache to remember a stateCache miss for the remainder
  // of a work item without repeating lookups against the backing cache. Never mutated or inserted
  // into stateCache.
  private static final StateCacheEntry MISSING_ENTRY = new StateCacheEntry();

  private static final int STATE_CACHE_CONCURRENCY_LEVEL = 4;
  // Convert Megabytes to bytes.
  static final long MEGABYTES = 1024 * 1024;
  // Estimate of overhead per StateId.
  static final long PER_STATE_ID_OVERHEAD = 28;
  // Initial size of hash tables per entry.
  private static final int INITIAL_HASH_MAP_CAPACITY = 4;
  // Overhead of each hash map entry.
  // https://appsintheopen.com/posts/52-the-memory-overhead-of-java-ojects
  static final int HASH_MAP_ENTRY_OVERHEAD = 32;
  // Overhead of each StateCacheEntry.  One long, plus a hash table.
  static final int PER_CACHE_ENTRY_OVERHEAD =
      8 + HASH_MAP_ENTRY_OVERHEAD * INITIAL_HASH_MAP_CAPACITY;

  // Non-null only when tieredStore is null (default Guava backend).
  private final @Nullable Cache<StateId, StateCacheEntry> stateCache;
  // Non-null only when enableTieredCache is true; otherwise uses the existing Guava stateCache.
  private final @Nullable TieredWindmillStateCache tieredStore;
  // Contains the current valid ForKey object for the Guava backend. Entries in stateCache are keyed
  // by ForKey with pointer equality so entries may be invalidated by creating a new key object,
  // rendering the previous entries inaccessible. They will be evicted through normal cache
  // operation. Null when tieredStore is non-null.
  private final @Nullable ConcurrentMap<WindmillComputationKey, ForKey> keyIndex;
  private final long workerCacheBytes; // Copy workerCacheMb and convert to bytes.
  private final long maxSegmentWeight;
  private final boolean supportMapViaMultimap;
  private final boolean enableWriteElision;
  private final boolean enableCacheHygiene;
  private final boolean enableTrackedNewKeys;
  private final long defaultMaxCachedEntryBytes;
  private final boolean enableHistogram;
  private final LongAdder cellHits = new LongAdder();
  private final LongAdder cellMisses = new LongAdder();
  private volatile long maxCachedEntryBytesOverride = -1L;

  WindmillStateCache(
      long sizeMb,
      boolean supportMapViaMultimap,
      boolean enableWriteElision,
      boolean enableCacheHygiene,
      boolean enableSizedSegments,
      long mbPerSegment,
      boolean enableTrackedNewKeys,
      boolean enableTieredCache,
      long largeCellThresholdBytes,
      int smallProtectPercent,
      long fixedBonusBytes,
      int trackedOnlyCapPercent,
      long maxCachedEntryBytes,
      boolean enableHistogram) {
    Preconditions.checkArgument(
        sizeMb >= 0L && sizeMb <= Long.MAX_VALUE / MEGABYTES,
        "sizeMb must be between 0 and %s, got %s",
        Long.MAX_VALUE / MEGABYTES,
        sizeMb);
    this.workerCacheBytes = sizeMb * MEGABYTES;
    this.defaultMaxCachedEntryBytes = maxCachedEntryBytes;
    this.enableHistogram = enableHistogram;
    this.enableWriteElision = enableWriteElision;
    this.enableCacheHygiene = enableCacheHygiene;
    this.enableTrackedNewKeys = enableTrackedNewKeys;
    int processors = Runtime.getRuntime().availableProcessors();
    int keyIndexConcurrencyLevel = Math.max(STATE_CACHE_CONCURRENCY_LEVEL, processors);
    if (enableTieredCache) {
      this.tieredStore =
          new TieredWindmillStateCache(
              workerCacheBytes,
              largeCellThresholdBytes,
              smallProtectPercent,
              fixedBonusBytes,
              trackedOnlyCapPercent,
              enableCacheHygiene,
              enableTrackedNewKeys,
              keyIndexConcurrencyLevel);
      this.maxSegmentWeight = workerCacheBytes;
      this.stateCache = null;
      this.keyIndex = null;
    } else {
      int stateCacheConcurrencyLevel;
      if (enableSizedSegments) {
        long perSeg = Math.max(1L, mbPerSegment);
        int maxProcs = Math.max(1, processors);
        stateCacheConcurrencyLevel =
            (int) Math.min(maxProcs, Math.max(1L, (sizeMb + perSeg - 1L) / perSeg));
      } else {
        stateCacheConcurrencyLevel = keyIndexConcurrencyLevel;
      }
      int segmentCount = 1;
      while (segmentCount < stateCacheConcurrencyLevel && segmentCount < (1 << 16)) {
        segmentCount <<= 1;
      }
      this.tieredStore = null;
      this.maxSegmentWeight = workerCacheBytes / segmentCount;
      this.stateCache =
          CacheBuilder.newBuilder()
              .maximumWeight(workerCacheBytes)
              .recordStats()
              .weigher(Weighers.weightedKeysAndValues())
              .concurrencyLevel(stateCacheConcurrencyLevel)
              .build();
      this.keyIndex =
          new MapMaker().weakValues().concurrencyLevel(keyIndexConcurrencyLevel).makeMap();
    }
    this.supportMapViaMultimap = supportMapViaMultimap;
  }

  @AutoBuilder(ofClass = WindmillStateCache.class)
  public interface Builder {

    Builder setSizeMb(long sizeMb);

    Builder setSupportMapViaMultimap(boolean supportMapViaMultimap);

    Builder setEnableWriteElision(boolean enableWriteElision);

    Builder setEnableCacheHygiene(boolean enableCacheHygiene);

    Builder setEnableSizedSegments(boolean enableSizedSegments);

    Builder setMbPerSegment(long mbPerSegment);

    Builder setEnableTrackedNewKeys(boolean enableTrackedNewKeys);

    /**
     * Enables the tiered global LRU backend (default {@code false}). When enabled, {@link
     * #setEnableHistogram} is ignored; when disabled, {@link #setLargeCellThresholdBytes}, {@link
     * #setSmallProtectPercent} and {@link #setFixedBonusBytes} are ignored.
     */
    Builder setEnableTieredCache(boolean enableTieredCache);

    /**
     * Sets the byte threshold above which a cell enters the large tier (clamped to {@code >= 64}).
     */
    Builder setLargeCellThresholdBytes(long largeCellThresholdBytes);

    /**
     * Sets the share of the budget, in percent, below which small state is not evicted while a
     * large cell can be evicted instead (clamped to {@code [0, 50]}).
     */
    Builder setSmallProtectPercent(int smallProtectPercent);

    /**
     * Fixes the retention bonus in bytes for small state that is read again, or {@link
     * #ADAPTIVE_BONUS} (the default) to let the cache choose it online.
     */
    Builder setFixedBonusBytes(long fixedBonusBytes);

    /** Sets the cap percentage for tracked-only keys (clamped to {@code [1, 50]}). */
    Builder setTrackedOnlyCapPercent(int trackedOnlyCapPercent);

    Builder setMaxCachedEntryBytes(long maxCachedEntryBytes);

    Builder setEnableHistogram(boolean enableHistogram);

    WindmillStateCache build();
  }

  public static Builder builder() {
    return new AutoBuilder_WindmillStateCache_Builder()
        .setSupportMapViaMultimap(false)
        .setEnableWriteElision(true)
        .setEnableCacheHygiene(true)
        .setEnableSizedSegments(false)
        .setMbPerSegment(DEFAULT_MB_PER_SEGMENT)
        .setEnableTrackedNewKeys(false)
        .setEnableTieredCache(false)
        .setLargeCellThresholdBytes(DEFAULT_LARGE_CELL_THRESHOLD_BYTES)
        .setSmallProtectPercent(DEFAULT_SMALL_PROTECT_PERCENT)
        .setFixedBonusBytes(ADAPTIVE_BONUS)
        .setTrackedOnlyCapPercent(DEFAULT_TRACKED_ONLY_CAP_PERCENT)
        .setMaxCachedEntryBytes(Long.MAX_VALUE)
        .setEnableHistogram(true);
  }

  boolean isTrackedNewKeysEnabled() {
    return enableTrackedNewKeys;
  }

  public void setMaxCachedEntryBytesOverride(long limit) {
    this.maxCachedEntryBytesOverride = limit;
  }

  private long getMaxCachedEntryBytesLimit() {
    long override = maxCachedEntryBytesOverride;
    return override >= 0 ? override : defaultMaxCachedEntryBytes;
  }

  private EntryStats calculateEntryStats() {
    EntryStats stats = new EntryStats();
    BiConsumer<StateId, StateCacheEntry> consumer =
        (stateId, stateCacheEntry) -> {
          stats.entries++;
          long idWeight = stateId.getWeight();
          stats.idWeight += idWeight;
          long entryWeight = stateCacheEntry.getWeight();
          stats.entryWeight += entryWeight;
          stats.entryValues += stateCacheEntry.values.size();
          stats.maxEntryValues = Math.max(stats.maxEntryValues, stateCacheEntry.values.size());
          if (enableHistogram) {
            stats.addKeyWeight(idWeight);
            stats.addEntryWeight(entryWeight);
            stateCacheEntry.values.forEach(
                (encodedAddress, weightedValue) -> {
                  stats.addValueWeight(weightedValue.weight);
                });
          }
        };
    checkStateNotNull(stateCache).asMap().forEach(consumer);
    return stats;
  }

  public long getWeight() {
    TieredWindmillStateCache tiered = this.tieredStore;
    if (tiered != null) {
      return tiered.getWeight();
    }
    EntryStats w = calculateEntryStats();
    return w.idWeight + w.entryWeight;
  }

  public long getMaxWeight() {
    return workerCacheBytes;
  }

  long getMaxSegmentWeight() {
    return maxSegmentWeight;
  }

  CacheHeapSampler.Sample sampleHeapToWeight(int maxSamples) {
    TieredWindmillStateCache tiered = this.tieredStore;
    if (tiered != null) {
      return tiered.sampleHeapToWeight(maxSamples);
    }
    return CacheHeapSampler.sample(checkStateNotNull(stateCache).asMap(), maxSamples);
  }

  public CacheStats getCacheStats() {
    TieredWindmillStateCache tiered = this.tieredStore;
    if (tiered != null) {
      return tiered.getStats();
    }
    return checkStateNotNull(stateCache).stats();
  }

  @VisibleForTesting
  @Nullable TieredWindmillStateCache getTieredStoreForTesting() {
    return tieredStore;
  }

  public long getCellHits() {
    return cellHits.sum();
  }

  public long getCellMisses() {
    return cellMisses.sum();
  }

  public double getCellHitRatio() {
    long hits = cellHits.sum();
    long total = hits + cellMisses.sum();
    return total == 0L ? 1.0 : (double) hits / total;
  }

  /** Returns a per-computation view of the state cache. */
  public ForComputation forComputation(String computation) {
    return new ForComputation(computation);
  }

  /** Appends the opening table header, backend name, and hit-ratio rows to {@code /cachez}. */
  static void appendSummaryHeaderHtml(
      PrintWriter response, String backend, double hitRate, long cellHits, long cellMisses) {
    response.println("Cache Stats: <br><table>");
    response.println("<tr><th>Backend</th><td>" + backend + "</td></tr>");
    response.println("<tr><th>Hit Ratio</th><td>" + hitRate + "</td></tr>");
    long totalCellLookups = cellHits + cellMisses;
    response.println(
        "<tr><th>Cell Hit Ratio</th><td>"
            + (totalCellLookups == 0L ? 1.0 : (double) cellHits / totalCellLookups)
            + " ("
            + cellHits
            + " / "
            + totalCellLookups
            + ")</td></tr>");
  }

  /** Appends the trailing weight, heap-sample, key-count, and limit rows to {@code /cachez}. */
  static void appendSummaryFooterHtml(
      PrintWriter response,
      long maxWeightBytes,
      long keyCount,
      long maxCachedEntryBytes,
      CacheHeapSampler.Sample heapSample) {
    response.println("<tr><th>Max Weight</th><td>" + maxWeightBytes / MEGABYTES + "MB</td></tr>");
    response.println(
        "<tr><th>Sampled Heap / Weight Ratio</th><td>" + heapSample.formatSummary() + "</td></tr>");
    response.println("<tr><th>Keys</th><td>" + keyCount + "</td></tr>");
    response.println(
        "<tr><th>Entry Size Limit</th><td>" + maxCachedEntryBytes + " bytes</td></tr>");
  }

  static boolean shouldEvictEmptyWindow(
      Object namespaceKey,
      boolean allEmpty,
      boolean trackedComplete,
      boolean forcedNonEmpty,
      @Nullable Instant expiredWindowCutoff) {
    if (!allEmpty
        || !(namespaceKey instanceof BoundedWindow)
        || namespaceKey instanceof GlobalWindow) {
      return false;
    }
    if (trackedComplete && !forcedNonEmpty) {
      return true;
    }
    return expiredWindowCutoff != null
        && expiredWindowCutoff.isAfter(((BoundedWindow) namespaceKey).maxTimestamp());
  }

  /** Print summary statistics of the cache to the given {@link PrintWriter}. */
  @Override
  public void appendSummaryHtml(PrintWriter response) {
    TieredWindmillStateCache tiered = this.tieredStore;
    if (tiered != null) {
      tiered.appendSummaryHtml(
          response,
          cellHits.sum(),
          cellMisses.sum(),
          getMaxCachedEntryBytesLimit(),
          tiered.sampleHeapToWeight(DEFAULT_HEAP_SAMPLE_SIZE));
      return;
    }
    Cache<StateId, StateCacheEntry> guavaCache = checkStateNotNull(stateCache);
    CacheStats cacheStats = guavaCache.stats();
    EntryStats entryStats = calculateEntryStats();

    appendSummaryHeaderHtml(
        response, "Guava", cacheStats.hitRate(), cellHits.sum(), cellMisses.sum());
    response.println("<tr><th>Evictions</th><td>" + cacheStats.evictionCount() + "</td></tr>");
    response.println(
        "<tr><th>Entries</th><td>"
            + entryStats.entries
            + " ("
            + guavaCache.size()
            + " inc. weak)</td></tr>");
    response.println("<tr><th>Entry Values</th><td>" + entryStats.entryValues + "</td></tr>");
    response.println(
        "<tr><th>Max Entry Values</th><td>" + entryStats.maxEntryValues + "</td></tr>");
    response.println(
        "<tr><th>Id Weight</th><td>" + entryStats.idWeight / MEGABYTES + "MB</td></tr>");
    response.println(
        "<tr><th>Entry Weight</th><td>" + entryStats.entryWeight / MEGABYTES + "MB</td></tr>");
    response.println(
        "<tr><th>Max Segment Weight</th><td>" + maxSegmentWeight / MEGABYTES + "MB</td></tr>");
    appendSummaryFooterHtml(
        response,
        getMaxWeight(),
        checkStateNotNull(keyIndex).size(),
        getMaxCachedEntryBytesLimit(),
        sampleHeapToWeight(DEFAULT_HEAP_SAMPLE_SIZE));
    if (enableHistogram) {
      response.println(
          "<tr><th>Entry Weight Dist</th><td>"
              + entryStats.entryWeightHistogram.format()
              + "</td></tr>");
      response.println(
          "<tr><th>Value Weight Dist</th><td>"
              + entryStats.valueWeightHistogram.format()
              + "</td></tr>");
      response.println(
          "<tr><th>Key Weight Dist</th><td>"
              + entryStats.keyWeightHistogram.format()
              + "</td></tr>");
    }

    response.println("</table><br>");
  }

  public BaseStatusServlet statusServlet() {
    return new BaseStatusServlet("/cachez") {
      @Override
      protected void doGet(HttpServletRequest request, HttpServletResponse response)
          throws IOException {
        PrintWriter writer = response.getWriter();
        writer.println("<h1>Cache Information</h1>");
        appendSummaryHtml(writer);
      }
    };
  }

  private static class EntryStats {

    long entries;
    long idWeight;
    long entryWeight;
    long entryValues;
    long maxEntryValues;
    SimpleByteHistogram entryWeightHistogram = new SimpleByteHistogram();
    SimpleByteHistogram valueWeightHistogram = new SimpleByteHistogram();
    SimpleByteHistogram keyWeightHistogram = new SimpleByteHistogram();

    void addEntryWeight(long weight) {
      entryWeightHistogram.add(weight);
    }

    void addValueWeight(long weight) {
      valueWeightHistogram.add(weight);
    }

    void addKeyWeight(long weight) {
      keyWeightHistogram.add(weight);
    }
  }

  /**
   * Struct identifying a cache entry that contains all data for a ForKey instance and namespace.
   */
  static class StateId implements Weighted {

    private final ForKey forKey;
    private final String stateFamily;
    private final Object namespaceKey;
    private final int hashCode;

    public StateId(ForKey forKey, String stateFamily, StateNamespace namespace) {
      this.forKey = forKey;
      this.stateFamily = stateFamily;
      this.namespaceKey = namespace.getCacheKey();
      this.hashCode = Objects.hash(forKey, stateFamily, namespaceKey);
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof StateId)) {
        return false;
      }
      StateId otherId = (StateId) other;
      return hashCode == otherId.hashCode
          && forKey == otherId.forKey
          && stateFamily.equals(otherId.stateFamily)
          && namespaceKey.equals(otherId.namespaceKey);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }

    int keyByteSize() {
      return forKey.computationKey.key().size();
    }

    String stateFamily() {
      return stateFamily;
    }

    Object namespaceKey() {
      return namespaceKey;
    }

    @Override
    public long getWeight() {
      return forKey.computationKey.key().size() + stateFamily.length() + PER_STATE_ID_OVERHEAD;
    }
  }

  /** Entry in the state cache that stores a map of values. */
  static class StateCacheEntry implements Weighted {

    private final HashMap<InternedByteString, WeightedValue<? extends State>> values;
    private long weight;

    public StateCacheEntry() {
      this.values = new HashMap<>(INITIAL_HASH_MAP_CAPACITY);
      this.weight = 0;
    }

    public @Nullable State get(InternedByteString encodedAddress) {
      WeightedValue<? extends State> weightedValue = values.get(encodedAddress);
      if (weightedValue == null) return null;
      return weightedValue.value;
    }

    public <T extends State> boolean put(InternedByteString encodedAddress, T value, long weight) {
      WeightedValue<? extends State> existing = values.get(encodedAddress);
      if (existing != null && existing.value == value && existing.weight == weight) {
        return false;
      }
      values.compute(
          encodedAddress,
          (t, v) -> {
            @SuppressWarnings("unchecked")
            WeightedValue<T> weightedValue = (WeightedValue<T>) v;
            if (weightedValue == null) {
              weightedValue = new WeightedValue<>();
              this.weight += HASH_MAP_ENTRY_OVERHEAD;
            } else {
              this.weight -= weightedValue.weight;
            }
            this.weight += weight;
            weightedValue.value = value;
            weightedValue.weight = weight;
            return weightedValue;
          });
      return true;
    }

    public boolean remove(InternedByteString encodedAddress) {
      WeightedValue<? extends State> removed = values.remove(encodedAddress);
      if (removed == null) {
        return false;
      }
      this.weight -= (removed.weight + HASH_MAP_ENTRY_OVERHEAD);
      return true;
    }

    public long getWeightWithout(InternedByteString encodedAddress) {
      WeightedValue<? extends State> existing = values.get(encodedAddress);
      if (existing == null) {
        return this.weight;
      }
      return Math.max(0L, this.weight - existing.weight - HASH_MAP_ENTRY_OVERHEAD);
    }

    public boolean isEmpty() {
      return values.isEmpty();
    }

    boolean forEachCellForSizing(CacheHeapSampler.CellVisitor visitor) {
      try {
        for (WeightedValue<? extends State> wv : values.values()) {
          if (wv != null && !visitor.visit(wv.value, wv.weight)) {
            return false;
          }
        }
        return true;
      } catch (ConcurrentModificationException e) {
        return false;
      }
    }

    @Override
    public long getWeight() {
      return weight + PER_CACHE_ENTRY_OVERHEAD;
    }

    private static class WeightedValue<T extends State> {

      private long weight;
      private @Nullable T value;

      private Optional<T> value() {
        return Optional.ofNullable(this.value);
      }
    }
  }

  /** Per-computation view of the state cache. */
  public class ForComputation {

    private final String computation;

    private ForComputation(String computation) {
      this.computation = computation;
    }

    /** Returns the computation associated to this class. */
    public String getComputation() {
      return this.computation;
    }

    /** Invalidate all cache entries for this computation and {@code processingKey}. */
    public void invalidate(ByteString processingKey, long shardingKey) {
      WindmillComputationKey key =
          WindmillComputationKey.create(computation, processingKey, shardingKey);
      TieredWindmillStateCache tiered = tieredStore;
      if (tiered != null) {
        tiered.invalidate(key);
        return;
      }
      // By removing the ForKey object, all state for the key is orphaned in the cache and will
      // be removed by normal cache cleanup.
      checkStateNotNull(keyIndex).remove(key);
    }

    public final void invalidate(ShardedKey shardedKey) {
      invalidate(shardedKey.key(), shardedKey.shardingKey());
    }

    /**
     * Returns a per-computation, per-key view of the state cache. Access to the cached data for
     * this key is not thread-safe. Callers should ensure that there is only a single ForKey object
     * in use at a time and that access to it is synchronized or single-threaded.
     */
    public ForKey forKey(WindmillComputationKey computationKey, long cacheToken, long workToken) {
      return forKey(computationKey, cacheToken, workToken, false);
    }

    public ForKey forKey(
        WindmillComputationKey computationKey, long cacheToken, long workToken, boolean isNewKey) {
      TieredWindmillStateCache tiered = tieredStore;
      if (tiered != null) {
        TieredWindmillStateCache.KeyEntry entry =
            tiered.forKey(computationKey, cacheToken, workToken, isNewKey);
        return new ForKey(computationKey, cacheToken, workToken, entry);
      }
      ConcurrentMap<WindmillComputationKey, ForKey> index = checkStateNotNull(keyIndex);
      ForKey forKey = index.get(computationKey);
      if (isNewKey || forKey == null || !forKey.updateTokens(cacheToken, workToken)) {
        forKey = new ForKey(computationKey, cacheToken, workToken, null);
        // We prefer this implementation to using compute because that is implemented similarly for
        // ConcurrentHashMap with the downside of it performing inserts for unchanged existing
        // values as well.
        index.put(computationKey, forKey);
      }
      return forKey;
    }
  }

  /** Per-computation, per-key view of the state cache. */
  // Note that we utilize the default equality and hashCode for this class based upon the instance
  // (instead of the fields) to optimize cache invalidation.
  public class ForKey {

    private final WindmillComputationKey computationKey;
    // Cache token must be consistent for the key for the cache to be valid.
    private final long cacheToken;

    // The work token for processing must be greater than the last work token.  As work items are
    // increasing for a key, a less-than or equal to work token indicates that the current token is
    // for stale processing.
    private long workToken;
    // Updated by ForKeyAndFamily if openFamily replaces an LRU-evicted entry so sibling families in
    // the same work item share the replacement.
    private TieredWindmillStateCache.@Nullable KeyEntry tieredKeyEntry;

    private ForKey(
        WindmillComputationKey computationKey,
        long cacheToken,
        long workToken,
        TieredWindmillStateCache.@Nullable KeyEntry tieredKeyEntry) {
      this.computationKey = computationKey;
      this.cacheToken = cacheToken;
      this.workToken = workToken;
      this.tieredKeyEntry = tieredKeyEntry;
    }

    /**
     * Returns a per-computation, per-key, per-family view of the state cache. Access to the cached
     * data for this key is not thread-safe. Callers should ensure that there is only a single
     * ForKeyAndFamily object in use at a time for a given computation, key, family tuple and that
     * access to it is synchronized or single-threaded.
     */
    public ForKeyAndFamily forFamily(String stateFamily) {
      return forFamily(stateFamily, null);
    }

    /**
     * Returns a per-key, per-family cache view. When {@code expiredWindowCutoff} is non-null, a
     * non-global {@link BoundedWindow} entry whose cached cells are all known empty in the backend
     * is evicted on {@link ForKeyAndFamily#persist()} once {@code
     * expiredWindowCutoff.isAfter(window.maxTimestamp())}. Callers must already subtract {@code
     * allowedLateness} and pass {@code null} for merging window strategies (where an older window
     * can remain a live merged window's state-address window).
     */
    public ForKeyAndFamily forFamily(String stateFamily, @Nullable Instant expiredWindowCutoff) {
      return new ForKeyAndFamily(this, stateFamily, expiredWindowCutoff);
    }

    private boolean updateTokens(long cacheToken, long workToken) {
      if (this.cacheToken != cacheToken || workToken <= this.workToken) {
        return false;
      }
      this.workToken = workToken;
      return true;
    }
  }

  /**
   * Per-computation, per-key, per-family view of the state cache. Modifications are cached locally
   * and must be flushed to the cache by calling {@link #persist}. This class is not thread-safe.
   * When the tiered backend is enabled, creating an instance pins the key against LRU eviction
   * until {@link #persist} is called, {@link #put} rejects negative weights with {@link
   * IllegalArgumentException}, and each instance is single-use: calling {@link #get} or {@link
   * #put} after {@link #persist} throws {@link IllegalStateException}.
   */
  public class ForKeyAndFamily {

    final ForKey forKey;
    final String stateFamily;
    private final @Nullable Instant expiredWindowCutoff;
    private final @Nullable HashMap<StateId, StateCacheEntry> localCache;
    private @Nullable Set<StateId> dirtyEntries;
    private final TieredWindmillStateCache.@Nullable FamilySession tieredSession;

    private ForKeyAndFamily(
        ForKey forKey, String stateFamily, @Nullable Instant expiredWindowCutoff) {
      this.forKey = forKey;
      this.stateFamily = stateFamily;
      this.expiredWindowCutoff = expiredWindowCutoff;
      TieredWindmillStateCache tiered = tieredStore;
      if (tiered != null) {
        TieredWindmillStateCache.FamilySession session =
            tiered.openFamily(
                checkStateNotNull(forKey.tieredKeyEntry), stateFamily, expiredWindowCutoff);
        if (session.attached) {
          forKey.tieredKeyEntry = session.keyEntry;
        }
        this.tieredSession = session;
        this.localCache = null;
      } else {
        this.tieredSession = null;
        this.localCache = new HashMap<>();
      }
    }

    public String getStateFamily() {
      return stateFamily;
    }

    public boolean supportMapStateViaMultimapState() {
      return supportMapViaMultimap;
    }

    boolean isWriteElisionEnabled() {
      return enableWriteElision;
    }

    boolean isCacheHygieneEnabled() {
      return enableCacheHygiene;
    }

    long getMaxCachedEntryBytesLimit() {
      return WindmillStateCache.this.getMaxCachedEntryBytesLimit();
    }

    /**
     * Computes an effective payload byte cap for a single cached state cell, bounded by both the
     * cache's per-segment weight ceiling (avoiding segment-wide eviction storms on high-vCPU
     * workers) and the remaining headroom inside {@link StateCacheEntry} under {@code
     * maxCachedEntryBytesLimit} (so sibling states in the same namespace do not trigger whole-entry
     * invalidation). Excludes {@code encodedAddress.byteString().size()}.
     */
    long getMaxCellCacheBytes(StateNamespace namespace, InternedByteString encodedAddress) {
      long limit = WindmillStateCache.this.getMaxCachedEntryBytesLimit();
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      if (session != null) {
        return session.getMaxCellCacheBytes(encodedAddress, limit);
      }
      long segmentCap = WindmillStateCache.this.maxSegmentWeight / 4L;
      if (limit <= 0L || segmentCap <= 0L) {
        return 0L;
      }
      // Callers have already looked up this namespace via get(), so localCache already holds the
      // namespace's StateCacheEntry (or MISSING_ENTRY) — avoiding a duplicate backing-cache miss.
      StateId id = new StateId(forKey, stateFamily, namespace);
      HashMap<StateId, StateCacheEntry> local = localCache;
      @Nullable StateCacheEntry entry = local == null ? null : local.get(id);
      long siblingWeight =
          (entry != null && entry != MISSING_ENTRY) ? entry.getWeightWithout(encodedAddress) : 0L;
      long fixedOverhead =
          PER_CACHE_ENTRY_OVERHEAD
              + HASH_MAP_ENTRY_OVERHEAD
              + (long) encodedAddress.byteString().size();
      long effectiveLimit =
          Math.min(limit, WindmillStateCache.this.maxSegmentWeight - id.getWeight());
      long remaining = effectiveLimit - siblingWeight - fixedOverhead;
      if (remaining <= 0L) {
        return 0L;
      }
      // Leave half of remaining budget for sibling states (e.g. IdTracker ValueStates or a second
      // large cell in the same namespace) that may persist in the same work item.
      long entryCap = remaining / 2L;
      return Math.min(segmentCap, entryCap);
    }

    long getMaxOrderedListCacheBytes(StateNamespace namespace, InternedByteString encodedAddress) {
      return getMaxCellCacheBytes(namespace, encodedAddress);
    }

    private void markDirty(StateId id) {
      if (dirtyEntries == null) {
        dirtyEntries = new HashSet<>(4);
      }
      dirtyEntries.add(id);
    }

    boolean isTrackedKey() {
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      return session != null && session.isTrackedKey();
    }

    /**
     * Returns {@code true} if an uncached cell in {@code namespace} is guaranteed empty in Windmill
     * because this key arrived with {@code is_new_key} and has remained tracked without losing
     * completeness for {@code namespace}. Delegates to {@link TieredWindmillStateCache} when
     * enabled; always returns {@code false} on the default Guava backend.
     */
    boolean isMissingCellKnownEmpty(StateNamespace namespace) {
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      return session != null && session.isMissingCellKnownEmpty(namespace);
    }

    private @Nullable StateCacheEntry lookupEntry(StateId id) {
      HashMap<StateId, StateCacheEntry> local = checkStateNotNull(localCache);
      @Nullable StateCacheEntry entry = local.get(id);
      if (entry == null) {
        entry = checkStateNotNull(stateCache).getIfPresent(id);
        if (entry == null) {
          if (enableCacheHygiene) {
            local.put(id, MISSING_ENTRY);
          }
          return null;
        }
        local.put(id, entry);
        return entry;
      }
      return entry == MISSING_ENTRY ? null : entry;
    }

    public @Nullable State get(StateNamespace namespace, InternedByteString encodedAddress) {
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      @Nullable State value;
      if (session != null) {
        value = session.get(namespace, encodedAddress);
      } else {
        @Nullable StateCacheEntry stateCacheEntry =
            lookupEntry(new StateId(forKey, stateFamily, namespace));
        value = stateCacheEntry == null ? null : stateCacheEntry.get(encodedAddress);
      }
      if (value != null) {
        cellHits.increment();
      } else {
        cellMisses.increment();
      }
      return value;
    }

    public <T extends State> void put(
        StateNamespace namespace, InternedByteString encodedAddress, T value, long weight) {
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      if (session != null) {
        session.put(namespace, encodedAddress, value, weight);
        return;
      }
      HashMap<StateId, StateCacheEntry> local = checkStateNotNull(localCache);
      Cache<StateId, StateCacheEntry> guavaCache = checkStateNotNull(stateCache);
      StateId id = new StateId(forKey, stateFamily, namespace);
      @Nullable StateCacheEntry entry = local.get(id);
      boolean created = false;
      if (entry == null) {
        entry = guavaCache.getIfPresent(id);
        if (entry == null) {
          entry = new StateCacheEntry();
          created = true;
        }
        boolean hadValue = local.putIfAbsent(id, entry) != null;
        Preconditions.checkState(!hadValue);
      } else if (entry == MISSING_ENTRY) {
        entry = new StateCacheEntry();
        created = true;
        local.put(id, entry);
      }
      boolean changed = entry.put(encodedAddress, value, weight);
      if (created || changed) {
        markDirty(id);
      }
    }

    /**
     * Removes a previously cached state cell from this namespace's {@link StateCacheEntry} so its
     * weight is immediately reclaimed on {@link #persist()}. Conservatively assumes the cell may
     * still be non-empty in Windmill.
     */
    void remove(StateNamespace namespace, InternedByteString encodedAddress) {
      remove(namespace, encodedAddress, false);
    }

    /**
     * Removes a previously cached state cell from this namespace's {@link StateCacheEntry}.
     * Backends supporting tracked-key emptiness use {@code isKnownEmptyInBackend == false} to
     * downgrade the namespace's completeness even when the cell was never cached; ignored by the
     * default Guava backend.
     */
    void remove(
        StateNamespace namespace,
        InternedByteString encodedAddress,
        boolean isKnownEmptyInBackend) {
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      if (session != null) {
        session.remove(namespace, encodedAddress, isKnownEmptyInBackend);
        return;
      }
      StateId id = new StateId(forKey, stateFamily, namespace);
      @Nullable StateCacheEntry entry = lookupEntry(id);
      if (entry == null) {
        return;
      }
      if (entry.remove(encodedAddress)) {
        markDirty(id);
      }
    }

    private boolean shouldEvictEmptyWindowEntry(StateId id, StateCacheEntry entry) {
      if (!shouldEvictEmptyWindow(id.namespaceKey, true, false, false, expiredWindowCutoff)
          || entry.values.isEmpty()) {
        return false;
      }
      for (StateCacheEntry.WeightedValue<? extends State> wv : entry.values.values()) {
        if (!(wv.value instanceof WindmillState)
            || !((WindmillState) wv.value).isKnownEmptyInBackend()) {
          return false;
        }
      }
      return true;
    }

    /** Discards staged mutations and releases any key pin held by this view (no-op on Guava). */
    void abort() {
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      if (session != null) {
        session.abort();
      }
    }

    public void persist() {
      long limit = WindmillStateCache.this.getMaxCachedEntryBytesLimit();
      TieredWindmillStateCache.@Nullable FamilySession session = this.tieredSession;
      if (session != null) {
        session.persist(limit);
        return;
      }
      Cache<StateId, StateCacheEntry> guavaCache = checkStateNotNull(stateCache);
      checkStateNotNull(localCache)
          .forEach(
              (id, entry) -> {
                if (entry == MISSING_ENTRY) {
                  return;
                }
                boolean isDirty = dirtyEntries != null && dirtyEntries.contains(id);
                if (entry.isEmpty()) {
                  if (isDirty) {
                    guavaCache.invalidate(id);
                  }
                } else if (entry.getWeight() > limit) {
                  guavaCache.invalidate(id);
                } else if (enableCacheHygiene && shouldEvictEmptyWindowEntry(id, entry)) {
                  guavaCache.invalidate(id);
                } else if (isDirty) {
                  guavaCache.put(id, entry);
                }
              });
    }
  }
}
