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
package org.apache.beam.sdk.io.iceberg;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.MapCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Deduplicate;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.StateId;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A driver transform that extracts table identifiers from incoming {@link Row}s, deduplicates them
 * per window, optionally bounds the cache size up to {@code maximumCacheSize} (batch pipelines
 * only), loads their declarative metadata from the Iceberg catalog, and emits {@link KV} pairs of
 * table identifier strings to {@link SerializableTableSpec} (or {@code null} if the table does not
 * exist or fails to load). This is intended to be used in Beam pipelines that may utilize a large
 * number of workers to handle Iceberg writes, where having every worker thread query for table
 * metadata results in an excessive amount of requests and a high level of redundancy.
 *
 * <p>Can also be materialized into a broadcasted {@link PCollectionView} via {@link
 * #asView(IcebergCatalogConfig, DynamicDestinations)}. By default, the cache size is uncapped. If
 * {@code maximumCacheSize} is configured and the number of distinct tables in a window exceeds it,
 * up to {@code maximumCacheSize} tables are sampled into the broadcasted view, while remaining
 * destinations fall back to worker-local catalog loading. Note that {@code maximumCacheSize} is
 * currently supported for bounded batch pipelines only.
 *
 * <p>For unbounded streaming pipelines in {@link GlobalWindows}, {@link Deduplicate} is used to
 * deduplicate table identifiers over the configured {@code refreshInterval} (defaulting to {@link
 * #DEFAULT_REFRESH_INTERVAL}), allowing periodic refresh of table metadata when schemas evolve.
 * Missing table signals ({@code null} specs) trigger side-input view materialization without
 * caching the missing tables, ensuring downstream consumers are never blocked waiting for the side
 * input.
 */
@Internal
@AutoValue
public abstract class TableMetadataDriver
    extends PTransform<PCollection<Row>, PCollection<KV<String, @Nullable SerializableTableSpec>>> {

  public static final Duration DEFAULT_REFRESH_INTERVAL = Duration.standardMinutes(5);
  public static final int DEFAULT_POLLING_BUCKETS = 1;

  @FunctionalInterface
  public interface Clock extends Serializable {
    long currentTimeMillis();
  }

  public abstract IcebergCatalogConfig getCatalogConfig();

  public abstract DynamicDestinations getDynamicDestinations();

  abstract @Nullable String getBranch();

  public abstract @Nullable Integer getMaximumCacheSize();

  public abstract @Nullable Duration getRefreshInterval();

  /**
   * Returns the number of parallel buckets/workers used to query the Iceberg catalog, or {@code
   * null} for default.
   */
  public abstract @Nullable Integer getPollingBuckets();

  public static Builder builder() {
    return new AutoValue_TableMetadataDriver.Builder();
  }

  public abstract Builder toBuilder();

  @AutoValue.Builder
  public abstract static class Builder {
    public abstract Builder setCatalogConfig(IcebergCatalogConfig catalogConfig);

    public abstract Builder setDynamicDestinations(DynamicDestinations dynamicDestinations);

    abstract Builder setBranch(@Nullable String branch);

    public abstract Builder setMaximumCacheSize(@Nullable Integer maximumCacheSize);

    public abstract Builder setRefreshInterval(@Nullable Duration refreshInterval);

    /**
     * Sets the number of parallel buckets (worker tasks) used to query the Iceberg catalog.
     *
     * <p>Defaults to {@link #DEFAULT_POLLING_BUCKETS} (1), which serializes all catalog lookups to
     * avoid overwhelming catalog metastores (e.g. Hive Metastore, REST catalog). For pipelines
     * writing to a large number of distinct dynamic tables (e.g. hundreds of tables per window),
     * consider increasing this value (e.g. 5–10) to parallelize catalog lookups while still
     * bounding load.
     */
    public abstract Builder setPollingBuckets(@Nullable Integer pollingBuckets);

    abstract TableMetadataDriver autoBuild();

    public TableMetadataDriver build() {
      TableMetadataDriver driver = autoBuild();
      Integer maxCacheSize = driver.getMaximumCacheSize();
      if (maxCacheSize != null) {
        Preconditions.checkArgument(
            maxCacheSize > 0, "maximumCacheSize must be greater than 0, got %s", maxCacheSize);
      }
      Duration refreshInterval = driver.getRefreshInterval();
      if (refreshInterval != null) {
        Preconditions.checkArgument(
            refreshInterval.isLongerThan(Duration.ZERO),
            "refreshInterval must be positive, got %s",
            refreshInterval);
      }
      Integer pollingBuckets = driver.getPollingBuckets();
      if (pollingBuckets != null) {
        Preconditions.checkArgument(
            pollingBuckets > 0, "pollingBuckets must be greater than 0, got %s", pollingBuckets);
      }
      return driver;
    }
  }

  /**
   * Helper that applies this {@link TableMetadataDriver} and creates a {@link PCollectionView} of
   * {@link Map} of table identifier strings to {@link SerializableTableSpec}.
   */
  public PTransform<PCollection<Row>, PCollectionView<Map<String, SerializableTableSpec>>>
      asView() {
    return asView(this, null, null);
  }

  /**
   * Helper that applies {@link TableMetadataDriver} with default configuration and creates an
   * uncapped {@link PCollectionView} of {@link Map} of table identifier strings to {@link
   * SerializableTableSpec}.
   */
  public static PTransform<PCollection<Row>, PCollectionView<Map<String, SerializableTableSpec>>>
      asView(IcebergCatalogConfig catalogConfig, DynamicDestinations dynamicDestinations) {
    return builder()
        .setCatalogConfig(catalogConfig)
        .setDynamicDestinations(dynamicDestinations)
        .build()
        .asView();
  }

  @VisibleForTesting
  static PTransform<PCollection<Row>, PCollectionView<Map<String, SerializableTableSpec>>> asView(
      TableMetadataDriver driver, @Nullable Clock clock) {
    return asView(driver, null, clock);
  }

  @VisibleForTesting
  static PTransform<PCollection<Row>, PCollectionView<Map<String, SerializableTableSpec>>> asView(
      TableMetadataDriver driver, @Nullable Duration cacheTtl, @Nullable Clock clock) {
    Preconditions.checkNotNull(driver, "driver must not be null");
    return new PTransform<PCollection<Row>, PCollectionView<Map<String, SerializableTableSpec>>>() {
      @Override
      public PCollectionView<Map<String, SerializableTableSpec>> expand(PCollection<Row> input) {
        boolean isStreaming = input.isBounded() == PCollection.IsBounded.UNBOUNDED;

        Duration customInterval = driver.getRefreshInterval();
        Duration interval = customInterval != null ? customInterval : DEFAULT_REFRESH_INTERVAL;

        PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
            input.apply("GenerateTableMetadata", driver);

        if (isStreaming) {
          AccumulateTableMetadataMapDoFn accumulateDoFn =
              new AccumulateTableMetadataMapDoFn(interval, cacheTtl, clock);
          return specs
              .apply("KeyForGlobalCache", WithKeys.of((Void) null))
              .setCoder(KvCoder.of(VoidCoder.of(), specs.getCoder()))
              .apply("AccumulateCacheMap", ParDo.of(accumulateDoFn))
              .setCoder(
                  KvCoder.of(
                      VarLongCoder.of(),
                      MapCoder.of(StringUtf8Coder.of(), SerializableTableSpec.getCoder())))
              .apply(
                  "StreamingCacheWindow",
                  Window.<KV<Long, Map<String, SerializableTableSpec>>>into(new GlobalWindows())
                      .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
                      .accumulatingFiredPanes())
              .apply(
                  "CreateMetadataSingletonView",
                  Combine.globally(new LatestSnapshotCombineFn()).asSingletonView());
        }

        return specs
            .apply(
                "FilterValidSpecsForView",
                Filter.by(
                    (SerializableFunction<KV<String, @Nullable SerializableTableSpec>, Boolean>)
                        kv -> kv.getValue() != null))
            .apply("CreateTableMetadataView", View.asMap());
      }
    };
  }

  @Override
  public PCollection<KV<String, @Nullable SerializableTableSpec>> expand(PCollection<Row> input) {
    boolean isStreaming = input.isBounded() == PCollection.IsBounded.UNBOUNDED;

    Duration customInterval = getRefreshInterval();
    Duration interval =
        checkNotNull(customInterval != null ? customInterval : DEFAULT_REFRESH_INTERVAL);

    PCollection<String> tableIds =
        input
            .apply(
                "ExtractTableIds",
                ParDo.of(
                    new ExtractTableIdsDoFn(
                        getDynamicDestinations(), isStreaming ? interval : null)))
            .setCoder(StringUtf8Coder.of())
            .apply("MetadataGlobalWindow", Window.into(new GlobalWindows()));

    PCollection<String> distinctTableIds;
    if (isStreaming) {
      distinctTableIds =
          tableIds.apply(
              "DeduplicateTableIds", Deduplicate.<String>values().withDuration(interval));
    } else {
      distinctTableIds = tableIds.apply("DistinctTableIds", Distinct.create());
    }

    PCollection<String> cachedTableIds;
    Integer maxCacheSize = getMaximumCacheSize();
    if (maxCacheSize != null) {
      if (isStreaming) {
        throw new IllegalArgumentException(
            "maximumCacheSize is currently not supported for unbounded streaming pipelines.");
      }
      cachedTableIds = distinctTableIds.apply("CapCacheSize", Sample.any(maxCacheSize));
    } else {
      cachedTableIds = distinctTableIds;
    }

    @Nullable Integer configuredBuckets = getPollingBuckets();
    int pollingBuckets = configuredBuckets != null ? configuredBuckets : DEFAULT_POLLING_BUCKETS;
    PCollection<String> pollingTableIds =
        cachedTableIds.apply(
            "ReshufflePollingBuckets",
            Reshuffle.<String>viaRandomKey().withNumBuckets(pollingBuckets));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        pollingTableIds
            .apply(
                "PollTableMetadata",
                ParDo.of(new CatalogPollingDoFn(getCatalogConfig(), getBranch())))
            .setCoder(
                KvCoder.of(
                    StringUtf8Coder.of(), NullableCoder.of(SerializableTableSpec.getCoder())));

    if (isStreaming) {
      return specs.apply(
          "ApplyStreamingTrigger",
          Window.<KV<String, @Nullable SerializableTableSpec>>into(new GlobalWindows())
              .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
              .discardingFiredPanes());
    }
    return specs;
  }

  @Override
  public void populateDisplayData(DisplayData.Builder builder) {
    super.populateDisplayData(builder);
    builder.addIfNotNull(
        DisplayData.item("maximumCacheSize", getMaximumCacheSize())
            .withLabel("Maximum Cache Size"));
    builder.addIfNotNull(
        DisplayData.item("refreshInterval", getRefreshInterval())
            .withLabel("Table Metadata Refresh Interval"));
    builder.addIfNotNull(
        DisplayData.item("pollingBuckets", getPollingBuckets())
            .withLabel("Catalog Polling Buckets"));
  }

  static class ExtractTableIdsDoFn extends DoFn<Row, String> {
    private static final int DEFAULT_LOCAL_CACHE_MAX_SIZE = 10_000;

    private static volatile @Nullable Clock globalTestClock;

    private final DynamicDestinations dynamicDestinations;
    private final @Nullable Duration refreshInterval;
    private transient @Nullable Clock clock;
    private transient @Nullable LinkedHashMap<String, Long> lastEmittedCache;

    ExtractTableIdsDoFn(DynamicDestinations dynamicDestinations) {
      this(dynamicDestinations, null);
    }

    ExtractTableIdsDoFn(
        DynamicDestinations dynamicDestinations, @Nullable Duration refreshInterval) {
      this.dynamicDestinations = dynamicDestinations;
      this.refreshInterval = refreshInterval;
    }

    @VisibleForTesting
    void setClock(@Nullable Clock clock) {
      this.clock = clock;
    }

    @VisibleForTesting
    static void setGlobalTestClock(@Nullable Clock clock) {
      globalTestClock = clock;
    }

    @Setup
    public void setup() {
      initCache();
    }

    private void initCache() {
      if (lastEmittedCache == null && refreshInterval != null) {
        this.lastEmittedCache =
            new LinkedHashMap<String, Long>(16, 0.75f, true) {
              @Override
              protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
                return size() > DEFAULT_LOCAL_CACHE_MAX_SIZE;
              }
            };
      }
    }

    private long getNow() {
      if (clock != null) {
        return clock.currentTimeMillis();
      }
      Clock global = globalTestClock;
      if (global != null) {
        return global.currentTimeMillis();
      }
      return System.currentTimeMillis();
    }

    @ProcessElement
    public void processElement(
        @Element Row element,
        BoundedWindow window,
        PaneInfo paneInfo,
        @Timestamp Instant timestamp,
        OutputReceiver<String> out) {
      String tableIdentifier =
          dynamicDestinations.getTableStringIdentifier(
              ValueInSingleWindow.of(element, timestamp, window, paneInfo));
      if (tableIdentifier != null && !tableIdentifier.trim().isEmpty()) {
        Map<String, Long> cache = lastEmittedCache;
        Duration interval = refreshInterval;
        if (cache != null && interval != null) {
          long now = getNow();
          Long lastEmitted = cache.get(tableIdentifier);
          long minInterval = Math.max(1L, interval.getMillis() / 2);
          if (lastEmitted == null || (now - lastEmitted) >= minInterval) {
            cache.put(tableIdentifier, now);
            out.output(tableIdentifier);
          }
        } else {
          out.output(tableIdentifier);
        }
      }
    }
  }

  static class CatalogPollingDoFn
      extends DoFn<String, KV<String, @Nullable SerializableTableSpec>> {
    private static final Logger LOG = LoggerFactory.getLogger(CatalogPollingDoFn.class);
    private static final Counter TABLES_POLLED_COUNTER =
        Metrics.counter(TableMetadataDriver.class, "tablesPolled");
    private static final Counter TABLES_SKIPPED_MISSING_COUNTER =
        Metrics.counter(TableMetadataDriver.class, "tablesSkippedMissing");
    private static final Counter TABLES_PARSE_FAILED_COUNTER =
        Metrics.counter(TableMetadataDriver.class, "tablesParseFailed");
    private static final Counter TABLES_SPEC_CREATION_FAILED_COUNTER =
        Metrics.counter(TableMetadataDriver.class, "tablesSpecCreationFailed");

    private final IcebergCatalogConfig catalogConfig;

    private final @Nullable String branch;

    CatalogPollingDoFn(IcebergCatalogConfig catalogConfig, @Nullable String branch) {
      this.catalogConfig = catalogConfig;
      this.branch = branch;
    }

    @ProcessElement
    public void processElement(
        @Element String tableIdString,
        OutputReceiver<KV<String, @Nullable SerializableTableSpec>> out) {
      TableIdentifier tableId;
      try {
        tableId = IcebergUtils.parseTableIdentifier(tableIdString);
      } catch (IllegalArgumentException e) {
        LOG.warn(
            "Failed to parse table identifier '{}'. Emitting empty metadata signal for side-input view.",
            tableIdString,
            e);
        TABLES_PARSE_FAILED_COUNTER.inc();
        out.output(KV.of(tableIdString, null));
        return;
      }

      Table table;
      try {
        table = catalogConfig.catalog().loadTable(tableId);
      } catch (NoSuchTableException e) {
        LOG.info(
            "Table '{}' does not exist in catalog. Emitting empty metadata signal for side-input view.",
            tableIdString);
        TABLES_SKIPPED_MISSING_COUNTER.inc();
        out.output(KV.of(tableIdString, null));
        return;
      }
      if (!IcebergUtils.isMainBranch(branch)) {
        IcebergUtils.branchHead(table, branch);
      }
      SerializableTableSpec spec;
      try {
        spec = SerializableTableSpec.fromTable(tableIdString, table, catalogConfig);
      } catch (IllegalArgumentException e) {
        LOG.warn(
            "Failed to create SerializableTableSpec for table '{}'. Emitting empty metadata signal for side-input view.",
            tableIdString,
            e);
        TABLES_SPEC_CREATION_FAILED_COUNTER.inc();
        out.output(KV.of(tableIdString, null));
        return;
      }
      TABLES_POLLED_COUNTER.inc();
      out.output(KV.of(tableIdString, spec));
    }
  }

  static class AccumulateTableMetadataMapDoFn
      extends DoFn<
          KV<Void, KV<String, @Nullable SerializableTableSpec>>,
          KV<Long, Map<String, SerializableTableSpec>>> {
    private static final Logger LOG = LoggerFactory.getLogger(AccumulateTableMetadataMapDoFn.class);
    private static final Counter TABLES_EVICTED_COUNTER =
        Metrics.counter(TableMetadataDriver.class, "tablesEvictedUnused");
    static final int DEFAULT_TTL_MULTIPLIER = 3;

    @StateId("tableCache")
    private final StateSpec<MapState<String, SerializableTableSpec>> cacheStateSpec =
        StateSpecs.map(StringUtf8Coder.of(), SerializableTableSpec.getCoder());

    @StateId("lastSeen")
    private final StateSpec<MapState<String, Long>> lastSeenStateSpec =
        StateSpecs.map(StringUtf8Coder.of(), VarLongCoder.of());

    @StateId("snapshotVersion")
    private final StateSpec<ValueState<Long>> snapshotVersionStateSpec =
        StateSpecs.value(VarLongCoder.of());

    private final Duration refreshInterval;
    private final Duration cacheTtl;
    private final Clock clock;

    AccumulateTableMetadataMapDoFn(
        Duration refreshInterval, @Nullable Duration cacheTtl, @Nullable Clock clock) {
      this.refreshInterval = refreshInterval != null ? refreshInterval : DEFAULT_REFRESH_INTERVAL;
      this.cacheTtl =
          cacheTtl != null ? cacheTtl : this.refreshInterval.multipliedBy(DEFAULT_TTL_MULTIPLIER);
      this.clock = clock != null ? clock : System::currentTimeMillis;
    }

    @ProcessElement
    public void processElement(
        @Element KV<Void, KV<String, @Nullable SerializableTableSpec>> element,
        @StateId("tableCache") MapState<String, SerializableTableSpec> cacheState,
        @StateId("lastSeen") MapState<String, Long> lastSeenState,
        @StateId("snapshotVersion") ValueState<Long> snapshotVersionState,
        OutputReceiver<KV<Long, Map<String, SerializableTableSpec>>> out) {
      long now = clock.currentTimeMillis();
      KV<String, @Nullable SerializableTableSpec> kv = element.getValue();
      String tableId = kv.getKey();
      @Nullable SerializableTableSpec newSpec = kv.getValue();

      if (newSpec != null) {
        ReadableState<SerializableTableSpec> existingState = cacheState.get(tableId);
        SerializableTableSpec existingSpec = existingState != null ? existingState.read() : null;
        // Keep the cached spec only if it's newer. A poll of an unchanged table still brings the
        // storage credentials the catalog just vended, and the cached ones may be about to expire.
        if (existingSpec == null || !isNewer(existingSpec, newSpec)) {
          cacheState.put(tableId, newSpec);
        }
        lastSeenState.put(tableId, now);
      }

      // Populate a local map with the state for constant-time lookups during
      // cache entry expiration.
      Map<String, Long> lastSeenMap = new HashMap<>();
      for (Map.Entry<String, Long> entry : lastSeenState.entries().read()) {
        lastSeenMap.put(entry.getKey(), entry.getValue());
      }

      long expirationCutoff = now - cacheTtl.getMillis();
      List<String> expiredTables = new ArrayList<>();
      Map<String, SerializableTableSpec> mapSnapshot = new HashMap<>();

      for (Map.Entry<String, SerializableTableSpec> entry : cacheState.entries().read()) {
        String id = entry.getKey();
        Long lastSeen = lastSeenMap.get(id);
        if (lastSeen == null) {
          lastSeen = now;
          lastSeenState.put(id, now);
        }
        if (lastSeen < expirationCutoff) {
          expiredTables.add(id);
        } else {
          mapSnapshot.put(id, entry.getValue());
        }
      }

      for (String expired : expiredTables) {
        cacheState.remove(expired);
        lastSeenState.remove(expired);
        TABLES_EVICTED_COUNTER.inc();
        LOG.info("Evicted unused table '{}' from side-input metadata cache.", expired);
      }

      @Nullable Long currentVersion = snapshotVersionState.read();
      long nextVersion = (currentVersion != null ? currentVersion : 0L) + 1L;
      snapshotVersionState.write(nextVersion);
      out.output(KV.of(nextVersion, Collections.unmodifiableMap(mapSnapshot)));
    }
  }

  static boolean isNewer(SerializableTableSpec candidate, SerializableTableSpec current) {
    if (candidate.getLastUpdatedMillis() != current.getLastUpdatedMillis()) {
      return candidate.getLastUpdatedMillis() > current.getLastUpdatedMillis();
    }
    if (candidate.getSchemaId() != current.getSchemaId()) {
      return candidate.getSchemaId() > current.getSchemaId();
    }
    if (candidate.getSpecId() != current.getSpecId()) {
      return candidate.getSpecId() > current.getSpecId();
    }
    if (candidate.getOrderId() != current.getOrderId()) {
      return candidate.getOrderId() > current.getOrderId();
    }
    return candidate.getLocation().compareTo(current.getLocation()) > 0;
  }

  /**
   * Combines versioned cache snapshots by keeping the highest monotonically increasing version.
   *
   * <p>Because {@link AccumulateTableMetadataMapDoFn} runs on a single key and emits complete
   * snapshots with strictly increasing versions, keeping the maximum version with accumulating
   * panes ensures out-of-order delivery before the global combine cannot overwrite a newer snapshot
   * with a stale one, while still preserving table evictions and credential refreshes.
   */
  static class LatestSnapshotCombineFn
      extends Combine.CombineFn<
          KV<Long, Map<String, SerializableTableSpec>>,
          KV<Long, Map<String, SerializableTableSpec>>,
          Map<String, SerializableTableSpec>> {

    @Override
    public KV<Long, Map<String, SerializableTableSpec>> createAccumulator() {
      return KV.of(0L, Collections.emptyMap());
    }

    @Override
    public KV<Long, Map<String, SerializableTableSpec>> addInput(
        KV<Long, Map<String, SerializableTableSpec>> mutableAccumulator,
        KV<Long, Map<String, SerializableTableSpec>> input) {
      return input.getKey() > mutableAccumulator.getKey() ? input : mutableAccumulator;
    }

    @Override
    public KV<Long, Map<String, SerializableTableSpec>> mergeAccumulators(
        Iterable<KV<Long, Map<String, SerializableTableSpec>>> accumulators) {
      KV<Long, Map<String, SerializableTableSpec>> latest = createAccumulator();
      for (KV<Long, Map<String, SerializableTableSpec>> acc : accumulators) {
        if (acc.getKey() > latest.getKey()) {
          latest = acc;
        }
      }
      return latest;
    }

    @Override
    public Map<String, SerializableTableSpec> extractOutput(
        KV<Long, Map<String, SerializableTableSpec>> accumulator) {
      return accumulator.getValue();
    }

    @Override
    public Coder<KV<Long, Map<String, SerializableTableSpec>>> getAccumulatorCoder(
        CoderRegistry registry, Coder<KV<Long, Map<String, SerializableTableSpec>>> inputCoder) {
      return inputCoder;
    }

    @Override
    public Coder<Map<String, SerializableTableSpec>> getDefaultOutputCoder(
        CoderRegistry registry, Coder<KV<Long, Map<String, SerializableTableSpec>>> inputCoder) {
      return MapCoder.of(StringUtf8Coder.of(), SerializableTableSpec.getCoder());
    }
  }
}
