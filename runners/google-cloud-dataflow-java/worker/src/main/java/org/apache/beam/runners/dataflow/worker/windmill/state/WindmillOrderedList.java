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

import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.dataflow.worker.WindmillTimeUtils;
import org.apache.beam.runners.dataflow.worker.util.ThreadLocalByteStringOutputStream;
import org.apache.beam.runners.dataflow.worker.util.ThreadLocalByteStringOutputStream.StreamHandle;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.BucketSnapshotIterable;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.FetchPlan;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.TimestampBucket;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class WindmillOrderedList<T> extends SimpleWindmillState implements OrderedListState<T> {
  // The default proto values for SortedListRange correspond to the minimum and maximum
  // timestamps.
  static final long MIN_TS_MICROS = Windmill.SortedListRange.getDefaultInstance().getStart();
  static final long MAX_TS_MICROS = Windmill.SortedListRange.getDefaultInstance().getLimit();

  private static final Comparator<TimestampedValue<?>> TIMESTAMP_COMPARATOR =
      Comparator.comparing(TimestampedValue::getTimestamp);

  private final StateNamespace namespace;
  private final InternedByteString stateKey;
  private final String stateFamily;
  private final Coder<T> elemCoder;
  private final OrderedListCache<T> orderedListCache;

  // Precomputed once per cached WindmillOrderedList to avoid repeated tag string concatenation and
  // StateTag allocation on every work item.
  private final StateTag<ValueState<Map<Range<Instant>, RangeSet<Long>>>> idsAvailableTag;
  private final StateTag<ValueState<Map<Range<Instant>, RangeSet<Instant>>>> subRangeDeletionsTag;

  // Per-work-item references, cleared in cleanupAfterWorkItem() so no CachingStateTable or
  // WindmillStateReader leaks into WindmillStateCache.
  private @Nullable CachingStateTable derivedStateTable;
  private @Nullable IdTracker idTracker;
  private long effectiveMaxCachedBytes;

  // Uncommitted local mutations for the current work item, lazily allocated on first mutation and
  // nulled on persist/cleanup so idle cached WindmillOrderedLists retain zero scratch collections.
  // Pending buckets are append-only; clear/clearRange replace or remove buckets whole so active
  // BucketSnapshotIterable instances stay isolated.
  private @Nullable NavigableMap<Long, TimestampBucket<T>> pendingAdds;
  private @Nullable RangeSet<Long> pendingDeletesMicros;
  private boolean cleared = false;
  // Reflects persisted backend emptiness only (updated at construction and in persistDirectly).
  private boolean knownEmptyInBackend;

  WindmillOrderedList(
      StateNamespace namespace,
      InternedByteString encodeKey,
      StateTag<OrderedListState<T>> spec,
      String stateFamily,
      Coder<T> elemCoder,
      boolean isNewKey) {
    this.namespace = namespace;
    this.stateKey = encodeKey;
    this.stateFamily = stateFamily;
    this.elemCoder = elemCoder;
    this.orderedListCache = new OrderedListCache<>(isNewKey);
    this.idsAvailableTag = IdTracker.idsAvailableTag(spec);
    this.subRangeDeletionsTag = IdTracker.subRangeDeletionsTag(spec);
    this.knownEmptyInBackend = isNewKey;
  }

  @Override
  boolean isKnownEmptyInBackend() {
    return knownEmptyInBackend;
  }

  @Override
  void initializeForWorkItem(
      WindmillStateReader reader, Supplier<Closeable> scopedReadStateSupplier) {
    throw new UnsupportedOperationException(
        "WindmillOrderedList requires initializeForWorkItem with derivedStateTable and cache cap");
  }

  void initializeForWorkItem(
      CachingStateTable derivedStateTable,
      WindmillStateReader reader,
      Supplier<Closeable> scopedReadStateSupplier,
      long maxOrderedListCacheBytes) {
    super.initializeForWorkItem(reader, scopedReadStateSupplier);
    this.derivedStateTable = Preconditions.checkNotNull(derivedStateTable);
    this.idTracker = null;
    this.effectiveMaxCachedBytes = computeEffectiveMaxCachedBytes(maxOrderedListCacheBytes);
  }

  @Override
  void cleanupAfterWorkItem() {
    super.cleanupAfterWorkItem();
    this.derivedStateTable = null;
    this.idTracker = null;
    this.pendingAdds = null;
    this.pendingDeletesMicros = null;
    this.cleared = false;
  }

  /**
   * Lazily binds {@link IdTracker} to the current work item's derived state table only when a
   * mutation occurs. Pure read-only work items avoid two {@code InternedByteString} interner
   * lookups and two derived-state persist calls per work item.
   */
  private IdTracker getOrCreateIdTracker() {
    if (idTracker == null) {
      Preconditions.checkState(
          derivedStateTable != null, "WindmillOrderedList used outside an initialized work item");
      idTracker =
          new IdTracker(derivedStateTable, namespace, idsAvailableTag, subRangeDeletionsTag);
    }
    return idTracker;
  }

  private long computeEffectiveMaxCachedBytes(long maxOrderedListCacheBytes) {
    if (maxOrderedListCacheBytes <= 0L) {
      return 0L;
    }
    return Math.min(orderedListCache.getMaxCachedBytes(), maxOrderedListCacheBytes);
  }

  private long cacheWeight() {
    return stateKey.byteString().size() + orderedListCache.getWeight();
  }

  private boolean hasPendingAdds() {
    return pendingAdds != null && !pendingAdds.isEmpty();
  }

  private boolean hasPendingDeletes() {
    return pendingDeletesMicros != null && !pendingDeletesMicros.isEmpty();
  }

  @Override
  public Iterable<TimestampedValue<T>> read() {
    return readRange(null, null);
  }

  private static long toStartMicros(@Nullable Instant minTimestamp) {
    // Map null and <= TIMESTAMP_MIN_VALUE to Windmill's MIN_TS_MICROS so prefix scans like
    // readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, watermark) cover the full lower domain without
    // leaving an uncacheable 808 us sliver below TIMESTAMP_MIN_VALUE.
    if (minTimestamp == null || !minTimestamp.isAfter(BoundedWindow.TIMESTAMP_MIN_VALUE)) {
      return MIN_TS_MICROS;
    }
    return WindmillTimeUtils.harnessToWindmillTimestamp(minTimestamp);
  }

  private static long toLimitMicros(@Nullable Instant limitTimestamp) {
    if (limitTimestamp == null) {
      return MAX_TS_MICROS;
    }
    if (!limitTimestamp.isAfter(BoundedWindow.TIMESTAMP_MIN_VALUE)) {
      return MIN_TS_MICROS;
    }
    return WindmillTimeUtils.harnessToWindmillTimestamp(limitTimestamp);
  }

  private Iterable<TimestampedValue<T>> snapshotPendingAdds(long startMicros, long limitMicros) {
    if (!hasPendingAdds() || startMicros >= limitMicros) {
      return Collections.emptyList();
    }
    return BucketSnapshotIterable.fromMap(
        pendingAdds.subMap(startMicros, true, limitMicros, false));
  }

  @Override
  public Iterable<TimestampedValue<T>> readRange(
      @Nullable Instant minTimestamp, @Nullable Instant limitTimestamp) {
    long startMicros = toStartMicros(minTimestamp);
    long limitMicros = toLimitMicros(limitTimestamp);
    if (startMicros >= limitMicros) {
      return Collections.emptyList();
    }

    FetchPlan plan =
        orderedListCache.planFetch(
            startMicros, limitMicros, cleared, pendingDeletesMicros, effectiveMaxCachedBytes);
    Iterable<TimestampedValue<T>> pendingSnapshot = snapshotPendingAdds(startMicros, limitMicros);

    if (plan.isEmpty()) {
      orderedListCache.recordReadAccess(startMicros, limitMicros);
      if (cleared) {
        return pendingSnapshot;
      }
      Iterable<TimestampedValue<T>> cachedSnapshot =
          orderedListCache.snapshotRange(
              startMicros, limitMicros, pendingDeletesMicros, Collections.emptyList());
      return mergeNonEmpty(cachedSnapshot, Collections.emptyList(), pendingSnapshot);
    }

    // Piggy-back IdTracker ValueState reads onto the already-required GetData RPC when this work
    // item has pending mutations that will need IdTracker during persistDirectly().
    if (!cleared && (hasPendingAdds() || hasPendingDeletes())) {
      getOrCreateIdTracker().readLater();
    }

    // Snapshot any already-cached subranges OUTSIDE the ranges we are about to fetch BEFORE
    // mutating/trimming the cache.
    Iterable<TimestampedValue<T>> preCachedSnapshot =
        orderedListCache.snapshotRange(
            startMicros, limitMicros, pendingDeletesMicros, plan.fetchRanges);
    @Nullable RangeSet<Long> pendingDeletesSnapshot =
        snapshotIntersectingPendingDeletes(plan.fetchRanges);

    Future<Iterable<TimestampedValue<T>>> future = fetchFromReader(plan.fetchRanges);
    Iterable<TimestampedValue<T>> rawFetched;
    try (Closeable ignored = scopedReadState()) {
      rawFetched = future.get();
    } catch (InterruptedException | ExecutionException | IOException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException("Unable to read state", e);
    }

    // Perform cache insertion and budget trimming outside scopedReadState() so cache CPU is not
    // misattributed to windmill-read metrics.
    orderedListCache.recordFetchResult(
        plan, startMicros, limitMicros, rawFetched, effectiveMaxCachedBytes);

    Iterable<TimestampedValue<T>> filteredFetched = rawFetched;
    if (plan.frontierExtended) {
      filteredFetched = stopAtLimit(filteredFetched, limitMicros);
    }
    if (pendingDeletesSnapshot != null) {
      RangeSet<Long> deletes = pendingDeletesSnapshot;
      filteredFetched =
          Iterables.filter(
              filteredFetched,
              tv ->
                  !deletes.contains(
                      WindmillTimeUtils.harnessToWindmillTimestamp(tv.getTimestamp())));
    }

    return mergeNonEmpty(preCachedSnapshot, filteredFetched, pendingSnapshot);
  }

  private @Nullable RangeSet<Long> snapshotIntersectingPendingDeletes(
      List<Range<Long>> fetchRanges) {
    if (!hasPendingDeletes()) {
      return null;
    }
    boolean intersects = false;
    for (int i = 0; i < fetchRanges.size(); i++) {
      if (!pendingDeletesMicros.subRangeSet(fetchRanges.get(i)).isEmpty()) {
        intersects = true;
        break;
      }
    }
    return intersects ? TreeRangeSet.create(pendingDeletesMicros) : null;
  }

  private static boolean isEmptyList(Iterable<?> iterable) {
    return iterable instanceof List && ((List<?>) iterable).isEmpty();
  }

  private Iterable<TimestampedValue<T>> mergeNonEmpty(
      Iterable<TimestampedValue<T>> first,
      Iterable<TimestampedValue<T>> second,
      Iterable<TimestampedValue<T>> third) {
    boolean e1 = isEmptyList(first);
    boolean e2 = isEmptyList(second);
    boolean e3 = isEmptyList(third);
    if (e1 && e2 && e3) {
      return Collections.emptyList();
    }
    if (!e1 && e2 && e3) {
      return first;
    }
    if (e1 && !e2 && e3) {
      return second;
    }
    if (e1 && e2 && !e3) {
      return third;
    }
    if (e1) {
      return Iterables.mergeSorted(ImmutableList.of(second, third), TIMESTAMP_COMPARATOR);
    }
    if (e2) {
      return Iterables.mergeSorted(ImmutableList.of(first, third), TIMESTAMP_COMPARATOR);
    }
    if (e3) {
      return Iterables.mergeSorted(ImmutableList.of(first, second), TIMESTAMP_COMPARATOR);
    }
    return Iterables.mergeSorted(ImmutableList.of(first, second, third), TIMESTAMP_COMPARATOR);
  }

  /**
   * Stops iterating a timestamp-sorted iterable once {@code tsMicros >= limitMicros}. Used when
   * frontier read-ahead extends a fetch past the caller's upper bound so out-of-range entries are
   * never returned and {@link PagingIterable} avoids scheduling pages 3+ (page 2 may still be
   * prefetched eagerly by {@link PagingIterable#iterator()}).
   */
  private static <T> Iterable<TimestampedValue<T>> stopAtLimit(
      Iterable<TimestampedValue<T>> source, long limitMicros) {
    return () ->
        new AbstractIterator<TimestampedValue<T>>() {
          private final Iterator<TimestampedValue<T>> iter = source.iterator();

          @Override
          protected TimestampedValue<T> computeNext() {
            if (!iter.hasNext()) {
              return endOfData();
            }
            TimestampedValue<T> next = iter.next();
            if (WindmillTimeUtils.harnessToWindmillTimestamp(next.getTimestamp()) >= limitMicros) {
              return endOfData();
            }
            return next;
          }
        };
  }

  @Override
  public void clear() {
    cleared = true;
    pendingAdds = null;
    pendingDeletesMicros = null;
    getOrCreateIdTracker().clear();
  }

  @Override
  public void clearRange(Instant minTimestamp, Instant limitTimestamp) {
    Preconditions.checkNotNull(minTimestamp, "minTimestamp must not be null");
    Preconditions.checkNotNull(limitTimestamp, "limitTimestamp must not be null");
    long startMicros = toStartMicros(minTimestamp);
    long limitMicros = toLimitMicros(limitTimestamp);
    if (startMicros >= limitMicros) {
      return;
    }
    if (pendingAdds != null) {
      pendingAdds.subMap(startMicros, true, limitMicros, false).clear();
    }
    if (!cleared) {
      if (pendingDeletesMicros == null) {
        pendingDeletesMicros = TreeRangeSet.create();
      }
      pendingDeletesMicros.add(Range.closedOpen(startMicros, limitMicros));
    }
  }

  @Override
  public void add(TimestampedValue<T> value) {
    Instant timestamp = value.getTimestamp();
    Preconditions.checkArgument(
        !timestamp.isBefore(BoundedWindow.TIMESTAMP_MIN_VALUE),
        "Timestamp %s must be at least %s",
        timestamp,
        BoundedWindow.TIMESTAMP_MIN_VALUE);
    long tsMicros = WindmillTimeUtils.harnessToWindmillTimestamp(timestamp);
    Preconditions.checkArgument(
        tsMicros < MAX_TS_MICROS,
        "Timestamp %s must be strictly less than %s",
        timestamp,
        BoundedWindow.TIMESTAMP_MAX_VALUE);
    if (pendingAdds == null) {
      pendingAdds = new TreeMap<>();
    }
    TimestampBucket<T> bucket = pendingAdds.get(tsMicros);
    if (bucket == null) {
      pendingAdds.put(tsMicros, new TimestampBucket<>(value, 0L));
    } else {
      bucket.add(value, 0L);
    }
  }

  @Override
  public ReadableState<Boolean> isEmpty() {
    return new ReadableState<Boolean>() {
      @Override
      public ReadableState<Boolean> readLater() {
        if (!hasPendingAdds()
            && orderedListCache.checkIsEmpty(cleared, pendingDeletesMicros) == null) {
          WindmillOrderedList.this.readLater();
        }
        return this;
      }

      @Override
      public Boolean read() {
        if (hasPendingAdds()) {
          return false;
        }
        @Nullable Boolean cachedEmpty =
            orderedListCache.checkIsEmpty(cleared, pendingDeletesMicros);
        if (cachedEmpty != null) {
          return cachedEmpty;
        }
        return Iterables.isEmpty(WindmillOrderedList.this.read());
      }
    };
  }

  @Override
  public OrderedListState<T> readLater() {
    return readRangeLater(null, null);
  }

  @Override
  @SuppressWarnings("FutureReturnValueIgnored")
  public OrderedListState<T> readRangeLater(
      @Nullable Instant minTimestamp, @Nullable Instant limitTimestamp) {
    long startMicros = toStartMicros(minTimestamp);
    long limitMicros = toLimitMicros(limitTimestamp);
    if (startMicros >= limitMicros) {
      return this;
    }
    FetchPlan plan =
        orderedListCache.planFetch(
            startMicros, limitMicros, cleared, pendingDeletesMicros, effectiveMaxCachedBytes);
    if (!plan.isEmpty()) {
      // Piggy-back IdTracker reads onto this prefetched GetData RPC when pending mutations exist.
      if (!cleared && (hasPendingAdds() || hasPendingDeletes())) {
        getOrCreateIdTracker().readLater();
      }
      fetchFromReader(plan.fetchRanges);
    }
    return this;
  }

  @Override
  long shrinkBy(long bytesToFree) {
    if (bytesToFree <= 0L) {
      return 0L;
    }
    long before = cacheWeight();
    long keySize = stateKey.byteString().size();
    long target = Math.max(0L, before - keySize - bytesToFree);
    orderedListCache.trimToBudget(target);
    if (!orderedListCache.shouldRetainInCache()) {
      return before;
    }
    return Math.max(0L, before - cacheWeight());
  }

  @Override
  boolean shouldRetainInCache() {
    return orderedListCache.shouldRetainInCache();
  }

  private void updateStateCacheEntry(WindmillStateCache.ForKeyAndFamily cache) {
    orderedListCache.trimToBudget(effectiveMaxCachedBytes);
    if (orderedListCache.shouldRetainInCache()) {
      cache.put(namespace, stateKey, this, cacheWeight());
    } else {
      cache.remove(namespace, stateKey, knownEmptyInBackend);
    }
  }

  @Override
  void prefetchBeforePersist() {
    if (hasPendingDeletes() || hasPendingAdds()) {
      getOrCreateIdTracker().readLater();
    }
  }

  @Override
  public Windmill.WorkItemCommitRequest persistDirectly(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException {
    effectiveMaxCachedBytes =
        computeEffectiveMaxCachedBytes(cache.getMaxOrderedListCacheBytes(namespace, stateKey));

    if (!cleared && !hasPendingDeletes() && !hasPendingAdds()) {
      knownEmptyInBackend = Boolean.TRUE.equals(orderedListCache.checkIsEmpty(false, null));
      updateStateCacheEntry(cache);
      return Windmill.WorkItemCommitRequest.newBuilder().buildPartial();
    }

    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();
    Windmill.TagSortedListUpdateRequest.Builder updatesBuilder =
        commitBuilder
            .addSortedListUpdatesBuilder()
            .setStateFamily(this.stateFamily)
            .setTag(stateKey.byteString());

    if (cleared) {
      // Default range clears [MIN_TS_MICROS, MAX_TS_MICROS).
      updatesBuilder.addDeletesBuilder();
      orderedListCache.applyClear();
      cleared = false;
    }

    boolean hasDeletes = hasPendingDeletes();
    boolean hasAdds = hasPendingAdds();
    if (hasDeletes || hasAdds) {
      IdTracker tracker = getOrCreateIdTracker();
      tracker.readLater();

      if (hasDeletes) {
        for (Range<Long> range : pendingDeletesMicros.asRanges()) {
          long startMicros = range.lowerEndpoint();
          long limitMicros = range.upperEndpoint();
          updatesBuilder
              .addDeletesBuilder()
              .setRange(
                  Windmill.SortedListRange.newBuilder()
                      .setStart(startMicros)
                      .setLimit(limitMicros));
          orderedListCache.applyClearRange(startMicros, limitMicros);
          // WindmillTimeUtils.windmillToHarnessTimestamp rejects Long.MIN_VALUE (MIN_TS_MICROS);
          // map it back to BoundedWindow.TIMESTAMP_MIN_VALUE for IdTracker bucket cleanup.
          Instant startInstant =
              startMicros == MIN_TS_MICROS
                  ? BoundedWindow.TIMESTAMP_MIN_VALUE
                  : WindmillTimeUtils.windmillToHarnessTimestamp(startMicros);
          tracker.remove(
              Range.closedOpen(
                  startInstant, WindmillTimeUtils.windmillToHarnessTimestamp(limitMicros)));
        }
        pendingDeletesMicros = null;
      }

      if (hasAdds) {
        Windmill.TagSortedListInsertRequest.Builder insertBuilder =
            updatesBuilder.addInsertsBuilder();
        boolean canCacheAdds = effectiveMaxCachedBytes >= OrderedListCache.MIN_USABLE_CACHE_BYTES;
        long incrementalTrimLimit =
            canCacheAdds && effectiveMaxCachedBytes <= Long.MAX_VALUE / 2L
                ? effectiveMaxCachedBytes * 2L
                : Long.MAX_VALUE;
        // Acquire StreamHandle lazily inside the callback (after tracker.add() finishes any
        // blocking IdTracker GetData RPCs) so the thread-local buffer is never held across I/O.
        StreamHandle[] streamHandleHolder = new StreamHandle[1];
        try {
          tracker.add(
              BucketSnapshotIterable.fromMap(pendingAdds),
              (elem, id) -> {
                try {
                  if (streamHandleHolder[0] == null) {
                    streamHandleHolder[0] = ThreadLocalByteStringOutputStream.acquire();
                  }
                  ByteStringOutputStream elementStream = streamHandleHolder[0].stream();
                  elemCoder.encode(elem.getValue(), elementStream, Coder.Context.OUTER);
                  ByteString encoded = elementStream.toByteStringAndReset();
                  long sortKey = WindmillTimeUtils.harnessToWindmillTimestamp(elem.getTimestamp());
                  insertBuilder.addEntriesBuilder().setValue(encoded).setSortKey(sortKey).setId(id);
                  if (canCacheAdds) {
                    orderedListCache.applyPersistedAdd(
                        sortKey,
                        elem,
                        (long) encoded.size() + WindmillStateReader.SORT_KEY_WEIGHT_BYTES);
                    if (orderedListCache.getWeight() > incrementalTrimLimit) {
                      orderedListCache.trimToBudget(effectiveMaxCachedBytes);
                    }
                  }
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
        } finally {
          if (streamHandleHolder[0] != null) {
            streamHandleHolder[0].close();
          }
        }
        pendingAdds = null;
      }
    }

    knownEmptyInBackend =
        !hasAdds && Boolean.TRUE.equals(orderedListCache.checkIsEmpty(false, null));
    updateStateCacheEntry(cache);
    return commitBuilder.buildPartial();
  }

  private Future<Iterable<TimestampedValue<T>>> fetchFromReader(List<Range<Long>> fetchRanges) {
    if (fetchRanges.size() == 1) {
      return reader.orderedListFuture(
          fetchRanges.get(0), stateKey.byteString(), stateFamily, elemCoder);
    }
    return reader.orderedListFuture(fetchRanges, stateKey.byteString(), stateFamily, elemCoder);
  }
}
