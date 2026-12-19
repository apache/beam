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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.Iterables;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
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
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.BucketSnapshot;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.BucketSnapshotIterable;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.FetchPlan;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.TimestampBucket;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.Weighted;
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
  private final StateTag<OrderedListState<T>> spec;
  private final String stateFamily;
  private final Coder<T> elemCoder;
  private final OrderedListCache<T> orderedListCache;

  // Per-work-item references, cleared in cleanupAfterWorkItem() so no CachingStateTable or
  // WindmillStateReader leaks into WindmillStateCache.
  private @Nullable IdTracker idTracker;
  private long effectiveMaxCachedBytes;

  // Uncommitted local mutations for the current work item.
  // Pending buckets are append-only; clear/clearRange replace or remove buckets whole so active
  // BucketSnapshot iterables stay isolated.
  private NavigableMap<Long, TimestampBucket<T>> pendingAdds = new TreeMap<>();
  private RangeSet<Long> pendingDeletesMicros = TreeRangeSet.create();
  private RangeSet<Instant> pendingDeletesInstants = TreeRangeSet.create();
  private boolean cleared = false;

  WindmillOrderedList(
      StateNamespace namespace,
      InternedByteString encodeKey,
      StateTag<OrderedListState<T>> spec,
      String stateFamily,
      Coder<T> elemCoder,
      boolean isNewKey,
      long maxCachedEntryBytesLimit) {
    this(
        namespace,
        encodeKey,
        spec,
        stateFamily,
        elemCoder,
        new OrderedListCache<>(isNewKey),
        maxCachedEntryBytesLimit);
  }

  @VisibleForTesting
  WindmillOrderedList(
      StateNamespace namespace,
      InternedByteString encodeKey,
      StateTag<OrderedListState<T>> spec,
      String stateFamily,
      Coder<T> elemCoder,
      OrderedListCache<T> orderedListCache,
      long maxCachedEntryBytesLimit) {
    this.namespace = namespace;
    this.stateKey = encodeKey;
    this.spec = spec;
    this.stateFamily = stateFamily;
    this.elemCoder = elemCoder;
    this.orderedListCache = orderedListCache;
    this.effectiveMaxCachedBytes = computeEffectiveMaxCachedBytes(maxCachedEntryBytesLimit);
  }

  void initializeForWorkItem(
      CachingStateTable derivedStateTable,
      WindmillStateReader reader,
      Supplier<Closeable> scopedReadStateSupplier,
      long maxCachedEntryBytesLimit) {
    super.initializeForWorkItem(reader, scopedReadStateSupplier);
    this.idTracker = new IdTracker(derivedStateTable, namespace, spec);
    this.effectiveMaxCachedBytes = computeEffectiveMaxCachedBytes(maxCachedEntryBytesLimit);
  }

  @Override
  void cleanupAfterWorkItem() {
    super.cleanupAfterWorkItem();
    this.idTracker = null;
  }

  @VisibleForTesting
  OrderedListCache<T> getCacheForTesting() {
    return orderedListCache;
  }

  private long computeEffectiveMaxCachedBytes(long maxCachedEntryBytesLimit) {
    if (maxCachedEntryBytesLimit <= 0) {
      return 0L;
    }
    if (maxCachedEntryBytesLimit == Long.MAX_VALUE) {
      return orderedListCache.getMaxCachedBytes();
    }
    // Keep the ordered list within half the StateCacheEntry ceiling so sibling state cells
    // (including IdTracker ValueStates) in the same namespace do not trigger whole-entry eviction.
    return Math.min(orderedListCache.getMaxCachedBytes(), maxCachedEntryBytesLimit / 2L);
  }

  private long cacheWeight() {
    return stateKey.byteString().size() + orderedListCache.getWeight();
  }

  @Override
  public Iterable<TimestampedValue<T>> read() {
    return readRange(null, null);
  }

  private static long toStartMicros(@Nullable Instant minTimestamp) {
    return minTimestamp != null
        ? WindmillTimeUtils.harnessToWindmillTimestamp(minTimestamp)
        : MIN_TS_MICROS;
  }

  private static long toLimitMicros(@Nullable Instant limitTimestamp) {
    return limitTimestamp != null
        ? WindmillTimeUtils.harnessToWindmillTimestamp(limitTimestamp)
        : MAX_TS_MICROS;
  }

  private Iterable<TimestampedValue<T>> snapshotPendingAdds(long startMicros, long limitMicros) {
    if (pendingAdds.isEmpty() || startMicros >= limitMicros) {
      return Collections.emptyList();
    }
    NavigableMap<Long, TimestampBucket<T>> sub =
        pendingAdds.subMap(startMicros, true, limitMicros, false);
    if (sub.isEmpty()) {
      return Collections.emptyList();
    }
    List<BucketSnapshot<T>> snapshots = new ArrayList<>(sub.size());
    for (TimestampBucket<T> bucket : sub.values()) {
      if (!bucket.values.isEmpty()) {
        snapshots.add(new BucketSnapshot<>(bucket.timestamp, bucket.values, bucket.values.size()));
      }
    }
    return snapshots.isEmpty() ? Collections.emptyList() : new BucketSnapshotIterable<>(snapshots);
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
        orderedListCache.planFetch(startMicros, limitMicros, cleared, pendingDeletesMicros);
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

    if (!cleared && (!pendingAdds.isEmpty() || !pendingDeletesMicros.isEmpty())) {
      idTracker.readLater();
    }

    // Snapshot any already-cached subranges OUTSIDE the ranges we are about to fetch BEFORE
    // mutating/trimming the cache.
    Iterable<TimestampedValue<T>> preCachedSnapshot =
        orderedListCache.snapshotRange(
            startMicros, limitMicros, pendingDeletesMicros, plan.fetchRanges);
    RangeSet<Long> pendingDeletesSnapshot =
        pendingDeletesMicros.isEmpty() ? null : TreeRangeSet.create(pendingDeletesMicros);

    Future<Iterable<TimestampedValue<T>>> future = fetchFromReader(plan.fetchRanges);
    try (Closeable ignored = scopedReadState()) {
      Iterable<TimestampedValue<T>> rawFetched = future.get();
      orderedListCache.recordReadAccess(startMicros, limitMicros);

      if (rawFetched instanceof Weighted) {
        boolean fullyRetained =
            orderedListCache.putCompleteRanges(
                plan.fetchRanges, rawFetched, effectiveMaxCachedBytes);
        if (plan.frontierExtended) {
          orderedListCache.recordFrontierProbeResult(fullyRetained);
        } else {
          orderedListCache.recordNormalMiss();
        }
      } else {
        if (plan.frontierExtended) {
          orderedListCache.recordFrontierProbeResult(false);
        } else {
          orderedListCache.recordNormalMiss();
        }
      }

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
    } catch (InterruptedException | ExecutionException | IOException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException("Unable to read state", e);
    }
  }

  private Iterable<TimestampedValue<T>> mergeNonEmpty(
      Iterable<TimestampedValue<T>> first,
      Iterable<TimestampedValue<T>> second,
      Iterable<TimestampedValue<T>> third) {
    List<Iterable<TimestampedValue<T>>> nonEmpty = new ArrayList<>(3);
    if (!(first instanceof List && ((List<?>) first).isEmpty())) {
      nonEmpty.add(first);
    }
    if (!(second instanceof List && ((List<?>) second).isEmpty())) {
      nonEmpty.add(second);
    }
    if (!(third instanceof List && ((List<?>) third).isEmpty())) {
      nonEmpty.add(third);
    }
    if (nonEmpty.isEmpty()) {
      return Collections.emptyList();
    }
    if (nonEmpty.size() == 1) {
      return nonEmpty.get(0);
    }
    return Iterables.mergeSorted(nonEmpty, TIMESTAMP_COMPARATOR);
  }

  /**
   * Stops iterating a timestamp-sorted iterable once {@code tsMicros >= limitMicros}. Used when
   * frontier read-ahead extends a fetch past the caller's upper bound so uncached {@link
   * PagingIterable}s do not return out-of-range entries or fetch unnecessary continuation pages.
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
    pendingAdds = new TreeMap<>();
    pendingDeletesMicros = TreeRangeSet.create();
    pendingDeletesInstants = TreeRangeSet.create();
    try {
      idTracker.clear();
    } catch (ExecutionException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException(e);
    }
  }

  @Override
  public void clearRange(Instant minTimestamp, Instant limitTimestamp) {
    long startMicros = WindmillTimeUtils.harnessToWindmillTimestamp(minTimestamp);
    long limitMicros = WindmillTimeUtils.harnessToWindmillTimestamp(limitTimestamp);
    if (startMicros >= limitMicros) {
      return;
    }
    pendingAdds.subMap(startMicros, true, limitMicros, false).clear();
    if (!cleared) {
      pendingDeletesMicros.add(Range.closedOpen(startMicros, limitMicros));
      pendingDeletesInstants.add(Range.closedOpen(minTimestamp, limitTimestamp));
    }
  }

  @Override
  public void add(TimestampedValue<T> value) {
    long tsMicros = WindmillTimeUtils.harnessToWindmillTimestamp(value.getTimestamp());
    pendingAdds
        .computeIfAbsent(tsMicros, k -> new TimestampBucket<>(value.getTimestamp()))
        .add(value.getValue(), 0L);
  }

  @Override
  public ReadableState<Boolean> isEmpty() {
    return new ReadableState<Boolean>() {
      @Override
      public ReadableState<Boolean> readLater() {
        if (pendingAdds.isEmpty()
            && orderedListCache.checkIsEmpty(cleared, pendingDeletesMicros) == null) {
          WindmillOrderedList.this.readLater();
        }
        return this;
      }

      @Override
      public Boolean read() {
        if (!pendingAdds.isEmpty()) {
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
        orderedListCache.planFetch(startMicros, limitMicros, cleared, pendingDeletesMicros);
    if (!plan.isEmpty()) {
      if (!cleared && (!pendingAdds.isEmpty() || !pendingDeletesMicros.isEmpty())) {
        idTracker.readLater();
      }
      fetchFromReader(plan.fetchRanges);
    }
    return this;
  }

  private Iterable<TimestampedValue<T>> pendingAddsIterable() {
    List<BucketSnapshot<T>> snapshots = new ArrayList<>(pendingAdds.size());
    for (TimestampBucket<T> bucket : pendingAdds.values()) {
      if (!bucket.values.isEmpty()) {
        snapshots.add(new BucketSnapshot<>(bucket.timestamp, bucket.values, bucket.values.size()));
      }
    }
    return new BucketSnapshotIterable<>(snapshots);
  }

  @Override
  public Windmill.WorkItemCommitRequest persistDirectly(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException {
    effectiveMaxCachedBytes = computeEffectiveMaxCachedBytes(cache.getMaxCachedEntryBytesLimit());

    if (!cleared && pendingDeletesInstants.isEmpty() && pendingAdds.isEmpty()) {
      orderedListCache.trimToBudget(effectiveMaxCachedBytes);
      if (orderedListCache.hasCachedState()) {
        cache.put(namespace, stateKey, this, cacheWeight());
      }
      return Windmill.WorkItemCommitRequest.newBuilder().buildPartial();
    }

    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();
    Windmill.TagSortedListUpdateRequest.Builder updatesBuilder =
        commitBuilder
            .addSortedListUpdatesBuilder()
            .setStateFamily(cache.getStateFamily())
            .setTag(stateKey.byteString());
    try {
      if (cleared) {
        // Default range clears [MIN_TS_MICROS, MAX_TS_MICROS).
        updatesBuilder.addDeletesBuilder().build();
        orderedListCache.applyClear();
        cleared = false;
      }

      if (!pendingDeletesInstants.isEmpty() || !pendingAdds.isEmpty()) {
        idTracker.readLater();
      }

      if (!pendingDeletesInstants.isEmpty()) {
        for (Range<Instant> range : pendingDeletesInstants.asRanges()) {
          long startMicros = WindmillTimeUtils.harnessToWindmillTimestamp(range.lowerEndpoint());
          long limitMicros = WindmillTimeUtils.harnessToWindmillTimestamp(range.upperEndpoint());
          Windmill.TagSortedListDeleteRequest.Builder deletesBuilder =
              updatesBuilder.addDeletesBuilder();
          deletesBuilder.setRange(
              Windmill.SortedListRange.newBuilder().setStart(startMicros).setLimit(limitMicros));
          deletesBuilder.build();
          orderedListCache.applyClearRange(startMicros, limitMicros);
          idTracker.remove(range);
        }
        pendingDeletesInstants = TreeRangeSet.create();
        pendingDeletesMicros = TreeRangeSet.create();
      }

      if (!pendingAdds.isEmpty()) {
        Windmill.TagSortedListInsertRequest.Builder insertBuilder =
            updatesBuilder.addInsertsBuilder();
        try (StreamHandle streamHandle = ThreadLocalByteStringOutputStream.acquire()) {
          ByteStringOutputStream elementStream = streamHandle.stream();
          idTracker.add(
              pendingAddsIterable(),
              (elem, id) -> {
                try {
                  elemCoder.encode(elem.getValue(), elementStream, Coder.Context.OUTER);
                  ByteString encoded = elementStream.toByteStringAndReset();
                  long sortKey = WindmillTimeUtils.harnessToWindmillTimestamp(elem.getTimestamp());
                  insertBuilder.addEntries(
                      Windmill.SortedListEntry.newBuilder()
                          .setValue(encoded)
                          .setSortKey(sortKey)
                          .setId(id));
                  orderedListCache.applyPersistedAdd(sortKey, elem, (long) encoded.size() + 8L);
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
        }
        pendingAdds = new TreeMap<>();
        insertBuilder.build();
      }
    } catch (ExecutionException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException(e);
    }

    orderedListCache.trimToBudget(effectiveMaxCachedBytes);
    if (orderedListCache.hasCachedState()) {
      cache.put(namespace, stateKey, this, cacheWeight());
    }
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
