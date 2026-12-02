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
package org.apache.beam.fn.harness.state;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import org.apache.beam.fn.harness.Cache;
import org.apache.beam.fn.harness.Caches;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.StateKey;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.StateRequest;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.fn.stream.DataStreams.DataStreamDecoder;
import org.apache.beam.sdk.transforms.Materializations.MultimapView;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Iterables;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.math.LongMath;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * An implementation of a multimap side input that utilizes the Beam Fn State API to fetch values.
 *
 * <p>Thread-safe: all fields except {@link #bulkReadResult} are {@code final}, and {@link
 * #bulkReadResult} is published via double-checked locking (writes serialized by {@code this},
 * lock-free {@code volatile} reads in {@link #get(Object)}).
 */
@SuppressWarnings({
  "rawtypes" // TODO(https://github.com/apache/beam/issues/20447)
})
public class MultimapSideInput<K, V> implements MultimapView<K, V> {

  @VisibleForTesting static final int BULK_READ_SIZE = 100;

  private enum BulkReadCacheKey {
    INSTANCE
  }

  /**
   * Immutable, bounded snapshot of up to {@link #BULK_READ_SIZE} multimap entries shared across
   * bundles via the state cache.
   */
  private static final class CachedBulkRead<V> implements Weighted {
    private final HashMap<@Nullable Object, Iterable<V>> entries;
    private final boolean complete;
    private final long weight;

    CachedBulkRead(HashMap<@Nullable Object, Iterable<V>> entries, boolean complete, long weight) {
      this.entries = entries;
      this.complete = complete;
      this.weight = weight;
    }

    @Override
    public long getWeight() {
      return weight;
    }

    @Nullable Iterable<V> get(@Nullable Object structuralKey) {
      Iterable<V> result = entries.get(structuralKey);
      if (result == null && complete) {
        // As we read the entire set of values, we don't have to do a lookup to know
        // this key doesn't exist. Missing keys are treated as empty iterables in this multimap.
        return Collections.emptyList();
      }
      return result;
    }
  }

  private final Cache<?, ?> cache;
  private final BeamFnStateClient beamFnStateClient;
  private final StateRequest keysRequest;
  private final Coder<K> keyCoder;
  private final Coder<V> valueCoder;
  // Writes are serialized in synchronized loadOrGetBulkRead(); volatile for lock-free DCL reads in
  // get(K) (so @GuardedBy("this") cannot be used here without triggering ErrorProne [GuardedBy]).
  private volatile @Nullable CachedBulkRead<V> bulkReadResult;
  private final boolean useBulkRead;

  public MultimapSideInput(
      Cache<?, ?> cache,
      BeamFnStateClient beamFnStateClient,
      String instructionId,
      StateKey stateKey,
      Coder<K> keyCoder,
      Coder<V> valueCoder,
      boolean useBulkRead) {
    checkArgument(
        stateKey.hasMultimapKeysSideInput(),
        "Expected MultimapKeysSideInput StateKey but received %s.",
        stateKey);
    this.cache = cache;
    this.beamFnStateClient = beamFnStateClient;
    this.keysRequest =
        StateRequest.newBuilder().setInstructionId(instructionId).setStateKey(stateKey).build();
    this.keyCoder = keyCoder;
    this.valueCoder = valueCoder;
    this.useBulkRead = useBulkRead;
  }

  @Override
  public Iterable<K> get() {
    return StateFetchingIterators.readAllAndDecodeStartingFrom(
        cache, beamFnStateClient, keysRequest, keyCoder);
  }

  @Override
  public Iterable<V> get(@Nullable K k) {
    @Nullable ByteString encodedKey = null;
    if (useBulkRead) {
      if (k == null) {
        // Validate nullability against keyCoder so non-nullable coders (e.g., ByteArrayCoder whose
        // structuralValue(null) does not throw) fail consistently with IllegalStateException
        // regardless of useBulkRead or BULK_READ_SIZE.
        encodedKey = encodeKey(null);
      }
      CachedBulkRead<V> reader = this.bulkReadResult;
      if (reader == null) {
        reader = loadOrGetBulkRead();
      }
      @SuppressWarnings(
          "nullness") // NullableCoder accepts null keys; non-nullable validated above.
      @Nullable Object structuralKey = keyCoder.structuralValue(k);
      Iterable<V> bulkReadValues = reader.get(structuralKey);
      if (bulkReadValues != null) {
        return bulkReadValues;
      }
    }

    if (encodedKey == null) {
      encodedKey = encodeKey(k);
    }
    StateKey stateKey =
        StateKey.newBuilder()
            .setMultimapSideInput(
                StateKey.MultimapSideInput.newBuilder()
                    .setTransformId(
                        keysRequest.getStateKey().getMultimapKeysSideInput().getTransformId())
                    .setSideInputId(
                        keysRequest.getStateKey().getMultimapKeysSideInput().getSideInputId())
                    .setWindow(keysRequest.getStateKey().getMultimapKeysSideInput().getWindow())
                    .setKey(encodedKey))
            .build();

    StateRequest request = keysRequest.toBuilder().setStateKey(stateKey).build();
    return StateFetchingIterators.readAllAndDecodeStartingFrom(
        Caches.subCache(cache, "ValuesForKey", encodedKey), beamFnStateClient, request, valueCoder);
  }

  private synchronized CachedBulkRead<V> loadOrGetBulkRead() {
    CachedBulkRead<V> reader = this.bulkReadResult;
    if (reader != null) {
      return reader;
    }

    Cache<BulkReadCacheKey, CachedBulkRead<V>> bulkReadCache = Caches.subCache(cache, "BulkRead");
    reader = bulkReadCache.peek(BulkReadCacheKey.INSTANCE);
    if (reader != null) {
      this.bulkReadResult = reader;
      return reader;
    }

    HashMap<@Nullable Object, Iterable<V>> bulkRead = new HashMap<>();
    StateKey bulkReadStateKey =
        StateKey.newBuilder()
            .setMultimapKeysValuesSideInput(
                StateKey.MultimapKeysValuesSideInput.newBuilder()
                    .setTransformId(
                        keysRequest.getStateKey().getMultimapKeysSideInput().getTransformId())
                    .setSideInputId(
                        keysRequest.getStateKey().getMultimapKeysSideInput().getSideInputId())
                    .setWindow(keysRequest.getStateKey().getMultimapKeysSideInput().getWindow()))
            .build();

    StateRequest bulkReadRequest = keysRequest.toBuilder().setStateKey(bulkReadStateKey).build();
    try {
      // Stream lazily via DataStreamDecoder over chunked state responses so pages holding
      // > BULK_READ_SIZE keys stop decoding after entry BULK_READ_SIZE while still supporting
      // individual KV entries that straddle chunk boundaries.
      DataStreamDecoder<KV<K, Iterable<V>>> entries =
          new DataStreamDecoder<>(
              KvCoder.of(keyCoder, IterableCoder.of(valueCoder)),
              new StateFetchingIterators.LazyBlockingStateFetchingIterator(
                  beamFnStateClient, bulkReadRequest));
      long entriesWeight = 0L;
      while (bulkRead.size() < BULK_READ_SIZE && entries.hasNext()) {
        KV<K, Iterable<V>> entry = entries.next();
        @Nullable Object structuralKey = keyCoder.structuralValue(entry.getKey());
        Iterable<V> rawValues = entry.getValue();
        // Weigh rawValues before wrapping with Iterables.unmodifiableIterable so Caches.weigh()
        // checks Weighted and hits its RandomAccess list fast paths rather than falling back to
        // jamm. Includes 24B Guava UnmodifiableIterable wrapper overhead (HashMap shell, table,
        // and Node entries are accounted for via Caches.hashMapOverhead below).
        entriesWeight = LongMath.saturatedAdd(entriesWeight, 24L);
        entriesWeight = LongMath.saturatedAdd(entriesWeight, Caches.weigh(structuralKey));
        entriesWeight = LongMath.saturatedAdd(entriesWeight, Caches.weigh(rawValues));
        bulkRead.put(structuralKey, Iterables.unmodifiableIterable(rawValues));
      }
      boolean complete = !entries.hasNext();
      // 32B CachedBulkRead shell + HashMap structural overhead + weighed entries.
      long totalWeight =
          LongMath.saturatedAdd(
              LongMath.saturatedAdd(32L, Caches.hashMapOverhead(bulkRead.size())), entriesWeight);
      reader = new CachedBulkRead<>(bulkRead, complete, totalWeight);
      bulkReadCache.put(BulkReadCacheKey.INSTANCE, reader);
    } catch (Exception exn) {
      // Do not publish partial/failed bulk reads to the shared cache.
      reader = new CachedBulkRead<>(bulkRead, false, 0L);
    }
    this.bulkReadResult = reader;
    return reader;
  }

  @SuppressWarnings("nullness") // Coder#encode throws CoderException if null is unsupported.
  private ByteString encodeKey(@Nullable K k) {
    ByteStringOutputStream output = new ByteStringOutputStream();
    try {
      keyCoder.encode(k, output);
    } catch (IOException e) {
      throw new IllegalStateException(
          String.format(
              "Failed to encode key %s for side input id %s.",
              k, keysRequest.getStateKey().getMultimapKeysSideInput().getSideInputId()),
          e);
    }
    // toByteStringAndReset() checks shouldCopy() internally, copying small/sparse buffers to an
    // exact-sized LiteralByteString (avoiding retaining an unused byte[128] array in sub-cache
    // keys) while wrapping dense larger buffers without copying.
    return output.toByteStringAndReset();
  }
}
