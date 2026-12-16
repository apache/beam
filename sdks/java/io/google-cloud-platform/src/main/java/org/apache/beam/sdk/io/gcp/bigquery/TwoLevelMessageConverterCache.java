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
package org.apache.beam.sdk.io.gcp.bigquery;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.io.Serializable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.DatasetService;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDynamicDestinations.MessageConverter;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.util.ShardedKey;
import org.apache.beam.sdk.values.KV;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A cache for {@link MessageConverter} objects.
 *
 * <p>There is an instance-level cache which we try to use to avoid hashing the entire operation
 * name. However since this object is stored in DoFns and many DoFns share the same
 * MessageConverters, we also store a static cache keyed by operation name.
 */
class TwoLevelMessageConverterCache<DestinationT extends @NonNull Object, ElementT>
    implements Serializable {
  final String operationName;

  TwoLevelMessageConverterCache(String operationName) {
    this.operationName = operationName;
  }

  private static final AtomicLong CACHE_GENERATION = new AtomicLong();
  private static final long FAST_CACHE_TTL_NANOS = TimeUnit.MINUTES.toNanos(5);

  // Cache MessageConverters since creating them can be expensive. Cache is keyed by transform name
  // and the destination.
  private static final Cache<KV<String, ?>, MessageConverter<?>> CACHED_MESSAGE_CONVERTERS =
      CacheBuilder.newBuilder().expireAfterAccess(java.time.Duration.ofMinutes(15)).build();

  // Keep an instance-level cache of MessageConverter objects. This allows us to avoid hashing the
  // entire operation name
  // on every element. Since there will be multiple DoFn instances (and they may periodically be
  // recreated), we
  // still need the static cache to allow reuse.
  private final Cache<DestinationT, MessageConverter<ElementT>> localMessageConverters =
      CacheBuilder.newBuilder().expireAfterAccess(java.time.Duration.ofMinutes(15)).build();

  private static final class LastEntry<DestT, ElemT> {
    final DestT destination;
    final MessageConverter<ElemT> converter;
    final long generation;
    final long expireNanos;

    LastEntry(
        DestT destination, MessageConverter<ElemT> converter, long generation, long expireNanos) {
      this.destination = destination;
      this.converter = converter;
      this.generation = generation;
      this.expireNanos = expireNanos;
    }
  }

  // 1-entry fast path for the overwhelmingly common single/static-destination case, bounded by a
  // 5-minute TTL so Guava's 15-minute expireAfterAccess caches stay refreshed and clear() is
  // respected cleanly.
  private transient volatile @Nullable LastEntry<DestinationT, ElementT> lastEntry;
  private transient volatile long localGeneration = 0L;

  static void clear() {
    CACHE_GENERATION.incrementAndGet();
    CACHED_MESSAGE_CONVERTERS.invalidateAll();
  }

  public MessageConverter<ElementT> get(
      DestinationT destination,
      StorageApiDynamicDestinations<ElementT, DestinationT> dynamicDestinations,
      PipelineOptions pipelineOptions,
      DatasetService datasetService,
      BigQueryServices.WriteStreamService writeStreamService)
      throws Exception {
    long gen = CACHE_GENERATION.get();
    long now = System.nanoTime();
    @Nullable LastEntry<DestinationT, ElementT> entry = lastEntry;
    if (entry != null
        && entry.generation == gen
        && now - entry.expireNanos < 0L
        && (entry.destination == destination || entry.destination.equals(destination))) {
      return entry.converter;
    }
    if (localGeneration != gen) {
      localMessageConverters.invalidateAll();
      localGeneration = gen;
    }
    // Lookup first in the local cache without allocating a Callable lambda on cache hits.
    @Nullable MessageConverter<ElementT> result = localMessageConverters.getIfPresent(destination);
    if (result == null) {
      result =
          localMessageConverters.get(
              destination,
              () ->
                  (MessageConverter<ElementT>)
                      CACHED_MESSAGE_CONVERTERS.get(
                          KV.of(operationName, destination),
                          () ->
                              dynamicDestinations.getMessageConverter(
                                  destination,
                                  pipelineOptions,
                                  datasetService,
                                  writeStreamService)));
    }
    lastEntry = new LastEntry<>(destination, result, gen, now + FAST_CACHE_TTL_NANOS);
    return result;
  }

  public KV<String, ShardedKey<?>> getAppendClientKey(ShardedKey<DestinationT> shardedKey) {
    return KV.of(operationName, shardedKey);
  }
}
