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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.io.ByteStreams;
import com.google.common.io.CountingOutputStream;
import com.google.common.util.concurrent.Futures;
import java.io.Closeable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.ReadableStates;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.initialization.qual.Initialized;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.UnknownKeyFor;

@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class WindmillMap<K, V> extends AbstractWindmillMap<K, V> {
  // Approximate overhead for each retained key, including the cache bookkeeping.
  private static final long CACHE_ENTRY_OVERHEAD_BYTES = 128;

  private final StateNamespace namespace;
  private final InternedByteString stateKeyPrefix;
  private final String stateFamily;
  private final Coder<K> keyCoder;
  private final Coder<V> valueCoder;
  // TODO(reuvenlax): Should we evict items from the cache? We would have to make sure
  // that anything in the cache that is not committed is not evicted. negativeCache could be
  // evicted whenever we want.
  private final Map<K, V> cachedValues = Maps.newHashMap();
  private final Map<K, Long> cachedValueWeights = Maps.newHashMap();
  private final Map<K, Integer> negativeCache = Maps.newHashMap();
  // Total encoded bytes for cached keys and values, excluding the shared tag prefix.
  private long cachedWeight;
  private final Set<K> localAdditions = Sets.newHashSet();
  private final Set<K> localRemovals = Sets.newHashSet();
  // Equal replacements can change the size of the retained value without requiring a wire update.
  private final Set<K> localCacheOnlyUpdates = Sets.newHashSet();
  private boolean complete;
  private boolean cleared = false;

  WindmillMap(
      StateNamespace namespace,
      InternedByteString stateKeyPrefix,
      String stateFamily,
      Coder<K> keyCoder,
      Coder<V> valueCoder,
      boolean isNewKey) {
    this.namespace = namespace;
    this.stateKeyPrefix = stateKeyPrefix;
    this.stateFamily = stateFamily;
    this.keyCoder = keyCoder;
    this.valueCoder = valueCoder;
    this.complete = isNewKey;
  }

  private K userKeyFromProtoKey(ByteString tag) throws IOException {
    Preconditions.checkState(tag.startsWith(stateKeyPrefix.byteString()));
    ByteString keyBytes = tag.substring(stateKeyPrefix.byteString().size());
    return keyCoder.decode(keyBytes.newInput(), Coder.Context.OUTER);
  }

  private ByteString protoKeyFromUserKey(K key) throws IOException {
    ByteStringOutputStream keyStream = new ByteStringOutputStream();
    stateKeyPrefix.byteString().writeTo(keyStream);
    keyCoder.encode(key, keyStream, Coder.Context.OUTER);
    return keyStream.toByteString();
  }

  private int encodedKeySize(ByteString tag) {
    return tag.size() - stateKeyPrefix.byteString().size();
  }

  private long encodedValueSize(V value) throws IOException {
    CountingOutputStream stream = new CountingOutputStream(ByteStreams.nullOutputStream());
    valueCoder.encode(value, stream, Coder.Context.OUTER);
    return stream.getCount();
  }

  private void setCachedValueWeight(K key, long weight) {
    Long oldWeight = cachedValueWeights.put(key, weight);
    cachedWeight += weight - (oldWeight == null ? 0 : oldWeight);
  }

  private void cacheReadValue(K key, V value, long weight) {
    removeMissingKey(key);
    cachedValues.put(key, value);
    setCachedValueWeight(key, weight);
  }

  private void cacheMissingKey(K key, int keySize) {
    Integer oldSize = negativeCache.put(key, keySize);
    cachedWeight += keySize - (oldSize == null ? 0 : oldSize);
  }

  private void removeMissingKey(K key) {
    Integer missingKeySize = negativeCache.remove(key);
    if (missingKeySize != null) {
      cachedWeight -= missingKeySize;
    }
  }

  private long cacheWeight() {
    return stateKeyPrefix.byteString().size()
        + cachedWeight
        + CACHE_ENTRY_OVERHEAD_BYTES * ((long) cachedValueWeights.size() + negativeCache.size());
  }

  @Override
  protected Windmill.WorkItemCommitRequest persistDirectly(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException {
    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();

    if (cleared) {
      commitBuilder
          .addTagValuePrefixDeletesBuilder()
          .setStateFamily(stateFamily)
          .setTagPrefix(stateKeyPrefix.byteString());
    }
    cleared = false;

    for (K key : localAdditions) {
      ByteString keyBytes = protoKeyFromUserKey(key);
      ByteStringOutputStream valueStream = new ByteStringOutputStream();
      valueCoder.encode(cachedValues.get(key), valueStream, Coder.Context.OUTER);
      ByteString valueBytes = valueStream.toByteString();
      setCachedValueWeight(key, (long) encodedKeySize(keyBytes) + valueBytes.size());

      commitBuilder
          .addValueUpdatesBuilder()
          .setTag(keyBytes)
          .setStateFamily(stateFamily)
          .getValueBuilder()
          .setData(valueBytes)
          .setTimestamp(Long.MAX_VALUE);
    }
    localAdditions.clear();

    for (K key : localRemovals) {
      ByteString keyBytes = protoKeyFromUserKey(key);
      // Leaving data blank means that we delete the tag.
      commitBuilder.addValueUpdatesBuilder().setTag(keyBytes).setStateFamily(stateFamily);
      cacheMissingKey(key, encodedKeySize(keyBytes));
    }
    localRemovals.clear();

    for (K key : localCacheOnlyUpdates) {
      ByteString tag = protoKeyFromUserKey(key);
      setCachedValueWeight(key, encodedKeySize(tag) + encodedValueSize(cachedValues.get(key)));
    }
    localCacheOnlyUpdates.clear();

    // Reads can change the retained state even when there is nothing to commit to Windmill.
    cache.put(namespace, stateKeyPrefix, this, cacheWeight());
    return commitBuilder.buildPartial();
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized ReadableState<V> get(K key) {
    return getOrDefault(key, null);
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized ReadableState<V> getOrDefault(
      K key, @Nullable V defaultValue) {
    return new WindmillMapReadResultReadableState(key, defaultValue);
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized ReadableState<
          @UnknownKeyFor @NonNull @Initialized Iterable<K>>
      keys() {
    ReadableState<Iterable<Map.Entry<K, V>>> entries = entries();
    return new WindmillMapKeysReadableState(entries);
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized ReadableState<
          @UnknownKeyFor @NonNull @Initialized Iterable<V>>
      values() {
    ReadableState<Iterable<Map.Entry<K, V>>> entries = entries();
    return new WindmillMapValuesReadableState(entries);
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized ReadableState<
          @UnknownKeyFor @NonNull @Initialized Iterable<
              Map.@UnknownKeyFor @NonNull @Initialized Entry<K, V>>>
      entries() {
    return new WindmillMapEntriesReadableState();
  }

  @Override
  public ReadableState<Boolean> isEmpty() {
    return new WindmillMapIsEmptyReadableState();
  }

  @Override
  public void put(K key, V value) {
    V oldValue = cachedValues.put(key, value);
    if (valueCoder.consistentWithEquals() && value.equals(oldValue)) {
      if (!localAdditions.contains(key)) {
        localCacheOnlyUpdates.add(key);
      }
      return;
    }
    localAdditions.add(key);
    localRemovals.remove(key);
    localCacheOnlyUpdates.remove(key);
    removeMissingKey(key);
  }

  private ReadableState<V> computeAndPut(K key, Function<? super K, ? extends V> mappingFunction) {
    V computed = mappingFunction.apply(key);
    put(key, computed);
    return ReadableStates.immediate(null);
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized ReadableState<V> computeIfAbsent(
      K key, Function<? super K, ? extends V> mappingFunction) {
    if (localRemovals.contains(key) || negativeCache.containsKey(key)) {
      return computeAndPut(key, mappingFunction);
    }
    @Nullable V cachedValue = cachedValues.get(key);
    if (cachedValue != null) {
      return ReadableStates.immediate(cachedValue);
    }
    if (complete) {
      return computeAndPut(key, mappingFunction);
    }

    try (Closeable scope = scopedReadState()) {
      ByteString tag = protoKeyFromUserKey(key);
      V persistedValue = getFutureForTag(tag).get();
      if (persistedValue == null) {
        return computeAndPut(key, mappingFunction);
      }
      cacheReadValue(key, persistedValue, encodedKeySize(tag) + encodedValueSize(persistedValue));
      return ReadableStates.immediate(persistedValue);
    } catch (InterruptedException | ExecutionException | IOException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException("Unable to read state", e);
    }
  }

  @Override
  public void remove(K key) {
    if (localRemovals.add(key)) {
      cachedValues.remove(key);
      localAdditions.remove(key);
      localCacheOnlyUpdates.remove(key);
      Long oldWeight = cachedValueWeights.remove(key);
      if (oldWeight != null) {
        cachedWeight -= oldWeight;
      }
    }
  }

  @Override
  public void clear() {
    cachedValues.clear();
    cachedValueWeights.clear();
    localAdditions.clear();
    localRemovals.clear();
    localCacheOnlyUpdates.clear();
    negativeCache.clear();
    cachedWeight = 0;
    cleared = true;
    complete = true;
  }

  private boolean isKeyCached(K key) {
    return complete
        || cachedValues.get(key) != null
        || localRemovals.contains(key)
        || negativeCache.containsKey(key);
  }

  private Future<V> getFutureForTag(ByteString tag) {
    return reader.valueFuture(tag, stateFamily, valueCoder);
  }

  private Future<Iterable<Map.Entry<ByteString, V>>> getFuture() {
    if (complete) {
      // The caller will merge in local cached values.
      return Futures.immediateFuture(Collections.emptyList());
    } else {
      return reader.valuePrefixFuture(stateKeyPrefix.byteString(), stateFamily, valueCoder);
    }
  }

  private class WindmillMapKeysReadableState implements ReadableState<Iterable<K>> {
    private final ReadableState<Iterable<Map.Entry<K, V>>> entries;

    public WindmillMapKeysReadableState(ReadableState<Iterable<Map.Entry<K, V>>> entries) {
      this.entries = entries;
    }

    @Override
    public Iterable<K> read() {
      return Iterables.transform(entries.read(), Map.Entry::getKey);
    }

    @Override
    public @UnknownKeyFor @NonNull @Initialized ReadableState<Iterable<K>> readLater() {
      entries.readLater();
      return this;
    }
  }

  private class WindmillMapValuesReadableState implements ReadableState<Iterable<V>> {
    private final ReadableState<Iterable<Map.Entry<K, V>>> entries;

    public WindmillMapValuesReadableState(ReadableState<Iterable<Map.Entry<K, V>>> entries) {
      this.entries = entries;
    }

    @Override
    public @Nullable Iterable<V> read() {
      return Iterables.transform(entries.read(), Map.Entry::getValue);
    }

    @Override
    public @UnknownKeyFor @NonNull @Initialized ReadableState<Iterable<V>> readLater() {
      entries.readLater();
      return this;
    }
  }

  private class WindmillMapEntriesReadableState
      implements ReadableState<Iterable<Map.Entry<K, V>>> {
    @Override
    public Iterable<Map.Entry<K, V>> read() {
      if (complete) {
        return ImmutableMap.copyOf(cachedValues).entrySet();
      }
      Future<Iterable<Map.Entry<ByteString, V>>> persistedData = getFuture();
      try (Closeable scope = scopedReadState()) {
        Iterable<Map.Entry<ByteString, V>> data = persistedData.get();
        if (data instanceof Weighted) {
          // This is a known amount of data. Cache entries that have no local override.
          for (Map.Entry<ByteString, V> entry : data) {
            K key = userKeyFromProtoKey(entry.getKey());
            if (!localRemovals.contains(key) && cachedValues.get(key) == null) {
              long weight =
                  entry instanceof Weighted
                      ? ((Weighted) entry).getWeight() - stateKeyPrefix.byteString().size()
                      : encodedKeySize(entry.getKey()) + encodedValueSize(entry.getValue());
              cacheReadValue(key, entry.getValue(), weight);
            }
          }
          complete = true;
          return ImmutableMap.copyOf(cachedValues).entrySet();
        }

        Iterable<Map.Entry<K, V>> transformedData =
            Iterables.transform(
                data,
                entry -> {
                  try {
                    return new AbstractMap.SimpleEntry<>(
                        userKeyFromProtoKey(entry.getKey()), entry.getValue());
                  } catch (IOException e) {
                    throw new RuntimeException(e);
                  }
                });

        ImmutableMap<K, V> cachedCopy = ImmutableMap.copyOf(cachedValues);
        ImmutableSet<K> removalCopy = ImmutableSet.copyOf(localRemovals);
        // This means that the result might be too large to cache, so don't add it to the
        // local cache. Instead merge the iterables, giving priority to any local additions
        // (represented in cachedCopy and removalCopy) that may not have been committed
        // yet.
        return Iterables.unmodifiableIterable(
            Iterables.concat(
                cachedCopy.entrySet(),
                Iterables.filter(
                    transformedData,
                    e ->
                        !cachedCopy.containsKey(e.getKey()) && !removalCopy.contains(e.getKey()))));

      } catch (InterruptedException | ExecutionException | IOException e) {
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw new RuntimeException("Unable to read state", e);
      }
    }

    @Override
    @SuppressWarnings("FutureReturnValueIgnored")
    public @UnknownKeyFor @NonNull @Initialized ReadableState<Iterable<Map.Entry<K, V>>>
        readLater() {
      WindmillMap.this.getFuture();
      return this;
    }
  }

  private class WindmillMapIsEmptyReadableState implements ReadableState<Boolean> {
    // TODO(reuvenlax): Can we find a more efficient way of implementing isEmpty than reading
    // the entire map?
    final ReadableState<Iterable<K>> keys = WindmillMap.this.keys();

    @Override
    public @Nullable Boolean read() {
      if (!cachedValues.isEmpty()) {
        return false;
      }
      return Iterables.isEmpty(keys.read());
    }

    @Override
    public @UnknownKeyFor @NonNull @Initialized ReadableState<Boolean> readLater() {
      if (cachedValues.isEmpty()) {
        keys.readLater();
      }
      return this;
    }
  }

  private class WindmillMapReadResultReadableState implements ReadableState<V> {
    private final K key;
    private final @Nullable V defaultValue;

    public WindmillMapReadResultReadableState(K key, @Nullable V defaultValue) {
      this.key = key;
      this.defaultValue = defaultValue;
    }

    @Override
    public @Nullable V read() {
      if (localRemovals.contains(key) || negativeCache.containsKey(key)) {
        return defaultValue;
      }
      @Nullable V cachedValue = cachedValues.get(key);
      if (cachedValue != null) {
        return cachedValue;
      }
      if (complete) {
        return defaultValue;
      }

      try (Closeable scope = scopedReadState()) {
        ByteString tag = protoKeyFromUserKey(key);
        V persistedValue = getFutureForTag(tag).get();
        if (persistedValue == null) {
          cacheMissingKey(key, encodedKeySize(tag));
          return defaultValue;
        }
        cacheReadValue(key, persistedValue, encodedKeySize(tag) + encodedValueSize(persistedValue));
        return persistedValue;
      } catch (InterruptedException | ExecutionException | IOException e) {
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw new RuntimeException("Unable to read state", e);
      }
    }

    @Override
    @SuppressWarnings("FutureReturnValueIgnored")
    public @UnknownKeyFor @NonNull @Initialized ReadableState<V> readLater() {
      if (!isKeyCached(key)) {
        try {
          getFutureForTag(protoKeyFromUserKey(key));
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return this;
    }
  }
}
