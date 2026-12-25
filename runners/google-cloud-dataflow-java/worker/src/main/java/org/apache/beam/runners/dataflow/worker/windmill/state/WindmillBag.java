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

import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.util.ThreadLocalByteStringOutputStream;
import org.apache.beam.runners.dataflow.worker.util.ThreadLocalByteStringOutputStream.StreamHandle;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;

@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class WindmillBag<T> extends SimpleWindmillState implements BagState<T> {

  private final StateNamespace namespace;
  private final InternedByteString stateKey;
  private final String stateFamily;
  private final Coder<T> elemCoder;

  private boolean cleared = false;

  /**
   * Whether the persisted bag in Windmill is known to be empty. Tracked explicitly (not via {@code
   * encodedSize == 0}) because coders may encode elements to zero bytes. Updated only on
   * construction ({@code isNewKey}), completed single-page read, and {@link #persistDirectly}.
   */
  private boolean knownEmptyInBackend;

  /**
   * If non-{@literal null}, this contains the complete contents of the bag, except for any local
   * additions. If {@literal null} then we don't know if Windmill contains additional values which
   * should be part of the bag. We'll need to read them if the work item actually wants the bag
   * contents.
   */
  private ConcatIterables<T> cachedValues = null;

  // Lazily allocated on the first add() so cached or read-only bags retain no list allocation.
  private List<T> localAdditions = null;
  private long encodedSize = 0;
  private ReadIndication readSinceLastPersist = ReadIndication.NOT_READ;

  WindmillBag(
      StateNamespace namespace,
      InternedByteString encodeKey,
      String stateFamily,
      Coder<T> elemCoder,
      boolean isNewKey) {
    this.namespace = namespace;
    this.stateKey = encodeKey;
    this.stateFamily = stateFamily;
    this.elemCoder = elemCoder;
    this.knownEmptyInBackend = isNewKey;
    if (isNewKey) {
      this.cachedValues = new ConcatIterables<>();
    }
  }

  @Override
  boolean isKnownEmptyInBackend() {
    return knownEmptyInBackend;
  }

  @Override
  ReadIndication consumeReadIndication() {
    ReadIndication read = readSinceLastPersist;
    readSinceLastPersist = ReadIndication.NOT_READ;
    return read;
  }

  @Nullable ConcatIterables<T> getCachedValuesForSizing() {
    return cachedValues;
  }

  @Override
  public void clear() {
    cleared = true;
    cachedValues = new ConcatIterables<>();
    localAdditions = null;
    encodedSize = 0;
  }

  /**
   * Return iterable over all bag values in Windmill which should contribute to overall bag
   * contents.
   *
   * @param userRead whether the read is on behalf of the user rather than internal compaction
   */
  private Iterable<T> fetchData(Future<Iterable<T>> persistedData, boolean userRead) {
    if (userRead) {
      readSinceLastPersist = readSinceLastPersist.strongest(ReadIndication.READ);
    }
    if (cachedValues != null) {
      return cachedValues.snapshot();
    }
    try (Closeable scope = scopedReadState()) {
      Iterable<T> data = persistedData.get();
      if (data instanceof Weighted) {
        // We have a known bounded amount of data; cache it.
        knownEmptyInBackend = Iterables.isEmpty(data);
        cachedValues = new ConcatIterables<>();
        if (!knownEmptyInBackend) {
          if (data instanceof List && ((List<T>) data).size() == 1) {
            cachedValues.extendWith(Collections.singletonList(((List<T>) data).get(0)));
          } else {
            cachedValues.extendWith(data);
          }
        }
        encodedSize = ((Weighted) data).getWeight();
        if (userRead && encodedSize > 0) {
          readSinceLastPersist = ReadIndication.READ_FETCHED;
        }
        return cachedValues.snapshot();
      } else {
        // This is an iterable that may not fit in memory at once; don't cache it.
        return data;
      }
    } catch (InterruptedException | ExecutionException | IOException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException("Unable to read state", e);
    }
  }

  public boolean valuesAreCached() {
    return cachedValues != null;
  }

  @Override
  @SuppressWarnings("FutureReturnValueIgnored")
  public WindmillBag<T> readLater() {
    getFuture();
    return this;
  }

  @Override
  public Iterable<T> read() {
    return readInternal(true);
  }

  /**
   * Reads the bag on behalf of {@link WindmillCombiningState}'s compaction of accumulators at
   * persist, which is not a read by the user and so is not reported by {@link
   * #consumeReadIndication()}.
   */
  Iterable<T> readForCompaction() {
    return readInternal(false);
  }

  private Iterable<T> readInternal(boolean userRead) {
    Iterable<T> persisted = fetchData(getFuture(), userRead);
    if (localAdditions == null || localAdditions.isEmpty()) {
      return persisted;
    }
    final List<T> additions = localAdditions;
    final int limit = additions.size();
    final Iterable<T> localSnapshot;
    if (limit == 1) {
      final T only = additions.get(0);
      localSnapshot = () -> Iterators.singletonIterator(only);
    } else {
      localSnapshot =
          () ->
              new Iterator<T>() {
                private int index = 0;

                @Override
                public boolean hasNext() {
                  return index < limit;
                }

                @Override
                public T next() {
                  if (index >= limit) {
                    throw new NoSuchElementException();
                  }
                  return additions.get(index++);
                }
              };
    }
    return persisted == ConcatIterables.empty()
        ? localSnapshot
        : Iterables.concat(persisted, localSnapshot);
  }

  @Override
  public ReadableState<Boolean> isEmpty() {
    return new ReadableState<Boolean>() {
      @Override
      public ReadableState<Boolean> readLater() {
        WindmillBag.this.readLater();
        return this;
      }

      @Override
      public Boolean read() {
        readSinceLastPersist = readSinceLastPersist.strongest(ReadIndication.READ);
        if (localAdditions != null && !localAdditions.isEmpty()) {
          return false;
        }
        return Iterables.isEmpty(fetchData(getFuture(), true));
      }
    };
  }

  @Override
  public void add(T input) {
    if (localAdditions == null) {
      localAdditions = new ArrayList<>(2);
    }
    localAdditions.add(input);
  }

  @Override
  public Windmill.WorkItemCommitRequest persistDirectly(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException {
    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();
    persistDirectly(cache, commitBuilder);
    return commitBuilder.buildPartial();
  }

  @Override
  protected void persistDirectly(
      WindmillStateCache.ForKeyAndFamily cache,
      Windmill.WorkItemCommitRequest.Builder commitBuilder)
      throws IOException {
    Windmill.TagBag.Builder bagUpdatesBuilder = null;

    boolean wasCleared = cleared;
    if (wasCleared && !(cache.isWriteElisionEnabled() && knownEmptyInBackend)) {
      bagUpdatesBuilder = commitBuilder.addBagUpdatesBuilder();
      bagUpdatesBuilder.setDeleteAll(true);
    }
    cleared = false;

    boolean hadLocalAdditions = localAdditions != null && !localAdditions.isEmpty();
    if (hadLocalAdditions) {
      // Tell Windmill to capture the local additions.
      if (bagUpdatesBuilder == null) {
        bagUpdatesBuilder = commitBuilder.addBagUpdatesBuilder();
      }
      try (StreamHandle streamHandle = ThreadLocalByteStringOutputStream.acquire()) {
        ByteStringOutputStream stream = streamHandle.stream();
        for (T value : localAdditions) {
          elemCoder.encode(value, stream, Coder.Context.OUTER);
          ByteString encoded = stream.toByteStringAndReset();
          if (cachedValues != null) {
            // We'll capture this value in the cache below.
            // Capture the value's size now since we have it.
            encodedSize += encoded.size();
          }
          bagUpdatesBuilder.addValues(encoded);
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }

    if (bagUpdatesBuilder != null) {
      bagUpdatesBuilder.setTag(stateKey.byteString()).setStateFamily(stateFamily);
    }

    if (hadLocalAdditions) {
      knownEmptyInBackend = false;
    } else if (wasCleared) {
      knownEmptyInBackend = true;
    }

    if (cachedValues != null) {
      if (hadLocalAdditions) {
        // Capture the local additions in the cached value since we and
        // Windmill are now in agreement. Use singletonList for 1-element writes to avoid
        // retaining an ArrayList wrapper.
        cachedValues.extendWith(
            localAdditions.size() == 1
                ? Collections.singletonList(localAdditions.get(0))
                : localAdditions);
      }
      if (cache.isCacheHygieneEnabled()
          && encodedSize > cache.getMaxCellCacheBytes(namespace, stateKey)) {
        // Drop cached contents so an oversized bag falls back to blind appends instead of evicting
        // sibling cells or the whole namespace entry.
        cachedValues = null;
        encodedSize = 0;
        cache.remove(namespace, stateKey);
      } else {
        // We now know the complete bag contents, and any read on it will yield a
        // cached value, so cache it for future reads.
        cache.put(namespace, stateKey, this, encodedSize + stateKey.byteString().size());
      }
    }

    // Release reference so future adds cannot mutate any list captured in cachedValues, and leave
    // null until the next add().
    localAdditions = null;
  }

  private Future<Iterable<T>> getFuture() {
    return cachedValues != null
        ? null
        : reader.bagFuture(stateKey.byteString(), stateFamily, elemCoder);
  }
}
