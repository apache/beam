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

import static com.google.common.base.Preconditions.checkState;

import com.google.common.base.Optional;
import com.google.common.util.concurrent.Futures;
import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.WindmillTimeUtils;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.WatermarkHoldState;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class WindmillWatermarkHold extends WindmillState implements WatermarkHoldState {

  // The encoded size of an Instant.
  private static final int ENCODED_SIZE = 8;

  private final TimestampCombiner timestampCombiner;
  private final StateNamespace namespace;
  private final InternedByteString stateKey;
  private final String stateFamily;

  private boolean cleared = false;
  private boolean knownEmpty = false;

  /**
   * If non-{@literal null}, the exact persisted hold in Windmill, or absent if known empty in
   * Windmill. Updated only on construction ({@code isNewKey}), completed backend read, {@link
   * #setKnownEmpty()}, and {@link #persist}. Never mutated solely by local {@code clear()} or
   * {@code add()}.
   */
  private Optional<Instant> persistedValue = null;

  /**
   * On the blind-add (MIN-combining) path, an upper bound on the hold persisted in Windmill when
   * the exact {@link #persistedValue} is unknown. Never used to satisfy {@link #read()}.
   */
  private Instant persistedUpperBound = null;

  /**
   * If non-{@literal null}, the known current hold value, or absent if we know there are no output
   * watermark holds. If {@literal null}, the current hold value could depend on holds in Windmill
   * we do not yet know.
   */
  private Optional<Instant> cachedValue = null;

  private Instant localAdditions = null;
  private Future<Instant> prefetchedPersistFuture = null;

  WindmillWatermarkHold(
      StateNamespace namespace,
      InternedByteString encodeKey,
      String stateFamily,
      TimestampCombiner timestampCombiner,
      boolean isNewKey) {
    this.namespace = namespace;
    this.stateKey = encodeKey;
    this.stateFamily = stateFamily;
    this.timestampCombiner = timestampCombiner;
    if (isNewKey) {
      cachedValue = Optional.absent();
      persistedValue = Optional.absent();
    }
  }

  @Override
  boolean isKnownEmptyInBackend() {
    return persistedValue != null && !persistedValue.isPresent();
  }

  @Override
  void cleanupAfterWorkItem() {
    super.cleanupAfterWorkItem();
    prefetchedPersistFuture = null;
  }

  @Override
  public void clear() {
    localAdditions = null;
    prefetchedPersistFuture = null;
    if (cachedValue != null && !cachedValue.isPresent()) {
      // No need to clear the backend as it is known empty.
      return;
    }
    cleared = true;
    cachedValue = Optional.absent();
  }

  @Override
  public void setKnownEmpty() {
    checkState(localAdditions == null, "setKnownEmpty called with local additions");
    checkState(!cleared, "setKnownEmpty called after clearing");
    checkState(
        cachedValue == null || !cachedValue.isPresent(),
        "setKnownEmpty called with a cached value");
    cachedValue = Optional.absent();
    persistedValue = Optional.absent();
    persistedUpperBound = null;
    knownEmpty = true;
  }

  @Override
  @SuppressWarnings("FutureReturnValueIgnored")
  public WindmillWatermarkHold readLater() {
    getFuture();
    return this;
  }

  @Override
  public Instant read() {
    if (cachedValue == null) {
      try (Closeable scope = scopedReadState()) {
        Instant persistedHold = getFuture().get();
        if (persistedHold == null) {
          cachedValue = Optional.absent();
        } else {
          cachedValue = Optional.of(persistedHold);
        }
        persistedValue = cachedValue;
        persistedUpperBound = persistedHold;
      } catch (InterruptedException | ExecutionException | IOException e) {
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw new RuntimeException("Unable to read state", e);
      }
    }

    if (localAdditions == null) {
      return cachedValue.orNull();
    } else if (!cachedValue.isPresent()) {
      return localAdditions;
    } else {
      return timestampCombiner.combine(localAdditions, cachedValue.get());
    }
  }

  @Override
  public ReadableState<Boolean> isEmpty() {
    throw new UnsupportedOperationException();
  }

  @Override
  public void add(Instant outputTime) {
    localAdditions =
        (localAdditions == null)
            ? outputTime
            : timestampCombiner.combine(outputTime, localAdditions);
  }

  @Override
  public TimestampCombiner getTimestampCombiner() {
    return timestampCombiner;
  }

  @Override
  void prefetchBeforePersist() {
    if (!knownEmpty
        && !cleared
        && localAdditions != null
        && cachedValue == null
        && prefetchedPersistFuture == null
        && !timestampCombiner.dependsOnlyOnWindow()
        && !timestampCombiner.dependsOnlyOnEarliestTimestamp()) {
      prefetchedPersistFuture = reader.watermarkFuture(stateKey.byteString(), stateFamily);
    }
  }

  @Override
  @Nullable Future<Windmill.WorkItemCommitRequest> persistInto(
      final WindmillStateCache.ForKeyAndFamily cache,
      Windmill.WorkItemCommitRequest.Builder commitBuilder) {
    final boolean writeElision = cache.isWriteElisionEnabled();
    final int estimatedByteSize = ENCODED_SIZE + stateKey.byteString().size();

    if (knownEmpty) {
      if (localAdditions != null) {
        commitBuilder
            .addWatermarkHoldsBuilder()
            .setTag(stateKey.byteString())
            .setStateFamily(stateFamily)
            .addTimestamps(WindmillTimeUtils.harnessToWindmillTimestamp(localAdditions));
        cachedValue = Optional.of(localAdditions);
        persistedValue = cachedValue;
        persistedUpperBound = localAdditions;
      } else {
        persistedValue = Optional.absent();
        persistedUpperBound = null;
      }
      finishSyncPersist(cache, writeElision, estimatedByteSize);
      return null;
    } else if (cleared) {
      if (localAdditions == null) {
        if (!(writeElision && persistedValue != null && !persistedValue.isPresent())) {
          commitBuilder
              .addWatermarkHoldsBuilder()
              .setTag(stateKey.byteString())
              .setStateFamily(stateFamily)
              .setReset(true);
        }
        persistedValue = Optional.absent();
        persistedUpperBound = null;
      } else {
        long addMicros = WindmillTimeUtils.harnessToWindmillTimestamp(localAdditions);
        boolean unchanged =
            writeElision
                && persistedValue != null
                && persistedValue.isPresent()
                && WindmillTimeUtils.harnessToWindmillTimestamp(persistedValue.get()) == addMicros;
        if (!unchanged) {
          commitBuilder
              .addWatermarkHoldsBuilder()
              .setTag(stateKey.byteString())
              .setStateFamily(stateFamily)
              .setReset(true)
              .addTimestamps(addMicros);
        }
        cachedValue = Optional.of(localAdditions);
        persistedValue = cachedValue;
        persistedUpperBound = localAdditions;
      }
      finishSyncPersist(cache, writeElision, estimatedByteSize);
      return null;
    } else if (localAdditions != null) {
      if (timestampCombiner.dependsOnlyOnWindow()
          || timestampCombiner.dependsOnlyOnEarliestTimestamp()) {
        persistMinBlindAdd(localAdditions, writeElision, commitBuilder);
        finishSyncPersist(cache, writeElision, estimatedByteSize);
        return null;
      }
      // Async read-modify-write path (e.g. LATEST).
      return persist(cache);
    } else {
      if (cachedValue != null || (writeElision && persistedUpperBound != null)) {
        cache.put(namespace, stateKey, this, estimatedByteSize);
      }
      return null;
    }
  }

  private void finishSyncPersist(
      WindmillStateCache.ForKeyAndFamily cache, boolean writeElision, int estimatedByteSize) {
    cleared = false;
    knownEmpty = false;
    localAdditions = null;
    if (cachedValue != null || (writeElision && persistedUpperBound != null)) {
      cache.put(namespace, stateKey, this, estimatedByteSize);
    }
  }

  private void persistMinBlindAdd(
      Instant additions,
      boolean writeElision,
      Windmill.WorkItemCommitRequest.Builder commitBuilder) {
    long addMicros = WindmillTimeUtils.harnessToWindmillTimestamp(additions);
    Instant knownBound =
        (persistedValue != null && persistedValue.isPresent())
            ? persistedValue.get()
            : persistedUpperBound;
    boolean unchanged =
        writeElision
            && knownBound != null
            && addMicros >= WindmillTimeUtils.harnessToWindmillTimestamp(knownBound);

    if (cachedValue != null) {
      Instant next =
          cachedValue.isPresent()
                  && WindmillTimeUtils.harnessToWindmillTimestamp(cachedValue.get()) <= addMicros
              ? cachedValue.get()
              : additions;
      cachedValue = Optional.of(next);
      persistedValue = cachedValue;
      persistedUpperBound = next;
    } else if (knownBound == null
        || addMicros < WindmillTimeUtils.harnessToWindmillTimestamp(knownBound)) {
      persistedUpperBound = additions;
    }

    if (!unchanged) {
      commitBuilder
          .addWatermarkHoldsBuilder()
          .setTag(stateKey.byteString())
          .setStateFamily(stateFamily)
          .addTimestamps(addMicros);
    }
  }

  @Override
  public Future<Windmill.WorkItemCommitRequest> persist(
      final WindmillStateCache.ForKeyAndFamily cache) {

    final boolean writeElision = cache.isWriteElisionEnabled();
    final int estimatedByteSize = ENCODED_SIZE + stateKey.byteString().size();
    Future<Windmill.WorkItemCommitRequest> result;

    if (knownEmpty) {
      if (localAdditions != null) {
        // 1. We know it's empty, so we can just update with localAdditions
        Windmill.WorkItemCommitRequest.Builder commitBuilder =
            Windmill.WorkItemCommitRequest.newBuilder();
        commitBuilder
            .addWatermarkHoldsBuilder()
            .setTag(stateKey.byteString())
            .setStateFamily(stateFamily)
            .addTimestamps(WindmillTimeUtils.harnessToWindmillTimestamp(localAdditions));

        cachedValue = Optional.of(localAdditions);
        persistedValue = cachedValue;
        persistedUpperBound = localAdditions;
        result = Futures.immediateFuture(commitBuilder.buildPartial());
      } else {
        // 2. State is known to be empty and there are no local additions.
        // Whether 'cleared' was called or not, the desired state is empty.
        // So no need to update Windmill.
        persistedValue = Optional.absent();
        persistedUpperBound = null;
        result =
            Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
      }
    } else if (cleared) {
      if (localAdditions == null) {
        // 3. Just clearing the persisted state; skip if already known empty in backend.
        if (writeElision && persistedValue != null && !persistedValue.isPresent()) {
          result =
              Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
        } else {
          Windmill.WorkItemCommitRequest.Builder commitBuilder =
              Windmill.WorkItemCommitRequest.newBuilder();
          commitBuilder
              .addWatermarkHoldsBuilder()
              .setTag(stateKey.byteString())
              .setStateFamily(stateFamily)
              .setReset(true);
          result = Futures.immediateFuture(commitBuilder.buildPartial());
        }
        persistedValue = Optional.absent();
        persistedUpperBound = null;
      } else {
        // 4. Since we cleared before adding, overwrite persisted state unless unchanged.
        long addMicros = WindmillTimeUtils.harnessToWindmillTimestamp(localAdditions);
        boolean unchanged =
            writeElision
                && persistedValue != null
                && persistedValue.isPresent()
                && WindmillTimeUtils.harnessToWindmillTimestamp(persistedValue.get()) == addMicros;
        if (unchanged) {
          result =
              Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
        } else {
          Windmill.WorkItemCommitRequest.Builder commitBuilder =
              Windmill.WorkItemCommitRequest.newBuilder();
          commitBuilder
              .addWatermarkHoldsBuilder()
              .setTag(stateKey.byteString())
              .setStateFamily(stateFamily)
              .setReset(true)
              .addTimestamps(addMicros);
          result = Futures.immediateFuture(commitBuilder.buildPartial());
        }

        cachedValue = Optional.of(localAdditions);
        persistedValue = cachedValue;
        persistedUpperBound = localAdditions;
      }
    } else if (localAdditions != null) {
      // 5. Otherwise, we need to combine the local additions with the already persisted data
      result = combineWithPersisted(writeElision);
    } else {
      // No changes; still retain a known hold (including known-empty reads) in the cache.
      if (cachedValue != null || (writeElision && persistedUpperBound != null)) {
        cache.put(namespace, stateKey, this, estimatedByteSize);
      }
      return Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
    }

    return Futures.lazyTransform(
        result,
        result1 -> {
          cleared = false;
          knownEmpty = false;
          localAdditions = null;
          if (cachedValue != null || (writeElision && persistedUpperBound != null)) {
            cache.put(namespace, stateKey, WindmillWatermarkHold.this, estimatedByteSize);
          }
          return result1;
        });
  }

  private Future<Instant> getFuture() {
    return cachedValue != null
        ? Futures.immediateFuture(cachedValue.orNull())
        : reader.watermarkFuture(stateKey.byteString(), stateFamily);
  }

  /**
   * Combines local additions with persisted data and mutates the {@code commitBuilder} to write the
   * result.
   */
  private Future<Windmill.WorkItemCommitRequest> combineWithPersisted(boolean writeElision) {
    final Instant additions = localAdditions;
    boolean windmillCanCombine = false;

    // If the combined output time depends only on the window, then we are just blindly adding
    // the same value that may or may not already be present. This depends on the state only being
    // used for one window.
    windmillCanCombine |= timestampCombiner.dependsOnlyOnWindow();

    // If the combined output time depends only on the earliest input timestamp, then because
    // assignOutputTime is monotonic, the hold only depends on the earliest output timestamp
    // (which is the value submitted as a watermark hold). The only way holds for later inputs
    // can be redundant is if the are later (or equal) to the earliest. So taking the MIN
    // implicitly, as Windmill does, has the desired behavior.
    windmillCanCombine |= timestampCombiner.dependsOnlyOnEarliestTimestamp();

    if (windmillCanCombine) {
      // On the blind-add path Windmill keeps the MIN timestamp. Compare timestamps directly rather
      // than calling timestampCombiner.combine (END_OF_WINDOW.combine returns its first argument).
      long addMicros = WindmillTimeUtils.harnessToWindmillTimestamp(additions);
      Instant knownBound =
          (persistedValue != null && persistedValue.isPresent())
              ? persistedValue.get()
              : persistedUpperBound;
      boolean unchanged =
          writeElision
              && knownBound != null
              && addMicros >= WindmillTimeUtils.harnessToWindmillTimestamp(knownBound);

      if (cachedValue != null) {
        Instant next =
            cachedValue.isPresent()
                    && WindmillTimeUtils.harnessToWindmillTimestamp(cachedValue.get()) <= addMicros
                ? cachedValue.get()
                : additions;
        cachedValue = Optional.of(next);
        persistedValue = cachedValue;
        persistedUpperBound = next;
      } else if (knownBound == null
          || addMicros < WindmillTimeUtils.harnessToWindmillTimestamp(knownBound)) {
        persistedUpperBound = additions;
      }

      if (unchanged) {
        return Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
      }

      // We do a blind write and let Windmill take the MIN
      Windmill.WorkItemCommitRequest.Builder commitBuilder =
          Windmill.WorkItemCommitRequest.newBuilder();
      commitBuilder
          .addWatermarkHoldsBuilder()
          .setTag(stateKey.byteString())
          .setStateFamily(stateFamily)
          .addTimestamps(addMicros);

      return Futures.immediateFuture(commitBuilder.buildPartial());
    } else {
      // The non-fast path does a read-modify-write
      Future<Instant> priorFuture = prefetchedPersistFuture;
      prefetchedPersistFuture = null;
      if (priorFuture == null) {
        priorFuture =
            (cachedValue != null)
                ? Futures.immediateFuture(cachedValue.orNull())
                : reader.watermarkFuture(stateKey.byteString(), stateFamily);
      }
      return Futures.lazyTransform(
          priorFuture,
          priorHold -> {
            Instant combined =
                (priorHold != null) ? timestampCombiner.combine(priorHold, additions) : additions;
            long combinedMicros = WindmillTimeUtils.harnessToWindmillTimestamp(combined);
            boolean unchanged =
                writeElision
                    && priorHold != null
                    && WindmillTimeUtils.harnessToWindmillTimestamp(priorHold) == combinedMicros;
            cachedValue = Optional.of(combined);
            persistedValue = cachedValue;
            persistedUpperBound = combined;
            if (unchanged) {
              return Windmill.WorkItemCommitRequest.newBuilder().buildPartial();
            }
            Windmill.WorkItemCommitRequest.Builder commitBuilder =
                Windmill.WorkItemCommitRequest.newBuilder();
            commitBuilder
                .addWatermarkHoldsBuilder()
                .setTag(stateKey.byteString())
                .setStateFamily(stateFamily)
                .setReset(true)
                .addTimestamps(combinedMicros);

            return commitBuilder.buildPartial();
          });
    }
  }
}
