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
import org.apache.beam.runners.core.cache.ReadIndication;
import org.apache.beam.runners.dataflow.worker.WindmillTimeUtils;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.WatermarkHoldState;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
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
  private boolean clearedLocally = false;
  private boolean knownEmpty = false;
  private ReadIndication readSinceLastPersist = ReadIndication.NOT_READ;

  /**
   * If non-{@literal null}, the known current hold value, or absent if we know there are no output
   * watermark holds. If {@literal null}, the current hold value could depend on holds in Windmill
   * we do not yet know.
   */
  private Optional<Instant> cachedValue = null;

  private Instant localAdditions = null;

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
    }
  }

  @Override
  ReadIndication consumeReadIndication() {
    ReadIndication read = readSinceLastPersist;
    readSinceLastPersist = ReadIndication.NOT_READ;
    return read;
  }

  @Override
  public void clear() {
    localAdditions = null;
    clearedLocally = true;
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
    boolean fetched = cachedValue == null;
    try (Closeable scope = scopedReadState()) {
      Instant persistedHold = getFuture().get();
      if (persistedHold == null) {
        cachedValue = Optional.absent();
      } else {
        cachedValue = Optional.of(persistedHold);
      }
    } catch (InterruptedException | ExecutionException | IOException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException("Unable to read state", e);
    }

    if (!clearedLocally && !knownEmpty) {
      readSinceLastPersist =
          readSinceLastPersist.strongest(
              fetched && cachedValue.isPresent()
                  ? ReadIndication.READ_FETCHED
                  : ReadIndication.READ);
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
  public Future<Windmill.WorkItemCommitRequest> persist(
      final WindmillStateCache.ForKeyAndFamily cache) {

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
        result = Futures.immediateFuture(commitBuilder.buildPartial());
      } else {
        // 2. State is known to be empty and there are no local additions.
        // Whether 'cleared' was called or not, the desired state is empty.
        // So no need to update Windmill.
        result =
            Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
      }
    } else if (cleared) {
      if (localAdditions == null) {
        // 3. Just clearing the persisted state; blind delete
        Windmill.WorkItemCommitRequest.Builder commitBuilder =
            Windmill.WorkItemCommitRequest.newBuilder();
        commitBuilder
            .addWatermarkHoldsBuilder()
            .setTag(stateKey.byteString())
            .setStateFamily(stateFamily)
            .setReset(true);

        result = Futures.immediateFuture(commitBuilder.buildPartial());
      } else {
        // 4. Since we cleared before adding, we can do an overwrite of persisted state
        Windmill.WorkItemCommitRequest.Builder commitBuilder =
            Windmill.WorkItemCommitRequest.newBuilder();
        commitBuilder
            .addWatermarkHoldsBuilder()
            .setTag(stateKey.byteString())
            .setStateFamily(stateFamily)
            .setReset(true)
            .addTimestamps(WindmillTimeUtils.harnessToWindmillTimestamp(localAdditions));

        cachedValue = Optional.of(localAdditions);
        result = Futures.immediateFuture(commitBuilder.buildPartial());
      }
    } else if (localAdditions != null) {
      // 5. Otherwise, we need to combine the local additions with the already persisted data
      result = combineWithPersisted();
    } else if (cachedValue != null && readSinceLastPersist != ReadIndication.NOT_READ) {
      // Read-only access whose value is known: no Windmill write needed, but report the read to
      // the state cache so read indications are observed and fetched holds are cached.
      result = Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
    } else {
      // No changes and not read, so no need to update Windmill or cache.
      clearedLocally = false;
      readSinceLastPersist = ReadIndication.NOT_READ;
      return Futures.immediateFuture(Windmill.WorkItemCommitRequest.newBuilder().buildPartial());
    }

    final int estimatedByteSize = ENCODED_SIZE + stateKey.byteString().size();

    return Futures.lazyTransform(
        result,
        result1 -> {
          cleared = false;
          clearedLocally = false;
          knownEmpty = false;
          localAdditions = null;
          if (cachedValue != null) {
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
  private Future<Windmill.WorkItemCommitRequest> combineWithPersisted() {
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
      // We do a blind write and let Windmill take the MIN
      Windmill.WorkItemCommitRequest.Builder commitBuilder =
          Windmill.WorkItemCommitRequest.newBuilder();
      commitBuilder
          .addWatermarkHoldsBuilder()
          .setTag(stateKey.byteString())
          .setStateFamily(stateFamily)
          .addTimestamps(WindmillTimeUtils.harnessToWindmillTimestamp(localAdditions));

      if (cachedValue != null) {
        cachedValue =
            Optional.of(
                cachedValue.isPresent()
                    ? timestampCombiner.combine(cachedValue.get(), localAdditions)
                    : localAdditions);
      }

      return Futures.immediateFuture(commitBuilder.buildPartial());
    } else {
      // The non-fast path does a read-modify-write
      final boolean fetched = cachedValue == null;
      return Futures.lazyTransform(
          (cachedValue != null)
              ? Futures.immediateFuture(cachedValue.orNull())
              : reader.watermarkFuture(stateKey.byteString(), stateFamily),
          priorHold -> {
            readSinceLastPersist =
                readSinceLastPersist.strongest(
                    fetched && priorHold != null
                        ? ReadIndication.READ_FETCHED
                        : ReadIndication.READ);
            cachedValue =
                Optional.of(
                    (priorHold != null)
                        ? timestampCombiner.combine(priorHold, localAdditions)
                        : localAdditions);
            Windmill.WorkItemCommitRequest.Builder commitBuilder =
                Windmill.WorkItemCommitRequest.newBuilder();
            commitBuilder
                .addWatermarkHoldsBuilder()
                .setTag(stateKey.byteString())
                .setStateFamily(stateFamily)
                .setReset(true)
                .addTimestamps(WindmillTimeUtils.harnessToWindmillTimestamp(cachedValue.get()));

            return commitBuilder.buildPartial();
          });
    }
  }
}
