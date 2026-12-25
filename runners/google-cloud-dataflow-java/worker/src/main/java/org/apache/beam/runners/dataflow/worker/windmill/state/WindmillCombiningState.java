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

import com.google.common.base.Supplier;
import com.google.common.collect.Iterables;
import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.Future;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateCache.ForKeyAndFamily;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.checkerframework.checker.nullness.qual.Nullable;

@NotThreadSafe
class WindmillCombiningState<InputT, AccumT, OutputT> extends WindmillState
    implements CombiningState<InputT, AccumT, OutputT> {

  private final WindmillBag<AccumT> bag;
  private final Combine.CombineFn<InputT, AccumT, OutputT> combineFn;

  /* We use a separate, in-memory AccumT rather than relying on the WindmillWatermarkBag's
   * localAdditions, because we want to combine multiple InputT's to a single AccumT
   * before adding it.
   */
  private final boolean writeElisionEnabled;
  private AccumT localAdditionsAccumulator;
  private boolean hasLocalAdditions;
  // When writeElisionEnabled, tracks whether bag's persisted accumulators have already been folded
  // into localAdditionsAccumulator in this work item, and how many accumulators the bag held
  // (clamped to 2) so read-only access of 0 or 1 accumulator does not rewrite the bag.
  private boolean folded;
  private int persistedAccumCount;
  private boolean compactNowChecked;
  private boolean compactNow;

  WindmillCombiningState(
      StateNamespace namespace,
      StateTag<CombiningState<InputT, AccumT, OutputT>> address,
      String stateFamily,
      Coder<AccumT> accumCoder,
      CombineFn<InputT, AccumT, OutputT> combineFn,
      ForKeyAndFamily cache,
      boolean isNewKey,
      WindmillTagEncoding windmillTagEncoding) {
    StateTag<BagState<AccumT>> internalBagAddress = StateTags.convertToBagTagInternal(address);
    InternedByteString encodeKey = windmillTagEncoding.stateTag(namespace, internalBagAddress);

    WindmillBag<AccumT> bag = (WindmillBag<AccumT>) cache.get(namespace, encodeKey);
    if (bag == null) {
      boolean knownEmpty = isNewKey || cache.isMissingCellKnownEmpty(namespace);
      bag = new WindmillBag<>(namespace, encodeKey, stateFamily, accumCoder, knownEmpty);
    }
    this.bag = bag;
    this.combineFn = combineFn;
    this.writeElisionEnabled = cache.isWriteElisionEnabled();
    this.localAdditionsAccumulator = combineFn.createAccumulator();
    this.hasLocalAdditions = false;
    this.folded = false;
    this.persistedAccumCount = 0;
  }

  @Override
  boolean isKnownEmptyInBackend() {
    return bag.isKnownEmptyInBackend();
  }

  WindmillBag<AccumT> getBagForSizing() {
    return bag;
  }

  @Override
  void initializeForWorkItem(
      WindmillStateReader reader, Supplier<Closeable> scopedReadStateSupplier) {
    super.initializeForWorkItem(reader, scopedReadStateSupplier);
    this.bag.initializeForWorkItem(reader, scopedReadStateSupplier);
  }

  @Override
  void cleanupAfterWorkItem() {
    super.cleanupAfterWorkItem();
    bag.cleanupAfterWorkItem();
    compactNowChecked = false;
    compactNow = false;
  }

  @Override
  public WindmillCombiningState<InputT, AccumT, OutputT> readLater() {
    bag.readLater();
    return this;
  }

  @Override
  @SuppressWarnings("nullness")
  public OutputT read() {
    return combineFn.extractOutput(getAccum());
  }

  @Override
  public void add(InputT input) {
    hasLocalAdditions = true;
    localAdditionsAccumulator = combineFn.addInput(localAdditionsAccumulator, input);
  }

  @Override
  public void clear() {
    bag.clear();
    localAdditionsAccumulator = combineFn.createAccumulator();
    hasLocalAdditions = false;
    folded = false;
    persistedAccumCount = 0;
    compactNowChecked = false;
    compactNow = false;
  }

  private boolean shouldCompactNow() {
    return compactNowChecked ? compactNow : WindmillStateInternals.COMPACT_NOW.get().get();
  }

  @Override
  void prefetchBeforePersist() {
    if (hasLocalAdditions && (!writeElisionEnabled || !folded) && !bag.valuesAreCached()) {
      compactNowChecked = true;
      compactNow = WindmillStateInternals.COMPACT_NOW.get().get();
      if (compactNow) {
        bag.readLater();
      }
    }
  }

  private void flushToBag() {
    if (!writeElisionEnabled) {
      if (hasLocalAdditions) {
        if (shouldCompactNow() || bag.valuesAreCached()) {
          // Implicitly clears the bag and combines local and persisted accumulators.
          localAdditionsAccumulator = mergeIntoLocalAccumulator(bag.readForCompaction());
        }
        bag.add(combineFn.compact(localAdditionsAccumulator));
        localAdditionsAccumulator = combineFn.createAccumulator();
        hasLocalAdditions = false;
      }
      compactNowChecked = false;
      compactNow = false;
      return;
    }

    if (hasLocalAdditions) {
      if (folded || shouldCompactNow() || bag.valuesAreCached()) {
        localAdditionsAccumulator = getAccum(false);
        bag.clear();
      }
      bag.add(combineFn.compact(localAdditionsAccumulator));
    } else if (folded && persistedAccumCount > 1) {
      // Compact multiple persisted accumulators that were already read in this work item.
      bag.clear();
      bag.add(combineFn.compact(localAdditionsAccumulator));
    }

    localAdditionsAccumulator = combineFn.createAccumulator();
    hasLocalAdditions = false;
    folded = false;
    persistedAccumCount = 0;
    compactNowChecked = false;
    compactNow = false;
  }

  @Override
  @Nullable Future<Windmill.WorkItemCommitRequest> persistInto(
      WindmillStateCache.ForKeyAndFamily cache,
      Windmill.WorkItemCommitRequest.Builder commitBuilder)
      throws IOException {
    flushToBag();
    return bag.persistInto(cache, commitBuilder);
  }

  @Override
  public Future<Windmill.WorkItemCommitRequest> persist(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException {
    flushToBag();
    return bag.persist(cache);
  }

  @Override
  public AccumT getAccum() {
    return getAccum(true);
  }

  private AccumT mergeIntoLocalAccumulator(Iterable<AccumT> persisted) {
    Iterable<AccumT> accumulators =
        Iterables.concat(persisted, Collections.singleton(localAdditionsAccumulator));

    // Compact things
    AccumT merged = combineFn.mergeAccumulators(accumulators);
    bag.clear();
    localAdditionsAccumulator = merged;
    hasLocalAdditions = true;
    return merged;
  }

  private AccumT getAccum(boolean userRead) {
    if (!writeElisionEnabled) {
      return mergeIntoLocalAccumulator(userRead ? bag.read() : bag.readForCompaction());
    }

    if (folded) {
      return localAdditionsAccumulator;
    }

    Iterable<AccumT> persisted = userRead ? bag.read() : bag.readForCompaction();
    if (!hasLocalAdditions) {
      Iterator<AccumT> it = persisted.iterator();
      if (!it.hasNext()) {
        persistedAccumCount = 0;
        folded = true;
        return localAdditionsAccumulator;
      }
      AccumT first = it.next();
      if (!it.hasNext()) {
        persistedAccumCount = 1;
        localAdditionsAccumulator = first;
        folded = true;
        return first;
      }
      persistedAccumCount = 2;
      localAdditionsAccumulator = combineFn.mergeAccumulators(persisted);
      folded = true;
      return localAdditionsAccumulator;
    }

    AccumT merged =
        combineFn.mergeAccumulators(
            Iterables.concat(persisted, Collections.singleton(localAdditionsAccumulator)));
    localAdditionsAccumulator = merged;
    persistedAccumCount = 0;
    folded = true;
    return merged;
  }

  @Override
  public ReadableState<Boolean> isEmpty() {
    final ReadableState<Boolean> bagIsEmpty = bag.isEmpty();
    return new ReadableState<Boolean>() {
      @Override
      public ReadableState<Boolean> readLater() {
        bagIsEmpty.readLater();
        return this;
      }

      @Override
      public Boolean read() {
        return !hasLocalAdditions && bagIsEmpty.read();
      }
    };
  }

  @Override
  public void addAccum(AccumT accumulator) {
    hasLocalAdditions = true;
    localAdditionsAccumulator =
        combineFn.mergeAccumulators(Arrays.asList(localAdditionsAccumulator, accumulator));
  }

  @Override
  public AccumT mergeAccumulators(Iterable<AccumT> accumulators) {
    return combineFn.mergeAccumulators(accumulators);
  }
}
