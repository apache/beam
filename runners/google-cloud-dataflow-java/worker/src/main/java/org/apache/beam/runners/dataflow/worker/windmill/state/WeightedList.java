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
import com.google.common.collect.ForwardingList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import org.apache.beam.sdk.util.Weighted;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Append-only {@link List} implementing {@link Weighted}, with optional per-element encoded byte
 * weights for bounded partial caching in {@link OrderedListCache}.
 */
@VisibleForTesting
public class WeightedList<T> extends ForwardingList<T> implements Weighted {
  private final List<T> delegate;
  long weight;
  private int @Nullable [] elementWeights;
  private int elementWeightCount;

  WeightedList(List<T> delegate) {
    this.delegate = delegate;
    this.weight = 0;
  }

  private WeightedList(List<T> delegate, int initialCapacity) {
    this.delegate = delegate;
    this.weight = 0;
    this.elementWeights = new int[Math.max(initialCapacity, 4)];
  }

  /**
   * Creates a {@link WeightedList} that records per-element weights alongside aggregate weight.
   * Only used for cacheable single-page ordered-list responses.
   */
  static <T> WeightedList<T> withElementWeights(int initialCapacity) {
    return new WeightedList<>(new ArrayList<>(initialCapacity), initialCapacity);
  }

  @Override
  protected List<T> delegate() {
    return delegate;
  }

  @Override
  public boolean add(T elem) {
    throw new UnsupportedOperationException("Must use addWeighted()");
  }

  @Override
  public void add(int index, T element) {
    throw new UnsupportedOperationException("Must use addWeighted()");
  }

  @Override
  public boolean addAll(Collection<? extends T> collection) {
    throw new UnsupportedOperationException("Must use addWeighted()");
  }

  @Override
  public boolean addAll(int index, Collection<? extends T> elements) {
    throw new UnsupportedOperationException("Must use addWeighted()");
  }

  @Override
  public T set(int index, T element) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public T remove(int index) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public boolean remove(Object object) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public boolean removeAll(Collection<?> collection) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public boolean retainAll(Collection<?> collection) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public void clear() {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public long getWeight() {
    return weight;
  }

  /** Returns {@code true} if per-element weights were tracked for every element in this list. */
  boolean hasElementWeights() {
    return elementWeights != null && elementWeightCount == delegate.size();
  }

  /** Returns the recorded byte weight for the element at {@code index}. */
  long getElementWeight(int index) {
    if (elementWeights == null || index < 0 || index >= elementWeightCount) {
      throw new IndexOutOfBoundsException("No per-element weight at index " + index);
    }
    return elementWeights[index];
  }

  /** Releases the per-element weight array after caching consumes it. */
  void clearElementWeights() {
    this.elementWeights = null;
    this.elementWeightCount = 0;
  }

  public void addWeighted(T elem, long weight) {
    delegate.add(elem);
    this.weight += weight;
    if (elementWeights != null) {
      if (elementWeightCount == elementWeights.length) {
        elementWeights = Arrays.copyOf(elementWeights, Math.max(4, elementWeights.length * 2));
      }
      elementWeights[elementWeightCount++] =
          weight > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) Math.max(0L, weight);
    }
  }
}
