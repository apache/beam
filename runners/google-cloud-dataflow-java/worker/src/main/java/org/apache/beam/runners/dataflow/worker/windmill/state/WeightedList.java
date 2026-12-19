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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.apache.beam.sdk.util.Weighted;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Append-only {@link List} implementing {@link Weighted}, with optional per-element encoded byte
 * weights for bounded partial caching in {@code OrderedListCache}.
 */
@VisibleForTesting
public class WeightedList<T> extends ForwardingList<T> implements Weighted {
  private static final int[] EMPTY_ELEMENT_WEIGHTS = new int[0];

  private final List<T> delegate;
  private final List<T> unmodifiableDelegate;
  long weight;
  private int @Nullable [] elementWeights;
  private int elementWeightCount;

  WeightedList(List<T> delegate) {
    this.delegate = delegate;
    this.unmodifiableDelegate = Collections.unmodifiableList(delegate);
    this.weight = 0;
  }

  private WeightedList(List<T> delegate, int[] elementWeights) {
    this.delegate = delegate;
    this.unmodifiableDelegate = Collections.unmodifiableList(delegate);
    this.weight = 0;
    this.elementWeights = elementWeights;
    this.elementWeightCount = 0;
  }

  /**
   * Creates a {@link WeightedList} that records per-element weights alongside aggregate weight.
   * Only used for cacheable single-page ordered-list responses.
   */
  static <T> WeightedList<T> withElementWeights(int initialCapacity) {
    return new WeightedList<>(
        new ArrayList<>(initialCapacity), new int[Math.max(initialCapacity, 4)]);
  }

  /**
   * Creates an empty {@link WeightedList} whose {@link #hasElementWeights()} returns {@code true}
   * without allocating a backing array.
   */
  static <T> WeightedList<T> emptyWithElementWeights() {
    return new WeightedList<>(Collections.emptyList(), EMPTY_ELEMENT_WEIGHTS);
  }

  @Override
  protected List<T> delegate() {
    return unmodifiableDelegate;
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
  public boolean remove(@Nullable Object object) {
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
  public boolean removeIf(Predicate<? super T> filter) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public void replaceAll(UnaryOperator<T> operator) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public void sort(@Nullable Comparator<? super T> c) {
    throw new UnsupportedOperationException("WeightedList is append-only");
  }

  @Override
  public long getWeight() {
    return weight;
  }

  /**
   * Returns {@code true} if per-element weights are currently available for every element in this
   * list. Callers should always check this before calling {@link #getElementWeight(int)}, because
   * single-page responses cached in {@code WindmillStateReader.waiting} may be shared across
   * duplicate lookups within the same work item after an earlier consumer called {@link
   * #clearElementWeights()}.
   */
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

  /**
   * Releases the per-element weight array after caching consumes it.
   *
   * <p>Note: single-page ordered-list responses remain cached in {@code
   * WindmillStateReader.waiting} for the duration of the work item, so subsequent lookups matching
   * the same canonical {@link StateTag} may observe this same instance with {@link
   * #hasElementWeights()} returning {@code false}.
   */
  void clearElementWeights() {
    this.elementWeights = null;
    this.elementWeightCount = 0;
  }

  public void addWeighted(T elem, long weight) {
    delegate.add(elem);
    long nonNegativeWeight = Math.max(0L, weight);
    this.weight += nonNegativeWeight;
    if (elementWeights != null) {
      if (elementWeightCount == elementWeights.length) {
        elementWeights = Arrays.copyOf(elementWeights, Math.max(4, elementWeights.length * 2));
      }
      elementWeights[elementWeightCount++] =
          nonNegativeWeight > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) nonNegativeWeight;
    }
  }
}
