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
import java.util.List;
import org.apache.beam.sdk.util.Weighted;
import org.checkerframework.checker.nullness.qual.Nullable;

@VisibleForTesting
public class WeightedList<T> extends ForwardingList<T> implements Weighted {
  private final List<T> delegate;
  long weight;
  private long @Nullable [] elementWeights;
  private int elementWeightCount;

  WeightedList(List<T> delegate) {
    this.delegate = delegate;
    this.weight = 0;
  }

  private WeightedList(List<T> delegate, int initialCapacity) {
    this.delegate = delegate;
    this.weight = 0;
    this.elementWeights = new long[Math.max(initialCapacity, 4)];
  }

  static <T> WeightedList<T> withElementWeights(int initialCapacity) {
    return new WeightedList<>(new ArrayList<>(initialCapacity), initialCapacity);
  }

  @Override
  protected List<T> delegate() {
    return delegate;
  }

  @Override
  public boolean add(T elem) {
    throw new UnsupportedOperationException("Must use AddWeighted()");
  }

  @Override
  public long getWeight() {
    return weight;
  }

  public boolean hasElementWeights() {
    return elementWeights != null && elementWeightCount == delegate.size();
  }

  public long getElementWeight(int index) {
    if (elementWeights == null || index < 0 || index >= elementWeightCount) {
      throw new IndexOutOfBoundsException("No per-element weight at index " + index);
    }
    return elementWeights[index];
  }

  public void addWeighted(T elem, long weight) {
    delegate.add(elem);
    this.weight += weight;
    if (elementWeights != null) {
      if (elementWeightCount == elementWeights.length) {
        elementWeights = Arrays.copyOf(elementWeights, Math.max(4, elementWeights.length * 2));
      }
      elementWeights[elementWeightCount++] = weight;
    }
  }
}
