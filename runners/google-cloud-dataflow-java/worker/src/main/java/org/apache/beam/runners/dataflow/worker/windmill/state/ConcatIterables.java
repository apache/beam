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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Consumer;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Append-only concatenation of component {@link Iterable}s supporting isolated {@link #snapshot()}
 * views. Stores 0 or 1 component inline without allocating an {@link ArrayList}.
 */
class ConcatIterables<T> implements Iterable<T> {
  private static final Iterable<Object> EMPTY_ITERABLE = Collections::emptyIterator;

  @SuppressWarnings("unchecked")
  static <T> Iterable<T> empty() {
    return (Iterable<T>) EMPTY_ITERABLE;
  }

  // Either both null (empty), single != null (1 component), or multiple != null (2+ components).
  // Once promoted to multiple, components are only appended so snapshots remain stable.
  private @Nullable Iterable<T> single;
  private @Nullable List<Iterable<T>> multiple;

  public void extendWith(Iterable<T> iterable) {
    if (iterable instanceof Collection && ((Collection<?>) iterable).isEmpty()) {
      return;
    }
    if (multiple != null) {
      multiple.add(iterable);
    } else if (single == null) {
      single = iterable;
    } else {
      List<Iterable<T>> list = new ArrayList<>(4);
      list.add(single);
      list.add(iterable);
      multiple = list;
      single = null;
    }
  }

  public boolean isEmpty() {
    if (multiple != null) {
      for (Iterable<T> it : multiple) {
        if (!Iterables.isEmpty(it)) {
          return false;
        }
      }
      return true;
    }
    return single == null || Iterables.isEmpty(single);
  }

  @Override
  public Iterator<T> iterator() {
    if (multiple != null) {
      return Iterators.concat(Iterables.transform(multiple, Iterable::iterator).iterator());
    }
    return single == null ? Collections.emptyIterator() : single.iterator();
  }

  void forEachComponentForSizing(Consumer<Iterable<T>> consumer) {
    @Nullable List<Iterable<T>> list = multiple;
    if (list != null) {
      int limit = list.size();
      for (int i = 0; i < limit; i++) {
        consumer.accept(list.get(i));
      }
      return;
    }
    @Nullable Iterable<T> only = single;
    if (only != null) {
      consumer.accept(only);
    }
  }

  /**
   * Returns a view of the current state of this iterable. Snapshots are unaffected by future {@link
   * #extendWith} calls (including promotion from 1 to 2+ components) and do not throw {@link
   * java.util.ConcurrentModificationException} when components are appended during iteration.
   */
  public Iterable<T> snapshot() {
    final @Nullable List<Iterable<T>> list = multiple;
    if (list != null) {
      final int limit = list.size();
      return () ->
          Iterators.concat(
              new Iterator<Iterator<T>>() {
                private int index = 0;

                @Override
                public boolean hasNext() {
                  return index < limit;
                }

                @Override
                public Iterator<T> next() {
                  if (index >= limit) {
                    throw new NoSuchElementException();
                  }
                  return list.get(index++).iterator();
                }
              });
    }
    final @Nullable Iterable<T> only = single;
    if (only == null) {
      return empty();
    }
    // Avoid exposing a Collection directly: IterableLikeCoder changes wire encoding for Collections
    // (fixed-size vs chunked), and callers expect an unmodifiable Iterable view.
    return only instanceof Collection ? hideCollection(only) : only;
  }

  @SuppressWarnings("UnnecessaryMethodReference")
  private static <T> Iterable<T> hideCollection(Iterable<T> iterable) {
    return iterable::iterator;
  }
}
