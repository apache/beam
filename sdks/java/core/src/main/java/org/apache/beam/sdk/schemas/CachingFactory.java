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
package org.apache.beam.sdk.schemas;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.initialization.qual.NotOnlyInitialized;
import org.checkerframework.checker.initialization.qual.UnknownInitialization;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A wrapper around a {@link Factory} that assumes the schema parameter never changes.
 *
 * <p>{@link Factory} objects take the schema as a parameter, as often the returned type varies by
 * schema (e.g. sometimes the returned-type is a list that must be in schema-field order). However
 * in many cases it's known by the caller that the schema parameter is always the same across all
 * calls to create. In these cases we want to save the cost of Schema comparison (which can be
 * significant for larger schemas) on each lookup. This wrapper caches the value returned by the
 * inner factory, so the schema comparison only need happen on the first lookup.
 */
public class CachingFactory<CreatedT extends @NonNull Object> implements Factory<CreatedT> {
  private static final class CachedEntry<T extends @NonNull Object> {
    final @Nullable TypeDescriptor<?> key;
    final @Nullable T value;

    CachedEntry(@Nullable TypeDescriptor<?> key, @Nullable T value) {
      this.key = key;
      this.value = value;
    }
  }

  // Sentinel written once if this CachingFactory observes more than one TypeDescriptor, disabling
  // the monomorphic fast slot so polymorphic callers do zero allocations and zero volatile writes.
  private static final CachedEntry<Object> POLYMORPHIC = new CachedEntry<>(null, null);

  @SuppressWarnings("rawtypes")
  private static final AtomicReferenceFieldUpdater<CachingFactory, @Nullable CachedEntry>
      LAST_ENTRY_UPDATER =
          AtomicReferenceFieldUpdater.newUpdater(
              CachingFactory.class, CachedEntry.class, "lastEntry");

  private transient volatile @MonotonicNonNull ConcurrentHashMap<TypeDescriptor<?>, CreatedT>
      cache = null;

  @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
  private transient volatile @Nullable CachedEntry<CreatedT> lastEntry = null;

  private final @NotOnlyInitialized Factory<CreatedT> innerFactory;

  public CachingFactory(@UnknownInitialization Factory<CreatedT> innerFactory) {
    this.innerFactory = innerFactory;
  }

  private ConcurrentHashMap<TypeDescriptor<?>, CreatedT> getCache() {
    ConcurrentHashMap<TypeDescriptor<?>, CreatedT> value = cache;
    if (value == null) {
      synchronized (this) {
        value = cache;
        if (value == null) {
          cache = value = new ConcurrentHashMap<>();
        }
      }
    }
    return value;
  }

  @Override
  @SuppressWarnings({"ReferenceEquality", "unchecked"})
  public CreatedT create(TypeDescriptor<?> typeDescriptor, Schema schema) {
    CachedEntry<CreatedT> fast = lastEntry;
    if (fast != null && fast != POLYMORPHIC) {
      TypeDescriptor<?> k = fast.key;
      CreatedT v = fast.value;
      if (k != null && v != null && (k == typeDescriptor || k.equals(typeDescriptor))) {
        return v;
      }
    }
    ConcurrentHashMap<TypeDescriptor<?>, CreatedT> cache = getCache();
    CreatedT cached = cache.get(typeDescriptor);
    if (cached != null) {
      updateLastEntry(fast, typeDescriptor, cached);
      return cached;
    }
    CreatedT created = innerFactory.create(typeDescriptor, schema);
    CreatedT existing = cache.putIfAbsent(typeDescriptor, created);
    CreatedT result = existing != null ? existing : created;
    updateLastEntry(fast, typeDescriptor, result);
    return result;
  }

  private void updateLastEntry(
      @Nullable CachedEntry<CreatedT> observed, TypeDescriptor<?> key, CreatedT value) {
    if (observed == POLYMORPHIC) {
      return;
    }
    if (observed == null) {
      if (!LAST_ENTRY_UPDATER.compareAndSet(this, null, new CachedEntry<>(key, value))) {
        CachedEntry<?> current = lastEntry;
        if (current != POLYMORPHIC
            && current != null
            && current.key != null
            && !current.key.equals(key)) {
          LAST_ENTRY_UPDATER.compareAndSet(this, current, POLYMORPHIC);
        }
      }
    } else {
      LAST_ENTRY_UPDATER.compareAndSet(this, observed, POLYMORPHIC);
    }
  }

  @Override
  public boolean equals(@Nullable Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof CachingFactory)) {
      return false;
    }
    CachingFactory<?> that = (CachingFactory<?>) o;
    return innerFactory.equals(that.innerFactory);
  }

  @Override
  public int hashCode() {
    return Objects.hash(innerFactory);
  }
}
