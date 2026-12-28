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
package org.apache.beam.sdk.io.iceberg.maintenance;

import com.google.auto.value.AutoValue;
import com.google.common.base.MoreObjects;
import com.google.common.base.Throwables;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.io.InputFile;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A {@link BaseDeleteLoader} that caches what it reads from delete files. Every chunk on a worker
 * JVM shares one cache.
 */
class CachingDeleteLoader extends BaseDeleteLoader {
  // Keyed by table, run id and location. Core keys an entry by location alone. The rows read from
  // an equality delete file also depend on the projection they were read with. That can change
  // from one run to the next, so the run id goes in the key.
  private static final Cache<Key, Sized> CACHE =
      CacheBuilder.newBuilder()
          // Guava splits the weight cap among its segments and evicts an entry bigger than its
          // segment's share as soon as it goes in. One segment keeps the whole cap for every entry.
          .concurrencyLevel(1)
          .maximumWeight(RewriteOptions.CACHE_MAX_TOTAL_SIZE_BYTES)
          .<Key, Sized>weigher((key, value) -> (int) value.size)
          .expireAfterAccess(RewriteOptions.CACHE_EXPIRE_AFTER_ACCESS)
          .build();

  @AutoValue
  abstract static class Key {
    abstract String getTable();

    abstract String getRunId();

    abstract String getLocation();

    static Key of(String table, String runId, String location) {
      return new AutoValue_CachingDeleteLoader_Key(table, runId, location);
    }
  }

  private static class Sized {
    final @Nullable Object value;
    final long size;

    Sized(@Nullable Object value, long size) {
      this.value = value;
      this.size = size;
    }
  }

  private final String table;
  private final String runId;

  CachingDeleteLoader(Function<DeleteFile, InputFile> loadInputFile, String table, String runId) {
    super(loadInputFile);
    this.table = table;
    this.runId = runId;
  }

  /** Drops every entry that this worker cached for one run. */
  static void invalidate(String runId) {
    CACHE.asMap().keySet().removeIf(key -> key.getRunId().equals(runId));
  }

  @Override
  protected boolean canCache(long size) {
    return size < RewriteOptions.CACHE_MAX_ENTRY_SIZE_BYTES;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
    try {
      return (V)
          CACHE.get(Key.of(table, runId, key), () -> new Sized(valueSupplier.get(), valueSize))
              .value;
    } catch (ExecutionException | UncheckedExecutionException | ExecutionError e) {
      // Throw the load's own failure, as an uncached load would
      Throwable cause = MoreObjects.firstNonNull(e.getCause(), e);
      Throwables.throwIfUnchecked(cause);
      throw new RuntimeException(cause);
    }
  }
}
