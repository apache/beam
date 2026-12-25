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
import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.Future;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Abstract base class for all Windmill state.
 *
 * <p>Note that these are not thread safe; each state object is associated with a key and thus only
 * accessed by a single thread at once.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
@NotThreadSafe
abstract class WindmillState {
  protected Supplier<Closeable> scopedReadStateSupplier;
  protected WindmillStateReader reader;

  /**
   * Registers any backend reads that {@link #persist} will perform synchronously, so multiple state
   * objects share a single fetch round before the first blocking persist call executes.
   */
  void prefetchBeforePersist() {}

  /**
   * Return an asynchronously computed {@link Windmill.WorkItemCommitRequest}. The request should be
   * of a form that can be merged with others (only add to repeated fields).
   */
  abstract Future<Windmill.WorkItemCommitRequest> persist(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException;

  /**
   * Persists this state directly into {@code commitBuilder} when synchronous (returning {@code
   * null}), or returns a {@link Future} whose result must be merged into {@code commitBuilder}.
   */
  @Nullable Future<Windmill.WorkItemCommitRequest> persistInto(
      WindmillStateCache.ForKeyAndFamily cache,
      Windmill.WorkItemCommitRequest.Builder commitBuilder)
      throws IOException {
    return persist(cache);
  }

  /** Prepare this (possibly reused from cache) state for reading from {@code reader} if needed. */
  void initializeForWorkItem(
      WindmillStateReader reader, Supplier<Closeable> scopedReadStateSupplier) {
    this.reader = reader;
    this.scopedReadStateSupplier = scopedReadStateSupplier;
  }

  /**
   * This (now cached) state should never need to interact with the reader until the next work item.
   * Clear it to prevent space leaks. The reader will be reset by {@link #initializeForWorkItem}
   * upon the next work item.
   */
  void cleanupAfterWorkItem() {
    this.reader = null;
    this.scopedReadStateSupplier = null;
  }

  /**
   * Returns {@code true} if the persisted backend state of this cell is known to be empty. Must
   * reflect persisted state only (updated on creation for a new key, completed read, or persist —
   * never solely on an uncommitted local {@code clear()}).
   */
  boolean isKnownEmptyInBackend() {
    return false;
  }

  /** How a cell's prior contents were used since the cache last asked. Ordered by strength. */
  enum ReadIndication {
    /** The cell was only written, appended to or cleared. */
    NOT_READ,
    /** The cell does not track reads. */
    UNTRACKED,
    /** The cell was read. */
    READ,
    /** The cell was read, which required fetching existing contents from Windmill. */
    READ_FETCHED;

    ReadIndication strongest(ReadIndication other) {
      return compareTo(other) >= 0 ? this : other;
    }
  }

  /**
   * Returns how this cell's prior contents were used since the cache last asked, and resets that
   * indication. Used by {@link TieredWindmillStateCache} to tell state that is read again from
   * state that is only written.
   */
  ReadIndication consumeReadIndication() {
    return ReadIndication.UNTRACKED;
  }

  /**
   * Attempts to trim cached entries from this state cell in place to free at least {@code
   * bytesToFree} bytes, returning the number of bytes actually freed (0 if not shrinkable or if no
   * entries could be trimmed). Called only on persisted cached cells under cache eviction lock.
   */
  long shrinkBy(long bytesToFree) {
    return 0L;
  }

  /**
   * Returns {@code true} if this state cell still carries enough cached information to remain in
   * the cache after an in-place {@link #shrinkBy(long)} call.
   */
  boolean shouldRetainInCache() {
    return true;
  }

  Closeable scopedReadState() {
    return scopedReadStateSupplier.get();
  }
}
