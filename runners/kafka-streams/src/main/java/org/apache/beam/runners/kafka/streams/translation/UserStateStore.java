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
package org.apache.beam.runners.kafka.streams.translation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.beam.runners.core.LateDataUtils;
import org.apache.beam.runners.fnexecution.state.StateRequestHandlers;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * The user state of one stateful stage, backed by Kafka Streams stores.
 *
 * <p>The SDK harness sends its state requests on its own threads while a bundle is running, but a
 * Kafka Streams store may only be written from the processing thread. So a bundle's writes are
 * buffered here, its reads see the store with those writes applied, and {@link #flush} moves them
 * to the store once the bundle has closed. That also keeps a commit in the middle of a bundle from
 * persisting state whose outputs have not been forwarded yet.
 *
 * <p>Each cell is one entry, keyed by {@code len|key len|window len|stateId}. Its value is the
 * encoded contents exactly as the harness sent them. The cleanup store holds {@code expiry|cell}
 * for every cell in a window that can expire, so that expired cells are found with a range scan. It
 * also holds the watermark those cells were deleted at, because a restarted task has to know which
 * windows are gone before its upstream reports a watermark again.
 */
class UserStateStore
    implements StateRequestHandlers.BagUserStateHandlerFactory<
        ByteString, ByteString, BoundedWindow> {

  /** The cleanup store is a set; only its keys carry information. */
  private static final byte[] EMPTY_VALUE = new byte[0];

  /** The cleanup store's entry for the watermark. Too short to be a cleanup key. */
  static final byte[] WATERMARK_KEY = new byte[1];

  private final KeyValueStore<byte[], byte[]> store;
  private final KeyValueStore<byte[], byte[]> cleanupStore;
  private final Duration allowedLateness;
  private Instant watermark;

  /** The open bundle's writes, by cell key. Guarded by {@code this}. */
  private final Map<ByteString, PendingWrite> pendingWrites = new HashMap<>();

  UserStateStore(
      KeyValueStore<byte[], byte[]> store,
      KeyValueStore<byte[], byte[]> cleanupStore,
      Duration allowedLateness) {
    this.store = store;
    this.cleanupStore = cleanupStore;
    this.allowedLateness = allowedLateness;
    byte @Nullable [] stored = cleanupStore.get(WATERMARK_KEY);
    this.watermark =
        stored == null
            ? BoundedWindow.TIMESTAMP_MIN_VALUE
            : new Instant(StoreKeys.readTimestamp(stored, 0));
  }

  /** What the open bundle did to one cell. */
  private static final class PendingWrite {
    final Instant expiry;
    boolean cleared;
    ByteString appended = ByteString.EMPTY;

    PendingWrite(Instant expiry) {
      this.expiry = expiry;
    }
  }

  /** Whether the watermark has passed the point where {@code window} still accepts elements. */
  boolean isExpired(BoundedWindow window) {
    return expiry(window).isBefore(watermark);
  }

  private Instant expiry(BoundedWindow window) {
    return LateDataUtils.garbageCollectionTime(window, allowedLateness);
  }

  // The transform id is not part of the key because the fuser puts at most one stateful transform
  // in a stage.
  @Override
  public StateRequestHandlers.BagUserStateHandler<ByteString, ByteString, BoundedWindow>
      forUserState(
          String pTransformId,
          String userStateId,
          Coder<ByteString> keyCoder,
          Coder<ByteString> valueCoder,
          Coder<BoundedWindow> windowCoder) {
    byte[] stateId = ByteString.copyFromUtf8(userStateId).toByteArray();
    return new StateRequestHandlers.BagUserStateHandler<ByteString, ByteString, BoundedWindow>() {
      @Override
      public Iterable<ByteString> get(ByteString key, BoundedWindow window) {
        return Collections.singletonList(read(cellKey(key, window)));
      }

      @Override
      public void append(ByteString key, BoundedWindow window, Iterator<ByteString> values) {
        UserStateStore.this.append(cellKey(key, window), expiry(window), values);
      }

      @Override
      public void clear(ByteString key, BoundedWindow window) {
        UserStateStore.this.clear(cellKey(key, window), expiry(window));
      }

      private ByteString cellKey(ByteString key, BoundedWindow window) {
        byte[] keyBytes = key.toByteArray();
        byte[] windowBytes;
        try {
          windowBytes = CoderUtils.encodeToByteArray(windowCoder, window);
        } catch (CoderException e) {
          throw new RuntimeException("Failed to encode the window of state " + userStateId, e);
        }
        byte[] cellKey =
            new byte
                [StoreKeys.segmentLength(keyBytes)
                    + StoreKeys.segmentLength(windowBytes)
                    + StoreKeys.segmentLength(stateId)];
        int offset = StoreKeys.writeSegment(cellKey, 0, keyBytes);
        offset = StoreKeys.writeSegment(cellKey, offset, windowBytes);
        StoreKeys.writeSegment(cellKey, offset, stateId);
        return ByteString.copyFrom(cellKey);
      }
    };
  }

  private synchronized ByteString read(ByteString cellKey) {
    PendingWrite write = pendingWrites.get(cellKey);
    return write == null ? stored(cellKey) : contentsAfter(cellKey, write);
  }

  private synchronized void append(
      ByteString cellKey, Instant expiry, Iterator<ByteString> values) {
    PendingWrite write = pendingWrites.computeIfAbsent(cellKey, k -> new PendingWrite(expiry));
    while (values.hasNext()) {
      write.appended = write.appended.concat(values.next());
    }
  }

  private synchronized void clear(ByteString cellKey, Instant expiry) {
    PendingWrite write = pendingWrites.computeIfAbsent(cellKey, k -> new PendingWrite(expiry));
    write.cleared = true;
    write.appended = ByteString.EMPTY;
  }

  private ByteString contentsAfter(ByteString cellKey, PendingWrite write) {
    return write.cleared ? write.appended : stored(cellKey).concat(write.appended);
  }

  private ByteString stored(ByteString cellKey) {
    byte @Nullable [] value = store.get(cellKey.toByteArray());
    return value == null ? ByteString.EMPTY : ByteString.copyFrom(value);
  }

  /** Applies the closed bundle's writes. Must be called on the processing thread. */
  synchronized void flush() {
    pendingWrites.forEach(
        (cellKey, write) -> {
          byte[] cell = cellKey.toByteArray();
          ByteString contents = contentsAfter(cellKey, write);
          // State in the global window lives as long as the pipeline, so it needs no cleanup entry.
          boolean expires = write.expiry.isBefore(GlobalWindow.INSTANCE.maxTimestamp());
          if (contents.isEmpty()) {
            store.delete(cell);
            if (expires) {
              cleanupStore.delete(cleanupKey(write.expiry, cell));
            }
          } else {
            store.put(cell, contents.toByteArray());
            if (expires) {
              cleanupStore.putIfAbsent(cleanupKey(write.expiry, cell), EMPTY_VALUE);
            }
          }
        });
    pendingWrites.clear();
  }

  /**
   * Moves the watermark up to {@code advanced} and deletes the state of every window that has now
   * expired. Must be called on the processing thread, with no bundle open.
   */
  void advanceWatermark(Instant advanced) {
    if (!advanced.isAfter(watermark)) {
      // After a restart the upstream can report less than what was stored.
      return;
    }
    watermark = advanced;
    // A bare timestamp sorts before every entry that has that timestamp, so this range holds
    // exactly the entries that expire before the watermark.
    byte[] end = new byte[StoreKeys.TIMESTAMP_BYTES];
    StoreKeys.writeTimestamp(end, 0, watermark.getMillis());
    cleanupStore.put(WATERMARK_KEY, end);
    List<byte[]> expired = new ArrayList<>();
    try (KeyValueIterator<byte[], byte[]> it =
        cleanupStore.range(new byte[StoreKeys.TIMESTAMP_BYTES], end)) {
      while (it.hasNext()) {
        expired.add(it.next().key);
      }
    }
    for (byte[] cleanupKey : expired) {
      byte[] cell = new byte[cleanupKey.length - StoreKeys.TIMESTAMP_BYTES];
      System.arraycopy(cleanupKey, StoreKeys.TIMESTAMP_BYTES, cell, 0, cell.length);
      store.delete(cell);
      cleanupStore.delete(cleanupKey);
    }
  }

  private static byte[] cleanupKey(Instant expiry, byte[] cell) {
    byte[] key = new byte[StoreKeys.TIMESTAMP_BYTES + cell.length];
    int offset = StoreKeys.writeTimestamp(key, 0, expiry.getMillis());
    System.arraycopy(cell, 0, key, offset, cell.length);
    return key;
  }
}
