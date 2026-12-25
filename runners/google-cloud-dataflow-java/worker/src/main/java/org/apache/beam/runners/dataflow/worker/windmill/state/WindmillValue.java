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

import com.google.common.util.concurrent.Futures;
import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;

@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class WindmillValue<T> extends SimpleWindmillState implements ValueState<T> {
  private final StateNamespace namespace;
  private final InternedByteString stateKey;
  private final String stateFamily;
  private final Coder<T> coder;

  /** Whether we've modified the value since creation of this state. */
  private boolean modified = false;

  /** Whether the in memory value is the true value. */
  private boolean valueIsKnown = false;

  /**
   * Whether the persisted value in Windmill is known to be absent (empty). Updated only on
   * construction ({@code isNewKey}), completed backend read, and {@link #persistDirectly}.
   */
  private boolean knownEmptyInBackend;

  /** The size of the encoded value */
  private long cachedSize = -1;

  private T value;

  private ReadIndication readSinceLastPersist = ReadIndication.NOT_READ;

  WindmillValue(
      StateNamespace namespace,
      InternedByteString encodeKey,
      String stateFamily,
      Coder<T> coder,
      boolean isNewKey) {
    this.namespace = namespace;
    this.stateKey = encodeKey;
    this.stateFamily = stateFamily;
    this.coder = coder;
    this.knownEmptyInBackend = isNewKey;
    if (isNewKey) {
      this.valueIsKnown = true;
      this.value = null;
    }
  }

  @Override
  boolean isKnownEmptyInBackend() {
    return knownEmptyInBackend;
  }

  @Override
  ReadIndication consumeReadIndication() {
    ReadIndication read = readSinceLastPersist;
    readSinceLastPersist = ReadIndication.NOT_READ;
    return read;
  }

  @Nullable Object getCachedValueForSizing() {
    return valueIsKnown ? value : null;
  }

  @Override
  public void clear() {
    modified = true;
    valueIsKnown = true;
    cachedSize = -1;
    value = null;
  }

  @Override
  @SuppressWarnings("FutureReturnValueIgnored")
  public WindmillValue<T> readLater() {
    getFuture();
    return this;
  }

  @Override
  public T read() {
    if (valueIsKnown) {
      readSinceLastPersist = readSinceLastPersist.strongest(ReadIndication.READ);
      return value;
    }
    try (Closeable scope = scopedReadState()) {
      value = getFuture().get();
      valueIsKnown = true;
      knownEmptyInBackend = (value == null);
      readSinceLastPersist =
          readSinceLastPersist.strongest(
              value != null ? ReadIndication.READ_FETCHED : ReadIndication.READ);
      Integer decodedBytes = reader.getDecodedValueSize(stateKey.byteString(), stateFamily);
      if (decodedBytes != null) {
        cachedSize = (long) decodedBytes + stateKey.byteString().size();
      } else if (value == null) {
        cachedSize = stateKey.byteString().size();
      } else {
        cachedSize = -1;
      }
      return value;
    } catch (InterruptedException | ExecutionException | IOException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new RuntimeException("Unable to read value from state", e);
    }
  }

  @Override
  public void write(T value) {
    modified = true;
    valueIsKnown = true;
    cachedSize = -1;
    this.value = value;
  }

  @Override
  protected Windmill.WorkItemCommitRequest persistDirectly(WindmillStateCache.ForKeyAndFamily cache)
      throws IOException {
    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();
    persistDirectly(cache, commitBuilder);
    return commitBuilder.buildPartial();
  }

  @Override
  protected void persistDirectly(
      WindmillStateCache.ForKeyAndFamily cache,
      Windmill.WorkItemCommitRequest.Builder commitBuilder)
      throws IOException {
    if (!valueIsKnown) {
      // The value was never read, written or cleared.
      // Thus nothing to update in Windmill, and no need to add to global cache.
      return;
    }

    ByteString encoded = null;
    if (cachedSize == -1 || modified) {
      if (value == null) {
        encoded = ByteString.EMPTY;
      } else {
        ByteStringOutputStream stream = new ByteStringOutputStream();
        coder.encode(value, stream, Coder.Context.OUTER);
        encoded = stream.toByteString();
      }
      cachedSize = (long) encoded.size() + stateKey.byteString().size();
    }

    boolean emitUpdate =
        modified && !(cache.isWriteElisionEnabled() && knownEmptyInBackend && encoded.isEmpty());
    if (modified) {
      knownEmptyInBackend = encoded.isEmpty();
      modified = false;
    }

    // Place in cache to avoid a future read, unless the encoded payload exceeds this cell's budget.
    long payloadSize = Math.max(0L, cachedSize - stateKey.byteString().size());
    if (cache.isCacheHygieneEnabled()
        && payloadSize > cache.getMaxCellCacheBytes(namespace, stateKey)) {
      cache.remove(namespace, stateKey);
    } else {
      cache.put(namespace, stateKey, this, cachedSize);
    }

    if (!emitUpdate) {
      return;
    }

    // The value was written or cleared. Commit that change directly into the shared builder.
    commitBuilder
        .addValueUpdatesBuilder()
        .setTag(stateKey.byteString())
        .setStateFamily(stateFamily)
        .getValueBuilder()
        .setData(encoded)
        .setTimestamp(Long.MAX_VALUE);
  }

  private Future<T> getFuture() {
    // WindmillStateReader guarantees that we can ask for a future for a particular tag multiple
    // times and it will efficiently be reused.
    return valueIsKnown
        ? Futures.immediateFuture(value)
        : reader.valueFuture(stateKey.byteString(), stateFamily, coder);
  }
}
