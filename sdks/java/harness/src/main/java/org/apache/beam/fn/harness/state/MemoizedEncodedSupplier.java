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
package org.apache.beam.fn.harness.state;

import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.LengthPrefixCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.ShardedKey;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Memoizes encoded {@link ByteString} representations of the current key or window within a bundle,
 * using structural {@code byte[]} equality, supported composite structural codings, or {@link
 * Coder#consistentWithEquals()} so decoded duplicates do not trigger redundant re-encoding.
 *
 * <p>Caching is structured in two bundle-scoped levels to keep the common single-key/window path
 * allocation-free while still avoiding re-encoding when keys or windows interleave:
 *
 * <ul>
 *   <li><b>L1 (single-slot cache):</b> Tracks only the most recently encoded value ({@link
 *       #memoizedResult} and its mode-specific match state). Serves single-key and run-grouped
 *       bundles with zero map allocation/lookup overhead and, for {@code byte[]}, zero defensive
 *       cloning.
 *   <li><b>L2 (lazy bounded LRU {@code LinkedHashMap}, {@link #encodedValuesCache}):</b> Allocated
 *       only after a second distinct value appears in a bundle and bounded to {@link
 *       #MAX_CACHED_ENTRIES} entries via access-ordered LRU eviction so interleaved keys or sliding
 *       windows avoid repeated L1 misses without unbounded growth in high-cardinality bundles. On
 *       the first L1 miss of a bundle, the previous L1 entry is seeded into L2 before inserting the
 *       new entry; L2 hits promote the matched entry back into L1. {@link Mode#IDENTITY_FALLBACK}
 *       uses L1 only.
 * </ul>
 *
 * <p>At bundle end, {@link #reset()} clears L1 and clears L2.
 */
final class MemoizedEncodedSupplier<T> implements Supplier<ByteString> {
  @VisibleForTesting static final int MAX_CACHED_ENTRIES = 64;
  private static final Object NULL_SENTINEL = new Object();

  private enum Mode {
    BYTE_ARRAY,
    CONSISTENT_WITH_EQUALS,
    STRUCTURAL_COMPOSITE,
    IDENTITY_FALLBACK
  }

  /**
   * Reusable {@link ByteStringOutputStream} holder that resets partial writes on failure and drops
   * buffers that grow beyond {@link #MAX_RETAINED_BYTES} so cached bundle processors do not retain
   * oversized byte arrays indefinitely.
   */
  static final class EncodingBuffer {
    static final int MAX_RETAINED_BYTES = 4096;

    interface Encoder {
      void encode(ByteStringOutputStream out) throws IOException;
    }

    private @Nullable ByteStringOutputStream buffer;

    ByteString encode(Encoder encoder) {
      ByteStringOutputStream out = buffer;
      if (out == null) {
        out = new ByteStringOutputStream();
        buffer = out;
      }
      boolean clean = false;
      try {
        encoder.encode(out);
        if (out.size() > MAX_RETAINED_BYTES) {
          // Drop the buffer instead of calling toByteStringAndReset(), which would allocate a new
          // oversized backing array when wrapping the existing chunk.
          buffer = null;
          clean = true;
          return out.toByteString();
        }
        ByteString result = out.toByteStringAndReset();
        clean = true;
        return result;
      } catch (IOException e) {
        throw new IllegalStateException(e);
      } finally {
        if (!clean) {
          if (out.size() > MAX_RETAINED_BYTES) {
            buffer = null;
          } else {
            out.reset();
          }
        }
      }
    }
  }

  private abstract static class ByteArrayCacheKey {
    byte @Nullable [] bytes;
    int hash;

    @Override
    public final int hashCode() {
      return hash;
    }

    @Override
    public final boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ByteArrayCacheKey)) {
        return false;
      }
      ByteArrayCacheKey other = (ByteArrayCacheKey) o;
      return hash == other.hash && Arrays.equals(bytes, other.bytes);
    }
  }

  private static final class ImmutableByteArrayKey extends ByteArrayCacheKey {
    ImmutableByteArrayKey(byte[] bytes) {
      this.bytes = bytes;
      this.hash = Arrays.hashCode(bytes);
    }
  }

  private static final class MutableByteArrayLookupKey extends ByteArrayCacheKey {
    void set(byte[] bytes) {
      this.bytes = bytes;
      this.hash = Arrays.hashCode(bytes);
    }

    void reset() {
      this.bytes = null;
      this.hash = 0;
    }
  }

  private final Supplier<T> argSupplier;
  private final @Nullable Coder<?> coder;
  private final Function<T, ByteString> encodeFn;
  private final Mode mode;

  // L1 single-slot cache state (most recently encoded entry in the current bundle).
  private @Nullable T memoizedArg;
  private @Nullable Object memoizedStructuralKey;
  private @Nullable ByteString memoizedResult;
  private int memoizedByteArrayLength;
  private boolean initialized;

  // L2 bundle-scoped LRU cache, allocated lazily when a second distinct value appears in a bundle
  // and bounded to MAX_CACHED_ENTRIES, paired with a reusable zero-allocation lookup key for
  // probing byte[] keys.
  private @Nullable Map<Object, ByteString> encodedValuesCache;
  private @Nullable MutableByteArrayLookupKey byteArrayLookupProbe;

  static <K> MemoizedEncodedSupplier<K> forKey(
      Supplier<K> currentKeySupplier, @Nullable Coder<K> keyCoder, EncodingBuffer encodingBuffer) {
    if (keyCoder == null) {
      return new MemoizedEncodedSupplier<>(
          currentKeySupplier,
          null,
          key -> {
            throw new IllegalStateException(
                "Accessing state in unkeyed context, no key coder available");
          });
    }
    return new MemoizedEncodedSupplier<>(
        currentKeySupplier,
        keyCoder,
        key -> encodingBuffer.encode(out -> encodeNested(keyCoder, key, out)));
  }

  static MemoizedEncodedSupplier<BoundedWindow> forWindow(
      Supplier<BoundedWindow> currentWindowSupplier,
      Coder<BoundedWindow> windowCoder,
      EncodingBuffer encodingBuffer) {
    return new MemoizedEncodedSupplier<>(
        currentWindowSupplier,
        windowCoder,
        window -> encodingBuffer.encode(out -> windowCoder.encode(window, out)));
  }

  @SuppressWarnings("deprecation") // Coder.encode(T, OutputStream, Context) is deprecated
  private static <K> void encodeNested(Coder<K> coder, K value, ByteStringOutputStream out)
      throws IOException {
    coder.encode(value, out, Coder.Context.NESTED);
  }

  private static Map<Object, ByteString> createL2Cache() {
    return new LinkedHashMap<Object, ByteString>(16, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<Object, ByteString> eldest) {
        return size() > MAX_CACHED_ENTRIES;
      }
    };
  }

  @VisibleForTesting
  int getL2CacheSize() {
    return encodedValuesCache == null ? 0 : encodedValuesCache.size();
  }

  MemoizedEncodedSupplier(
      Supplier<T> argSupplier, @Nullable Coder<T> coder, Function<T, ByteString> encodeFn) {
    this.argSupplier = argSupplier;
    this.coder = coder;
    this.encodeFn = encodeFn;
    if (coder != null && unwrapLengthPrefix(coder) instanceof ByteArrayCoder) {
      this.mode = Mode.BYTE_ARRAY;
    } else if (coder != null && isConsistentWithEqualsOrVoid(coder)) {
      this.mode = Mode.CONSISTENT_WITH_EQUALS;
    } else if (coder != null && isSupportedCompositeCoder(coder)) {
      this.mode = Mode.STRUCTURAL_COMPOSITE;
    } else {
      this.mode = Mode.IDENTITY_FALLBACK;
    }
  }

  @Override
  public ByteString get() {
    T currentArg = argSupplier.get();
    switch (mode) {
      case BYTE_ARRAY:
        return getByteArray(currentArg);
      case CONSISTENT_WITH_EQUALS:
        return getConsistentWithEquals(currentArg);
      case STRUCTURAL_COMPOSITE:
        return getStructuralComposite(currentArg);
      case IDENTITY_FALLBACK:
      default:
        return getIdentityFallback(currentArg);
    }
  }

  private ByteString getByteArray(T currentArg) {
    if (!(currentArg instanceof byte[])) {
      return encodeFn.apply(currentArg);
    }
    byte[] currentBytes = (byte[]) currentArg;
    if (!initialized) {
      // L1 cold populate: retain only the encoded ByteString and raw length (the unencoded bytes
      // remain at the tail of memoizedResult, avoiding a defensive byte[] clone or L2 map).
      ByteString encoded = encodeFn.apply(currentArg);
      this.memoizedByteArrayLength = currentBytes.length;
      this.memoizedResult = encoded;
      this.initialized = true;
      return encoded;
    }
    @Nullable ByteString currentResult = this.memoizedResult;
    if (currentResult != null
        && matchesMemoizedEncodedByteArray(currentBytes, memoizedByteArrayLength, currentResult)) {
      // L1 hit.
      return currentResult;
    }
    @Nullable Map<Object, ByteString> existingCache = this.encodedValuesCache;
    if (existingCache != null && !existingCache.isEmpty()) {
      // L2 probe using a reusable mutable lookup key to avoid byte[] cloning on lookup; on a hit,
      // promote back into L1.
      @Nullable MutableByteArrayLookupKey probe = this.byteArrayLookupProbe;
      if (probe == null) {
        probe = new MutableByteArrayLookupKey();
        this.byteArrayLookupProbe = probe;
      }
      @Nullable ByteString cached;
      probe.set(currentBytes);
      try {
        cached = existingCache.get(probe);
      } finally {
        probe.reset();
      }
      if (cached != null) {
        this.memoizedByteArrayLength = currentBytes.length;
        this.memoizedResult = cached;
        return cached;
      }
    }
    // L1 + L2 miss: lazily initialize L2, backfill the first L1 entry if L2 is still empty,
    // store an immutable cloned key in L2, and promote the new entry into L1.
    ByteString encoded = encodeFn.apply(currentArg);
    Map<Object, ByteString> l2Cache;
    if (existingCache == null) {
      l2Cache = createL2Cache();
      this.encodedValuesCache = l2Cache;
    } else {
      l2Cache = existingCache;
    }
    if (l2Cache.isEmpty()) {
      seedPreviousByteArrayEntry(l2Cache);
    }
    l2Cache.put(new ImmutableByteArrayKey(currentBytes.clone()), encoded);
    this.memoizedByteArrayLength = currentBytes.length;
    this.memoizedResult = encoded;
    return encoded;
  }

  /**
   * Backfills the first L1 {@code byte[]} entry into L2 when transitioning to multi-key caching.
   * Because L1 avoids cloning the caller's {@code byte[]}, the raw bytes are recovered from the
   * tail of {@link #memoizedResult} after stripping any leading varint length-prefix bytes added by
   * {@link ByteArrayCoder} (in {@code NESTED} context) or outer {@link LengthPrefixCoder}s.
   */
  private void seedPreviousByteArrayEntry(Map<Object, ByteString> cache) {
    @Nullable ByteString prevResult = this.memoizedResult;
    if (prevResult == null) {
      return;
    }
    int prevPrefixLen = prevResult.size() - memoizedByteArrayLength;
    if (prevPrefixLen >= 0) {
      byte[] prevBytes = prevResult.substring(prevPrefixLen).toByteArray();
      cache.put(new ImmutableByteArrayKey(prevBytes), prevResult);
    }
  }

  private ByteString getConsistentWithEquals(T currentArg) {
    if (!initialized) {
      ByteString encoded = encodeFn.apply(currentArg);
      this.memoizedArg = currentArg;
      this.memoizedResult = encoded;
      this.initialized = true;
      return encoded;
    }
    @Nullable ByteString currentResult = this.memoizedResult;
    if (currentResult != null && Objects.equals(currentArg, memoizedArg)) {
      this.memoizedArg = currentArg;
      return currentResult;
    }
    Object lookupKey = currentArg == null ? NULL_SENTINEL : currentArg;
    @Nullable Map<Object, ByteString> existingCache = this.encodedValuesCache;
    if (existingCache != null && !existingCache.isEmpty()) {
      @Nullable ByteString cached = existingCache.get(lookupKey);
      if (cached != null) {
        this.memoizedArg = currentArg;
        this.memoizedResult = cached;
        return cached;
      }
    }
    ByteString encoded = encodeFn.apply(currentArg);
    Map<Object, ByteString> l2Cache;
    if (existingCache == null) {
      l2Cache = createL2Cache();
      this.encodedValuesCache = l2Cache;
    } else {
      l2Cache = existingCache;
    }
    if (l2Cache.isEmpty() && currentResult != null) {
      @Nullable T prevArg = this.memoizedArg;
      Object prevKey = prevArg == null ? NULL_SENTINEL : prevArg;
      l2Cache.put(prevKey, currentResult);
    }
    l2Cache.put(lookupKey, encoded);
    this.memoizedArg = currentArg;
    this.memoizedResult = encoded;
    return encoded;
  }

  private ByteString getStructuralComposite(T currentArg) {
    Coder<?> localCoder = this.coder;
    if (localCoder == null) {
      return encodeFn.apply(currentArg);
    }
    if (!initialized) {
      ByteString encoded = encodeFn.apply(currentArg);
      if (canBuildStructuralKey(localCoder, currentArg)) {
        this.memoizedStructuralKey = toStructuralKey(localCoder, currentArg, true);
      } else {
        this.memoizedStructuralKey = null;
      }
      this.memoizedResult = encoded;
      this.initialized = true;
      return encoded;
    }
    @Nullable ByteString currentResult = this.memoizedResult;
    if (currentResult != null
        && matchesStructuralKey(localCoder, currentArg, memoizedStructuralKey)) {
      return currentResult;
    }
    if (!canBuildStructuralKey(localCoder, currentArg)) {
      ByteString encoded = encodeFn.apply(currentArg);
      this.memoizedStructuralKey = null;
      this.memoizedResult = encoded;
      return encoded;
    }
    @Nullable Map<Object, ByteString> existingCache = this.encodedValuesCache;
    if (existingCache != null && !existingCache.isEmpty()) {
      Object lookupKey = toStructuralKey(localCoder, currentArg, false);
      @Nullable ByteString cached = existingCache.get(lookupKey);
      if (cached != null) {
        this.memoizedStructuralKey = toStructuralKey(localCoder, currentArg, true);
        this.memoizedResult = cached;
        return cached;
      }
    }
    ByteString encoded = encodeFn.apply(currentArg);
    Object immutableKey = toStructuralKey(localCoder, currentArg, true);
    Map<Object, ByteString> l2Cache;
    if (existingCache == null) {
      l2Cache = createL2Cache();
      this.encodedValuesCache = l2Cache;
    } else {
      l2Cache = existingCache;
    }
    @Nullable Object prevStructuralKey = this.memoizedStructuralKey;
    if (l2Cache.isEmpty() && prevStructuralKey != null && currentResult != null) {
      l2Cache.put(prevStructuralKey, currentResult);
    }
    l2Cache.put(immutableKey, encoded);
    this.memoizedStructuralKey = immutableKey;
    this.memoizedResult = encoded;
    return encoded;
  }

  private ByteString getIdentityFallback(T currentArg) {
    if (!initialized) {
      ByteString encoded = encodeFn.apply(currentArg);
      this.memoizedArg = currentArg;
      this.memoizedResult = encoded;
      this.initialized = true;
      return encoded;
    }
    @Nullable ByteString currentResult = this.memoizedResult;
    if (currentResult != null && currentArg == memoizedArg) {
      return currentResult;
    }
    ByteString encoded = encodeFn.apply(currentArg);
    if (currentResult != null && encoded.equals(currentResult)) {
      encoded = currentResult;
    }
    this.memoizedArg = currentArg;
    this.memoizedResult = encoded;
    return encoded;
  }

  void reset() {
    this.memoizedArg = null;
    this.memoizedStructuralKey = null;
    this.memoizedResult = null;
    this.memoizedByteArrayLength = 0;
    this.initialized = false;
    @Nullable MutableByteArrayLookupKey probe = this.byteArrayLookupProbe;
    if (probe != null) {
      probe.reset();
    }
    @Nullable Map<Object, ByteString> existingCache = this.encodedValuesCache;
    if (existingCache != null && !existingCache.isEmpty()) {
      existingCache.clear();
    }
  }

  private static Coder<?> unwrapLengthPrefix(Coder<?> coder) {
    Coder<?> current = coder;
    while (current instanceof LengthPrefixCoder) {
      current = ((LengthPrefixCoder<?>) current).getValueCoder();
    }
    return current;
  }

  private static boolean isConsistentWithEqualsOrVoid(Coder<?> coder) {
    if (coder instanceof VoidCoder || coder.consistentWithEquals()) {
      return true;
    }
    if (coder instanceof LengthPrefixCoder) {
      return isConsistentWithEqualsOrVoid(((LengthPrefixCoder<?>) coder).getValueCoder());
    }
    return false;
  }

  private static boolean isSupportedCompositeCoder(Coder<?> coder) {
    Coder<?> unwrapped = unwrapLengthPrefix(coder);
    if (unwrapped.consistentWithEquals()
        || unwrapped instanceof VoidCoder
        || unwrapped instanceof ByteArrayCoder) {
      return true;
    }
    if (unwrapped instanceof NullableCoder) {
      return isSupportedCompositeCoder(((NullableCoder<?>) unwrapped).getValueCoder());
    }
    if (unwrapped instanceof KvCoder) {
      KvCoder<?, ?> kvCoder = (KvCoder<?, ?>) unwrapped;
      return isSupportedCompositeCoder(kvCoder.getKeyCoder())
          && isSupportedCompositeCoder(kvCoder.getValueCoder());
    }
    if (unwrapped instanceof ShardedKey.Coder) {
      return isSupportedCompositeCoder(((ShardedKey.Coder<?>) unwrapped).getKeyCoder());
    }
    return false;
  }

  /**
   * Compares {@code currentBytes} against the immutable raw suffix of {@code encoded} (after any
   * leading length-prefix bytes) so L1 hits require no {@code byte[]} clone and are immune to
   * caller mutation of earlier arrays.
   */
  private static boolean matchesMemoizedEncodedByteArray(
      byte[] currentBytes, int memoizedLen, @Nullable ByteString encoded) {
    if (encoded == null || currentBytes.length != memoizedLen) {
      return false;
    }
    int prefixLen = encoded.size() - memoizedLen;
    if (prefixLen < 0) {
      return false;
    }
    for (int i = 0; i < memoizedLen; i++) {
      if (encoded.byteAt(prefixLen + i) != currentBytes[i]) {
        return false;
      }
    }
    return true;
  }

  private static boolean canBuildStructuralKey(Coder<?> coder, @Nullable Object value) {
    Coder<?> unwrapped = unwrapLengthPrefix(coder);
    if (unwrapped instanceof NullableCoder) {
      return value == null
          || canBuildStructuralKey(((NullableCoder<?>) unwrapped).getValueCoder(), value);
    }
    if (unwrapped instanceof VoidCoder) {
      return value == null;
    }
    if (value == null) {
      return false;
    }
    if (unwrapped.consistentWithEquals()) {
      return true;
    }
    if (unwrapped instanceof ByteArrayCoder) {
      return value instanceof byte[];
    }
    if (unwrapped instanceof KvCoder) {
      if (!(value instanceof KV)) {
        return false;
      }
      KvCoder<?, ?> kvCoder = (KvCoder<?, ?>) unwrapped;
      KV<?, ?> kv = (KV<?, ?>) value;
      return canBuildStructuralKey(kvCoder.getKeyCoder(), kv.getKey())
          && canBuildStructuralKey(kvCoder.getValueCoder(), kv.getValue());
    }
    if (unwrapped instanceof ShardedKey.Coder) {
      if (!(value instanceof ShardedKey)) {
        return false;
      }
      return canBuildStructuralKey(
          ((ShardedKey.Coder<?>) unwrapped).getKeyCoder(), ((ShardedKey<?>) value).getKey());
    }
    return false;
  }

  @SuppressWarnings("unchecked")
  private static <K> Object shardedKeyStructuralValue(ShardedKey.Coder<K> coder, Object value) {
    return coder.structuralValue((ShardedKey<K>) value);
  }

  private static Object toStructuralKey(Coder<?> coder, @Nullable Object value, boolean copyBytes) {
    Coder<?> unwrapped = unwrapLengthPrefix(coder);
    if (unwrapped instanceof NullableCoder) {
      if (value == null) {
        return NULL_SENTINEL;
      }
      return toStructuralKey(((NullableCoder<?>) unwrapped).getValueCoder(), value, copyBytes);
    }
    if (unwrapped instanceof VoidCoder) {
      return NULL_SENTINEL;
    }
    if (value == null) {
      throw new IllegalStateException("Unexpected null value for coder: " + coder);
    }
    if (unwrapped.consistentWithEquals()) {
      return value;
    }
    if (unwrapped instanceof ByteArrayCoder) {
      if (!(value instanceof byte[])) {
        throw new IllegalStateException("Expected byte[] value for coder: " + coder);
      }
      byte[] bytes = (byte[]) value;
      return new ImmutableByteArrayKey(copyBytes ? bytes.clone() : bytes);
    }
    if (unwrapped instanceof KvCoder) {
      if (!(value instanceof KV)) {
        throw new IllegalStateException("Expected KV value for coder: " + coder);
      }
      KvCoder<?, ?> kvCoder = (KvCoder<?, ?>) unwrapped;
      KV<?, ?> kv = (KV<?, ?>) value;
      return KV.of(
          toStructuralKey(kvCoder.getKeyCoder(), kv.getKey(), copyBytes),
          toStructuralKey(kvCoder.getValueCoder(), kv.getValue(), copyBytes));
    }
    if (unwrapped instanceof ShardedKey.Coder) {
      if (!(value instanceof ShardedKey)) {
        throw new IllegalStateException("Expected ShardedKey value for coder: " + coder);
      }
      return shardedKeyStructuralValue((ShardedKey.Coder<?>) unwrapped, value);
    }
    throw new IllegalStateException("Unsupported coder for structural key: " + coder);
  }

  private static boolean matchesStructuralKey(
      Coder<?> coder, @Nullable Object currentArg, @Nullable Object storedKey) {
    if (storedKey == null) {
      return false;
    }
    Coder<?> unwrapped = unwrapLengthPrefix(coder);
    if (unwrapped instanceof NullableCoder) {
      if (currentArg == null) {
        return storedKey == NULL_SENTINEL;
      }
      if (storedKey == NULL_SENTINEL) {
        return false;
      }
      return matchesStructuralKey(
          ((NullableCoder<?>) unwrapped).getValueCoder(), currentArg, storedKey);
    }
    if (unwrapped instanceof VoidCoder) {
      return currentArg == null && storedKey == NULL_SENTINEL;
    }
    if (currentArg == null) {
      return false;
    }
    if (unwrapped.consistentWithEquals()) {
      return currentArg.equals(storedKey);
    }
    if (unwrapped instanceof ByteArrayCoder) {
      return currentArg instanceof byte[]
          && storedKey instanceof ByteArrayCacheKey
          && Arrays.equals((byte[]) currentArg, ((ByteArrayCacheKey) storedKey).bytes);
    }
    if (unwrapped instanceof KvCoder) {
      if (!(currentArg instanceof KV) || !(storedKey instanceof KV)) {
        return false;
      }
      KvCoder<?, ?> kvCoder = (KvCoder<?, ?>) unwrapped;
      KV<?, ?> currentKv = (KV<?, ?>) currentArg;
      KV<?, ?> storedKv = (KV<?, ?>) storedKey;
      return matchesStructuralKey(kvCoder.getKeyCoder(), currentKv.getKey(), storedKv.getKey())
          && matchesStructuralKey(
              kvCoder.getValueCoder(), currentKv.getValue(), storedKv.getValue());
    }
    if (unwrapped instanceof ShardedKey.Coder) {
      if (!(currentArg instanceof ShardedKey)) {
        return false;
      }
      return shardedKeyStructuralValue((ShardedKey.Coder<?>) unwrapped, currentArg)
          .equals(storedKey);
    }
    return false;
  }
}
