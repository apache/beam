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
package org.apache.beam.sdk.loadtests;

import com.google.common.hash.Funnel;
import com.google.common.hash.HashCode;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Minimal fast 64-bit {@link HashFunction} (SplitMix64) used by synthetic sources in load tests to
 * avoid spending worker CPU on heavier hashing algorithms.
 */
final class SimpleHashFunction implements HashFunction {

  private final long seedMix;

  SimpleHashFunction(int seed) {
    this.seedMix = ((long) seed) * 0x9E3779B97F4A7C15L;
  }

  private static long mix64(long z) {
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
    return z ^ (z >>> 31);
  }

  @Override
  public HashCode hashLong(long input) {
    return HashCode.fromLong(mix64(input ^ seedMix));
  }

  @Override
  public HashCode hashInt(int input) {
    return HashCode.fromLong(mix64(((long) input) ^ seedMix));
  }

  @Override
  public HashCode hashBytes(byte[] input) {
    return hashBytes(input, 0, input.length);
  }

  @Override
  public HashCode hashBytes(byte[] input, int off, int len) {
    long h = seedMix ^ len;
    int end = off + len;
    for (int i = off; i < end; i++) {
      h = (h * 31L) + (input[i] & 0xFFL);
    }
    return HashCode.fromLong(mix64(h));
  }

  @Override
  public HashCode hashBytes(ByteBuffer input) {
    return Hashing.farmHashFingerprint64().hashBytes(input);
  }

  @Override
  public HashCode hashUnencodedChars(CharSequence input) {
    return Hashing.farmHashFingerprint64().hashUnencodedChars(input);
  }

  @Override
  public HashCode hashString(CharSequence input, Charset charset) {
    return Hashing.farmHashFingerprint64().hashString(input, charset);
  }

  @Override
  public <T extends @Nullable Object> HashCode hashObject(T instance, Funnel<? super T> funnel) {
    return Hashing.farmHashFingerprint64().hashObject(instance, funnel);
  }

  @Override
  public Hasher newHasher() {
    return Hashing.farmHashFingerprint64().newHasher();
  }

  @Override
  public Hasher newHasher(int expectedInputSize) {
    return Hashing.farmHashFingerprint64().newHasher(expectedInputSize);
  }

  @Override
  public int bits() {
    return 64;
  }
}
