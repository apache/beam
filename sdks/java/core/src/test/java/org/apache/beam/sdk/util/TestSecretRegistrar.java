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
package org.apache.beam.sdk.util;

import com.google.auto.service.AutoService;
import com.google.common.collect.ImmutableMap;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test {@link SecretRegistrar} for unit and cross-language tests.
 *
 * <ul>
 *   <li>{@code TestSecret}, e.g. {@code type:TestSecret;secret:my-value}, returns its {@code
 *       secret} parameter.
 *   <li>{@code CountingTestSecret}, e.g. {@code type:CountingTestSecret;secret:my-value}, returns
 *       its {@code secret} parameter and counts how often each value is fetched (see {@link
 *       #fetches(String)}). Use a unique value per test.
 * </ul>
 */
@AutoService(SecretRegistrar.class)
public class TestSecretRegistrar implements SecretRegistrar {
  private static final Map<String, AtomicInteger> FETCHES = new ConcurrentHashMap<>();

  /** Returns how often the {@code CountingTestSecret} with this value was fetched. */
  public static int fetches(String value) {
    AtomicInteger count = FETCHES.get(value);
    return count == null ? 0 : count.get();
  }

  @Override
  public Map<String, SecretFactory> getSecretFactories() {
    return ImmutableMap.of(
        "TestSecret",
        spec -> new RawSecret(spec.get("secret").getBytes(StandardCharsets.UTF_8)),
        "CountingTestSecret",
        spec -> new CountingSecret(String.valueOf(spec.get("secret"))));
  }

  private static class CountingSecret extends Secret {
    private final String value;

    CountingSecret(String value) {
      this.value = value;
    }

    @Override
    public byte[] getSecretBytes() {
      FETCHES.computeIfAbsent(value, v -> new AtomicInteger()).incrementAndGet();
      return value.getBytes(StandardCharsets.UTF_8);
    }
  }
}
