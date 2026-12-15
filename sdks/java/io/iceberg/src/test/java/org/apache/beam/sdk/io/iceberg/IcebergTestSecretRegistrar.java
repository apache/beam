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
package org.apache.beam.sdk.io.iceberg;

import com.google.auto.service.AutoService;
import com.google.common.collect.ImmutableMap;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.util.RawSecret;
import org.apache.beam.sdk.util.Secret;
import org.apache.beam.sdk.util.SecretRegistrar;

/**
 * Registers secret types for Iceberg tests:
 *
 * <ul>
 *   <li>{@code CountingTestSecret}, e.g. {@code ${type:CountingTestSecret;secret:my-value}}, which
 *       returns its {@code secret} parameter and counts how often each value is fetched. Use a
 *       unique value per test.
 *   <li>{@code UpperCaseTestSecret}, e.g. {@code ${type:UpperCaseTestSecret;secret:my-value}},
 *       which returns its {@code secret} parameter in upper case. Unlike with {@code TestSecret},
 *       the secret value is not part of the placeholder, so tests can check that it is not
 *       serialized or printed.
 * </ul>
 */
@AutoService(SecretRegistrar.class)
public class IcebergTestSecretRegistrar implements SecretRegistrar {
  private static final Map<String, AtomicInteger> FETCHES = new ConcurrentHashMap<>();

  /** Returns how often the {@code CountingTestSecret} with this value was fetched. */
  static int fetches(String value) {
    AtomicInteger count = FETCHES.get(value);
    return count == null ? 0 : count.get();
  }

  @Override
  public Map<String, SecretFactory> getSecretFactories() {
    return ImmutableMap.of(
        "CountingTestSecret",
        spec -> new CountingSecret(String.valueOf(spec.get("secret"))),
        "UpperCaseTestSecret",
        spec -> new RawSecret(String.valueOf(spec.get("secret")).toUpperCase(Locale.ROOT)));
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
