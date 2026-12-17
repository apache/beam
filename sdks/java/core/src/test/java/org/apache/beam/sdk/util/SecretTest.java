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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link org.apache.beam.sdk.util.Secret}. */
@RunWith(JUnit4.class)
public class SecretTest {

  @Test
  public void testParseSecretOptionWithMissingType() {
    String secretOption = "version_name:my_secret/versions/latest";
    Exception exception =
        assertThrows(IllegalArgumentException.class, () -> Secret.parseSecretOption(secretOption));
    assertEquals("Secret string must contain a valid type parameter", exception.getMessage());
  }

  @Test
  public void testParseSecretOptionWithUnsupportedType() {
    String secretOption = "type:unsupported;version_name:my_secret/versions/latest";
    Exception exception =
        assertThrows(IllegalArgumentException.class, () -> Secret.parseSecretOption(secretOption));
    assertTrue(exception.getMessage().contains("Invalid secret type unsupported"));
  }

  @Test
  public void testParseSecretOptionWithMalformedParameter() {
    String secretOption = "type:unsupported;version_name";
    Exception exception =
        assertThrows(IllegalArgumentException.class, () -> Secret.parseSecretOption(secretOption));
    assertTrue(exception.getMessage().contains("Invalid secret parameter 'version_name'"));
  }

  @Test
  public void testParseSecretOptionWithColonInValue() {
    // Only the first ':' separates the parameter name from its value.
    assertEquals(
        new RawSecret("arn:aws:secretsmanager:us-east-1:123:secret:my-secret"),
        Secret.parseSecretOption(
            "type:TestSecret;secret:arn:aws:secretsmanager:us-east-1:123:secret:my-secret"));
    assertEquals(
        new RawSecret("http://localhost:4566"),
        Secret.parseSecretOption("type:TestSecret;secret:http://localhost:4566;"));
  }

  @Test
  public void testResolvePlaceholdersWithoutPlaceholders() {
    String value = "https://otlp.example.com/v1/metrics";
    assertSame(value, Secret.resolvePlaceholders(value));
    assertEquals("", Secret.resolvePlaceholders(""));
  }

  @Test
  public void testResolvePlaceholders() {
    assertEquals(
        "api-key=my-secret-api-key,env=prod",
        Secret.resolvePlaceholders("api-key=${type:TestSecret;secret:my-secret-api-key},env=prod"));
    // The type parameter does not have to come first.
    assertEquals(
        "api-key=my-secret-api-key,env=prod",
        Secret.resolvePlaceholders("api-key=${secret:my-secret-api-key;type:TestSecret},env=prod"));
    // Values may contain ':'.
    assertEquals(
        "endpoint=https://otlp.example.com:4318",
        Secret.resolvePlaceholders(
            "endpoint=${type:TestSecret;secret:https://otlp.example.com:4318}"));
    // The whole value can be a placeholder.
    assertEquals("my-secret", Secret.resolvePlaceholders("${type:TestSecret;secret:my-secret}"));
  }

  @Test
  public void testResolvePlaceholdersWithAnyTypePositionAndCase() {
    // The type parameter does not have to come first, and its value is case-insensitive.
    for (String type : new String[] {"TestSecret", "testsecret", "TESTSECRET"}) {
      for (String placeholder :
          new String[] {
            "${type:" + type + ";secret:my-secret;extra:x}",
            "${secret:my-secret;type:" + type + ";extra:x}",
            "${secret:my-secret;extra:x;type:" + type + "}",
          }) {
        assertEquals(
            placeholder,
            "api-key=my-secret,env=prod",
            Secret.resolvePlaceholders("api-key=" + placeholder + ",env=prod"));
      }
    }
  }

  @Test
  public void testResolvePlaceholdersWithMultiplePlaceholders() {
    assertEquals(
        "client-id:client-secret",
        Secret.resolvePlaceholders(
            "${type:TestSecret;secret:client-id}:${type:TestSecret;secret:client-secret}"));
    assertEquals(
        "Bearer token", Secret.resolvePlaceholders("Bearer ${type:TestSecret;secret:token}"));
  }

  @Test
  public void testResolvePlaceholdersTrimsAndQuotesSpecialChars() {
    assertEquals(
        "api-key=sec$1\\path,token=tok2",
        Secret.resolvePlaceholders(
            "api-key=${type:TestSecret;secret:  sec$1\\path\n},token=${type:testsecret;secret:tok2\r\n}"));
  }

  @Test
  public void testResolvePlaceholdersWithCacheTrimsAndQuotesSpecialChars() {
    String value = "key=${type:TestSecret;secret:  cached$1\\path\n}";
    for (int i = 0; i < 2; i++) {
      assertEquals("key=cached$1\\path", Secret.resolvePlaceholders(value, true));
    }
  }

  @Test
  public void testResolvePlaceholdersLeavesNonSecretPlaceholdersUnchanged() {
    // Without a 'type' parameter, ${...} is not a secret placeholder, e.g. Hadoop variables.
    for (String value :
        new String[] {
          "${env.HOME}",
          "${FOO}",
          "${secret:foo}",
          "${mytype:TestSecret;secret:foo}",
          "${secret:subtype:TestSecret}",
          "${ type:TestSecret;secret:foo}",
          "${TYPE:TestSecret;secret:foo}",
          "${}",
          "$",
          "${type:TestSecret;secret:foo",
          "$type:TestSecret;secret:foo}",
        }) {
      assertSame(value, Secret.resolvePlaceholders(value));
    }
    assertEquals(
        "${env.HOME}/foo", Secret.resolvePlaceholders("${env.HOME}/${type:TestSecret;secret:foo}"));
    // Before Secret.resolvePlaceholders, OpenTelemetry properties failed on a ${...} without a
    // 'type' parameter. It is now left unchanged.
    assertEquals("api-key=${secret:foo}", Secret.resolvePlaceholders("api-key=${secret:foo}"));
  }

  @Test
  public void testResolvePlaceholdersWithInvalidSecretThrows() {
    Exception exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> Secret.resolvePlaceholders("api-key=${type:UnknownSecretType;secret:foo}"));
    assertTrue(exception.getMessage().contains("Invalid secret type UnknownSecretType"));

    exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> Secret.resolvePlaceholders("api-key=${type:TestSecret;secret}"));
    assertTrue(exception.getMessage().contains("Invalid secret parameter 'secret'"));
  }

  @Test
  public void testResolvePlaceholdersWithoutCacheFetchesEachTime() {
    String secret = "uncached-" + System.nanoTime();
    String placeholder = "${type:CountingTestSecret;secret:" + secret + "}";
    for (int i = 0; i < 3; i++) {
      assertEquals(secret, Secret.resolvePlaceholders(placeholder));
      assertEquals(secret, Secret.resolvePlaceholders(placeholder, false));
    }
    assertEquals(6, TestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testResolvePlaceholdersWithCacheFetchesOnce() {
    String secret = "cached-" + System.nanoTime();
    String placeholder = "${type:CountingTestSecret;secret:" + secret + "}";
    for (int i = 0; i < 3; i++) {
      assertEquals(secret, Secret.resolvePlaceholders(placeholder, true));
      // Other strings with the same secret option share the cached secret.
      assertEquals("Bearer " + secret, Secret.resolvePlaceholders("Bearer " + placeholder, true));
    }
    assertEquals(1, TestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testResolvePlaceholdersWithCacheAndInvalidSecretThrows() {
    // Invalid secret options are not cached, so they fail each time.
    for (int i = 0; i < 2; i++) {
      assertThrows(
          IllegalArgumentException.class,
          () -> Secret.resolvePlaceholders("${type:UnknownSecretType;secret:foo}", true));
    }
    assertEquals("${env.HOME}", Secret.resolvePlaceholders("${env.HOME}", true));
  }

  @Test
  public void testResolvePlaceholdersWithCacheRetriesFailedFetch() {
    String secret = "fail-once-" + System.nanoTime();
    String placeholder = "${type:FailOnceTestSecret;secret:" + secret + "}";
    // The first fetch fails with its original exception, and the failure is not cached.
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> Secret.resolvePlaceholders(placeholder, true));
    assertTrue(exception.getMessage().contains("Simulated failure"));
    // The next call fetches again and caches the value.
    assertEquals(secret, Secret.resolvePlaceholders(placeholder, true));
    assertEquals(secret, Secret.resolvePlaceholders(placeholder, true));
    assertEquals(2, TestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testResolvePlaceholdersWithoutCacheAfterCacheFetchesEachTime() {
    String secret = "cached-then-uncached-" + System.nanoTime();
    String placeholder = "${type:CountingTestSecret;secret:" + secret + "}";
    assertEquals(secret, Secret.resolvePlaceholders(placeholder, true));
    // A cached secret doesn't affect calls without caching.
    assertEquals(secret, Secret.resolvePlaceholders(placeholder, false));
    assertEquals(secret, Secret.resolvePlaceholders(placeholder));
    assertEquals(3, TestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testResolvePlaceholdersWithCacheAndMultiplePlaceholders() {
    String first = "multi-first-" + System.nanoTime();
    String second = "multi-second-" + System.nanoTime();
    String value =
        "${type:CountingTestSecret;secret:"
            + first
            + "}:${type:CountingTestSecret;secret:"
            + first
            + "}:${type:CountingTestSecret;secret:"
            + second
            + "}";
    for (int i = 0; i < 2; i++) {
      assertEquals(first + ":" + first + ":" + second, Secret.resolvePlaceholders(value, true));
    }
    assertEquals(1, TestSecretRegistrar.fetches(first));
    assertEquals(1, TestSecretRegistrar.fetches(second));
  }

  @Test
  public void testRawSecretStr() {
    Secret secret = new RawSecret("STATIC_SECRET_");
    assertEquals("STATIC_SECRET_", secret.getString(true));
    assertEquals("STATIC_SECRET_", secret.getString(false));
    assertEquals("STATIC_SECRET_", secret.getString());
    assertArrayEquals("STATIC_SECRET_".getBytes(StandardCharsets.UTF_8), secret.getBytes(true));
    assertArrayEquals("STATIC_SECRET_".getBytes(StandardCharsets.UTF_8), secret.getBytes());
  }

  @Test
  public void testRawSecretBytes() {
    byte[] bytes = "STATIC_BYTES_".getBytes(StandardCharsets.UTF_8);
    Secret secret = new RawSecret(bytes);
    assertEquals("STATIC_BYTES_", secret.getString(true));
    assertEquals("STATIC_BYTES_", secret.getString());
    assertArrayEquals(bytes, secret.getBytes(true));
    assertArrayEquals(bytes, secret.getBytes());
  }

  @Test
  public void testSecretFactory() {
    Secret secretRaw = Secret.fromJson("STATIC_SECRET_", null);
    assertTrue(secretRaw instanceof RawSecret);
    assertEquals("STATIC_SECRET_", secretRaw.getString());

    Exception exception =
        assertThrows(
            IllegalArgumentException.class, () -> Secret.fromJson("spec", "unsupported_provider"));
    assertTrue(
        exception.getMessage().contains("Unsupported secret manager: 'unsupported_provider'"));
  }

  @Test
  public void testJsonSecretWithoutSecretManagerWarning() {
    String jsonSpec = "{\"name\": \"my-secret\", \"project\": \"my-proj\"}";
    Secret secret = Secret.fromJson(jsonSpec, null);
    assertTrue(secret instanceof RawSecret);
  }

  @Test
  public void testEquality() {
    RawSecret raw1 = new RawSecret("secret_value");
    RawSecret raw2 = new RawSecret("secret_value");
    RawSecret raw3 = new RawSecret("other_value");
    assertEquals(raw1, raw2);
    assertEquals(raw1.hashCode(), raw2.hashCode());
    assertNotEquals(raw1, raw3);
    assertFalse(raw1.equals("secret_value"));
    assertFalse(raw1.equals(null));
  }

  @Test
  public void testSerialization() {
    RawSecret raw = new RawSecret("test_secret");
    RawSecret deserializedRaw = SerializableUtils.clone(raw);
    assertEquals(raw, deserializedRaw);
  }

  @Test
  public void testLoadSecretFactoriesNullList() {
    Map<String, SecretRegistrar.SecretFactory> factories = Secret.loadSecretFactories(null);
    assertTrue(factories.isEmpty());
  }

  @Test
  public void testLoadSecretFactoriesHandlesNullRegistrarAndNullFactories() {
    SecretRegistrar nullFactoriesRegistrar = () -> null;
    Map<String, SecretRegistrar.SecretFactory> factories =
        Secret.loadSecretFactories(java.util.Arrays.asList(null, nullFactoriesRegistrar));
    assertTrue(factories.isEmpty());
  }

  @Test
  public void testLoadSecretFactoriesHandlesThrowingRegistrar() {
    SecretRegistrar throwingRegistrar =
        () -> {
          throw new RuntimeException("Simulated failure in registrar");
        };
    SecretRegistrar validRegistrar =
        () -> Collections.singletonMap("valid", spec -> new RawSecret("test"));

    Map<String, SecretRegistrar.SecretFactory> factories =
        Secret.loadSecretFactories(java.util.Arrays.asList(throwingRegistrar, validRegistrar));
    assertEquals(1, factories.size());
    assertTrue(factories.containsKey("valid"));
  }

  @Test
  public void testLoadSecretFactoriesHandlesMalformedEntries() {
    Map<String, SecretRegistrar.SecretFactory> malformedMap = new HashMap<>();
    malformedMap.put(null, spec -> new RawSecret("val"));
    malformedMap.put("", spec -> new RawSecret("val"));
    malformedMap.put("   ", spec -> new RawSecret("val"));
    malformedMap.put("null_factory", null);
    malformedMap.put("good", spec -> new RawSecret("good_val"));

    SecretRegistrar registrar = () -> malformedMap;
    Map<String, SecretRegistrar.SecretFactory> factories =
        Secret.loadSecretFactories(Collections.singletonList(registrar));
    assertEquals(1, factories.size());
    assertTrue(factories.containsKey("good"));
  }

  @Test
  public void testLoadSecretFactoriesDuplicateKeysFirstWins() {
    SecretRegistrar.SecretFactory factory1 = spec -> new RawSecret("first");
    SecretRegistrar.SecretFactory factory2 = spec -> new RawSecret("second");

    SecretRegistrar registrar1 = () -> Collections.singletonMap("duplicate_key", factory1);
    SecretRegistrar registrar2 = () -> Collections.singletonMap("DUPLICATE_KEY", factory2);

    Set<String> supportedTypes = new TreeSet<>();
    Map<String, SecretRegistrar.SecretFactory> factories =
        Secret.loadSecretFactories(java.util.Arrays.asList(registrar1, registrar2), supportedTypes);
    assertEquals(1, factories.size());
    assertEquals(factory1, factories.get("duplicate_key"));
    assertEquals(Collections.singleton("duplicate_key"), supportedTypes);
  }
}
