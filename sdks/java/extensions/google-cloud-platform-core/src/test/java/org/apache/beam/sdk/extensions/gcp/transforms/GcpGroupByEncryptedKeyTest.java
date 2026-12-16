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
package org.apache.beam.sdk.extensions.gcp.transforms;

import static org.junit.Assert.assertThrows;

import com.google.cloud.secretmanager.v1.ProjectName;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import com.google.cloud.secretmanager.v1.SecretName;
import com.google.cloud.secretmanager.v1.SecretPayload;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.Serializable;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.coders.BigEndianIntegerCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.extensions.gcp.util.GcpHsmGeneratedSecret;
import org.apache.beam.sdk.extensions.gcp.util.GcpSecret;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByEncryptedKey;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.util.Secret;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link GroupByEncryptedKey} and GBEK pipeline options using GCP Secrets. */
@RunWith(JUnit4.class)
public class GcpGroupByEncryptedKeyTest implements Serializable {

  @Rule public transient TestPipeline p = TestPipeline.create();

  private static final String PROJECT_ID = "apache-beam-testing";
  private static final String SECRET_ID = "gbek-test";
  private static Secret gcpSecret;
  private static String gcpSecretVersionName;
  private static Secret gcpHsmGeneratedSecret;
  // Secret Manager secret created by GcpHsmGeneratedSecret; deleted in tearDown.
  private static @Nullable String gcpHsmGeneratedSecretId;
  private static final String KEY_RING_ID = "gbek-test-key-ring";
  private static final String KEY_ID = "gbek-test-key";

  @BeforeClass
  public static void setup() throws IOException {
    SecretManagerServiceClient client;
    try {
      client = SecretManagerServiceClient.create();
    } catch (IOException e) {
      gcpSecretVersionName = null;
      return;
    }
    ProjectName projectName = ProjectName.of(PROJECT_ID);
    SecretName secretName = SecretName.of(PROJECT_ID, SECRET_ID);

    try {
      client.getSecret(secretName);
    } catch (Exception e) {
      com.google.cloud.secretmanager.v1.Secret secret =
          com.google.cloud.secretmanager.v1.Secret.newBuilder()
              .setReplication(
                  com.google.cloud.secretmanager.v1.Replication.newBuilder()
                      .setAutomatic(
                          com.google.cloud.secretmanager.v1.Replication.Automatic.newBuilder()
                              .build())
                      .build())
              .build();
      client.createSecret(projectName, SECRET_ID, secret);
      byte[] secretBytes = new byte[32];
      new SecureRandom().nextBytes(secretBytes);
      client.addSecretVersion(
          secretName,
          SecretPayload.newBuilder()
              .setData(ByteString.copyFrom(java.util.Base64.getUrlEncoder().encode(secretBytes)))
              .build());
    }
    gcpSecretVersionName = secretName.toString() + "/versions/latest";
    gcpSecret = new GcpSecret(gcpSecretVersionName);

    try {
      com.google.cloud.kms.v1.KeyManagementServiceClient kmsClient =
          com.google.cloud.kms.v1.KeyManagementServiceClient.create();
      String locationId = "global";
      com.google.cloud.kms.v1.KeyRingName keyRingName =
          com.google.cloud.kms.v1.KeyRingName.of(PROJECT_ID, locationId, KEY_RING_ID);
      com.google.cloud.kms.v1.LocationName locationName =
          com.google.cloud.kms.v1.LocationName.of(PROJECT_ID, locationId);
      try {
        kmsClient.getKeyRing(keyRingName);
      } catch (Exception e) {
        kmsClient.createKeyRing(
            locationName, KEY_RING_ID, com.google.cloud.kms.v1.KeyRing.newBuilder().build());
      }

      com.google.cloud.kms.v1.CryptoKeyName keyName =
          com.google.cloud.kms.v1.CryptoKeyName.of(PROJECT_ID, locationId, KEY_RING_ID, KEY_ID);
      try {
        kmsClient.getCryptoKey(keyName);
      } catch (Exception e) {
        com.google.cloud.kms.v1.CryptoKey key =
            com.google.cloud.kms.v1.CryptoKey.newBuilder()
                .setPurpose(com.google.cloud.kms.v1.CryptoKey.CryptoKeyPurpose.ENCRYPT_DECRYPT)
                .build();
        kmsClient.createCryptoKey(keyRingName, KEY_ID, key);
      }
      GcpHsmGeneratedSecret hsmSecret =
          new GcpHsmGeneratedSecret(
              PROJECT_ID,
              locationId,
              KEY_RING_ID,
              KEY_ID,
              String.format("gbek-test-job-%d", new SecureRandom().nextInt(10000)));
      // Record the secret id before getSecretBytes() creates it, so tearDown can delete it
      // even if creation only partially succeeds.
      gcpHsmGeneratedSecretId = hsmSecret.getSecretId();
      gcpHsmGeneratedSecret = hsmSecret;
      // Validate we have crypto permissions or skip these tests.
      gcpHsmGeneratedSecret.getSecretBytes();
    } catch (Exception e) {
      gcpHsmGeneratedSecret = null;
    }
  }

  @AfterClass
  public static void tearDown() throws IOException {
    if (gcpSecretVersionName == null && gcpHsmGeneratedSecretId == null) {
      return;
    }
    try (SecretManagerServiceClient client = SecretManagerServiceClient.create()) {
      try {
        if (gcpSecretVersionName != null) {
          client.deleteSecret(SecretName.of(PROJECT_ID, SECRET_ID));
        }
      } finally {
        if (gcpHsmGeneratedSecretId != null) {
          try {
            client.deleteSecret(SecretName.of(PROJECT_ID, gcpHsmGeneratedSecretId));
          } catch (Exception e) {
            // Secret may not exist if the HSM setup failed before creating it.
          }
        }
      }
    }
  }

  @Test
  @Category(NeedsRunner.class)
  public void testGroupByKeyGcpSecret() {
    if (gcpSecret == null) {
      return;
    }
    List<KV<@Nullable String, Integer>> ungroupedPairs =
        Arrays.asList(
            KV.of(null, 3),
            KV.of("k1", 3),
            KV.of("k5", Integer.MAX_VALUE),
            KV.of("k5", Integer.MIN_VALUE),
            KV.of("k2", 66),
            KV.of("k1", 4),
            KV.of(null, 5),
            KV.of("k2", -33),
            KV.of("k3", 0));

    PCollection<KV<String, Integer>> input =
        p.apply(
            Create.of(ungroupedPairs)
                .withCoder(KvCoder.of(NullableCoder.of(StringUtf8Coder.of()), VarIntCoder.of())));

    PCollection<KV<String, Iterable<Integer>>> output =
        input.apply(GroupByEncryptedKey.<String, Integer>create(gcpSecret));

    PAssert.that(output.apply("Sort", MapElements.via(new SortValues())))
        .containsInAnyOrder(
            KV.of("k1", Arrays.asList(3, 4)),
            KV.of(null, Arrays.asList(3, 5)),
            KV.of("k5", Arrays.asList(Integer.MIN_VALUE, Integer.MAX_VALUE)),
            KV.of("k2", Arrays.asList(-33, 66)),
            KV.of("k3", Arrays.asList(0)));

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testGroupByKeyGcpSecretThrows() {
    Secret badGcpSecret = new GcpSecret("bad_path/versions/latest");
    p.apply(Create.of(KV.of("k1", 1)))
        .apply(GroupByEncryptedKey.<String, Integer>create(badGcpSecret));
    assertThrows(RuntimeException.class, () -> p.run());
  }

  @Test
  @Category(NeedsRunner.class)
  public void testGroupByKeyGcpHsmGeneratedSecret() {
    if (gcpHsmGeneratedSecret == null) {
      return;
    }
    List<KV<@Nullable String, Integer>> ungroupedPairs =
        Arrays.asList(
            KV.of(null, 3),
            KV.of("k1", 3),
            KV.of("k5", Integer.MAX_VALUE),
            KV.of("k5", Integer.MIN_VALUE),
            KV.of("k2", 66),
            KV.of("k1", 4),
            KV.of(null, 5),
            KV.of("k2", -33),
            KV.of("k3", 0));

    PCollection<KV<String, Integer>> input =
        p.apply(
            Create.of(ungroupedPairs)
                .withCoder(KvCoder.of(NullableCoder.of(StringUtf8Coder.of()), VarIntCoder.of())));

    PCollection<KV<String, Iterable<Integer>>> output =
        input.apply(GroupByEncryptedKey.<String, Integer>create(gcpHsmGeneratedSecret));

    PAssert.that(output.apply("Sort", MapElements.via(new SortValues())))
        .containsInAnyOrder(
            KV.of("k1", Arrays.asList(3, 4)),
            KV.of(null, Arrays.asList(3, 5)),
            KV.of("k5", Arrays.asList(Integer.MIN_VALUE, Integer.MAX_VALUE)),
            KV.of("k2", Arrays.asList(-33, 66)),
            KV.of("k3", Arrays.asList(0)));

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testGroupByKeyWithValidGcpSecretOption() {
    if (gcpSecretVersionName == null) {
      return;
    }
    List<KV<String, Integer>> ungroupedPairs =
        Arrays.asList(
            KV.of("k1", 3),
            KV.of("k5", Integer.MAX_VALUE),
            KV.of("k5", Integer.MIN_VALUE),
            KV.of("k2", 66),
            KV.of("k1", 4),
            KV.of("k2", -33),
            KV.of("k3", 0));

    PCollection<KV<String, Integer>> input =
        p.apply(
            Create.of(ungroupedPairs)
                .withCoder(KvCoder.of(StringUtf8Coder.of(), BigEndianIntegerCoder.of())));

    p.getOptions().setGbek(String.format("type:gcpsecret;version_name:%s", gcpSecretVersionName));
    PCollection<KV<String, Iterable<Integer>>> output = input.apply(GroupByKey.create());

    PAssert.that(output.apply("Sort", MapElements.via(new SortValues())))
        .containsInAnyOrder(
            KV.of("k1", Arrays.asList(3, 4)),
            KV.of("k5", Arrays.asList(Integer.MIN_VALUE, Integer.MAX_VALUE)),
            KV.of("k2", Arrays.asList(66, -33)),
            KV.of("k3", Arrays.asList(0)));

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testGroupByKeyWithInvalidGcpSecretOption() {
    if (gcpSecretVersionName == null) {
      return;
    }
    p.getOptions().setGbek("type:gcpsecret;version_name:bad_path/versions/latest");
    p.apply(Create.of(KV.of("k1", 1))).apply(GroupByKey.create());
    assertThrows(RuntimeException.class, () -> p.run());
  }

  private static class SortValues
      extends SimpleFunction<KV<String, Iterable<Integer>>, KV<String, List<Integer>>> {
    @Override
    public KV<String, List<Integer>> apply(KV<String, Iterable<Integer>> input) {
      List<Integer> sorted =
          StreamSupport.stream(input.getValue().spliterator(), false)
              .sorted()
              .collect(Collectors.toList());
      return KV.of(input.getKey(), sorted);
    }
  }
}
