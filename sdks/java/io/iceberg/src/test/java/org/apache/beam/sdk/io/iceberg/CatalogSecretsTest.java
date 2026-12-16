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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileIOParser;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class CatalogSecretsTest {

  private static final String TOKEN = "${type:TestSecret;secret:tok}";

  @Test
  public void testResolve() {
    assertEquals(
        ImmutableMap.of(
            "uri", "https://catalog.example.com",
            "token", "tok",
            "header.Authorization", "Bearer tok",
            "credential", "id:secret",
            "warehouse", "${env.HOME}/warehouse"),
        CatalogSecrets.resolve(
            ImmutableMap.of(
                "uri", "https://catalog.example.com",
                "token", TOKEN,
                "header.Authorization", "Bearer " + TOKEN,
                "credential", "${type:TestSecret;secret:id}:${type:TestSecret;secret:secret}",
                "warehouse", "${env.HOME}/warehouse")));
  }

  @Test
  public void testResolveEmpty() {
    assertEquals(ImmutableMap.of(), CatalogSecrets.resolve(null));
    assertEquals(ImmutableMap.of(), CatalogSecrets.resolve(ImmutableMap.of()));
  }

  @Test
  public void testResolveWithInvalidSecretThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () -> CatalogSecrets.resolve(ImmutableMap.of("token", "${type:UnknownSecretType;x:y}")));
  }

  @Test
  public void testRestorePlaceholders() {
    Map<String, String> raw =
        ImmutableMap.of(
            "uri",
            "https://catalog.example.com",
            "token",
            TOKEN,
            "header.Authorization",
            "Bearer " + TOKEN,
            "s3.secret-access-key",
            "${type:TestSecret;secret:key}");
    Map<String, String> resolved = CatalogSecrets.resolve(raw);
    Map<String, String> fileIoProperties =
        ImmutableMap.of(
            "uri", "https://catalog.example.com",
            "token", "tok",
            "header.Authorization", "Bearer tok",
            // Changed after resolution, e.g. by a REST catalog server.
            "s3.secret-access-key", "server-key",
            // Not a catalog property, e.g. added by a REST catalog server.
            "s3.endpoint", "https://s3.example.com");

    assertEquals(
        ImmutableMap.of(
            "uri", "https://catalog.example.com",
            "token", TOKEN,
            "header.Authorization", "Bearer " + TOKEN,
            "s3.secret-access-key", "server-key",
            "s3.endpoint", "https://s3.example.com"),
        CatalogSecrets.restorePlaceholders(fileIoProperties, raw, resolved));
  }

  @Test
  public void testRestorePlaceholdersWithoutPlaceholders() {
    Map<String, String> raw = ImmutableMap.of("uri", "https://catalog.example.com");
    Map<String, String> properties = ImmutableMap.of("uri", "https://catalog.example.com");
    assertSame(
        properties,
        CatalogSecrets.restorePlaceholders(properties, raw, CatalogSecrets.resolve(raw)));
    assertSame(properties, CatalogSecrets.restorePlaceholders(properties, null, ImmutableMap.of()));
  }

  @Test
  public void testFileIoJsonRoundTrip() {
    Map<String, String> raw = ImmutableMap.of("token", TOKEN, "other", "value");
    Map<String, String> resolved = CatalogSecrets.resolve(raw);
    FileIO fileIO = new InMemoryFileIO();
    fileIO.initialize(resolved);
    String resolvedJson = FileIOParser.toJson(fileIO);
    assertTrue(resolvedJson.contains("tok"));

    String restoredJson =
        CatalogSecrets.restorePlaceholdersInFileIoJson(resolvedJson, raw, resolved);
    assertFalse(restoredJson.contains("\"tok\""));
    assertEquals(raw, FileIOParser.fromJson(restoredJson).properties());

    String reResolvedJson = CatalogSecrets.resolveFileIoJson(restoredJson);
    assertEquals(resolved, FileIOParser.fromJson(reResolvedJson).properties());
  }

  @Test
  public void testFileIoJsonWithoutPlaceholdersIsUnchanged() {
    FileIO fileIO = new InMemoryFileIO();
    fileIO.initialize(ImmutableMap.of("other", "value"));
    String json = FileIOParser.toJson(fileIO);
    assertSame(json, CatalogSecrets.resolveFileIoJson(json));
    assertSame(
        json,
        CatalogSecrets.restorePlaceholdersInFileIoJson(
            json, ImmutableMap.of("other", "value"), ImmutableMap.of("other", "value")));
  }

  @Test
  public void testRedactFileIoJson() {
    FileIO fileIO = new InMemoryFileIO();
    fileIO.initialize(
        ImmutableMap.of("s3.secret-access-key", "plain-key", "s3.endpoint", "https://s3"));
    String redacted = CatalogSecrets.redactFileIoJson(FileIOParser.toJson(fileIO));
    assertFalse(redacted, redacted.contains("plain-key"));
    assertEquals(
        ImmutableMap.of("s3.secret-access-key", "<redacted>", "s3.endpoint", "https://s3"),
        FileIOParser.fromJson(redacted).properties());
    assertEquals("<redacted>", CatalogSecrets.redactFileIoJson("not json"));
  }

  @Test
  public void testIsSensitive() {
    for (String name :
        new String[] {
          "token",
          "credential",
          "rest.auth.basic.password",
          "jdbc.password",
          "rest.secret-access-key",
          "rest.session-token",
          "header.Authorization",
          "s3.secret-access-key",
          "s3.access-key-id",
          "s3.sse.key",
          "adls.auth.shared-key.account.key",
          "adls.sas-token.myaccount.dfs.core.windows.net",
          "adls.connection-string.myaccount.dfs.core.windows.net",
          "gcs.oauth2.token",
          "gcs.encryption-key",
          "urn:ietf:params:oauth:token-type:id_token",
          "fs.s3a.secret.key",
          "fs.s3a.access.key",
          "fs.azure.account.key.myaccount.dfs.core.windows.net",
          "fs.gs.auth.service.account.private.key",
        }) {
      assertTrue(name, CatalogSecrets.isSensitive(name));
    }
    for (String name : new String[] {"uri", "warehouse", "type", "jdbc.user", "s3.endpoint"}) {
      assertFalse(name, CatalogSecrets.isSensitive(name));
    }
  }

  @Test
  public void testRedact() {
    assertEquals("null", CatalogSecrets.redact(null));
    assertEquals(
        "{token=<redacted>, uri=https://catalog.example.com}",
        CatalogSecrets.redact(ImmutableMap.of("uri", "https://catalog.example.com", "token", "t")));
  }
}
