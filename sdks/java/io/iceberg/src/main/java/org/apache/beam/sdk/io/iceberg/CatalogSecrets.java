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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import org.apache.beam.sdk.util.Secret;
import org.apache.iceberg.util.JsonUtil;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Helpers for inline secret placeholders (see {@link Secret#resolvePlaceholders(String)}) in
 * Iceberg catalog and Hadoop configuration properties.
 *
 * <p>Properties are stored with their placeholders, and only resolved where a catalog, {@link
 * org.apache.iceberg.io.FileIO} or Hadoop configuration is created, so resolved secrets are not
 * serialized or logged.
 */
class CatalogSecrets {
  /** The field of {@link org.apache.iceberg.io.FileIOParser} JSON that holds the properties. */
  private static final String FILE_IO_PROPERTIES_FIELD = "properties";

  private static final String REDACTED = "<redacted>";

  /**
   * Parts of property names whose values may be credentials, e.g. {@code token}, {@code
   * credential}, {@code jdbc.password}, {@code s3.secret-access-key}, {@code
   * adls.sas-token.<account>}, {@code header.Authorization} or {@code
   * fs.azure.account.key.<account>}. Only used to hide values in {@link #redact(Map)}.
   */
  private static final ImmutableList<String> SENSITIVE_NAME_PARTS =
      ImmutableList.of(
          "password",
          "secret",
          "token",
          "credential",
          "access-key",
          "access.key",
          "account.key",
          "account-key",
          "sas",
          "connection-string",
          "private-key",
          "private.key",
          "encryption-key",
          "encryption.key",
          "decryption-key",
          "sse.key",
          "authorization",
          "api-key",
          "apikey",
          "urn:ietf:params:oauth:token-type");

  private CatalogSecrets() {}

  /** Returns {@code properties} with the secret placeholders in each value resolved. */
  static Map<String, String> resolve(@Nullable Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return ImmutableMap.of();
    }
    Map<String, String> resolved = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String value = entry.getValue();
      if (entry.getKey() != null && value != null) {
        resolved.put(entry.getKey(), Secret.resolvePlaceholders(value));
      }
    }
    return ImmutableMap.copyOf(resolved);
  }

  /**
   * Puts secret placeholders back into {@code properties}, e.g. the properties of a {@link
   * org.apache.iceberg.io.FileIO} created by a catalog.
   *
   * <p>A value is replaced by its raw (unresolved) value from {@code rawProperties} if the raw
   * value has placeholders and the value is still the resolved value from {@code
   * resolvedProperties}. Values that were changed after resolution, e.g. by a REST catalog server,
   * are kept.
   */
  static Map<String, String> restorePlaceholders(
      Map<String, String> properties,
      @Nullable Map<String, String> rawProperties,
      Map<String, String> resolvedProperties) {
    if (rawProperties == null || rawProperties.isEmpty()) {
      return properties;
    }
    Map<String, String> restored = new LinkedHashMap<>(properties);
    boolean changed = false;
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      String raw = rawProperties.get(key);
      String resolved = resolvedProperties.get(key);
      if (raw != null && !raw.equals(resolved) && entry.getValue().equals(resolved)) {
        restored.put(key, raw);
        changed = true;
      }
    }
    return changed ? restored : properties;
  }

  /**
   * Applies {@link #restorePlaceholders} to the properties of {@link
   * org.apache.iceberg.io.FileIOParser} JSON.
   */
  static String restorePlaceholdersInFileIoJson(
      String fileIoJson,
      @Nullable Map<String, String> rawProperties,
      Map<String, String> resolvedProperties) {
    if (rawProperties == null || rawProperties.isEmpty()) {
      return fileIoJson;
    }
    // Skip parsing the JSON if no catalog property has a secret placeholder.
    if (rawProperties.values().stream().noneMatch(v -> v != null && v.contains("${"))) {
      return fileIoJson;
    }
    Map<String, String> raw = rawProperties;
    return transformFileIoProperties(
        fileIoJson, props -> restorePlaceholders(props, raw, resolvedProperties));
  }

  /**
   * Resolves the secret placeholders in the properties of {@link
   * org.apache.iceberg.io.FileIOParser} JSON.
   */
  static String resolveFileIoJson(String fileIoJson) {
    if (!fileIoJson.contains("${")) {
      return fileIoJson;
    }
    return transformFileIoProperties(fileIoJson, CatalogSecrets::resolve);
  }

  private interface PropertiesTransform {
    Map<String, String> apply(Map<String, String> properties);
  }

  private static String transformFileIoProperties(
      String fileIoJson, PropertiesTransform transform) {
    try {
      JsonNode root = JsonUtil.mapper().readTree(fileIoJson);
      JsonNode propertiesNode = root.get(FILE_IO_PROPERTIES_FIELD);
      if (!(root instanceof ObjectNode) || !(propertiesNode instanceof ObjectNode)) {
        return fileIoJson;
      }
      Map<String, String> properties = new LinkedHashMap<>();
      for (Map.Entry<String, JsonNode> field : propertiesNode.properties()) {
        if (field.getValue().isTextual()) {
          properties.put(field.getKey(), field.getValue().asText());
        }
      }
      Map<String, String> transformed = transform.apply(properties);
      if (transformed.equals(properties)) {
        return fileIoJson;
      }
      ObjectNode newProperties = (ObjectNode) propertiesNode;
      transformed.forEach(newProperties::put);
      return JsonUtil.mapper().writeValueAsString(root);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to parse FileIO JSON", e);
    }
  }

  /**
   * Returns {@link org.apache.iceberg.io.FileIOParser} JSON with the values of {@link #isSensitive}
   * properties hidden, for {@code toString()} and logs.
   */
  static String redactFileIoJson(String fileIoJson) {
    try {
      return transformFileIoProperties(
          fileIoJson,
          props -> {
            Map<String, String> redacted = new LinkedHashMap<>(props);
            redacted.replaceAll((key, value) -> isSensitive(key) ? REDACTED : value);
            return redacted;
          });
    } catch (UncheckedIOException e) {
      return REDACTED;
    }
  }

  /** Whether the value of a property with this name may be a credential. */
  static boolean isSensitive(String propertyName) {
    String name = propertyName.toLowerCase(Locale.ROOT);
    for (String part : SENSITIVE_NAME_PARTS) {
      if (name.contains(part)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns a string representation of {@code properties} with the values of {@link #isSensitive}
   * properties hidden, for {@code toString()} and logs.
   */
  static String redact(@Nullable Map<String, String> properties) {
    if (properties == null) {
      return "null";
    }
    Map<String, String> redacted = new TreeMap<>();
    properties.forEach(
        (key, value) ->
            redacted.put(String.valueOf(key), key != null && isSensitive(key) ? REDACTED : value));
    return redacted.toString();
  }
}
