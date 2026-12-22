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
package org.apache.beam.sdk.managed;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicates;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.MatchResult;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldDescription;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.schemas.utils.YamlUtils;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@AutoService(SchemaTransformProvider.class)
public class ManagedSchemaTransformProvider
    extends TypedSchemaTransformProvider<ManagedSchemaTransformProvider.ManagedConfig> {
  private static final Logger LOG = LoggerFactory.getLogger(ManagedSchemaTransformProvider.class);

  @Override
  public String identifier() {
    return "beam:transform:managed:v1";
  }

  // Use 'getAllProviders()' instead of this cache.
  private final Map<String, SchemaTransformProvider> schemaTransformProvidersCache =
      new HashMap<>();
  private boolean providersCached = false;

  private @Nullable Collection<String> supportedIdentifiers;

  public ManagedSchemaTransformProvider() {
    this(Managed.SUPPORTED_TRANSFORM_IDENTIFIERS);
  }

  @VisibleForTesting
  ManagedSchemaTransformProvider(@Nullable Collection<String> supportedIdentifiers) {
    this.supportedIdentifiers = supportedIdentifiers;
  }

  @DefaultSchema(AutoValueSchema.class)
  @AutoValue
  @VisibleForTesting
  abstract static class ManagedConfig {
    public static Builder builder() {
      return new AutoValue_ManagedSchemaTransformProvider_ManagedConfig.Builder();
    }

    @SchemaFieldDescription(
        "Identifier of the underlying SchemaTransform to discover and instantiate.")
    public abstract String getTransformIdentifier();

    @SchemaFieldDescription(
        "URL path to the YAML config file used to build the underlying SchemaTransform.")
    public abstract @Nullable String getConfigUrl();

    @SchemaFieldDescription("YAML string config used to build the underlying SchemaTransform.")
    public abstract @Nullable String getConfig();

    @AutoValue.Builder
    public abstract static class Builder {
      public abstract Builder setTransformIdentifier(String identifier);

      public abstract Builder setConfigUrl(@Nullable String configUrl);

      public abstract Builder setConfig(@Nullable String yamlConfig);

      public abstract ManagedConfig build();
    }

    protected void validate() {
      boolean configExists = !Strings.isNullOrEmpty(getConfig());
      boolean configUrlExists = !Strings.isNullOrEmpty(getConfigUrl());
      List<Boolean> configs = Arrays.asList(configExists, configUrlExists);
      checkArgument(
          1 == configs.stream().filter(Predicates.equalTo(true)).count(),
          "Please specify a config or a config URL, but not both.");
    }

    private Map<String, Object> resolveUnderlyingConfig() {
      String yamlTransformConfig = getConfig();
      // If YAML string is empty, then attempt to read from YAML file
      if (Strings.isNullOrEmpty(yamlTransformConfig)) {
        try {
          MatchResult.Metadata fileMetaData =
              FileSystems.matchSingleFileSpec(Preconditions.checkNotNull(getConfigUrl()));
          ByteBuffer buffer = ByteBuffer.allocate((int) fileMetaData.sizeBytes());
          FileSystems.open(fileMetaData.resourceId()).read(buffer);
          yamlTransformConfig = new String(buffer.array(), StandardCharsets.UTF_8);
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }

      return YamlUtils.yamlStringToMap(yamlTransformConfig);
    }
  }

  @Override
  protected SchemaTransform from(ManagedConfig managedConfig) {
    managedConfig.validate();
    SchemaTransformProvider schemaTransformProvider =
        Preconditions.checkNotNull(
            getAllProviders().get(managedConfig.getTransformIdentifier()),
            "Could not find a transform with the identifier "
                + "%s. This could be either due to the dependency with the "
                + "transform not being available in the classpath or due to "
                + "the specified transform not being supported.",
            managedConfig.getTransformIdentifier());

    return new ManagedSchemaTransform(managedConfig, schemaTransformProvider);
  }

  static final class ManagedSchemaTransform extends SchemaTransform {
    private final ManagedConfig managedConfig;
    private final Row underlyingRowConfig;
    private final SchemaTransformProvider underlyingTransformProvider;

    ManagedSchemaTransform(
        ManagedConfig managedConfig, SchemaTransformProvider underlyingTransformProvider) {
      // parse config before expansion to check if it matches underlying transform's config schema
      Schema transformConfigSchema = underlyingTransformProvider.configurationSchema();
      Row underlyingRowConfig;
      try {
        underlyingRowConfig = getRowConfig(managedConfig, transformConfigSchema);
      } catch (IllegalArgumentException e) {
        throw e;
      } catch (Exception e) {
        throw new IllegalArgumentException(
            "Encountered an error when retrieving a configuration", e);
      }

      this.underlyingRowConfig = underlyingRowConfig;
      this.underlyingTransformProvider = underlyingTransformProvider;
      this.managedConfig = managedConfig;
    }

    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      LOG.debug(
          "Building transform \"{}\" with configuration: {}",
          underlyingTransformProvider.identifier(),
          underlyingRowConfig);

      return input.apply(underlyingTransformProvider.from(underlyingRowConfig));
    }

    public ManagedConfig getManagedConfig() {
      return this.managedConfig;
    }

    Row getConfigurationRow() {
      try {
        // To stay consistent with our SchemaTransform configuration naming conventions,
        // we sort lexicographically and convert field names to snake_case
        return SchemaRegistry.createDefault()
            .getToRowFunction(ManagedConfig.class)
            .apply(managedConfig)
            .sorted()
            .toSnakeCase();
      } catch (NoSuchSchemaException e) {
        throw new RuntimeException(e);
      }
    }
  }

  // May return an empty row (perhaps the underlying transform doesn't have any required
  // parameters)
  @VisibleForTesting
  static Row getRowConfig(ManagedConfig config, Schema transformSchema) {
    Map<String, Object> configMap = config.resolveUnderlyingConfig();
    // Build a config Row that will be used to build the underlying SchemaTransform.
    // If a mapping for the SchemaTransform exists, we use it to update parameter names to align
    // with the underlying SchemaTransform config schema
    @Nullable Map<String, String> aliases = getAliases().get(config.getTransformIdentifier());
    if (aliases != null && configMap != null) {
      for (Object rawKey : ((Map<?, ?>) configMap).keySet()) {
        if (!(rawKey instanceof String)) {
          throw new IllegalArgumentException(
              String.format(
                  "Invalid configuration for transform '%s': unknown field(s) [%s].",
                  config.getTransformIdentifier(), rawKey));
        }
      }
      Map<String, Object> remappedConfig = new HashMap<>();
      for (Map.Entry<String, Object> entry : configMap.entrySet()) {
        String paramName = entry.getKey();
        if (aliases.containsKey(paramName)) {
          // replace alias with the actual field name
          paramName = aliases.get(paramName);
        }
        remappedConfig.put(paramName, entry.getValue());
      }
      configMap = remappedConfig;
    }

    // Filter out configuration parameters explicitly denied in available_configs.yaml.
    @Nullable Set<String> deniedParams = getDeniedConfigs().get(config.getTransformIdentifier());
    if (deniedParams != null && !deniedParams.isEmpty() && configMap != null) {
      Map<String, Object> filteredConfig = new HashMap<>(configMap);
      for (String deniedParam : deniedParams) {
        if (filteredConfig.containsKey(deniedParam)) {
          @Nullable Object value = filteredConfig.remove(deniedParam);
          if (!isEmptyConfigValue(value)) {
            LOG.warn(
                "Configuration parameter '{}' is not allowed for Managed transform '{}' and will be ignored.",
                deniedParam,
                config.getTransformIdentifier());
          }
        }
      }
      configMap = filteredConfig;
    }

    validateNoUnknownKeys(config.getTransformIdentifier(), configMap, transformSchema);
    return YamlUtils.toBeamRow(configMap, transformSchema, false);
  }

  private static void validateNoUnknownKeys(
      String transformIdentifier, @Nullable Map<?, ?> configMap, Schema transformSchema) {
    if (configMap == null || configMap.isEmpty()) {
      return;
    }
    Set<String> unknownKeys = new TreeSet<>();
    collectUnknownKeys(configMap, transformSchema, "", unknownKeys);
    if (!unknownKeys.isEmpty()) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid configuration for transform '%s': unknown field(s) %s.",
              transformIdentifier, unknownKeys));
    }
  }

  private static void collectUnknownKeys(
      Map<?, ?> configMap, Schema schema, String pathPrefix, Set<String> unknownKeys) {
    for (Map.Entry<?, ?> entry : configMap.entrySet()) {
      Object rawKey = entry.getKey();
      if (!(rawKey instanceof String)) {
        unknownKeys.add(pathPrefix + rawKey);
        continue;
      }
      String key = (String) rawKey;
      if (!schema.hasField(key)) {
        unknownKeys.add(pathPrefix + key);
        continue;
      }
      Schema.Field field = schema.getField(key);
      collectNestedUnknownKeys(entry.getValue(), field.getType(), pathPrefix + key, unknownKeys);
    }
  }

  private static void collectNestedUnknownKeys(
      @Nullable Object value, Schema.FieldType fieldType, String path, Set<String> unknownKeys) {
    if (value == null) {
      return;
    }
    Schema.TypeName typeName = fieldType.getTypeName();
    if (typeName == Schema.TypeName.ROW && value instanceof Map) {
      @Nullable Schema nestedSchema = fieldType.getRowSchema();
      if (nestedSchema != null) {
        collectUnknownKeys((Map<?, ?>) value, nestedSchema, path + ".", unknownKeys);
      }
    } else if (typeName.isCollectionType() && value instanceof Collection) {
      @Nullable Schema.FieldType elementType = fieldType.getCollectionElementType();
      if (elementType != null) {
        int index = 0;
        for (Object item : (Collection<?>) value) {
          collectNestedUnknownKeys(item, elementType, path + "[" + index + "]", unknownKeys);
          index++;
        }
      }
    } else if (typeName == Schema.TypeName.MAP && value instanceof Map) {
      // Map keys are user-defined properties (like catalog_properties), so only check nested
      // values.
      @Nullable Schema.FieldType mapValueType = fieldType.getMapValueType();
      if (mapValueType != null) {
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
          collectNestedUnknownKeys(
              entry.getValue(), mapValueType, path + "[" + entry.getKey() + "]", unknownKeys);
        }
      }
    }
    // A STRING field like Kafka's 'schema' can receive a YAML map or list that YamlUtils turns into
    // JSON, so skip key checks there.
  }

  private static boolean isEmptyConfigValue(@Nullable Object value) {
    if (value == null) {
      return true;
    }
    if (value instanceof String) {
      return ((String) value).isEmpty();
    }
    if (value instanceof Collection) {
      return ((Collection<?>) value).isEmpty();
    }
    if (value instanceof Map) {
      return ((Map<?, ?>) value).isEmpty();
    }
    return false;
  }

  private static class DeniedConfigsHolder {
    private static final Map<String, Set<String>> INSTANCE = loadDeniedConfigs();
  }

  @VisibleForTesting
  static Map<String, Set<String>> getDeniedConfigs() {
    return DeniedConfigsHolder.INSTANCE;
  }

  private static Map<String, Set<String>> loadDeniedConfigs() {
    try (InputStream inputStream =
        checkStateNotNull(
            checkStateNotNull(ManagedSchemaTransformProvider.class.getClassLoader())
                .getResourceAsStream("available_configs.yaml"))) {
      @Nullable Map<String, Object> rawConfigs = YamlUtils.loadFromStream(inputStream);
      ImmutableMap.Builder<String, Set<String>> deniedConfigs = ImmutableMap.builder();
      if (rawConfigs != null) {
        for (Map.Entry<String, Object> entry : rawConfigs.entrySet()) {
          if (entry.getValue() instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> transformConfig = (Map<String, Object>) entry.getValue();
            @Nullable Object denied = transformConfig.get("denied");
            if (denied instanceof Collection) {
              ImmutableSet.Builder<String> deniedSet = ImmutableSet.builder();
              for (Object field : (Collection<?>) denied) {
                if (field != null) {
                  deniedSet.add(field.toString());
                }
              }
              deniedConfigs.put(entry.getKey(), deniedSet.build());
            }
          }
        }
      }
      return deniedConfigs.build();
    } catch (IOException e) {
      throw new RuntimeException("Failed to load available_configs.yaml", e);
    }
  }

  public static Map<String, Map<String, String>> getAliases() {
    InputStream inputStream =
        checkStateNotNull(
            checkStateNotNull(ManagedSchemaTransformProvider.class.getClassLoader())
                .getResourceAsStream("config_aliases.yaml"));

    Map<String, Map<String, String>> aliases = new HashMap<>();
    for (Map.Entry<String, Object> entry : YamlUtils.loadFromStream(inputStream).entrySet()) {
      aliases.put(entry.getKey(), (Map<String, String>) entry.getValue());
    }
    return aliases;
  }

  // We load providers separately, after construction, to prevent the
  // 'ManagedSchemaTransformProvider' from being initialized in a recursive loop
  // when being loaded using 'AutoValue'.
  synchronized Map<String, SchemaTransformProvider> getAllProviders() {
    if (this.providersCached) {
      return schemaTransformProvidersCache;
    }
    try {
      for (SchemaTransformProvider schemaTransformProvider :
          ServiceLoader.load(SchemaTransformProvider.class)) {
        if (schemaTransformProvidersCache.containsKey(schemaTransformProvider.identifier())) {
          throw new IllegalArgumentException(
              "Found multiple SchemaTransformProvider implementations with the same identifier "
                  + schemaTransformProvider.identifier());
        }
        if (supportedIdentifiers == null
            || supportedIdentifiers.contains(schemaTransformProvider.identifier())) {
          if (schemaTransformProvider.identifier().equals("beam:transform:managed:v1")) {
            // Prevent recursively adding the 'ManagedSchemaTransformProvider'.
            continue;
          }
          schemaTransformProvidersCache.put(
              schemaTransformProvider.identifier(), schemaTransformProvider);
        }
      }
      this.providersCached = true;
      return schemaTransformProvidersCache;
    } catch (Exception e) {
      throw new RuntimeException(e.getMessage());
    }
  }
}
