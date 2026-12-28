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

import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import java.io.Serializable;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.util.ReleaseInfo;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.dataflow.qual.Pure;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configuration of an Iceberg catalog.
 *
 * <p>Catalog and Hadoop configuration properties can reference secrets with inline placeholders,
 * e.g. {@code ${type:GcpSecret;version_name:projects/p/secrets/s/versions/latest}} or {@code Bearer
 * ${type:GcpSecret;...}} (see {@link org.apache.beam.sdk.util.Secret#resolvePlaceholders(String)}).
 * Placeholders are kept in this config and only resolved when a catalog, {@link
 * org.apache.iceberg.io.FileIO} or Hadoop configuration is created, so secret values are not
 * serialized with the pipeline.
 *
 * <p>Secrets are resolved wherever that happens: on workers, and also during pipeline construction
 * or expansion (e.g. reading a table's schema creates the catalog). The environment that submits or
 * expands the pipeline, such as an expansion service, needs access to the secrets too.
 */
@AutoValue
public abstract class IcebergCatalogConfig implements Serializable {
  private static final Logger LOG = LoggerFactory.getLogger(IcebergCatalogConfig.class);

  /** Added to the descriptions of catalog and Hadoop configuration properties fields. */
  static final String SECRET_PLACEHOLDERS_DESCRIPTION =
      " Values can reference secrets with placeholders such as"
          + " ${type:GcpSecret;version_name:projects/p/secrets/s/versions/latest},"
          + " which are only resolved when a catalog, FileIO or Hadoop configuration is created,"
          + " during pipeline construction or on workers.";

  private static final ConcurrentHashMap<IcebergCatalogConfig, CachedCatalog> CATALOG_CACHE =
      new ConcurrentHashMap<>();

  /** The name of the catalog. */
  @Pure
  @Nullable
  public abstract String getCatalogName();

  /** The catalog properties, which may contain secret placeholders. */
  @Pure
  @Nullable
  public abstract Map<String, String> getCatalogProperties();

  /** The Hadoop configuration properties, which may contain secret placeholders. */
  @Pure
  @Nullable
  public abstract Map<String, String> getConfigProperties();

  @Pure
  public static Builder builder() {
    return new AutoValue_IcebergCatalogConfig.Builder();
  }

  public abstract Builder toBuilder();

  public Catalog catalog() {
    return CATALOG_CACHE.computeIfAbsent(this, IcebergCatalogConfig::buildCatalog).catalog;
  }

  /**
   * Constructs and returns a new {@link Configuration} populated with properties from {@link
   * #getConfigProperties()}, with their secret placeholders resolved. Each secret is fetched once
   * per JVM (see {@link org.apache.beam.sdk.util.Secret#resolvePlaceholders(String, boolean)}).
   *
   * <p>The returned configuration can contain secret values, so it must not be serialized or
   * logged.
   */
  public Configuration getHadoopConfiguration() {
    Configuration config = new Configuration();
    for (Map.Entry<String, String> prop :
        CatalogSecrets.resolve(getConfigProperties()).entrySet()) {
      config.set(prop.getKey(), prop.getValue());
    }
    return config;
  }

  /**
   * Returns {@link #getCatalogProperties()} with their secret placeholders resolved. Each secret is
   * fetched once per JVM (see {@link org.apache.beam.sdk.util.Secret#resolvePlaceholders(String,
   * boolean)}).
   *
   * <p>The returned map can contain secret values, so it must not be serialized or logged.
   */
  public Map<String, String> getResolvedCatalogProperties() {
    return CatalogSecrets.resolve(getCatalogProperties());
  }

  /**
   * Puts the secret placeholders of {@link #getCatalogProperties()} back into the properties of
   * {@link org.apache.iceberg.io.FileIOParser} JSON, e.g. of a {@link org.apache.iceberg.io.FileIO}
   * created by the catalog, so the JSON can be serialized without secret values.
   *
   * <p>Values are compared with the properties the cached catalog was built with, not with newly
   * resolved ones: a secret that was rotated after the catalog was built still matches the value in
   * the catalog's FileIO.
   */
  String restoreSecretPlaceholdersInFileIoJson(String fileIoJson) {
    return CatalogSecrets.restorePlaceholdersInFileIoJson(
        fileIoJson, getCatalogProperties(), this::getCatalogBuildProperties);
  }

  /**
   * The properties the cached catalog was built with, or the resolved catalog properties if the
   * catalog wasn't built yet.
   */
  private Map<String, String> getCatalogBuildProperties() {
    CachedCatalog cached = CATALOG_CACHE.get(this);
    return cached != null ? cached.properties : getResolvedCatalogProperties();
  }

  /**
   * A catalog and the properties it was built with. Not serializable, since the properties can
   * contain secret values.
   */
  private static final class CachedCatalog {
    final Catalog catalog;
    final Map<String, String> properties;

    CachedCatalog(Catalog catalog, Map<String, String> properties) {
      this.catalog = catalog;
      this.properties = properties;
    }
  }

  private static CachedCatalog buildCatalog(IcebergCatalogConfig catalogConfig) {
    String catalogName = catalogConfig.getCatalogName();
    if (catalogName == null) {
      catalogName = "apache-beam-" + ReleaseInfo.getReleaseInfo().getVersion();
    }
    Map<String, String> catalogProps = catalogConfig.getResolvedCatalogProperties();
    Configuration config = catalogConfig.getHadoopConfiguration();
    // Pass a mutable copy: some catalog implementations modify the properties they get.
    return new CachedCatalog(
        CatalogUtil.buildIcebergCatalog(catalogName, new HashMap<>(catalogProps), config),
        catalogProps);
  }

  private void checkSupportsNamespaces() {
    Preconditions.checkState(
        catalog() instanceof SupportsNamespaces,
        "Catalog '%s' does not support handling namespaces.",
        catalog().name());
  }

  public boolean createNamespace(String namespace) {
    checkSupportsNamespaces();
    String[] components = Iterables.toArray(Splitter.on('.').split(namespace), String.class);

    try {
      ((SupportsNamespaces) catalog()).createNamespace(Namespace.of(components));
      return true;
    } catch (AlreadyExistsException e) {
      return false;
    }
  }

  public boolean namespaceExists(String namespace) {
    checkSupportsNamespaces();
    return ((SupportsNamespaces) catalog()).namespaceExists(Namespace.of(namespace));
  }

  public Set<String> listNamespaces() {
    checkSupportsNamespaces();

    return ((SupportsNamespaces) catalog())
        .listNamespaces().stream().map(Namespace::toString).collect(Collectors.toSet());
  }

  public boolean dropNamespace(String namespace, boolean cascade) {
    checkSupportsNamespaces();

    String[] components = Iterables.toArray(Splitter.on('.').split(namespace), String.class);
    Namespace ns = Namespace.of(components);

    if (!((SupportsNamespaces) catalog()).namespaceExists(ns)) {
      return false;
    }

    // Cascade will delete all contained tables first
    if (cascade) {
      catalog().listTables(ns).forEach(catalog()::dropTable);
    }

    // Drop the namespace
    return ((SupportsNamespaces) catalog()).dropNamespace(Namespace.of(components));
  }

  public void createTable(
      String tableIdentifier,
      Schema tableSchema,
      @Nullable List<String> partitionFields,
      @Nullable Map<String, String> properties) {
    createTable(tableIdentifier, tableSchema, partitionFields, properties, null);
  }

  /**
   * Like {@link #createTable(String, Schema, List, Map)}, also setting the table's identifier
   * (primary key) fields, which must be non-nullable columns.
   */
  public void createTable(
      String tableIdentifier,
      Schema tableSchema,
      @Nullable List<String> partitionFields,
      @Nullable Map<String, String> properties,
      @Nullable List<String> identifierFields) {
    TableIdentifier icebergIdentifier = IcebergUtils.parseTableIdentifier(tableIdentifier);
    org.apache.iceberg.Schema icebergSchema =
        withIdentifierFields(IcebergUtils.beamSchemaToIcebergSchema(tableSchema), identifierFields);
    PartitionSpec icebergSpec = PartitionUtils.toPartitionSpec(partitionFields, tableSchema);
    try {
      LOG.info(
          "Attempting to create table '{}', with schema: {}, partition spec: {}.",
          icebergIdentifier,
          icebergSchema,
          icebergSpec);
      Catalog.TableBuilder builder =
          catalog().buildTable(icebergIdentifier, icebergSchema).withPartitionSpec(icebergSpec);
      if (properties != null) {
        builder = builder.withProperties(properties);
      }
      builder.create();

      LOG.info("Successfully created table '{}'.", icebergIdentifier);
    } catch (AlreadyExistsException e) {
      throw new TableAlreadyExistsException(e);
    }
  }

  private static org.apache.iceberg.Schema withIdentifierFields(
      org.apache.iceberg.Schema schema, @Nullable List<String> identifierFields) {
    if (identifierFields == null || identifierFields.isEmpty()) {
      return schema;
    }
    Set<Integer> identifierFieldIds =
        identifierFields.stream()
            .map(name -> checkArgumentNotNull(schema.findField(name), "Unknown column '%s'", name))
            .map(Types.NestedField::fieldId)
            .collect(Collectors.toSet());
    return new org.apache.iceberg.Schema(schema.columns(), identifierFieldIds);
  }

  public @Nullable IcebergTableInfo loadTable(String tableIdentifier) {
    TableIdentifier icebergIdentifier = IcebergUtils.parseTableIdentifier(tableIdentifier);
    try {
      Table table = catalog().loadTable(icebergIdentifier);
      return new IcebergTableInfo(tableIdentifier, table);
    } catch (NoSuchTableException ignored) {
      return null;
    }
  }

  // Helper class to pass information to Beam SQL module without relying on Iceberg deps
  public static class IcebergTableInfo {
    private final String identifier;
    private final Table table;

    IcebergTableInfo(String identifier, Table table) {
      this.identifier = identifier;
      this.table = table;
    }

    public String getIdentifier() {
      return identifier;
    }

    public Schema getSchema() {
      return IcebergUtils.icebergSchemaToBeamSchema(table.schema());
    }

    public Map<String, String> getProperties() {
      return table.properties();
    }

    /** The table's identifier (primary key) fields. */
    public List<String> getIdentifierFields() {
      org.apache.iceberg.Schema schema = table.schema();
      return schema.identifierFieldIds().stream()
          .map(id -> checkStateNotNull(schema.findColumnName(id)))
          .collect(Collectors.toList());
    }

    public void updateTableProps(Map<String, String> setProps, List<String> resetProps) {
      if (setProps.isEmpty() && resetProps.isEmpty()) {
        return;
      }

      UpdateProperties update = table.updateProperties();
      resetProps.forEach(update::remove);
      setProps.forEach(update::set);

      update.commit();
    }

    public void updateSchema(List<Schema.Field> columnsToAdd, Collection<String> columnsToDrop) {
      if (columnsToAdd.isEmpty() && columnsToDrop.isEmpty()) {
        return;
      }
      UpdateSchema update = table.updateSchema();
      ImmutableList.Builder<String> requiredColumns = ImmutableList.builder();

      for (Schema.Field col : columnsToAdd) {
        String name = col.getName();
        Type type = IcebergUtils.beamFieldTypeToIcebergFieldType(col.getType(), 0).type;
        String desc = col.getDescription();

        if (col.getType().getNullable()) {
          if (desc.isEmpty()) {
            update.addColumn(name, type);
          } else {
            update.addColumn(name, type, desc);
          }
        } else {
          requiredColumns.add(name);
        }
      }
      if (!requiredColumns.build().isEmpty()) {
        throw new UnsupportedOperationException(
            "Adding required columns is not yet supported. "
                + "Encountered required columns: "
                + requiredColumns.build());
      }

      columnsToDrop.forEach(update::deleteColumn);

      update.commit();
    }

    public void updateIdentifierFields(List<String> identifierFields) {
      table.updateSchema().setIdentifierFields(identifierFields).commit();
    }

    public void updatePartitionSpec(
        List<String> partitionsToAdd, Collection<String> partitionsToDrop) {
      if (partitionsToAdd.isEmpty() && partitionsToDrop.isEmpty()) {
        return;
      }
      UpdatePartitionSpec update = table.updateSpec();

      partitionsToDrop.stream().map(PartitionUtils::toIcebergTerm).forEach(update::removeField);
      partitionsToAdd.stream().map(PartitionUtils::toIcebergTerm).forEach(update::addField);

      update.commit();
    }
  }

  public boolean dropTable(String tableIdentifier) {
    TableIdentifier icebergIdentifier = IcebergUtils.parseTableIdentifier(tableIdentifier);
    return catalog().dropTable(icebergIdentifier);
  }

  public Set<String> listTables(String namespace) {
    return catalog().listTables(Namespace.of(namespace)).stream()
        .map(TableIdentifier::toString)
        .collect(Collectors.toSet());
  }

  @AutoValue.Builder
  public abstract static class Builder {
    public abstract Builder setCatalogName(@Nullable String catalogName);

    public abstract Builder setCatalogProperties(@Nullable Map<String, String> props);

    public abstract Builder setConfigProperties(@Nullable Map<String, String> props);

    public abstract IcebergCatalogConfig build();
  }
}
