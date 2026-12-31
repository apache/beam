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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.base.MoreObjects;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.HistoryEntry;
import org.apache.iceberg.IncrementalAppendScan;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.ManageSnapshots;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.ReplaceSortOrder;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RewriteManifests;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateLocation;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.UpdateStatistics;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A lightweight adapter that implements {@link Table} backed by a {@link SerializableTableSpec}.
 *
 * <p>Delegates declarative metadata (schemas, partition specs, sort orders, properties) and {@link
 * FileIO} to the broadcasted {@link SerializableTableSpec}, and reconstructs the {@link
 * EncryptionManager} from catalog properties or falls back to {@link PlaintextEncryptionManager}.
 *
 * <p>All non-metadata or mutating operations (e.g. {@code refresh()}, {@code currentSnapshot()},
 * {@code newAppend()}, {@code updateSchema()}) throw {@link UnsupportedOperationException}. Table
 * commits are handled centrally in {@link AppendFilesToTables}.
 */
@Internal
@SuppressWarnings("nullness")
public class SideInputTable implements Table {

  private final SerializableTableSpec spec;
  private final EncryptionManager encryptionManager;
  private final LocationProvider locationProvider;
  private final @Nullable Configuration hadoopConf;

  public SideInputTable(SerializableTableSpec spec) {
    this(spec, Collections.emptyMap(), null);
  }

  public SideInputTable(SerializableTableSpec spec, Map<String, String> catalogProperties) {
    this(spec, catalogProperties, null);
  }

  public SideInputTable(
      SerializableTableSpec spec,
      Map<String, String> catalogProperties,
      @Nullable Configuration hadoopConf) {
    this.spec = checkNotNull(spec, "spec must not be null");
    checkNotNull(catalogProperties, "catalogProperties must not be null");
    this.hadoopConf = hadoopConf;
    this.locationProvider =
        LocationProviders.locationsFor(spec.getLocation(), spec.getProperties());

    Map<String, String> properties = spec.getProperties();
    if (!properties.containsKey(TableProperties.ENCRYPTION_TABLE_KEY)) {
      this.encryptionManager = PlaintextEncryptionManager.instance();
    } else {
      KeyManagementClient kmsClient = EncryptionUtil.createKmsClient(catalogProperties);
      this.encryptionManager =
          EncryptionUtil.createEncryptionManager(spec.getEncryptedKeys(), properties, kmsClient);
    }
  }

  public SideInputTable(SerializableTableSpec spec, EncryptionManager encryptionManager) {
    this(spec, encryptionManager, null);
  }

  public SideInputTable(
      SerializableTableSpec spec,
      EncryptionManager encryptionManager,
      @Nullable Configuration hadoopConf) {
    this.spec = checkNotNull(spec, "spec must not be null");
    this.encryptionManager = checkNotNull(encryptionManager, "encryptionManager must not be null");
    this.locationProvider =
        LocationProviders.locationsFor(spec.getLocation(), spec.getProperties());
    this.hadoopConf = hadoopConf;
  }

  public SideInputTable(SerializableTableSpec spec, IcebergCatalogConfig catalogConfig) {
    this(
        checkNotNull(spec, "spec must not be null"),
        resolveCatalogPropertiesIfEncrypted(
            spec, checkNotNull(catalogConfig, "catalogConfig must not be null")),
        catalogConfig.getHadoopConfiguration());
  }

  /**
   * Catalog properties are only needed to create the KMS client of an encrypted table. Resolving
   * them only then avoids fetching catalog-only secrets, e.g. a REST catalog token, on workers that
   * don't need them.
   */
  private static Map<String, String> resolveCatalogPropertiesIfEncrypted(
      SerializableTableSpec spec, IcebergCatalogConfig catalogConfig) {
    return spec.getProperties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
        ? catalogConfig.getResolvedCatalogProperties()
        : Collections.emptyMap();
  }

  public SerializableTableSpec getTableSpec() {
    return spec;
  }

  @Override
  public String name() {
    return spec.getName();
  }

  @Override
  public String location() {
    return spec.getLocation();
  }

  @Override
  public Schema schema() {
    return spec.getSchema();
  }

  @Override
  public Map<Integer, Schema> schemas() {
    return spec.getSchemas();
  }

  @Override
  public PartitionSpec spec() {
    return spec.getPartitionSpec();
  }

  @Override
  public Map<Integer, PartitionSpec> specs() {
    return spec.getPartitionSpecs();
  }

  @Override
  public SortOrder sortOrder() {
    return spec.getSortOrder();
  }

  @Override
  public Map<Integer, SortOrder> sortOrders() {
    return spec.getSortOrders();
  }

  @Override
  public Map<String, String> properties() {
    return spec.getProperties();
  }

  @Override
  public LocationProvider locationProvider() {
    return locationProvider;
  }

  @Override
  public FileIO io() {
    return spec.getFileIO(hadoopConf);
  }

  @Override
  public EncryptionManager encryption() {
    return encryptionManager;
  }

  @Override
  public void refresh() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support refresh.");
  }

  @Override
  public Snapshot currentSnapshot() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support snapshots.");
  }

  @Override
  public Snapshot snapshot(long snapshotId) {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support snapshots.");
  }

  @Override
  public Iterable<Snapshot> snapshots() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support snapshots.");
  }

  @Override
  public List<HistoryEntry> history() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support snapshots.");
  }

  @Override
  public Map<String, SnapshotRef> refs() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support snapshot refs.");
  }

  @Override
  public List<StatisticsFile> statisticsFiles() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support statisticsFiles.");
  }

  @Override
  public List<PartitionStatisticsFile> partitionStatisticsFiles() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support partitionStatisticsFiles.");
  }

  @Override
  public TableScan newScan() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support scans directly.");
  }

  @Override
  public IncrementalAppendScan newIncrementalAppendScan() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support scans directly.");
  }

  @Override
  public IncrementalChangelogScan newIncrementalChangelogScan() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support scans directly.");
  }

  @Override
  public UpdateSchema updateSchema() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public UpdatePartitionSpec updateSpec() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public UpdateProperties updateProperties() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public ReplaceSortOrder replaceSortOrder() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public UpdateLocation updateLocation() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public AppendFiles newAppend() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public AppendFiles newFastAppend() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public RewriteFiles newRewrite() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public RewriteManifests rewriteManifests() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public OverwriteFiles newOverwrite() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public RowDelta newRowDelta() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public ReplacePartitions newReplacePartitions() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public DeleteFiles newDelete() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public UpdateStatistics updateStatistics() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public ExpireSnapshots expireSnapshots() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public ManageSnapshots manageSnapshots() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public Transaction newTransaction() {
    throw new UnsupportedOperationException(
        "SideInputTable is a read-only metadata adapter and does not support table mutations.");
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof SideInputTable)) {
      return false;
    }
    SideInputTable that = (SideInputTable) o;
    return Objects.equals(spec, that.spec)
        && Objects.equals(encryptionManager, that.encryptionManager);
  }

  @Override
  public int hashCode() {
    return Objects.hash(spec, encryptionManager);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("spec", spec)
        .add("encryptionManager", encryptionManager)
        .add("hadoopConf", hadoopConf)
        .toString();
  }
}
