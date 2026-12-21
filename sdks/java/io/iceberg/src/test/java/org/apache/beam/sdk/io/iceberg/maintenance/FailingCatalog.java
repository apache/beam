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
package org.apache.beam.sdk.io.iceberg.maintenance;

import com.google.common.collect.ImmutableMap;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;

/**
 * A Hadoop catalog for tests whose tables fail by name, to inject failures around commits:
 *
 * <ul>
 *   <li>{@value #COMMIT_FAILS} rejects every commit with {@link CommitFailedException}, without
 *       committing. Set {@code commit.retry.num-retries} to 0 on the table to avoid retries.
 *   <li>{@value #COMMIT_UNKNOWN} commits, then throws {@link CommitStateUnknownException}.
 *   <li>{@value #REFRESH_FAILS} fails to refresh its metadata after a commit.
 *   <li>{@value #LAZY_SNAPSHOTS} loads its snapshot list lazily, from the table's state when the
 *       list is first read, as REST catalogs do when they load only referenced snapshots.
 * </ul>
 *
 * <p>Other tables behave as in {@link HadoopCatalog}.
 */
public class FailingCatalog extends HadoopCatalog {

  static final String COMMIT_FAILS = "commit_fails";
  static final String COMMIT_UNKNOWN = "commit_unknown";
  static final String REFRESH_FAILS = "refresh_fails";
  static final String LAZY_SNAPSHOTS = "lazy_snapshots";

  /** Returns a catalog configuration for this catalog over the warehouse at {@code location}. */
  static IcebergCatalogConfig config(String location) {
    return IcebergCatalogConfig.builder()
        .setCatalogName("failing")
        .setCatalogProperties(
            ImmutableMap.of(
                CatalogProperties.CATALOG_IMPL,
                FailingCatalog.class.getName(),
                CatalogProperties.WAREHOUSE_LOCATION,
                location))
        .build();
  }

  @Override
  protected TableOperations newTableOps(TableIdentifier identifier) {
    TableOperations operations = super.newTableOps(identifier);
    switch (identifier.name()) {
      case COMMIT_FAILS:
      case COMMIT_UNKNOWN:
      case REFRESH_FAILS:
        return new FailingOperations(operations, identifier.name());
      case LAZY_SNAPSHOTS:
        return new LazySnapshotsOperations(operations);
      default:
        return operations;
    }
  }

  /**
   * Returns metadata whose snapshot list is loaded when it is first read, from the table's state at
   * that time.
   */
  private static class LazySnapshotsOperations implements TableOperations {
    private final TableOperations delegate;

    LazySnapshotsOperations(TableOperations delegate) {
      this.delegate = delegate;
    }

    /** Builds lazy metadata the way {@code RESTSessionCatalog} does in its referenced-only mode. */
    private TableMetadata lazy(TableMetadata metadata) {
      TableOperations delegate = this.delegate;
      return TableMetadata.buildFrom(metadata)
          .withMetadataLocation(metadata.metadataFileLocation())
          .setPreviousFileLocation(null)
          .setSnapshotsSupplier(() -> delegate.refresh().snapshots())
          .discardChanges()
          .build();
    }

    @Override
    public TableMetadata current() {
      return lazy(delegate.current());
    }

    @Override
    public TableMetadata refresh() {
      return lazy(delegate.refresh());
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      // The delegate checks that the base is its own current metadata.
      delegate.commit(delegate.current(), metadata);
    }

    @Override
    public FileIO io() {
      return delegate.io();
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return delegate.metadataFileLocation(fileName);
    }

    @Override
    public LocationProvider locationProvider() {
      return delegate.locationProvider();
    }
  }

  private static class FailingOperations implements TableOperations {
    private final TableOperations delegate;
    private final String failure;
    private boolean committed = false;

    FailingOperations(TableOperations delegate, String failure) {
      this.delegate = delegate;
      this.failure = failure;
    }

    @Override
    public TableMetadata current() {
      return delegate.current();
    }

    @Override
    public TableMetadata refresh() {
      if (committed && failure.equals(REFRESH_FAILS)) {
        throw new IllegalStateException("Injected refresh failure");
      }
      return delegate.refresh();
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      if (failure.equals(COMMIT_FAILS)) {
        throw new CommitFailedException("Injected commit failure");
      }
      delegate.commit(base, metadata);
      committed = true;
      if (failure.equals(COMMIT_UNKNOWN)) {
        throw new CommitStateUnknownException(new RuntimeException("Injected unknown state"));
      }
    }

    @Override
    public FileIO io() {
      return delegate.io();
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return delegate.metadataFileLocation(fileName);
    }

    @Override
    public LocationProvider locationProvider() {
      return delegate.locationProvider();
    }
  }
}
