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
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A catalog over a {@link HadoopCatalog}, which tests pick with {@code catalog-impl}. With {@link
 * #REFUSE_SCANS} set, the tables it loads throw on {@code newScan()}, so a test fails if planning
 * scans the loaded table instead of a copy. Its commits can fail, lose the request or the response,
 * drop the connection after landing, race another writer's commit, or return without writing
 * anything. The faults are static, since each stage builds its own catalog.
 */
public class TestCatalog implements Catalog {
  enum Fault {
    NONE,
    /** Every commit fails with a {@link CommitFailedException}, which core retries. */
    FAIL,
    /** A commit throws {@link CommitStateUnknownException} before it lands. */
    LOSE_REQUEST,
    /** A commit lands, then throws {@link CommitStateUnknownException}. */
    LOSE_RESPONSE,
    /** A commit lands, then throws a {@link RESTException}, as a dropped REST connection does. */
    LOSE_CONNECTION,
    /** A commit returns without writing anything. */
    FALSE_SUCCESS,
    /** A commit lands, then every refresh fails. */
    FAIL_REFRESH
  }

  /** The catalog property that makes the tables it loads refuse to scan. */
  static final String REFUSE_SCANS = "refuse-scans";

  static volatile Fault fault = Fault.NONE;

  private static final AtomicInteger COMMITS = new AtomicInteger();
  private static volatile int raceAt;
  private static volatile @Nullable Runnable racer;
  private static volatile boolean refreshFails;

  private final HadoopCatalog inner = new HadoopCatalog();
  private boolean refuseScans;

  public TestCatalog() {}

  static void reset() {
    fault = Fault.NONE;
    COMMITS.set(0);
    racer = null;
    refreshFails = false;
  }

  /** Runs {@code racer}, another writer's commit, just before the {@code commit}-th commit call. */
  static void raceBefore(int commit, Runnable racer) {
    COMMITS.set(0);
    raceAt = commit;
    TestCatalog.racer = racer;
  }

  /** A config for this catalog over {@code warehouse}, with {@link TestFileIO}. */
  static IcebergCatalogConfig config(String warehouse) {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(
            ImmutableMap.of(
                CatalogProperties.CATALOG_IMPL,
                TestCatalog.class.getName(),
                CatalogProperties.WAREHOUSE_LOCATION,
                warehouse,
                CatalogProperties.FILE_IO_IMPL,
                TestFileIO.class.getName()))
        .build();
  }

  @Override
  public void initialize(String name, Map<String, String> properties) {
    refuseScans = Boolean.parseBoolean(properties.get(REFUSE_SCANS));
    inner.setConf(new Configuration());
    inner.initialize(name, properties);
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    return inner.listTables(namespace);
  }

  @Override
  public boolean dropTable(TableIdentifier identifier, boolean purge) {
    return inner.dropTable(identifier, purge);
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    inner.renameTable(from, to);
  }

  @Override
  public Table loadTable(TableIdentifier identifier) {
    Table table = inner.loadTable(identifier);
    TableOperations ops = new FaultyOperations(((HasTableOperations) table).operations());
    return refuseScans ? new NoScanTable(ops, table.name()) : new BaseTable(ops, table.name());
  }

  private static class NoScanTable extends BaseTable {
    NoScanTable(TableOperations ops, String name) {
      super(ops, name);
    }

    @Override
    public TableScan newScan() {
      throw new UnsupportedOperationException("Scanned the loaded table instead of a copy");
    }
  }

  private static class FaultyOperations implements TableOperations {
    private final TableOperations delegate;

    FaultyOperations(TableOperations delegate) {
      this.delegate = delegate;
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      @Nullable Runnable race = racer;
      if (COMMITS.incrementAndGet() == raceAt && race != null) {
        race.run();
      }
      Fault current = fault;
      switch (current) {
        case FAIL:
          throw new CommitFailedException("Injected commit failure");
        case LOSE_REQUEST:
          throw new CommitStateUnknownException(new RuntimeException("Injected lost request"));
        case FALSE_SUCCESS:
          return;
        default:
          delegate.commit(base, metadata);
      }
      refreshFails = current == Fault.FAIL_REFRESH;
      if (current == Fault.LOSE_RESPONSE) {
        throw new CommitStateUnknownException(new RuntimeException("Injected lost response"));
      }
      if (current == Fault.LOSE_CONNECTION) {
        throw new RESTException("Injected lost connection");
      }
    }

    @Override
    public TableMetadata current() {
      return delegate.current();
    }

    @Override
    public TableMetadata refresh() {
      if (refreshFails && fault == Fault.FAIL_REFRESH) {
        throw new RuntimeException("Injected refresh failure");
      }
      return delegate.refresh();
    }

    @Override
    public FileIO io() {
      return delegate.io();
    }

    @Override
    public EncryptionManager encryption() {
      return delegate.encryption();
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
