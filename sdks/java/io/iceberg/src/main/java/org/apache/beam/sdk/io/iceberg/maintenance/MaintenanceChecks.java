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

import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.util.PropertyUtil;

/**
 * Safety checks that every table maintenance operation runs before acting on a table.
 *
 * <p>Operations call these on the same {@link Table} instance they then act on, loaded with current
 * metadata, so the checked state is the state that is acted on. A failed check fails the operation,
 * as in Iceberg's Spark actions; in a pipeline over several tables, it fails the pipeline.
 */
final class MaintenanceChecks {

  /**
   * The highest table format version the maintenance operations support. Format version 4 manifests
   * can reference other manifests, which {@link ReadManifests} does not follow.
   */
  static final int MAX_SUPPORTED_FORMAT_VERSION = 3;

  private MaintenanceChecks() {}

  /**
   * Checks that garbage collection is enabled for {@code table} ({@code gc.enabled}, enabled by
   * default).
   *
   * <p>Tables that share files with other tables disable garbage collection, because deleting a
   * file that is unreachable from one table may corrupt another.
   *
   * @param operation the operation being performed, as a verb phrase such as {@code "expire
   *     snapshots"}
   * @throws ValidationException if garbage collection is disabled
   */
  static void checkGcEnabled(Table table, String operation) {
    boolean gcEnabled =
        PropertyUtil.propertyAsBoolean(
            table.properties(), TableProperties.GC_ENABLED, TableProperties.GC_ENABLED_DEFAULT);
    ValidationException.check(
        gcEnabled,
        "Cannot %s for table %s: GC is disabled (deleting files may corrupt other tables)",
        operation,
        table.name());
  }

  /**
   * Checks that the maintenance operations can read the metadata of {@code table}. Format version 4
   * manifests can reference other manifests, which {@link ReadManifests} does not follow, so
   * planning over them would miss reachable files.
   *
   * @param operation the operation being performed, as a verb phrase such as {@code "expire
   *     snapshots"}
   * @throws UnsupportedOperationException if the table's format version is not supported
   */
  static void checkFormatVersionSupported(Table table, String operation) {
    int formatVersion = TableUtil.formatVersion(table);
    if (formatVersion > MAX_SUPPORTED_FORMAT_VERSION) {
      throw new UnsupportedOperationException(
          String.format(
              "Cannot %s for table %s: format version %s is not supported. "
                  + "The highest supported format version is %s.",
              operation, table.name(), formatVersion, MAX_SUPPORTED_FORMAT_VERSION));
    }
  }
}
