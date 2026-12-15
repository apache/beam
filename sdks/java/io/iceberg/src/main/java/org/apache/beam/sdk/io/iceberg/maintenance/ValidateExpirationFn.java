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

import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.iceberg.Table;

/**
 * Checks, without changing anything, that the snapshots of each input table can be expired, and
 * emits the table's canonical identifier ({@link ResolveTables#canonicalize}) if they can.
 *
 * <p>For each table identifier, this parses the identifier, loads the table, runs the {@link
 * MaintenanceChecks}, checks that the table exposes its metadata, and asks Iceberg which snapshots
 * the expiration would remove without committing it. That last step applies Iceberg's own checks of
 * the request: for example, a snapshot ID that a retained branch or tag still references is
 * rejected, as the commit would reject it. Snapshot IDs that are not in the table are ignored, as
 * in Iceberg, so that one set of IDs can be applied to several tables.
 *
 * <p>The checks are repeated by {@link PlanExpireSnapshotsFn} on the table it commits to; this step
 * exists so that the checks of every table can run before any table is committed. Unused partition
 * specs and schemas are not computed here, so failures that only that computation would raise are
 * left to the commit.
 *
 * <p>A table that fails is passed to the {@link BadRecordRouter}, with the table identifier as the
 * record (in canonical form, if it could be parsed) and {@link #VALIDATION_FAILED} as the
 * description. The default {@link BadRecordRouter#THROWING_ROUTER} rethrows the failure; {@link
 * BadRecordRouter#RECORDING_ROUTER} emits a {@link BadRecord} to {@link
 * BadRecordRouter#BAD_RECORD_TAG} instead.
 */
class ValidateExpirationFn extends DoFn<String, String> {

  /** The canonical identifiers of the tables that passed validation. */
  static final TupleTag<String> VALID_TABLES = new TupleTag<String>() {};

  /** Describes a table that failed validation. */
  static final String VALIDATION_FAILED =
      "Failed to validate the snapshot expiration before committing. The table was not changed.";

  private final IcebergCatalogConfig catalogConfig;
  private final PlanExpireSnapshotsFn.Options options;
  private final BadRecordRouter badRecordRouter;

  /**
   * Creates a validation step that passes failed tables to {@code badRecordRouter}. With {@link
   * BadRecordRouter#RECORDING_ROUTER}, the {@code ParDo} must declare {@link
   * BadRecordRouter#BAD_RECORD_TAG} as an output.
   */
  ValidateExpirationFn(
      IcebergCatalogConfig catalogConfig,
      PlanExpireSnapshotsFn.Options options,
      BadRecordRouter badRecordRouter) {
    this.catalogConfig = catalogConfig;
    this.options = options;
    this.badRecordRouter = badRecordRouter;
  }

  @ProcessElement
  public void processElement(@Element String tableIdentifier, MultiOutputReceiver output)
      throws Exception {
    // Failures are reported with the canonical identifier once the input has been parsed, as in
    // the later steps.
    String canonical = tableIdentifier;
    try {
      canonical = ResolveTables.canonicalize(tableIdentifier);
      Table table = catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(canonical));
      MaintenanceChecks.checkGcEnabled(table, "expire snapshots");
      MaintenanceChecks.checkFormatVersionSupported(table, "expire snapshots");
      PlanExpireSnapshotsFn.operations(table, canonical);
      try {
        // apply() computes the expiration without committing it. Finding unused specs and schemas
        // would read every retained manifest list, so it is left to the commit.
        PlanExpireSnapshotsFn.configure(table, options).cleanExpiredMetadata(false).apply();
      } catch (IllegalArgumentException e) {
        throw PlanExpireSnapshotsFn.withTable(e, canonical);
      }
    } catch (RuntimeException e) {
      PlanExpireSnapshotsFn.route(badRecordRouter, output, canonical, e, VALIDATION_FAILED);
      return;
    }
    output.get(VALID_TABLES).output(canonical);
  }
}
