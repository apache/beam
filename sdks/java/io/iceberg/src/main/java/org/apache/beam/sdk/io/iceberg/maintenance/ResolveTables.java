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

import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * Resolves the table identifiers given to a maintenance operation into a distinct set of canonical
 * identifiers.
 *
 * <p>Each input is parsed with {@link IcebergUtils#parseTableIdentifier}, which accepts both the
 * dotted form ({@code db.table}) and the JSON form ({@code {"namespace": ["db"], "name":
 * "table"}}), and rendered back in a canonical form. Duplicates are then removed, so a table given
 * more than once, or in both forms, is emitted once (per window). This matters for operations that
 * commit to the table, which must commit at most once per run.
 *
 * <p>The canonical form is {@link IcebergUtils#tableIdentifierToString}: the dotted form when it
 * parses back to the same identifier, and the JSON form otherwise (for example, when a namespace
 * level contains a dot). Either form is accepted by {@link
 * org.apache.beam.sdk.io.iceberg.TableCache}.
 *
 * <p>Distinctness is per window and by exact identifier. Names that a case-insensitive catalog
 * treats as equal are not merged, so such a table may be processed more than once.
 *
 * <p>The catalog is not contacted. Checks that need table metadata, such as {@link
 * MaintenanceChecks#checkGcEnabled}, are run by each operation on the table it acts on.
 *
 * <p>An identifier that cannot be parsed fails the pipeline.
 */
class ResolveTables extends PTransform<PCollection<String>, PCollection<String>> {

  private ResolveTables() {}

  static ResolveTables create() {
    return new ResolveTables();
  }

  @Override
  public PCollection<String> expand(PCollection<String> tableIdentifiers) {
    return tableIdentifiers
        .apply(
            "Canonicalize",
            MapElements.into(TypeDescriptors.strings()).via(ResolveTables::canonicalize))
        .apply("Distinct", Distinct.create());
  }

  /**
   * Returns the canonical form of {@code tableIdentifier}.
   *
   * @throws IllegalArgumentException if {@code tableIdentifier} cannot be parsed
   */
  static String canonicalize(String tableIdentifier) {
    TableIdentifier identifier;
    try {
      identifier = IcebergUtils.parseTableIdentifier(tableIdentifier);
    } catch (RuntimeException e) {
      throw new IllegalArgumentException("Invalid table identifier: '" + tableIdentifier + "'", e);
    }
    return IcebergUtils.tableIdentifierToString(identifier);
  }
}
