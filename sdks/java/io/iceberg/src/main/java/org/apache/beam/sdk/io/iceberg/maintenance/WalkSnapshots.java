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
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;

/**
 * Walks snapshots to every file they reach: manifest lists, statistics files and manifests ({@link
 * EnumerateReachableMetadata}), and the live data and delete files of those manifests ({@link
 * ReadManifests}).
 *
 * <p>Each emitted {@link FileInfo} takes its reachable flag from the snapshot it was reached from,
 * except that a manifest reached from both reachable and candidate snapshots is read once, as
 * reachable. The output is meant to be compared with {@link SetDifference}: files reached only from
 * candidate snapshots can be deleted. It may contain the same location more than once, including as
 * both reachable and candidate; {@link SetDifference} resolves those.
 *
 * <p>This is the walk that the table maintenance operations share. An operation's planning step
 * describes the snapshots to walk with {@link SnapshotDescriptor#describe}: for snapshot
 * expiration, the retained snapshots as reachable and the expired snapshots as candidates; for
 * orphan-file cleanup, every snapshot as reachable. Orphan-file cleanup also adds reachable files
 * that no snapshot reaches, such as previous table metadata files, alongside this output.
 */
class WalkSnapshots extends PTransform<PCollection<SnapshotDescriptor>, PCollection<FileInfo>> {

  private final IcebergCatalogConfig catalogConfig;

  private WalkSnapshots(IcebergCatalogConfig catalogConfig) {
    this.catalogConfig = catalogConfig;
  }

  /** Creates a transform that loads tables from {@code catalogConfig}. */
  static WalkSnapshots of(IcebergCatalogConfig catalogConfig) {
    return new WalkSnapshots(catalogConfig);
  }

  @Override
  public PCollection<FileInfo> expand(PCollection<SnapshotDescriptor> snapshots) {
    EnumerateReachableMetadata.Result metadata =
        snapshots.apply("EnumerateMetadata", EnumerateReachableMetadata.of(catalogConfig));
    PCollection<FileInfo> contentFiles =
        metadata.manifests().apply("ReadManifests", ReadManifests.of(catalogConfig));
    return PCollectionList.of(metadata.files())
        .and(contentFiles)
        .apply("Flatten", Flatten.pCollections())
        .setCoder(metadata.files().getCoder());
  }
}
