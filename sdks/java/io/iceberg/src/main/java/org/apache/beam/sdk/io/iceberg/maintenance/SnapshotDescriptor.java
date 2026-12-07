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

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import com.google.auto.value.AutoValue;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldNumber;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.StatisticsFile;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * An encodable description of one snapshot whose metadata a maintenance operation walks, used to
 * distribute manifest-list reads across workers.
 *
 * <p>The snapshot itself is carried as JSON ({@link SnapshotParser}), so a worker can read its
 * manifest list even after the snapshot has been expired from table metadata. The descriptor also
 * carries whether the snapshot's files are reachable, the statistics files of the snapshot, and,
 * for deletion candidates, the partition specs its manifests may have been written with.
 *
 * <p>Use {@link #describe} or {@link #of} to create instances.
 */
@DefaultSchema(AutoValueSchema.class)
@AutoValue
@Internal
public abstract class SnapshotDescriptor {

  /** The identifier of the table the snapshot belongs to. */
  @SchemaFieldNumber("0")
  public abstract String getTableIdentifier();

  /** The snapshot ID. */
  @SchemaFieldNumber("1")
  public abstract long getSnapshotId();

  /** The snapshot, serialized with {@link SnapshotParser#toJson(Snapshot, boolean)}. */
  @SchemaFieldNumber("2")
  abstract String getSnapshotJson();

  /**
   * Whether the snapshot's files are reachable from table state that must be preserved. Copied onto
   * every {@link FileInfo} and {@link ManifestDescriptor} derived from the snapshot.
   */
  @SchemaFieldNumber("3")
  public abstract boolean getReachable();

  /** The locations of the snapshot's statistics and partition statistics files. */
  @SchemaFieldNumber("4")
  public abstract List<String> getStatisticsPaths();

  /** The carried partition specs, as JSON by spec ID. Empty for reachable snapshots. */
  @SchemaFieldNumber("5")
  abstract Map<Integer, String> getCarriedSpecJson();

  /** The schemas the carried specs are bound to, as pruned JSON by spec ID. */
  @SchemaFieldNumber("6")
  abstract Map<Integer, String> getCarriedSchemaJson();

  /**
   * Describes each of {@code snapshots}, attaching the statistics files whose snapshot ID matches.
   *
   * <p>Statistics files whose snapshot ID matches none of {@code snapshots} are not attached to any
   * descriptor. A planner whose reachable state includes every statistics file in table metadata,
   * as Spark's {@code DeleteOrphanFiles} does, must emit such files itself.
   *
   * @param statistics the table's statistics files
   * @param partitionStatistics the table's partition statistics files
   * @param carriedSpecs partition specs to carry, by spec ID. Must be empty when {@code reachable}
   *     is true, and non-empty otherwise. Deletion candidates carry every spec of the table
   *     metadata they were read from, so their manifests stay readable if a spec is later removed
   *     or its ID reused
   */
  public static List<SnapshotDescriptor> describe(
      String tableIdentifier,
      Iterable<Snapshot> snapshots,
      boolean reachable,
      List<StatisticsFile> statistics,
      List<PartitionStatisticsFile> partitionStatistics,
      Map<Integer, PartitionSpec> carriedSpecs) {
    Map<Long, List<String>> statisticsBySnapshot = new HashMap<>();
    for (StatisticsFile file : statistics) {
      statisticsBySnapshot
          .computeIfAbsent(file.snapshotId(), id -> new ArrayList<>())
          .add(file.path());
    }
    for (PartitionStatisticsFile file : partitionStatistics) {
      statisticsBySnapshot
          .computeIfAbsent(file.snapshotId(), id -> new ArrayList<>())
          .add(file.path());
    }

    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    for (Snapshot snapshot : snapshots) {
      List<String> statisticsPaths = statisticsBySnapshot.get(snapshot.snapshotId());
      descriptors.add(
          of(
              tableIdentifier,
              snapshot,
              reachable,
              statisticsPaths == null ? ImmutableList.of() : statisticsPaths,
              carriedSpecs));
    }
    return descriptors;
  }

  /**
   * Describes {@code snapshot}.
   *
   * @param statisticsPaths the locations of the snapshot's statistics files
   * @param carriedSpecs partition specs to carry, by spec ID. Must be empty when {@code reachable}
   *     is true, and non-empty otherwise
   * @throws IllegalArgumentException if specs are given for a reachable snapshot or missing for a
   *     candidate, or a spec's ID does not match its key
   */
  public static SnapshotDescriptor of(
      String tableIdentifier,
      Snapshot snapshot,
      boolean reachable,
      List<String> statisticsPaths,
      Map<Integer, PartitionSpec> carriedSpecs) {
    checkArgument(
        !reachable || carriedSpecs.isEmpty(),
        "Partition specs are only carried for deletion candidates, but snapshot %s is reachable",
        snapshot.snapshotId());
    checkArgument(
        reachable || !carriedSpecs.isEmpty(),
        "Deletion candidate snapshot %s must carry the partition specs of its table metadata",
        snapshot.snapshotId());
    ImmutableMap.Builder<Integer, String> specJson = ImmutableMap.builder();
    ImmutableMap.Builder<Integer, String> schemaJson = ImmutableMap.builder();
    for (Map.Entry<Integer, PartitionSpec> entry : carriedSpecs.entrySet()) {
      PartitionSpec spec = entry.getValue();
      checkArgument(
          spec.specId() == entry.getKey(),
          "Partition spec %s is keyed by spec ID %s",
          spec.specId(),
          entry.getKey());
      specJson.put(spec.specId(), PartitionSpecJson.specJson(spec));
      schemaJson.put(spec.specId(), PartitionSpecJson.schemaJson(spec));
    }
    return new AutoValue_SnapshotDescriptor.Builder()
        .setTableIdentifier(tableIdentifier)
        .setSnapshotId(snapshot.snapshotId())
        .setSnapshotJson(SnapshotParser.toJson(snapshot, false))
        .setReachable(reachable)
        .setStatisticsPaths(ImmutableList.copyOf(statisticsPaths))
        .setCarriedSpecJson(specJson.build())
        .setCarriedSchemaJson(schemaJson.build())
        .build();
  }

  /** Returns the described snapshot. Its manifest list is read with the table's {@code FileIO}. */
  public Snapshot snapshot() {
    return SnapshotParser.fromJson(getSnapshotJson());
  }

  /** Returns the carried partition spec with ID {@code specId}, or {@code null} if none. */
  public @Nullable PartitionSpec carriedSpec(int specId) {
    String specJson = getCarriedSpecJson().get(specId);
    String schemaJson = getCarriedSchemaJson().get(specId);
    if (specJson == null || schemaJson == null) {
      return null;
    }
    return PartitionSpecJson.parse(specJson, schemaJson);
  }

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setTableIdentifier(String tableIdentifier);

    abstract Builder setSnapshotId(long snapshotId);

    abstract Builder setSnapshotJson(String snapshotJson);

    abstract Builder setReachable(boolean reachable);

    abstract Builder setStatisticsPaths(List<String> statisticsPaths);

    abstract Builder setCarriedSpecJson(Map<Integer, String> carriedSpecJson);

    abstract Builder setCarriedSchemaJson(Map<Integer, String> carriedSchemaJson);

    abstract SnapshotDescriptor build();
  }
}
