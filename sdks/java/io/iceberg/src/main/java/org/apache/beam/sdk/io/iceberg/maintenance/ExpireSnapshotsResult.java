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

import com.google.auto.value.AutoValue;
import java.io.Serializable;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldNumber;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;

/**
 * The result of expiring snapshots from one table: how many snapshots were expired, and how many
 * files of each kind were deleted because only expired snapshots referenced them.
 *
 * <p>The deleted-file counts match those of Iceberg's Spark {@code ExpireSnapshots} action. A file
 * is counted as deleted unless its deletion was reported as failed by the table's {@code FileIO};
 * some {@code FileIO} implementations do not report every failure. When the expiration is run
 * without deleting files, the counts are the files that would have been deleted.
 *
 * <p>Elements are encoded with a schema coder. The class is also {@link Serializable} because
 * {@code Combine.globally} captures the combine's default (empty-input) value, {@link #zeros()}, in
 * a Java-serialized DoFn.
 */
@DefaultSchema(AutoValueSchema.class)
@AutoValue
public abstract class ExpireSnapshotsResult implements Serializable {

  /** The number of snapshots expired from table metadata. */
  @SchemaFieldNumber("0")
  public abstract long getExpiredSnapshotsCount();

  /** The number of data files deleted. */
  @SchemaFieldNumber("1")
  public abstract long getDeletedDataFilesCount();

  /** The number of position delete files deleted, including deletion vector files. */
  @SchemaFieldNumber("2")
  public abstract long getDeletedPositionDeleteFilesCount();

  /** The number of equality delete files deleted. */
  @SchemaFieldNumber("3")
  public abstract long getDeletedEqualityDeleteFilesCount();

  /** The number of manifest files deleted. */
  @SchemaFieldNumber("4")
  public abstract long getDeletedManifestsCount();

  /** The number of manifest list files deleted. */
  @SchemaFieldNumber("5")
  public abstract long getDeletedManifestListsCount();

  /** The number of statistics and partition statistics files deleted. */
  @SchemaFieldNumber("6")
  public abstract long getDeletedStatisticsFilesCount();

  /** Returns a result in which every count is zero. */
  public static ExpireSnapshotsResult zeros() {
    return builder()
        .setExpiredSnapshotsCount(0L)
        .setDeletedDataFilesCount(0L)
        .setDeletedPositionDeleteFilesCount(0L)
        .setDeletedEqualityDeleteFilesCount(0L)
        .setDeletedManifestsCount(0L)
        .setDeletedManifestListsCount(0L)
        .setDeletedStatisticsFilesCount(0L)
        .build();
  }

  /** Returns a result with {@code count} expired snapshots and no deleted files. */
  static ExpireSnapshotsResult ofExpiredSnapshots(long count) {
    return zeros().toBuilder().setExpiredSnapshotsCount(count).build();
  }

  /**
   * Returns a result with the deleted files in {@code counts} and no expired snapshots.
   *
   * <p>Snapshot expiration only deletes files reached from snapshot metadata, so {@code counts} has
   * no other-metadata or unknown files.
   *
   * @throws IllegalStateException if {@code counts} has other-metadata or unknown files
   */
  static ExpireSnapshotsResult fromCounts(FileCategoryCounts counts) {
    if (counts.getOtherMetadataFiles() != 0 || counts.getUnknownFiles() != 0) {
      throw new IllegalStateException(
          "Snapshot expiration does not delete other metadata or unknown files: " + counts);
    }
    return builder()
        .setExpiredSnapshotsCount(0L)
        .setDeletedDataFilesCount(counts.getDataFiles())
        .setDeletedPositionDeleteFilesCount(counts.getPositionDeleteFiles())
        .setDeletedEqualityDeleteFilesCount(counts.getEqualityDeleteFiles())
        .setDeletedManifestsCount(counts.getManifests())
        .setDeletedManifestListsCount(counts.getManifestLists())
        .setDeletedStatisticsFilesCount(counts.getStatisticsFiles())
        .build();
  }

  /** Returns the field-wise sum of this result and {@code other}. */
  public ExpireSnapshotsResult plus(ExpireSnapshotsResult other) {
    return builder()
        .setExpiredSnapshotsCount(getExpiredSnapshotsCount() + other.getExpiredSnapshotsCount())
        .setDeletedDataFilesCount(getDeletedDataFilesCount() + other.getDeletedDataFilesCount())
        .setDeletedPositionDeleteFilesCount(
            getDeletedPositionDeleteFilesCount() + other.getDeletedPositionDeleteFilesCount())
        .setDeletedEqualityDeleteFilesCount(
            getDeletedEqualityDeleteFilesCount() + other.getDeletedEqualityDeleteFilesCount())
        .setDeletedManifestsCount(getDeletedManifestsCount() + other.getDeletedManifestsCount())
        .setDeletedManifestListsCount(
            getDeletedManifestListsCount() + other.getDeletedManifestListsCount())
        .setDeletedStatisticsFilesCount(
            getDeletedStatisticsFilesCount() + other.getDeletedStatisticsFilesCount())
        .build();
  }

  /**
   * Returns a {@link CombineFn} that sums results field-wise. The identity is {@link #zeros()}, so
   * combining an empty input globally produces a single all-zeros result.
   */
  public static CombineFn<ExpireSnapshotsResult, ?, ExpireSnapshotsResult> sum() {
    return new SumFn();
  }

  static Builder builder() {
    return new AutoValue_ExpireSnapshotsResult.Builder();
  }

  abstract Builder toBuilder();

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setExpiredSnapshotsCount(long count);

    abstract Builder setDeletedDataFilesCount(long count);

    abstract Builder setDeletedPositionDeleteFilesCount(long count);

    abstract Builder setDeletedEqualityDeleteFilesCount(long count);

    abstract Builder setDeletedManifestsCount(long count);

    abstract Builder setDeletedManifestListsCount(long count);

    abstract Builder setDeletedStatisticsFilesCount(long count);

    abstract ExpireSnapshotsResult build();
  }

  private static class SumFn extends Combine.BinaryCombineFn<ExpireSnapshotsResult> {
    @Override
    public ExpireSnapshotsResult apply(ExpireSnapshotsResult left, ExpireSnapshotsResult right) {
      return left.plus(right);
    }

    @Override
    public ExpireSnapshotsResult identity() {
      return zeros();
    }

    @Override
    public org.apache.beam.sdk.coders.Coder<ExpireSnapshotsResult> getAccumulatorCoder(
        org.apache.beam.sdk.coders.CoderRegistry registry,
        org.apache.beam.sdk.coders.Coder<ExpireSnapshotsResult> inputCoder) {
      return inputCoder;
    }

    @Override
    public org.apache.beam.sdk.coders.Coder<ExpireSnapshotsResult> getDefaultOutputCoder(
        org.apache.beam.sdk.coders.CoderRegistry registry,
        org.apache.beam.sdk.coders.Coder<ExpireSnapshotsResult> inputCoder) {
      return inputCoder;
    }
  }
}
