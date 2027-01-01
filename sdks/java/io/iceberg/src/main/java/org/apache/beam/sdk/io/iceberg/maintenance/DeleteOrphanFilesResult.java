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
 * The result of an orphan file cleanup of one table: how many orphan files were found.
 *
 * <p>As in Iceberg's Spark {@code DeleteOrphanFiles} action, the count is the number of orphan
 * files found, including files whose deletion failed. When the cleanup is run without deleting
 * files, it is the number of files that would have been deleted.
 *
 * <p>Elements are encoded with a schema coder. The class is also {@link Serializable} because
 * {@code Combine.globally} captures the combine's default (empty-input) value, {@link #zeros()}, in
 * a Java-serialized DoFn.
 */
@DefaultSchema(AutoValueSchema.class)
@AutoValue
public abstract class DeleteOrphanFilesResult implements Serializable {

  /** The number of orphan files found. */
  @SchemaFieldNumber("0")
  public abstract long getOrphanFilesCount();

  /** Returns a result in which every count is zero. */
  public static DeleteOrphanFilesResult zeros() {
    return ofOrphanFiles(0L);
  }

  /** Returns a result with {@code count} orphan files. */
  static DeleteOrphanFilesResult ofOrphanFiles(long count) {
    return builder().setOrphanFilesCount(count).build();
  }

  /** Returns the field-wise sum of this result and {@code other}. */
  public DeleteOrphanFilesResult plus(DeleteOrphanFilesResult other) {
    return builder()
        .setOrphanFilesCount(getOrphanFilesCount() + other.getOrphanFilesCount())
        .build();
  }

  /**
   * Returns a {@link CombineFn} that sums results field-wise. The identity is {@link #zeros()}, so
   * combining an empty input globally produces a single all-zeros result.
   */
  public static CombineFn<DeleteOrphanFilesResult, ?, DeleteOrphanFilesResult> sum() {
    return new SumFn();
  }

  static Builder builder() {
    return new AutoValue_DeleteOrphanFilesResult.Builder();
  }

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setOrphanFilesCount(long count);

    abstract DeleteOrphanFilesResult build();
  }

  private static class SumFn extends Combine.BinaryCombineFn<DeleteOrphanFilesResult> {
    @Override
    public DeleteOrphanFilesResult apply(
        DeleteOrphanFilesResult left, DeleteOrphanFilesResult right) {
      return left.plus(right);
    }

    @Override
    public DeleteOrphanFilesResult identity() {
      return zeros();
    }
  }
}
