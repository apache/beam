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
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A result for the commit step, keyed by table and run id. Planning sends one with group index -1.
 * It carries the run's chunk count, its planned file count and the snapshot planning started from.
 */
@AutoValue
abstract class RewriteResult implements Serializable {

  abstract String getTable();

  abstract String getRunId();

  abstract int getGroupIndex();

  /** How many chunks the run planned. */
  abstract int getChunkCount();

  /** How many files the run planned over all its groups, counted before any file was split. */
  abstract int getPlannedFileCount();

  /** The snapshot the run planned from, or null when the table had none. */
  abstract @Nullable Long getStartingSnapshotId();

  static Builder builder() {
    return new AutoValue_RewriteResult.Builder();
  }

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setTable(String table);

    abstract Builder setRunId(String runId);

    abstract Builder setGroupIndex(int groupIndex);

    abstract Builder setChunkCount(int chunkCount);

    abstract Builder setPlannedFileCount(int plannedFileCount);

    abstract Builder setStartingSnapshotId(@Nullable Long startingSnapshotId);

    abstract RewriteResult build();
  }
}
