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
import java.util.List;
import org.apache.iceberg.FileScanTask;

/**
 * A chunk of a planned file group. The rewrite step turns this into about one output file. Java
 * serialization carries its tasks whole, deletes and sequence numbers included.
 */
@AutoValue
abstract class PlannedChunk implements Serializable {

  abstract String getTable();

  abstract String getRunId();

  /**
   * The chunk's tasks in planner order, each with its deletes. If planning split a file, this chunk
   * holds only its range of that file.
   */
  abstract List<FileScanTask> getTasks();

  abstract int getPlanSchemaId();

  abstract int getOutputSpecId();

  abstract int getFormatVersion();

  abstract int getGroupIndex();

  abstract int getChunkIndex();

  abstract long getMaxOutputFileSize();

  abstract long getInputSplitSize();

  static Builder builder() {
    return new AutoValue_PlannedChunk.Builder();
  }

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setTable(String table);

    abstract Builder setRunId(String runId);

    abstract Builder setTasks(List<FileScanTask> tasks);

    abstract Builder setPlanSchemaId(int planSchemaId);

    abstract Builder setOutputSpecId(int outputSpecId);

    abstract Builder setFormatVersion(int formatVersion);

    abstract Builder setGroupIndex(int groupIndex);

    abstract Builder setChunkIndex(int chunkIndex);

    abstract Builder setMaxOutputFileSize(long maxOutputFileSize);

    abstract Builder setInputSplitSize(long inputSplitSize);

    abstract PlannedChunk build();
  }
}
