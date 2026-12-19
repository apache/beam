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

import java.util.function.Function;
import org.apache.beam.sdk.io.iceberg.cdc.CdcReadUtils;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.types.Types;

/** A task's delete filter, which loads delete files through the delete cache when it's on. */
class RewriteDeleteFilter extends CdcReadUtils.GenericDeleteFilter {
  private final boolean cacheDeleteFiles;
  private final String table;
  private final String runId;

  RewriteDeleteFilter(
      EncryptingFileIO io,
      FileScanTask task,
      Function<Integer, Types.NestedField> fieldLookup,
      Schema writeSchema,
      boolean cacheDeleteFiles,
      String table,
      String runId) {
    super(io, task.file().location(), fieldLookup, writeSchema, task.deletes());
    this.cacheDeleteFiles = cacheDeleteFiles;
    this.table = table;
    this.runId = runId;
  }

  @Override
  protected DeleteLoader newDeleteLoader() {
    return cacheDeleteFiles
        ? new CachingDeleteLoader(this::loadInputFile, table, runId)
        : super.newDeleteLoader();
  }
}
