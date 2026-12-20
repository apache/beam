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

import static com.google.common.base.Preconditions.checkState;

import java.util.List;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.beam.sdk.io.iceberg.ReadUtils;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericDataUtil;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.formats.ReadBuilder;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PartitionUtil;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Reads a chunk's tasks, each over its planned range, with its deletes applied. */
class RewriteRecordReader {
  private final Table table;
  private final EncryptingFileIO io;
  private final Schema writeSchema;
  private final Function<Integer, Types.NestedField> fieldLookup;
  private final boolean cacheDeleteFiles;
  private final String runId;

  RewriteRecordReader(Table table, Schema writeSchema, boolean cacheDeleteFiles, String runId) {
    this.table = table;
    this.io = EncryptingFileIO.combine(table.io(), table.encryption());
    this.writeSchema = writeSchema;
    this.fieldLookup = ReadUtils.fieldLookup(table);
    this.cacheDeleteFiles = cacheDeleteFiles;
    this.runId = runId;
  }

  /** Reads the rows of {@code task}'s range that its deletes keep. */
  CloseableIterable<Record> read(FileScanTask task) {
    RewriteDeleteFilter deletes =
        new RewriteDeleteFilter(
            io, task, fieldLookup, writeSchema, cacheDeleteFiles, table.name(), runId);
    checkReadSchema(writeSchema, deletes.requiredSchema());
    ReadBuilder<Record, ?> builder =
        FormatModelRegistry.readBuilder(
                task.file().format(), Record.class, io.newInputFile(task.file()))
            .project(deletes.requiredSchema())
            .idToConstant(PartitionUtil.constantsMap(task, GenericDataUtil::internalToGeneric))
            .split(task.start(), task.length());
    @Nullable String nameMapping = table.properties().get(TableProperties.DEFAULT_NAME_MAPPING);
    if (nameMapping != null) {
      builder = builder.withNameMapping(NameMappingParser.fromJson(nameMapping));
    }
    return deletes.filter(builder.build());
  }

  /**
   * Checks that a read schema starts with the write schema's columns: the same ids and types, in
   * the same order. The writers read each row by position, so a column out of place would land in
   * another field.
   */
  static void checkReadSchema(Schema writeSchema, Schema readSchema) {
    List<Types.NestedField> written = writeSchema.columns();
    List<Types.NestedField> read = readSchema.columns();
    checkState(
        read.size() >= written.size()
            && IntStream.range(0, written.size())
                .allMatch(
                    i ->
                        read.get(i).fieldId() == written.get(i).fieldId()
                            && read.get(i).type().equals(written.get(i).type())),
        "The columns read %s don't start with the columns written %s",
        read,
        written);
  }
}
