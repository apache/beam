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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.junit.Assert.assertEquals;

import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Longs;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.iceberg.variants.Variant;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * The rows a test expects its table to hold: what it wrote, minus what it deleted. On format
 * version 3 each row also gets its expected {@code _row_id} and {@code
 * _last_updated_sequence_number}, worked out from the order of the model's commits.
 */
class RowModel {
  private final TestDataWarehouse warehouse;
  private final Table table;
  private final List<ExpectedRow> rows = new ArrayList<>();
  private long sequenceNumber = 0;
  private long nextRowId = 0;

  private static class ExpectedRow {
    final Record record;
    final DataFile file;
    final long position;
    final long sequenceNumber;
    final @Nullable Long rowId;

    ExpectedRow(
        Record record, DataFile file, long position, long sequenceNumber, @Nullable Long rowId) {
      this.record = record;
      this.file = file;
      this.position = position;
      this.sequenceNumber = sequenceNumber;
      this.rowId = rowId;
    }
  }

  RowModel(TestDataWarehouse warehouse, Table table) {
    this.warehouse = warehouse;
    this.table = table;
  }

  /**
   * Appends one data file holding ids {@code from} up to, but not including, {@code to}. With
   * {@code rowGroups}, the file has row groups of 10 rows and lists their offsets.
   */
  DataFile append(String name, long from, long to, boolean rowGroups) throws IOException {
    List<Record> records = new ArrayList<>();
    for (long id = from; id < to; id++) {
      records.add(
          TestFixtures.createRecord(
              table.schema(), ImmutableMap.of("id", id, "data", "row " + id)));
    }
    return append(name, records, null, rowGroups);
  }

  /** Appends one data file of {@code records} in {@code partition} of the table's spec. */
  DataFile append(
      String name, List<Record> records, @Nullable StructLike partition, boolean rowGroups)
      throws IOException {
    DataFile file =
        rowGroups
            ? warehouse.writeRowGroups(name, table.schema(), table.spec(), partition, records, true)
            : warehouse.writeRecords(name, table.schema(), table.spec(), partition, records);
    return append(file, records);
  }

  /** Appends {@code file}, which holds {@code records}. */
  DataFile append(DataFile file, List<Record> records) {
    table.newFastAppend().appendFile(file).commit();
    sequenceNumber++;
    for (int i = 0; i < records.size(); i++) {
      @Nullable Long rowId = lineage() ? nextRowId + i : null;
      rows.add(new ExpectedRow(records.get(i), file, i, sequenceNumber, rowId));
    }
    if (lineage()) {
      nextRowId += records.size();
    }
    return file;
  }

  /** Deletes the rows with these ids that were written before, with an equality delete file. */
  DeleteFile deleteIds(String name, long... ids) throws IOException {
    return deleteIds(name, table.spec(), null, ids);
  }

  /**
   * Deletes the rows with these ids that were written before, in {@code partition} of {@code spec}.
   * With an unpartitioned spec, it deletes them in every partition.
   */
  DeleteFile deleteIds(String name, PartitionSpec spec, @Nullable StructLike partition, long... ids)
      throws IOException {
    Schema idSchema = table.schema().select("id");
    List<Record> deletes = new ArrayList<>();
    for (long id : ids) {
      deletes.add(TestFixtures.createRecord(idSchema, ImmutableMap.of("id", id)));
    }
    DeleteFile file =
        commit(warehouse.writeEqualityDeletes(table, name, idSchema, spec, partition, deletes));
    StructLikeWrapper deletePartition =
        StructLikeWrapper.forType(spec.partitionType()).set(partition);
    rows.removeIf(
        row ->
            row.sequenceNumber < sequenceNumber
                && Longs.contains(ids, (Long) row.record.getField("id"))
                && (spec.isUnpartitioned()
                    || (row.file.specId() == spec.specId()
                        && deletePartition.equals(
                            StructLikeWrapper.forType(spec.partitionType())
                                .set(row.file.partition())))));
    return file;
  }

  /** Deletes rows of {@code file} by position, with a position delete file on v2 and a DV on v3. */
  DeleteFile deletePositions(String name, DataFile file, long... positions) throws IOException {
    DeleteFile deletes =
        commit(
            lineage()
                ? warehouse.writeDeletionVector(table, file, positions)
                : warehouse.writePositionDeletes(table, name, file, positions));
    rows.removeIf(
        row ->
            row.file.location().equals(file.location()) && Longs.contains(positions, row.position));
    return deletes;
  }

  private DeleteFile commit(DeleteFile deletes) {
    table.newRowDelta().addDeletes(deletes).commit();
    sequenceNumber++;
    return deletes;
  }

  private boolean lineage() {
    return TableUtil.formatVersion(table) >= 3;
  }

  /**
   * Reads the table and checks that it holds exactly the expected rows, duplicates included. Rows
   * appended before an upgrade to v3 have no expected lineage, so a table holding them is checked
   * without it. Columns of {@code timestamp_ns}, {@code timestamptz_ns} or {@code fixed} that an
   * identity partition of any spec reads are checked in the files themselves, since {@code
   * IcebergGenerics} fills them with unconverted partition values.
   */
  void check() throws IOException {
    table.refresh();
    Set<Integer> raw =
        table.specs().values().stream()
            .flatMap(spec -> spec.fields().stream())
            .filter(field -> field.transform().isIdentity())
            .map(PartitionField::sourceId)
            .filter(id -> unconverted(table.schema().findType(id)))
            .collect(Collectors.toSet());
    boolean lineage = lineage() && rows.stream().allMatch(row -> row.rowId != null);
    Schema schema = TypeUtil.selectNot(table.schema(), raw);
    if (lineage) {
      schema = MetadataColumns.schemaWithRowLineage(schema);
    }
    List<Record> expected = new ArrayList<>();
    for (ExpectedRow row : rows) {
      Record record = project(row.record, schema.asStruct());
      if (lineage) {
        record.setField(MetadataColumns.ROW_ID.name(), row.rowId);
        record.setField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(), row.sequenceNumber);
      }
      expected.add(record);
    }
    List<Record> actual = new ArrayList<>();
    try (CloseableIterable<Record> read = IcebergGenerics.read(table).project(schema).build()) {
      for (Record record : read) {
        actual.add(project(record, schema.asStruct()));
      }
    }
    assertThat(actual, containsInAnyOrder(expected.toArray()));
    if (!raw.isEmpty()) {
      checkFiles();
    }
  }

  /** Checks the rows in the live data files' own columns. No delete may apply to them. */
  private void checkFiles() throws IOException {
    Schema schema = table.schema();
    List<Record> expected = new ArrayList<>();
    for (ExpectedRow row : rows) {
      expected.add(project(row.record, schema.asStruct()));
    }
    List<Record> actual = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        assertEquals(task.file().location(), 0, task.deletes().size());
        try (CloseableIterable<Record> read =
            Parquet.read(table.io().newInputFile(task.file().location()))
                .project(schema)
                .createReaderFunc(
                    fileSchema -> GenericParquetReaders.buildReader(schema, fileSchema))
                .build()) {
          for (Record record : read) {
            actual.add(project(record, schema.asStruct()));
          }
        }
      }
    }
    assertThat(actual, containsInAnyOrder(expected.toArray()));
  }

  private static boolean unconverted(@Nullable Type type) {
    return type != null
        && (type.typeId() == Type.TypeID.TIMESTAMP_NANO || type.typeId() == Type.TypeID.FIXED);
  }

  /**
   * Copies the fields of {@code struct} from the record, by field id. A field the record lacks
   * comes out null. A variant becomes its bytes, since variants don't implement {@code equals}.
   */
  private static Record project(Record record, Types.StructType type) {
    Record projected = GenericRecord.create(type);
    for (Types.NestedField field : type.fields()) {
      Types.NestedField source = record.struct().field(field.fieldId());
      @Nullable Object value = source == null ? null : record.getField(source.name());
      if (value instanceof Record && field.type().isStructType()) {
        value = project((Record) value, field.type().asStructType());
      } else if (value instanceof Variant) {
        Variant variant = (Variant) value;
        ByteBuffer bytes =
            ByteBuffer.allocate(variant.metadata().sizeInBytes() + variant.value().sizeInBytes())
                .order(ByteOrder.LITTLE_ENDIAN);
        variant.metadata().writeTo(bytes, 0);
        variant.value().writeTo(bytes, variant.metadata().sizeInBytes());
        value = bytes;
      }
      projected.setField(field.name(), value);
    }
    return projected;
  }
}
