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

import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Longs;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;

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
    final String file;
    final long position;
    final long sequenceNumber;
    final long rowId;

    ExpectedRow(Record record, String file, long position, long sequenceNumber, long rowId) {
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
    DataFile file =
        rowGroups
            ? warehouse.writeRowGroups(name, table.schema(), records, true)
            : warehouse.writeRecords(name, table.schema(), records);
    table.newFastAppend().appendFile(file).commit();
    sequenceNumber++;
    for (int i = 0; i < records.size(); i++) {
      rows.add(new ExpectedRow(records.get(i), file.location(), i, sequenceNumber, nextRowId + i));
    }
    nextRowId += records.size();
    return file;
  }

  /** Deletes the rows with these ids that were written before, with an equality delete file. */
  void deleteIds(String name, long... ids) throws IOException {
    Schema idSchema = table.schema().select("id");
    List<Record> deletes = new ArrayList<>();
    for (long id : ids) {
      deletes.add(TestFixtures.createRecord(idSchema, ImmutableMap.of("id", id)));
    }
    commit(warehouse.writeEqualityDeletes(table, name, idSchema, null, deletes));
    rows.removeIf(
        row ->
            row.sequenceNumber < sequenceNumber
                && Longs.contains(ids, (Long) row.record.getField("id")));
  }

  /** Deletes rows of {@code file} by position, with a position delete file on v2 and a DV on v3. */
  void deletePositions(String name, DataFile file, long... positions) throws IOException {
    commit(
        lineage()
            ? warehouse.writeDeletionVector(table, file, positions)
            : warehouse.writePositionDeletes(table, name, file, positions));
    rows.removeIf(
        row -> row.file.equals(file.location()) && Longs.contains(positions, row.position));
  }

  private void commit(DeleteFile deletes) {
    table.newRowDelta().addDeletes(deletes).commit();
    sequenceNumber++;
  }

  private boolean lineage() {
    return TableUtil.formatVersion(table) >= 3;
  }

  /** Reads the table and checks that it holds exactly the expected rows, duplicates included. */
  void check() throws IOException {
    table.refresh();
    Schema schema =
        lineage() ? MetadataColumns.schemaWithRowLineage(table.schema()) : table.schema();
    List<Record> expected = new ArrayList<>();
    for (ExpectedRow row : rows) {
      expected.add(
          lineage()
              ? TestFixtures.createRecord(
                  schema,
                  ImmutableMap.of(
                      "id",
                      row.record.getField("id"),
                      "data",
                      row.record.getField("data"),
                      MetadataColumns.ROW_ID.name(),
                      row.rowId,
                      MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(),
                      row.sequenceNumber))
              : row.record);
    }
    List<Record> actual = new ArrayList<>();
    try (CloseableIterable<Record> read = IcebergGenerics.read(table).project(schema).build()) {
      for (Record record : read) {
        // Rows of a file with position deletes come back with _pos too
        Record projected = GenericRecord.create(schema);
        schema
            .columns()
            .forEach(field -> projected.setField(field.name(), record.getField(field.name())));
        actual.add(projected);
      }
    }
    assertThat(actual, containsInAnyOrder(expected.toArray()));
  }
}
