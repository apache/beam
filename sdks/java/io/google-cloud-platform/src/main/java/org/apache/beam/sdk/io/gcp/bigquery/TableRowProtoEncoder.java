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
package org.apache.beam.sdk.io.gcp.bigquery;

import com.google.api.client.util.ArrayMap;
import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DynamicMessage;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;
import org.apache.beam.sdk.io.gcp.bigquery.CompiledMessageSchema.CompiledField;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.ErrorCollector;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.LazyUnknownFields;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaConversionException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaDoesntMatchException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaMissingRequiredFieldException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaTooNarrowException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SingleValueConversionException;
import org.apache.beam.sdk.util.Preconditions;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Days;

/**
 * Direct single-pass {@link TableRow} to protobuf wire-bytes encoder backed by {@link
 * CompiledMessageSchema}, bypassing {@code DynamicMessage} materialization.
 */
final class TableRowProtoEncoder {
  private TableRowProtoEncoder() {}

  /**
   * Internal control-flow exception thrown only if a map contains duplicate case-colliding keys for
   * a {@code STRUCT} or {@code REPEATED} field, triggering fallback to {@code DynamicMessage} so
   * last-key-wins overwrite semantics match identically.
   */
  private static final class DuplicateCompositeKeyException extends RuntimeException {
    DuplicateCompositeKeyException() {
      super(null, null, false, false);
    }
  }

  static byte @Nullable [] encode(
      CompiledMessageSchema schema,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    ProtoWireBuffer writer = ProtoWireBuffer.POOL.acquire();
    try {
      return encodeRoot(
          schema,
          writer,
          tableRow,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          lazyUnknownOut,
          changeType,
          changeSequenceNum,
          collectedExceptions);
    } finally {
      ProtoWireBuffer.POOL.release(writer);
    }
  }

  private static byte @Nullable [] encodeRoot(
      CompiledMessageSchema schema,
      ProtoWireBuffer writer,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    int initialExceptionCount = collectedExceptions.getExceptions().size();
    try {
      encodeTableRow(
          schema,
          writer,
          tableRow,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          lazyUnknownOut,
          changeType,
          changeSequenceNum,
          collectedExceptions);
      if (!collectedExceptions.isEmpty()) {
        return null;
      }
      return writer.finishToByteArray();
    } catch (DuplicateCompositeKeyException e) {
      if (lazyUnknownOut != null) {
        lazyUnknownOut.row = null;
        lazyUnknownOut.repeatedRows = null;
      }
      List<SchemaConversionException> exceptions = collectedExceptions.getExceptions();
      if (exceptions.size() > initialExceptionCount) {
        exceptions.subList(initialExceptionCount, exceptions.size()).clear();
      }
      @Nullable DynamicMessage fallback =
          TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
              schema.schemaInformation,
              schema.descriptor,
              tableRow,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              lazyUnknownOut,
              changeType,
              changeSequenceNum,
              collectedExceptions);
      return fallback == null ? null : fallback.toByteArray();
    }
  }

  private static void encodeTableRow(
      CompiledMessageSchema schema,
      ProtoWireBuffer writer,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    @Nullable Object fValue =
        (tableRow.getClass() == TableRow.class) ? tableRow.getF() : tableRow.get("f");
    if (fValue instanceof List) {
      encodeCellList(
          schema,
          writer,
          (List<AbstractMap<String, Object>>) fValue,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          lazyUnknownOut,
          changeType,
          changeSequenceNum,
          collectedExceptions);
    } else {
      encodeMap(
          schema,
          writer,
          tableRow,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          lazyUnknownOut,
          changeType,
          changeSequenceNum,
          collectedExceptions);
    }
  }

  private static void encodeCellList(
      CompiledMessageSchema schema,
      ProtoWireBuffer writer,
      List<AbstractMap<String, Object>> cells,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    if (!(cells instanceof RandomAccess)) {
      cells = new ArrayList<>(cells);
    }
    CompiledField[] fields = schema.fieldsByPosition;
    int cellsSize = cells.size();
    int cellsToProcess = cellsSize;
    if (cellsSize > fields.length) {
      if (ignoreUnknownValues) {
        cellsToProcess = fields.length;
      } else {
        SchemaConversionException exception =
            new SchemaTooNarrowException(
                "",
                "TableRow contained too many fields and ignoreUnknownValues not set in "
                    + schema.name,
                false,
                false);
        collectedExceptions.collect(exception);
        cellsToProcess = fields.length;
      }
    }

    @Nullable List<TableCell> lazyUnknownCells = null;
    for (int i = 0; i < cellsToProcess; i++) {
      AbstractMap<String, Object> cell = cells.get(i);
      CompiledField field = fields[i];
      @Nullable Object cellValue =
          (cell instanceof TableCell) ? ((TableCell) cell).getV() : cell.get("v");
      try {
        if (lazyUnknownOut != null && field.kind == CompiledMessageSchema.FieldKind.STRUCT) {
          @Nullable TableRow savedRow = lazyUnknownOut.row;
          @Nullable List<TableRow> savedRepeated = lazyUnknownOut.repeatedRows;
          lazyUnknownOut.row = null;
          lazyUnknownOut.repeatedRows = null;
          @Nullable Object nestedUnknown;
          try {
            encodeFieldValue(
                field,
                writer,
                cellValue,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                lazyUnknownOut,
                null,
                collectedExceptions);
            nestedUnknown = field.repeated ? lazyUnknownOut.repeatedRows : lazyUnknownOut.row;
          } finally {
            lazyUnknownOut.row = savedRow;
            lazyUnknownOut.repeatedRows = savedRepeated;
          }
          if (nestedUnknown != null) {
            if (lazyUnknownCells == null) {
              lazyUnknownCells = TableRowToStorageApiProto.allocateEmptyUnknownCells(cellsSize);
            }
            lazyUnknownCells.set(i, new TableCell().setV(nestedUnknown));
          }
        } else {
          encodeFieldValue(
              field,
              writer,
              cellValue,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              null,
              null,
              collectedExceptions);
        }
      } catch (DuplicateCompositeKeyException e) {
        throw e;
      } catch (Exception e) {
        throw new SchemaDoesntMatchException(
            "Problem converting field " + field.fullName + " expected type: " + field.bqType, e);
      }
    }

    writeCdcColumns(schema, writer, changeType, changeSequenceNum);

    if (lazyUnknownOut != null) {
      if (cellsToProcess < cellsSize) {
        if (lazyUnknownCells == null) {
          lazyUnknownCells = TableRowToStorageApiProto.allocateEmptyUnknownCells(cellsSize);
        }
        for (int i = cellsToProcess; i < cellsSize; i++) {
          AbstractMap<String, Object> cell = cells.get(i);
          @Nullable Object cellValue =
              (cell instanceof TableCell) ? ((TableCell) cell).getV() : cell.get("v");
          @SuppressWarnings("nullness")
          TableCell unknownCell = new TableCell().setV(cellValue);
          lazyUnknownCells.set(i, unknownCell);
        }
      }
      if (lazyUnknownCells != null) {
        lazyUnknownOut.row = new TableRow().setF(lazyUnknownCells);
      }
    }

    if (!allowMissingRequiredFields
        && schema.requiredFieldCount > 0
        && cellsToProcess < fields.length) {
      @Nullable Set<String> missingFields = null;
      for (int i = cellsToProcess; i < fields.length; i++) {
        if (fields[i].required) {
          if (missingFields == null) {
            missingFields = new HashSet<>();
          }
          missingFields.add(fields[i].fullName);
        }
      }
      if (missingFields != null) {
        collectedExceptions.collect(new SchemaMissingRequiredFieldException(missingFields));
      }
    }
  }

  private static void encodeMap(
      CompiledMessageSchema schema,
      ProtoWireBuffer writer,
      AbstractMap<String, Object> map,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    int reqCount = allowMissingRequiredFields ? 0 : schema.requiredFieldCount;
    long remainingReqMask = (reqCount > 0 && reqCount <= 64) ? schema.allRequiredMask : 0L;
    long @Nullable [] remainingReqWords = null;
    if (reqCount > 64) {
      int wordCount = (reqCount + 63) >>> 6;
      remainingReqWords = new long[wordCount];
      for (int w = 0; w < wordCount - 1; w++) {
        remainingReqWords[w] = -1L;
      }
      int remBits = reqCount & 63;
      remainingReqWords[wordCount - 1] = remBits == 0 ? -1L : (1L << remBits) - 1L;
    }

    int compCount = schema.compositeFieldCount;
    long seenCompMask = 0L;
    long @Nullable [] seenCompWords = compCount > 64 ? new long[(compCount + 63) >>> 6] : null;

    Map<String, Object> entriesMap = map;
    if (TableRowToStorageApiProto.TABLE_ROW_HAS_ONLY_F && map.getClass() == TableRow.class) {
      TableRow row = (TableRow) map;
      if (row.getF() == null) {
        entriesMap = row.getUnknownKeys();
      }
    }

    if (entriesMap instanceof ArrayMap) {
      ArrayMap<String, Object> arrayMap = (ArrayMap<String, Object>) entriesMap;
      for (int i = 0, n = arrayMap.size(); i < n; i++) {
        String rawKey = arrayMap.getKey(i);
        @Nullable Object rawValue = arrayMap.getValue(i);
        @Nullable CompiledField field = schema.findField(rawKey);
        if (field == null) {
          handleUnknownEntry(
              schema,
              rawKey,
              rawValue,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              lazyUnknownOut,
              collectedExceptions);
          continue;
        }
        if (remainingReqMask != 0L && field.requiredBitIndex >= 0) {
          remainingReqMask &= ~(1L << field.requiredBitIndex);
        } else if (remainingReqWords != null && field.requiredBitIndex >= 0) {
          int bit = field.requiredBitIndex;
          remainingReqWords[bit >>> 6] &= ~(1L << (bit & 63));
        }
        if (field.compositeBitIndex >= 0) {
          if (seenCompWords == null) {
            long bit = 1L << field.compositeBitIndex;
            if ((seenCompMask & bit) != 0L) {
              throw new DuplicateCompositeKeyException();
            }
            seenCompMask |= bit;
          } else {
            int w = field.compositeBitIndex >>> 6;
            long bit = 1L << (field.compositeBitIndex & 63);
            if ((seenCompWords[w] & bit) != 0L) {
              throw new DuplicateCompositeKeyException();
            }
            seenCompWords[w] |= bit;
          }
        }
        encodeKnownField(
            field,
            writer,
            rawValue,
            ignoreUnknownValues,
            allowMissingRequiredFields,
            lazyUnknownOut,
            collectedExceptions);
      }
    } else {
      for (final Map.Entry<String, Object> entry : entriesMap.entrySet()) {
        String rawKey = entry.getKey();
        @Nullable Object rawValue = entry.getValue();
        @Nullable CompiledField field = schema.findField(rawKey);
        if (field == null) {
          handleUnknownEntry(
              schema,
              rawKey,
              rawValue,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              lazyUnknownOut,
              collectedExceptions);
          continue;
        }
        if (remainingReqMask != 0L && field.requiredBitIndex >= 0) {
          remainingReqMask &= ~(1L << field.requiredBitIndex);
        } else if (remainingReqWords != null && field.requiredBitIndex >= 0) {
          int bit = field.requiredBitIndex;
          remainingReqWords[bit >>> 6] &= ~(1L << (bit & 63));
        }
        if (field.compositeBitIndex >= 0) {
          if (seenCompWords == null) {
            long bit = 1L << field.compositeBitIndex;
            if ((seenCompMask & bit) != 0L) {
              throw new DuplicateCompositeKeyException();
            }
            seenCompMask |= bit;
          } else {
            int w = field.compositeBitIndex >>> 6;
            long bit = 1L << (field.compositeBitIndex & 63);
            if ((seenCompWords[w] & bit) != 0L) {
              throw new DuplicateCompositeKeyException();
            }
            seenCompWords[w] |= bit;
          }
        }
        encodeKnownField(
            field,
            writer,
            rawValue,
            ignoreUnknownValues,
            allowMissingRequiredFields,
            lazyUnknownOut,
            collectedExceptions);
      }
    }

    writeCdcColumns(schema, writer, changeType, changeSequenceNum);

    if (remainingReqMask != 0L) {
      collectMissingRequiredFields(schema, remainingReqMask, collectedExceptions);
    } else if (remainingReqWords != null) {
      collectMissingRequiredFieldsLarge(schema, remainingReqWords, collectedExceptions);
    }
  }

  private static void handleUnknownEntry(
      CompiledMessageSchema schema,
      String rawKey,
      @Nullable Object rawValue,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    String key = TableRowToStorageApiProto.toLowerCaseIfNeeded(rawKey);
    TableRowToStorageApiProto.recordUnknownField(null, lazyUnknownOut, key, rawValue);
    if (!ignoreUnknownValues) {
      TableRowToStorageApiProto.handleUnknownFieldError(
          schema.schemaInformation,
          rawKey,
          key,
          rawValue,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          collectedExceptions);
    }
  }

  private static void encodeKnownField(
      CompiledField field,
      ProtoWireBuffer writer,
      @Nullable Object rawValue,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    try {
      encodeFieldValue(
          field,
          writer,
          rawValue,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          field.kind == CompiledMessageSchema.FieldKind.STRUCT ? lazyUnknownOut : null,
          field.kind == CompiledMessageSchema.FieldKind.STRUCT ? field.lowerName : null,
          collectedExceptions);
    } catch (DuplicateCompositeKeyException e) {
      throw e;
    } catch (Exception e) {
      throw new SchemaDoesntMatchException(
          "Problem converting field " + field.fullName + " expected type: " + field.bqType, e);
    }
  }

  private static void encodeFieldValue(
      CompiledField field,
      ProtoWireBuffer writer,
      @Nullable Object bqValue,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String parentUnknownKey,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    if (bqValue == null) {
      if (!field.required || allowMissingRequiredFields) {
        return;
      }
      collectedExceptions.collect(
          new SchemaMissingRequiredFieldException(ImmutableSet.of(field.fullName)));
      return;
    }

    if (field.repeated) {
      List<@Nullable Object> listValue = (List<@Nullable Object>) bqValue;
      int size = listValue.size();
      if (size == 0) {
        return;
      }
      if (lazyUnknownOut != null && field.kind == CompiledMessageSchema.FieldKind.STRUCT) {
        @Nullable TableRow savedParent = lazyUnknownOut.row;
        @Nullable List<TableRow> savedRepeated = lazyUnknownOut.repeatedRows;
        @Nullable List<TableRow> repeatedUnknowns = null;
        int nonNullIndex = 0;
        try {
          if (listValue instanceof RandomAccess) {
            for (int i = 0; i < size; i++) {
              @Nullable Object item = listValue.get(i);
              if (item != null) {
                repeatedUnknowns =
                    encodeRepeatedStructItem(
                        field,
                        writer,
                        item,
                        size,
                        nonNullIndex++,
                        repeatedUnknowns,
                        ignoreUnknownValues,
                        allowMissingRequiredFields,
                        lazyUnknownOut,
                        collectedExceptions);
              }
            }
          } else {
            for (@Nullable Object item : listValue) {
              if (item != null) {
                repeatedUnknowns =
                    encodeRepeatedStructItem(
                        field,
                        writer,
                        item,
                        size,
                        nonNullIndex++,
                        repeatedUnknowns,
                        ignoreUnknownValues,
                        allowMissingRequiredFields,
                        lazyUnknownOut,
                        collectedExceptions);
              }
            }
          }
        } finally {
          lazyUnknownOut.row = savedParent;
          lazyUnknownOut.repeatedRows = savedRepeated;
        }
        if (parentUnknownKey != null) {
          if (repeatedUnknowns != null) {
            TableRow parentRow = lazyUnknownOut.row;
            if (parentRow == null) {
              parentRow = new TableRow();
              lazyUnknownOut.row = parentRow;
            }
            TableRowToStorageApiProto.unknownFieldMap(parentRow, parentUnknownKey)
                .put(parentUnknownKey, repeatedUnknowns);
          }
        } else {
          lazyUnknownOut.repeatedRows = repeatedUnknowns;
        }
      } else if (listValue instanceof RandomAccess) {
        for (int i = 0; i < size; i++) {
          @Nullable Object item = listValue.get(i);
          if (item != null) {
            encodeSingularValue(
                field,
                writer,
                item,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                lazyUnknownOut,
                collectedExceptions);
          }
        }
      } else {
        for (@Nullable Object item : listValue) {
          if (item != null) {
            encodeSingularValue(
                field,
                writer,
                item,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                lazyUnknownOut,
                collectedExceptions);
          }
        }
      }
      return;
    }

    if (lazyUnknownOut != null
        && parentUnknownKey != null
        && field.kind == CompiledMessageSchema.FieldKind.STRUCT) {
      @Nullable TableRow savedParent = lazyUnknownOut.row;
      lazyUnknownOut.row = null;
      @Nullable TableRow nestedUnknown;
      try {
        encodeSingularValue(
            field,
            writer,
            bqValue,
            ignoreUnknownValues,
            allowMissingRequiredFields,
            lazyUnknownOut,
            collectedExceptions);
        nestedUnknown = lazyUnknownOut.row;
      } finally {
        lazyUnknownOut.row = savedParent;
      }
      if (nestedUnknown != null) {
        TableRow parentRow = lazyUnknownOut.row;
        if (parentRow == null) {
          parentRow = new TableRow();
          lazyUnknownOut.row = parentRow;
        }
        TableRowToStorageApiProto.setUnknownField(parentRow, parentUnknownKey, nestedUnknown);
      }
      return;
    }

    encodeSingularValue(
        field,
        writer,
        bqValue,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        lazyUnknownOut,
        collectedExceptions);
  }

  private static @Nullable List<TableRow> encodeRepeatedStructItem(
      CompiledField field,
      ProtoWireBuffer writer,
      Object item,
      int listSize,
      int nonNullIndex,
      @Nullable List<TableRow> repeatedUnknowns,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      LazyUnknownFields lazyUnknownOut,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    lazyUnknownOut.row = null;
    lazyUnknownOut.repeatedRows = null;
    encodeSingularValue(
        field,
        writer,
        item,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        lazyUnknownOut,
        collectedExceptions);
    @Nullable TableRow itemUnknown = lazyUnknownOut.row;
    if (itemUnknown != null) {
      if (repeatedUnknowns == null) {
        repeatedUnknowns = new ArrayList<>(listSize);
        for (int k = 0; k < nonNullIndex; k++) {
          repeatedUnknowns.add(new TableRow());
        }
      }
      repeatedUnknowns.add(itemUnknown);
    } else if (repeatedUnknowns != null) {
      repeatedUnknowns.add(new TableRow());
    }
    return repeatedUnknowns;
  }

  private static void encodeSingularValue(
      CompiledField field,
      ProtoWireBuffer writer,
      Object value,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    int tag = field.wireTag;
    switch (field.kind) {
      case STRING:
        writer.writeString(tag, value instanceof String ? (String) value : value.toString());
        return;

      case INT64:
        long longVal;
        if (value instanceof Long) {
          longVal = ((Long) value).longValue();
        } else if (value instanceof Integer) {
          longVal = ((Integer) value).longValue();
        } else if (value instanceof String) {
          try {
            longVal = Long.parseLong((String) value);
          } catch (NumberFormatException e) {
            throw new SingleValueConversionException(
                value, TableFieldSchema.Type.INT64, field.fullName, e);
          }
        } else if (value instanceof BigDecimal) {
          try {
            longVal = ((BigDecimal) value).longValueExact();
          } catch (ArithmeticException e) {
            throw new SingleValueConversionException(
                value, TableFieldSchema.Type.INT64, field.fullName, e);
          }
        } else if (value instanceof BigInteger) {
          try {
            longVal = ((BigInteger) value).longValueExact();
          } catch (ArithmeticException e) {
            throw new SingleValueConversionException(
                value, TableFieldSchema.Type.INT64, field.fullName, e);
          }
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeInt64(tag, longVal);
        return;

      case DOUBLE:
        double doubleVal;
        if (value instanceof Double) {
          doubleVal = ((Double) value).doubleValue();
        } else if (value instanceof Number) {
          doubleVal = ((Number) value).doubleValue();
        } else if (value instanceof String) {
          doubleVal = Double.parseDouble((String) value);
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeDouble(tag, doubleVal);
        return;

      case BOOL:
        boolean boolVal;
        if (value instanceof Boolean) {
          boolVal = ((Boolean) value).booleanValue();
        } else if (value instanceof String) {
          boolVal = Boolean.parseBoolean((String) value);
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeBool(tag, boolVal);
        return;

      case BYTES:
        if (value instanceof byte[]) {
          writer.writeByteArray(tag, (byte[]) value);
        } else if (value instanceof String) {
          writer.writeBase64Bytes(tag, (String) value);
        } else if (value instanceof ByteString) {
          writer.writeByteString(tag, (ByteString) value);
        } else {
          throw unexpectedValue(value, field);
        }
        return;

      case TIMESTAMP_MICROS:
        long micros;
        if (value instanceof String) {
          micros = FastTemporalParsers.parseTimestampMicros((String) value);
        } else if (value instanceof Instant) {
          micros = TableRowToStorageApiProto.toEpochMicros((Instant) value);
        } else if (value instanceof org.joda.time.Instant) {
          micros = ((org.joda.time.Instant) value).getMillis() * 1000L;
        } else if (value instanceof Long || value instanceof Integer) {
          micros = ((Number) value).longValue();
        } else if (value instanceof Double || value instanceof Float) {
          micros =
              BigDecimal.valueOf(((Number) value).doubleValue())
                  .scaleByPowerOfTen(6)
                  .setScale(0, RoundingMode.HALF_UP)
                  .longValue();
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeInt64(tag, micros);
        return;

      case TIMESTAMP_PICOS:
        if (value instanceof String) {
          FastTemporalParsers.writeTimestampPicosString(writer, tag, (String) value);
        } else if (value instanceof Instant) {
          Instant ts = (Instant) value;
          writer.writeTimestampPicos(tag, ts.getEpochSecond(), ts.getNano() * 1000L);
        } else if (value instanceof org.joda.time.Instant) {
          Instant ts = Instant.ofEpochMilli(((org.joda.time.Instant) value).getMillis());
          writer.writeTimestampPicos(tag, ts.getEpochSecond(), ts.getNano() * 1000L);
        } else {
          throw new IllegalArgumentException(
              "Unsupported timestamp value type: " + value.getClass().getName());
        }
        return;

      case DATE:
        int epochDay;
        if (value instanceof String) {
          epochDay = FastTemporalParsers.parseDateEpochDay((String) value);
        } else if (value instanceof LocalDate) {
          epochDay = (int) ((LocalDate) value).toEpochDay();
        } else if (value instanceof org.joda.time.LocalDate) {
          epochDay =
              Days.daysBetween(
                      TableRowToStorageApiProto.JODA_EPOCH_DATE, (org.joda.time.LocalDate) value)
                  .getDays();
        } else if (value instanceof Integer || value instanceof Long) {
          epochDay = ((Number) value).intValue();
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeInt32(tag, epochDay);
        return;

      case DATETIME:
        long packedDatetime;
        if (value instanceof String) {
          packedDatetime = FastTemporalParsers.parseDatetimeMicros((String) value);
        } else if (value instanceof Number) {
          packedDatetime = ((Number) value).longValue();
        } else if (value instanceof LocalDateTime) {
          packedDatetime = CivilTimeEncoder.encodePacked64DatetimeMicros((LocalDateTime) value);
        } else if (value instanceof org.joda.time.LocalDateTime) {
          packedDatetime =
              CivilTimeEncoder.encodePacked64DatetimeMicros((org.joda.time.LocalDateTime) value);
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeInt64(tag, packedDatetime);
        return;

      case TIME:
        long packedTime;
        if (value instanceof String) {
          packedTime = FastTemporalParsers.parseTimeMicros((String) value);
        } else if (value instanceof Number) {
          packedTime = ((Number) value).longValue();
        } else if (value instanceof LocalTime) {
          packedTime = CivilTimeEncoder.encodePacked64TimeMicros((LocalTime) value);
        } else if (value instanceof org.joda.time.LocalTime) {
          packedTime = CivilTimeEncoder.encodePacked64TimeMicros((org.joda.time.LocalTime) value);
        } else {
          throw unexpectedValue(value, field);
        }
        writer.writeInt64(tag, packedTime);
        return;

      case NUMERIC:
        @Nullable ByteString numericBytes = TableRowToStorageApiProto.encodeNumeric(value);
        if (numericBytes == null) {
          throw unexpectedValue(value, field);
        }
        writer.writeByteString(tag, numericBytes);
        return;

      case BIGNUMERIC:
        @Nullable ByteString bigNumericBytes = TableRowToStorageApiProto.encodeBigNumeric(value);
        if (bigNumericBytes == null) {
          throw unexpectedValue(value, field);
        }
        writer.writeByteString(tag, bigNumericBytes);
        return;

      case STRUCT:
        CompiledMessageSchema nestedSchema = Preconditions.checkStateNotNull(field.nestedSchema);
        if (value instanceof TableRow) {
          int token = writer.beginSubMessage(tag);
          encodeTableRow(
              nestedSchema,
              writer,
              (TableRow) value,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              lazyUnknownOut,
              null,
              null,
              collectedExceptions);
          writer.endSubMessage(token);
          return;
        } else if (value instanceof AbstractMap) {
          int token = writer.beginSubMessage(tag);
          encodeMap(
              nestedSchema,
              writer,
              (AbstractMap<String, Object>) value,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              lazyUnknownOut,
              null,
              null,
              collectedExceptions);
          writer.endSubMessage(token);
          return;
        }
        throw unexpectedValue(value, field);

      default:
        throw new RuntimeException("Unknown type " + field.bqType);
    }
  }

  private static void writeCdcColumns(
      CompiledMessageSchema schema,
      ProtoWireBuffer writer,
      @Nullable String changeType,
      @Nullable String changeSequenceNum) {
    if (changeType != null) {
      com.google.common.base.Preconditions.checkState(
          schema.changeTypeFieldNumber >= 0 && schema.changeSqnFieldNumber >= 0);
      writer.writeString(schema.changeTypeWireTag, changeType);
      writer.writeString(
          schema.changeSqnWireTag, Preconditions.checkStateNotNull(changeSequenceNum));
    }
  }

  private static void collectMissingRequiredFields(
      CompiledMessageSchema schema, long remainingMask, ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    Set<String> missingFields = new HashSet<>();
    long mask = remainingMask;
    while (mask != 0L) {
      int bit = Long.numberOfTrailingZeros(mask);
      missingFields.add(schema.requiredFields[bit].fullName);
      mask &= mask - 1L;
    }
    collectedExceptions.collect(new SchemaMissingRequiredFieldException(missingFields));
  }

  private static void collectMissingRequiredFieldsLarge(
      CompiledMessageSchema schema, long[] remainingWords, ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    @Nullable Set<String> missingFields = null;
    for (int w = 0; w < remainingWords.length; w++) {
      long word = remainingWords[w];
      while (word != 0L) {
        int bit = (w << 6) + Long.numberOfTrailingZeros(word);
        if (missingFields == null) {
          missingFields = new HashSet<>();
        }
        missingFields.add(schema.requiredFields[bit].fullName);
        word &= word - 1L;
      }
    }
    if (missingFields != null) {
      collectedExceptions.collect(new SchemaMissingRequiredFieldException(missingFields));
    }
  }

  private static SchemaDoesntMatchException unexpectedValue(Object value, CompiledField field) {
    return new SchemaDoesntMatchException(
        "Unexpected value: "
            + value
            + ", type: "
            + value.getClass()
            + ". Table field name: "
            + field.fullName
            + ", type: "
            + field.bqType);
  }
}
