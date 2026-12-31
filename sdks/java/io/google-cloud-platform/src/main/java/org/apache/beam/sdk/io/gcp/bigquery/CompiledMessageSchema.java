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

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.WireFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaInformation;
import org.apache.beam.sdk.util.Preconditions;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Immutable, thread-safe precompiled representation of a BigQuery table schema paired with its
 * protobuf {@link Descriptor}. Built once per schema version and shared safely across worker
 * threads to enable single-pass direct protobuf wire encoding without {@code DynamicMessage}.
 */
final class CompiledMessageSchema {
  private static final long PICOSECOND_PRECISION = 12L;

  enum FieldKind {
    INT64,
    DOUBLE,
    BOOL,
    STRING,
    BYTES,
    TIMESTAMP_MICROS,
    TIMESTAMP_PICOS,
    DATE,
    TIME,
    DATETIME,
    NUMERIC,
    BIGNUMERIC,
    STRUCT
  }

  static final class CompiledField {
    final int fieldNumber;
    final int wireTag;
    final FieldKind kind;
    final TableFieldSchema.Type bqType;
    final boolean repeated;
    final boolean required;
    final int requiredBitIndex;
    final int compositeBitIndex;
    final String lowerName;
    final String fullName;
    final @Nullable CompiledMessageSchema nestedSchema;
    final SchemaInformation schemaInformation;

    CompiledField(
        int fieldNumber,
        int wireTag,
        FieldKind kind,
        TableFieldSchema.Type bqType,
        boolean repeated,
        boolean required,
        int requiredBitIndex,
        int compositeBitIndex,
        String lowerName,
        String fullName,
        @Nullable CompiledMessageSchema nestedSchema,
        SchemaInformation schemaInformation) {
      this.fieldNumber = fieldNumber;
      this.wireTag = wireTag;
      this.kind = kind;
      this.bqType = bqType;
      this.repeated = repeated;
      this.required = required;
      this.requiredBitIndex = requiredBitIndex;
      this.compositeBitIndex = compositeBitIndex;
      this.lowerName = lowerName;
      this.fullName = fullName;
      this.nestedSchema = nestedSchema;
      this.schemaInformation = schemaInformation;
    }
  }

  final SchemaInformation schemaInformation;
  final Descriptor descriptor;
  final String fullName;
  final String name;
  final CompiledField[] fieldsByPosition;
  final CompiledField[] requiredFields;
  final int requiredFieldCount;
  final long allRequiredMask;
  final int compositeFieldCount;
  final int changeTypeFieldNumber;
  final int changeTypeWireTag;
  final int changeSqnFieldNumber;
  final int changeSqnWireTag;

  private final @Nullable String[] tableKeys;
  private final @Nullable CompiledField[] tableValues;
  private final int tableMask;

  private CompiledMessageSchema(
      SchemaInformation schemaInformation,
      Descriptor descriptor,
      CompiledField[] fieldsByPosition,
      CompiledField[] requiredFields,
      int compositeFieldCount,
      int changeTypeFieldNumber,
      int changeSqnFieldNumber,
      @Nullable String[] tableKeys,
      @Nullable CompiledField[] tableValues) {
    this.schemaInformation = schemaInformation;
    this.descriptor = descriptor;
    this.fullName = schemaInformation.getFullName();
    this.name = schemaInformation.getName();
    this.fieldsByPosition = fieldsByPosition;
    this.requiredFields = requiredFields;
    this.requiredFieldCount = requiredFields.length;
    this.allRequiredMask =
        (requiredFieldCount == 0 || requiredFieldCount > 64)
            ? 0L
            : (requiredFieldCount == 64 ? -1L : (1L << requiredFieldCount) - 1L);
    this.compositeFieldCount = compositeFieldCount;
    this.changeTypeFieldNumber = changeTypeFieldNumber;
    this.changeTypeWireTag =
        changeTypeFieldNumber >= 0
            ? makeTag(changeTypeFieldNumber, WireFormat.WIRETYPE_LENGTH_DELIMITED)
            : -1;
    this.changeSqnFieldNumber = changeSqnFieldNumber;
    this.changeSqnWireTag =
        changeSqnFieldNumber >= 0
            ? makeTag(changeSqnFieldNumber, WireFormat.WIRETYPE_LENGTH_DELIMITED)
            : -1;
    this.tableKeys = tableKeys;
    this.tableValues = tableValues;
    this.tableMask = tableKeys.length - 1;
  }

  static CompiledMessageSchema compile(
      com.google.api.services.bigquery.model.@Nullable TableSchema jsonTableSchema,
      SchemaInformation schemaInformation,
      Descriptor descriptor) {
    List<com.google.api.services.bigquery.model.TableFieldSchema> jsonFields =
        jsonTableSchema != null ? jsonTableSchema.getFields() : null;
    return compileNode(jsonFields, schemaInformation, descriptor);
  }

  private static CompiledMessageSchema compileNode(
      @Nullable List<com.google.api.services.bigquery.model.TableFieldSchema> jsonFields,
      SchemaInformation schemaInformation,
      Descriptor descriptor) {
    List<SchemaInformation> subFields = schemaInformation.getSubFields();
    int fieldCount = subFields.size();
    CompiledField[] byPos = new CompiledField[fieldCount];
    List<CompiledField> reqList = new ArrayList<>();
    List<String> keys = new ArrayList<>(fieldCount * 2);
    List<CompiledField> vals = new ArrayList<>(fieldCount * 2);

    int compositeCount = 0;
    boolean hasMatchingJsonFields = jsonFields != null && jsonFields.size() == fieldCount;

    for (int i = 0; i < fieldCount; i++) {
      SchemaInformation childSchema = subFields.get(i);
      FieldDescriptor fd =
          Preconditions.checkStateNotNull(
              TableRowToStorageApiProto.resolveFieldDescriptor(descriptor, childSchema));
      FieldKind kind = toFieldKind(childSchema);
      boolean repeated = fd.isRepeated();
      boolean required = !childSchema.isNullable() && !childSchema.isRepeated();
      int reqIdx = required ? reqList.size() : -1;
      int compIdx = (repeated || kind == FieldKind.STRUCT) ? compositeCount++ : -1;

      @Nullable CompiledMessageSchema nested = null;
      if (kind == FieldKind.STRUCT) {
        @Nullable List<com.google.api.services.bigquery.model.TableFieldSchema> childJsonFields =
            hasMatchingJsonFields
                ? Preconditions.checkStateNotNull(jsonFields).get(i).getFields()
                : null;
        nested = compileNode(childJsonFields, childSchema, fd.getMessageType());
      }

      int wireTag = makeTag(fd.getNumber(), fd.getLiteType().getWireType());
      CompiledField compiled =
          new CompiledField(
              fd.getNumber(),
              wireTag,
              kind,
              childSchema.getType(),
              repeated,
              required,
              reqIdx,
              compIdx,
              childSchema.lowerName,
              childSchema.getFullName(),
              nested,
              childSchema);
      byPos[i] = compiled;
      if (required) {
        reqList.add(compiled);
      }
      keys.add(compiled.lowerName);
      vals.add(compiled);
      if (!childSchema.getName().equals(compiled.lowerName)) {
        keys.add(childSchema.getName());
        vals.add(compiled);
      }
      if (hasMatchingJsonFields) {
        String origName = Preconditions.checkStateNotNull(jsonFields).get(i).getName();
        if (origName != null
            && !origName.equals(compiled.lowerName)
            && !origName.equals(childSchema.getName())
            && TableRowToStorageApiProto.toLowerCaseIfNeeded(origName).equals(compiled.lowerName)) {
          keys.add(origName);
          vals.add(compiled);
        }
      }
    }

    int tableSize = nextPowerOfTwo(Math.max(8, keys.size() * 2));
    @Nullable String[] tableKeys = new String[tableSize];
    @Nullable CompiledField[] tableValues = new CompiledField[tableSize];
    int mask = tableSize - 1;
    for (int i = 0; i < keys.size(); i++) {
      String k = keys.get(i);
      CompiledField v = vals.get(i);
      int slot = mixHash(k.hashCode()) & mask;
      while (tableKeys[slot] != null
          && !Preconditions.checkStateNotNull(tableKeys[slot]).equals(k)) {
        slot = (slot + 1) & mask;
      }
      tableKeys[slot] = k;
      tableValues[slot] = v;
    }

    @Nullable FieldDescriptor changeTypeFd =
        descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
    @Nullable FieldDescriptor changeSqnFd =
        descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);
    int changeTypeNum = changeTypeFd != null ? changeTypeFd.getNumber() : -1;
    int changeSqnNum = changeSqnFd != null ? changeSqnFd.getNumber() : -1;

    return new CompiledMessageSchema(
        schemaInformation,
        descriptor,
        byPos,
        reqList.toArray(new CompiledField[0]),
        compositeCount,
        changeTypeNum,
        changeSqnNum,
        tableKeys,
        tableValues);
  }

  private static FieldKind toFieldKind(SchemaInformation schema) {
    switch (schema.getType()) {
      case INT64:
        return FieldKind.INT64;
      case DOUBLE:
        return FieldKind.DOUBLE;
      case BOOL:
        return FieldKind.BOOL;
      case STRING:
      case JSON:
      case GEOGRAPHY:
        return FieldKind.STRING;
      case BYTES:
        return FieldKind.BYTES;
      case TIMESTAMP:
        return schema.getTimestampPrecision() == PICOSECOND_PRECISION
            ? FieldKind.TIMESTAMP_PICOS
            : FieldKind.TIMESTAMP_MICROS;
      case DATE:
        return FieldKind.DATE;
      case TIME:
        return FieldKind.TIME;
      case DATETIME:
        return FieldKind.DATETIME;
      case NUMERIC:
        return FieldKind.NUMERIC;
      case BIGNUMERIC:
        return FieldKind.BIGNUMERIC;
      case STRUCT:
        return FieldKind.STRUCT;
      default:
        throw new UnsupportedOperationException("Unsupported BigQuery type: " + schema.getType());
    }
  }

  private static int makeTag(int fieldNumber, int wireType) {
    return (fieldNumber << 3) | wireType;
  }

  private static int mixHash(int h) {
    return h ^ (h >>> 16);
  }

  private static int nextPowerOfTwo(int v) {
    int n = Integer.highestOneBit(v - 1) << 1;
    return Math.max(8, n);
  }

  @Nullable CompiledField findField(String rawKey) {
    CompiledField found = probeExact(rawKey);
    if (found != null) {
      return found;
    }
    if (!TableRowToStorageApiProto.needsLowerCase(rawKey)) {
      return null;
    }
    return probeExact(rawKey.toLowerCase(Locale.ROOT));
  }

  private @Nullable CompiledField probeExact(String key) {
    int slot = mixHash(key.hashCode()) & tableMask;
    @Nullable String[] keys = this.tableKeys;
    while (true) {
      @Nullable String k = keys[slot];
      if (k == null) {
        return null;
      }
      if (k.equals(key)) {
        return tableValues[slot];
      }
      slot = (slot + 1) & tableMask;
    }
  }
}
