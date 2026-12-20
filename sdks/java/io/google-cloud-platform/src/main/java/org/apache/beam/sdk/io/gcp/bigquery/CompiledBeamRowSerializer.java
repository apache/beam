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

import com.google.common.base.Preconditions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.WireFormat;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.ReadableInstant;

/**
 * Pre-compiled single-pass protobuf wire-format serializer for Beam {@link Row}s targeting the
 * BigQuery Storage Write API.
 *
 * <p>Pre-resolves {@link Schema} fields and protobuf wire tags against a {@link Descriptor} once
 * per schema, then serializes rows in a single pass into a bounded core-sized {@link
 * ProtoWireBuffer} without constructing intermediate {@code DynamicMessage} objects or performing a
 * separate sizing pass.
 */
final class CompiledBeamRowSerializer {

  private enum FieldKind {
    BYTE(WireFormat.WIRETYPE_VARINT),
    INT16(WireFormat.WIRETYPE_VARINT),
    INT32(WireFormat.WIRETYPE_VARINT),
    INT64(WireFormat.WIRETYPE_VARINT),
    FLOAT(WireFormat.WIRETYPE_FIXED64),
    DOUBLE(WireFormat.WIRETYPE_FIXED64),
    STRING(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    BOOLEAN(WireFormat.WIRETYPE_VARINT),
    DATETIME(WireFormat.WIRETYPE_VARINT),
    BYTES(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    DECIMAL(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    DATE(WireFormat.WIRETYPE_VARINT),
    TIME(WireFormat.WIRETYPE_VARINT),
    LOGICAL_DATETIME(WireFormat.WIRETYPE_VARINT),
    TIMESTAMP(WireFormat.WIRETYPE_VARINT),
    TIMESTAMP_PICOS(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    ENUM(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    ROW(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    ARRAY_OR_ITERABLE(WireFormat.WIRETYPE_LENGTH_DELIMITED),
    MAP(WireFormat.WIRETYPE_LENGTH_DELIMITED);

    final int wireType;

    FieldKind(int wireType) {
      this.wireType = wireType;
    }
  }

  private static final class CompiledField {
    final int wireTag;
    final String fieldName;
    final boolean isOptional;
    final boolean isRepeated;
    final FieldKind kind;
    final @Nullable EnumerationType enumType;
    final @Nullable CompiledBeamRowSerializer nestedMessage;
    final @Nullable CompiledField elementField;
    final @Nullable CompiledField mapKeyField;
    final @Nullable CompiledField mapValueField;
    final int secondsWireTag;
    final int picosecondsWireTag;

    private CompiledField(
        int wireTag,
        String fieldName,
        boolean isOptional,
        boolean isRepeated,
        FieldKind kind,
        @Nullable EnumerationType enumType,
        @Nullable CompiledBeamRowSerializer nestedMessage,
        @Nullable CompiledField elementField,
        @Nullable CompiledField mapKeyField,
        @Nullable CompiledField mapValueField,
        int secondsWireTag,
        int picosecondsWireTag) {
      this.wireTag = wireTag;
      this.fieldName = fieldName;
      this.isOptional = isOptional;
      this.isRepeated = isRepeated;
      this.kind = kind;
      this.enumType = enumType;
      this.nestedMessage = nestedMessage;
      this.elementField = elementField;
      this.mapKeyField = mapKeyField;
      this.mapValueField = mapValueField;
      this.secondsWireTag = secondsWireTag;
      this.picosecondsWireTag = picosecondsWireTag;
    }

    static CompiledField forScalar(FieldDescriptor fd, FieldKind kind) {
      return new CompiledField(
          ProtoWireBuffer.makeTag(fd.getNumber(), kind.wireType),
          fd.getName(),
          fd.isOptional(),
          fd.isRepeated(),
          kind,
          null,
          null,
          null,
          null,
          null,
          0,
          0);
    }

    static CompiledField forEnum(FieldDescriptor fd, EnumerationType enumType) {
      return new CompiledField(
          ProtoWireBuffer.makeTag(fd.getNumber(), FieldKind.ENUM.wireType),
          fd.getName(),
          fd.isOptional(),
          fd.isRepeated(),
          FieldKind.ENUM,
          enumType,
          null,
          null,
          null,
          null,
          0,
          0);
    }

    static CompiledField forTimestampPicos(
        FieldDescriptor fd, int secondsFieldNumber, int picosecondsFieldNumber) {
      return new CompiledField(
          ProtoWireBuffer.makeTag(fd.getNumber(), FieldKind.TIMESTAMP_PICOS.wireType),
          fd.getName(),
          fd.isOptional(),
          fd.isRepeated(),
          FieldKind.TIMESTAMP_PICOS,
          null,
          null,
          null,
          null,
          null,
          ProtoWireBuffer.makeTag(secondsFieldNumber, WireFormat.WIRETYPE_VARINT),
          ProtoWireBuffer.makeTag(picosecondsFieldNumber, WireFormat.WIRETYPE_VARINT));
    }

    static CompiledField forRow(FieldDescriptor fd, CompiledBeamRowSerializer nestedMessage) {
      return new CompiledField(
          ProtoWireBuffer.makeTag(fd.getNumber(), FieldKind.ROW.wireType),
          fd.getName(),
          fd.isOptional(),
          fd.isRepeated(),
          FieldKind.ROW,
          null,
          nestedMessage,
          null,
          null,
          null,
          0,
          0);
    }

    static CompiledField forCollection(FieldDescriptor fd, CompiledField elementField) {
      return new CompiledField(
          elementField.wireTag,
          fd.getName(),
          fd.isOptional(),
          fd.isRepeated(),
          FieldKind.ARRAY_OR_ITERABLE,
          null,
          null,
          elementField,
          null,
          null,
          0,
          0);
    }

    static CompiledField forMap(
        FieldDescriptor fd, CompiledField keyField, CompiledField valueField) {
      return new CompiledField(
          ProtoWireBuffer.makeTag(fd.getNumber(), FieldKind.MAP.wireType),
          fd.getName(),
          fd.isOptional(),
          fd.isRepeated(),
          FieldKind.MAP,
          null,
          null,
          null,
          keyField,
          valueField,
          0,
          0);
    }

    static @Nullable CompiledField compile(
        FieldDescriptor fd, FieldType fieldType, String fieldName) {
      switch (fieldType.getTypeName()) {
        case ROW:
          Schema rowSchema =
              Preconditions.checkNotNull(
                  fieldType.getRowSchema(), "Unexpected null schema on %s", fieldName);
          @Nullable CompiledBeamRowSerializer nested =
              CompiledBeamRowSerializer.compile(rowSchema, fd.getMessageType());
          if (nested == null) {
            return null;
          }
          return forRow(fd, nested);
        case ARRAY:
        case ITERABLE:
          FieldType elemType =
              Preconditions.checkNotNull(
                  fieldType.getCollectionElementType(),
                  "Unexpected null element type: %s",
                  fieldName);
          @Nullable CompiledField elemField = compile(fd, elemType, fieldName);
          if (elemField == null) {
            return null;
          }
          return forCollection(fd, elemField);
        case MAP:
          return compileMap(fd, fieldType, fieldName);
        case LOGICAL_TYPE:
          return compileLogicalType(fd, fieldType);
        case BYTE:
          return forScalar(fd, FieldKind.BYTE);
        case INT16:
          return forScalar(fd, FieldKind.INT16);
        case INT32:
          return forScalar(fd, FieldKind.INT32);
        case INT64:
          return forScalar(fd, FieldKind.INT64);
        case FLOAT:
          return forScalar(fd, FieldKind.FLOAT);
        case DOUBLE:
          return forScalar(fd, FieldKind.DOUBLE);
        case STRING:
          return forScalar(fd, FieldKind.STRING);
        case BOOLEAN:
          return forScalar(fd, FieldKind.BOOLEAN);
        case DATETIME:
          return forScalar(fd, FieldKind.DATETIME);
        case BYTES:
          return forScalar(fd, FieldKind.BYTES);
        case DECIMAL:
          return forScalar(fd, FieldKind.DECIMAL);
        default:
          throw new RuntimeException("Unexpected beam type " + fieldType);
      }
    }

    private static @Nullable CompiledField compileMap(
        FieldDescriptor fd, FieldType fieldType, String fieldName) {
      FieldType keyType =
          Preconditions.checkNotNull(
              fieldType.getMapKeyType(), "Unexpected null for key type: %s", fieldName);
      FieldType valueType =
          Preconditions.checkNotNull(
              fieldType.getMapValueType(), "Unexpected null for value type: %s", fieldName);
      Descriptor entryDesc = fd.getMessageType();
      FieldDescriptor keyFd = Preconditions.checkNotNull(entryDesc.findFieldByName("key"));
      FieldDescriptor valFd = Preconditions.checkNotNull(entryDesc.findFieldByName("value"));
      @Nullable CompiledField keyField = compile(keyFd, keyType, "key");
      @Nullable CompiledField valueField = compile(valFd, valueType, "value");
      if (keyField == null || valueField == null) {
        return null;
      }
      return forMap(fd, keyField, valueField);
    }

    private static CompiledField compileLogicalType(FieldDescriptor fd, FieldType fieldType) {
      LogicalType<?, ?> logicalType =
          Preconditions.checkNotNull(
              fieldType.getLogicalType(), "Unexpectedly null logical type %s", fieldType);
      String id = logicalType.getIdentifier();
      if (id.equals(Timestamp.IDENTIFIER) || id.equals(NanosInstant.IDENTIFIER)) {
        Descriptor picosDesc = fd.getMessageType();
        int secNum = Preconditions.checkNotNull(picosDesc.findFieldByName("seconds")).getNumber();
        int picosNum =
            Preconditions.checkNotNull(picosDesc.findFieldByName("picoseconds")).getNumber();
        return forTimestampPicos(fd, secNum, picosNum);
      } else if (id.equals(SqlTypes.DATE.getIdentifier())) {
        return forScalar(fd, FieldKind.DATE);
      } else if (id.equals(SqlTypes.TIME.getIdentifier())) {
        return forScalar(fd, FieldKind.TIME);
      } else if (id.equals(SqlTypes.DATETIME.getIdentifier())) {
        return forScalar(fd, FieldKind.LOGICAL_DATETIME);
      } else if (id.equals(SqlTypes.TIMESTAMP.getIdentifier())) {
        return forScalar(fd, FieldKind.TIMESTAMP);
      } else if (id.equals(EnumerationType.IDENTIFIER)) {
        return forEnum(fd, (EnumerationType) logicalType);
      } else {
        throw new RuntimeException("Unsupported logical type " + id);
      }
    }
  }

  private final CompiledField[] fields;
  private final int changeTypeWireTag;
  private final int changeSqnWireTag;

  private CompiledBeamRowSerializer(
      CompiledField[] fields, int changeTypeWireTag, int changeSqnWireTag) {
    this.fields = fields;
    this.changeTypeWireTag = changeTypeWireTag;
    this.changeSqnWireTag = changeSqnWireTag;
  }

  static @Nullable CompiledBeamRowSerializer compile(Schema schema, Descriptor descriptor) {
    int count = schema.getFieldCount();
    CompiledField[] compiledFields = new CompiledField[count];
    for (int i = 0; i < count; i++) {
      Field beamField = schema.getField(i);
      String lowerName = beamField.getName().toLowerCase();
      @Nullable FieldDescriptor fd = descriptor.findFieldByName(lowerName);
      if (fd == null) {
        return null;
      }
      @Nullable CompiledField compiled =
          CompiledField.compile(fd, beamField.getType(), fd.getName());
      if (compiled == null) {
        return null;
      }
      compiledFields[i] = compiled;
    }
    @Nullable FieldDescriptor changeTypeFd =
        descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
    @Nullable FieldDescriptor changeSqnFd =
        descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);
    return new CompiledBeamRowSerializer(
        compiledFields,
        changeTypeFd != null
            ? ProtoWireBuffer.makeTag(
                changeTypeFd.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED)
            : -1,
        changeSqnFd != null
            ? ProtoWireBuffer.makeTag(changeSqnFd.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED)
            : -1);
  }

  byte[] serialize(Row row, @Nullable String changeType, @Nullable String changeSequenceNum) {
    ProtoWireBuffer writer = ProtoWireBuffer.acquire();
    try {
      writeRowTo(writer, row, changeType, changeSequenceNum);
      return writer.finishToByteArray();
    } finally {
      writer.release();
    }
  }

  private void writeRowTo(
      ProtoWireBuffer writer,
      Row row,
      @Nullable String changeType,
      @Nullable String changeSequenceNum) {
    int fieldCount = Math.min(row.getFieldCount(), fields.length);
    for (int i = 0; i < fieldCount; i++) {
      CompiledField cf = fields[i];
      @Nullable Object value = row.getValue(i);
      if (value == null) {
        if (!cf.isOptional && !cf.isRepeated) {
          throw new IllegalArgumentException(
              "Received null value for non-nullable field " + cf.fieldName);
        }
        continue;
      }
      writeFieldValue(writer, cf, value);
    }
    for (int i = fieldCount; i < fields.length; i++) {
      CompiledField cf = fields[i];
      if (!cf.isOptional && !cf.isRepeated) {
        throw new IllegalArgumentException(
            "Received null value for non-nullable field " + cf.fieldName);
      }
    }
    if (changeType != null) {
      if (changeTypeWireTag < 0 || changeSqnWireTag < 0) {
        throw new IllegalStateException("CDC columns missing from descriptor");
      }
      writer.writeString(changeTypeWireTag, changeType);
      writer.writeString(
          changeSqnWireTag,
          org.apache.beam.sdk.util.Preconditions.checkStateNotNull(changeSequenceNum));
    }
  }

  private static void writeFieldValue(ProtoWireBuffer writer, CompiledField cf, Object value) {
    switch (cf.kind) {
      case INT64:
        writer.writeInt64(cf.wireTag, (Long) value);
        break;
      case INT32:
        writer.writeInt64(cf.wireTag, ((Integer) value).longValue());
        break;
      case INT16:
        writer.writeInt64(cf.wireTag, ((Short) value).longValue());
        break;
      case BYTE:
        writer.writeInt64(cf.wireTag, ((Byte) value).longValue());
        break;
      case FLOAT:
        writer.writeDouble(cf.wireTag, BeamRowToStorageApiProto.floatToProtoDouble(value));
        break;
      case DOUBLE:
        writer.writeDouble(cf.wireTag, (Double) value);
        break;
      case STRING:
        writer.writeString(cf.wireTag, (String) value);
        break;
      case BOOLEAN:
        writer.writeBool(cf.wireTag, (Boolean) value);
        break;
      case DATETIME:
        writer.writeInt64(
            cf.wireTag, BeamRowToStorageApiProto.jodaInstantToMicros((ReadableInstant) value));
        break;
      case BYTES:
        if (value instanceof byte[]) {
          writer.writeByteArray(cf.wireTag, (byte[]) value);
        } else if (value instanceof ByteBuffer) {
          writer.writeByteBuffer(cf.wireTag, (ByteBuffer) value);
        } else if (value instanceof String) {
          writer.writeString(cf.wireTag, (String) value);
        } else {
          throw new ClassCastException(
              String.format(
                  "Cannot cast %s to a compatible object to build ByteString.", value.getClass()));
        }
        break;
      case DECIMAL:
        writer.writeByteArray(
            cf.wireTag,
            BeamRowToStorageApiProto.serializeBigDecimalToNumericBytes((BigDecimal) value));
        break;
      case DATE:
        writer.writeInt32(cf.wireTag, BeamRowToStorageApiProto.encodeDate((LocalDate) value));
        break;
      case TIME:
        writer.writeInt64(cf.wireTag, BeamRowToStorageApiProto.encodeTime((LocalTime) value));
        break;
      case LOGICAL_DATETIME:
        writer.writeInt64(
            cf.wireTag, BeamRowToStorageApiProto.encodeDateTime((LocalDateTime) value));
        break;
      case TIMESTAMP:
        writer.writeInt64(cf.wireTag, BeamRowToStorageApiProto.instantToMicros((Instant) value));
        break;
      case TIMESTAMP_PICOS:
        {
          Instant inst = (Instant) value;
          writer.writeTimestampPicos(
              cf.wireTag,
              cf.secondsWireTag,
              cf.picosecondsWireTag,
              BeamRowToStorageApiProto.instantNanosToSeconds(inst),
              BeamRowToStorageApiProto.instantNanosToPicos(inst));
          break;
        }
      case ENUM:
        {
          EnumerationType enumType =
              org.apache.beam.sdk.util.Preconditions.checkStateNotNull(cf.enumType);
          writer.writeString(
              cf.wireTag,
              BeamRowToStorageApiProto.encodeEnum(enumType, (EnumerationType.Value) value));
          break;
        }
      case ROW:
        {
          CompiledBeamRowSerializer nested =
              org.apache.beam.sdk.util.Preconditions.checkStateNotNull(cf.nestedMessage);
          int lenPos = writer.beginSubMessage(cf.wireTag);
          nested.writeRowTo(writer, (Row) value, null, null);
          writer.endSubMessage(lenPos);
          break;
        }
      case ARRAY_OR_ITERABLE:
        writeCollection(writer, cf, value);
        break;
      case MAP:
        writeMap(writer, cf, (Map<?, ?>) value);
        break;
    }
  }

  private static void writeCollection(ProtoWireBuffer writer, CompiledField cf, Object value) {
    CompiledField elemField =
        org.apache.beam.sdk.util.Preconditions.checkStateNotNull(cf.elementField);
    if (value instanceof List<?> && value instanceof RandomAccess) {
      List<?> list = (List<?>) value;
      for (int j = 0; j < list.size(); j++) {
        @Nullable Object item = list.get(j);
        if (item == null) {
          throw new NullPointerException("Received null element in repeated field " + cf.fieldName);
        }
        writeFieldValue(writer, elemField, item);
      }
    } else {
      for (@Nullable Object item : (Iterable<?>) value) {
        if (item == null) {
          throw new NullPointerException("Received null element in repeated field " + cf.fieldName);
        }
        writeFieldValue(writer, elemField, item);
      }
    }
  }

  private static void writeMap(ProtoWireBuffer writer, CompiledField cf, Map<?, ?> map) {
    CompiledField keyField =
        org.apache.beam.sdk.util.Preconditions.checkStateNotNull(cf.mapKeyField);
    CompiledField valueField =
        org.apache.beam.sdk.util.Preconditions.checkStateNotNull(cf.mapValueField);
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      int lenPos = writer.beginSubMessage(cf.wireTag);
      @Nullable Object key = entry.getKey();
      if (key == null) {
        if (!keyField.isOptional && !keyField.isRepeated) {
          throw new IllegalArgumentException(
              "Received null value for non-nullable field " + keyField.fieldName);
        }
      } else {
        writeFieldValue(writer, keyField, key);
      }
      @Nullable Object val = entry.getValue();
      if (val == null) {
        if (!valueField.isOptional && !valueField.isRepeated) {
          throw new IllegalArgumentException(
              "Received null value for non-nullable field " + valueField.fieldName);
        }
      } else {
        writeFieldValue(writer, valueField, val);
      }
      writer.endSubMessage(lenPos);
    }
  }
}
