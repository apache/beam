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

import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.bigquery.storage.v1.BigQuerySchemaUtil;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.WireFormat;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.AbstractMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.beam.sdk.extensions.avro.schemas.utils.AvroUtils.TypeWithNullability;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaConversionException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaDoesntMatchException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaInformation;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaMissingRequiredFieldException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaTooNarrowException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SingleValueConversionException;
import org.apache.beam.sdk.util.Preconditions;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Days;

/**
 * Direct protobuf wire-format serializers for BigQuery Storage Write API ({@link TableRow} and Avro
 * {@link GenericRecord}) that write straight into {@link ProtoWireBuffer}, bypassing {@code
 * DynamicMessage} construction and intermediate {@code FieldSet}/{@code ByteString} allocations.
 */
final class StorageApiDirectProtoSerializer {
  private static final long PICOSECOND_PRECISION = 12L;
  private static final long NANOS_PER_SECOND = 1_000_000_000L;
  private static final long PICOS_PER_NANO = 1000L;
  private static final String TIMESTAMP_NANOS_LOGICAL_TYPE = "timestamp-nanos";

  private StorageApiDirectProtoSerializer() {}

  /**
   * Internal control-flow exception signaling that a record hits a rare edge case (e.g. a nested
   * list-style {@code TableRow} inside a struct or duplicate case-colliding map keys) and should
   * fall back to the general {@code DynamicMessage} path.
   */
  static final class FallbackToDynamicMessageException extends RuntimeException {
    FallbackToDynamicMessageException() {
      super(null, null, false, false);
    }
  }

  private static @Nullable FieldDescriptor findFieldByLowerName(
      Descriptor descriptor, String originalName) {
    String rootLower = originalName.toLowerCase(Locale.ROOT);
    @Nullable FieldDescriptor fd = descriptor.findFieldByName(rootLower);
    if (fd != null) {
      return fd;
    }
    String defaultLower = originalName.toLowerCase(Locale.getDefault());
    if (!defaultLower.equals(rootLower)) {
      return descriptor.findFieldByName(defaultLower);
    }
    return null;
  }

  // =========================================================================
  // 1. Compiled TableRow -> Proto bytes serializer
  // =========================================================================

  static final class CompiledTableRowSerializer {
    private final String fullName;
    private final Map<String, CompiledTableRowField> fieldsByLowerName;
    private final int largeFieldWords;
    private final int requiredFieldCount;
    private final long expectedRequiredMask;
    private final String[] requiredFieldLowerNames;
    private final ImmutableSet<String> requiredFieldSet;
    private final boolean ignoreUnknownValues;
    private final boolean allowMissingRequiredFields;
    private final int cdcChangeTypeWireTag;
    private final int cdcChangeSqnWireTag;

    private static final class CompiledTableRowField {
      final int wireTag;
      final int fieldIndex;
      final String lowerName;
      final String fullName;
      final TableFieldSchema.Type bqType;
      final long timestampPrecision;
      final boolean isRepeated;
      final boolean isOptional;
      final boolean isRequired;
      final int requiredBitIndex; // -1 if not required or >= 64 required fields
      final @Nullable CompiledTableRowSerializer nestedSerializer;

      CompiledTableRowField(
          int wireTag,
          int fieldIndex,
          String lowerName,
          String fullName,
          TableFieldSchema.Type bqType,
          long timestampPrecision,
          boolean isRepeated,
          boolean isOptional,
          boolean isRequired,
          int requiredBitIndex,
          @Nullable CompiledTableRowSerializer nestedSerializer) {
        this.wireTag = wireTag;
        this.fieldIndex = fieldIndex;
        this.lowerName = lowerName;
        this.fullName = fullName;
        this.bqType = bqType;
        this.timestampPrecision = timestampPrecision;
        this.isRepeated = isRepeated;
        this.isOptional = isOptional;
        this.isRequired = isRequired;
        this.requiredBitIndex = requiredBitIndex;
        this.nestedSerializer = nestedSerializer;
      }
    }

    static CompiledTableRowSerializer compile(
        SchemaInformation schemaInformation,
        Descriptor descriptor,
        boolean ignoreUnknownValues,
        boolean allowMissingRequiredFields) {
      Map<String, CompiledTableRowField> byName = new HashMap<>();
      Set<String> reqSet = new HashSet<>();
      int reqIdx = 0;
      int fieldIdx = 0;

      for (SchemaInformation sub : schemaInformation.getSubFields()) {
        // Match TableRowToStorageApiProto's default-locale lowercasing for descriptor lookup.
        String lower = sub.getName().toLowerCase(Locale.getDefault());
        String protoName =
            BigQuerySchemaUtil.isProtoCompatible(lower)
                ? lower
                : BigQuerySchemaUtil.generatePlaceholderFieldName(lower);
        @Nullable FieldDescriptor fd = descriptor.findFieldByName(protoName);
        if (fd == null) {
          String rootLower = sub.getName().toLowerCase(Locale.ROOT);
          if (!rootLower.equals(lower)) {
            String rootProtoName =
                BigQuerySchemaUtil.isProtoCompatible(rootLower)
                    ? rootLower
                    : BigQuerySchemaUtil.generatePlaceholderFieldName(rootLower);
            fd = descriptor.findFieldByName(rootProtoName);
            if (fd != null) {
              lower = rootLower;
            }
          }
        }
        if (fd == null) {
          continue;
        }
        boolean isRequired = !sub.isNullable() && !sub.isRepeated();
        int bitIdx = -1;
        if (isRequired) {
          reqSet.add(lower);
          if (reqIdx < 64) {
            bitIdx = reqIdx;
          }
          reqIdx++;
        }
        CompiledTableRowSerializer nested = null;
        if (sub.getType() == TableFieldSchema.Type.STRUCT) {
          nested =
              compile(sub, fd.getMessageType(), ignoreUnknownValues, allowMissingRequiredFields);
        }
        int wireTag = ProtoWireBuffer.makeTag(fd.getNumber(), fd.getLiteType().getWireType());
        CompiledTableRowField cf =
            new CompiledTableRowField(
                wireTag,
                fieldIdx++,
                lower,
                sub.getFullName(),
                sub.getType(),
                sub.getTimestampPrecision(),
                fd.isRepeated(),
                fd.isOptional(),
                isRequired,
                bitIdx,
                nested);
        byName.put(lower, cf);
      }

      long expectedMask = reqIdx <= 64 ? (reqIdx == 64 ? -1L : ((1L << reqIdx) - 1L)) : 0L;
      String[] reqNames = new String[reqIdx <= 64 ? reqIdx : 0];
      if (reqIdx <= 64) {
        for (CompiledTableRowField cf : byName.values()) {
          if (cf.requiredBitIndex >= 0) {
            reqNames[cf.requiredBitIndex] = cf.lowerName;
          }
        }
      }

      @Nullable FieldDescriptor cdcTypeFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
      @Nullable FieldDescriptor cdcSqnFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);

      int largeWords = fieldIdx > 64 ? ((fieldIdx - 64 + 63) >>> 6) : 0;
      return new CompiledTableRowSerializer(
          schemaInformation.getFullName(),
          byName,
          largeWords,
          reqIdx,
          expectedMask,
          reqNames,
          ImmutableSet.copyOf(reqSet),
          ignoreUnknownValues,
          allowMissingRequiredFields,
          cdcTypeFd != null
              ? ProtoWireBuffer.makeTag(cdcTypeFd.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED)
              : 0,
          cdcSqnFd != null
              ? ProtoWireBuffer.makeTag(cdcSqnFd.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED)
              : 0);
    }

    private CompiledTableRowSerializer(
        String fullName,
        Map<String, CompiledTableRowField> fieldsByLowerName,
        int largeFieldWords,
        int requiredFieldCount,
        long expectedRequiredMask,
        String[] requiredFieldLowerNames,
        ImmutableSet<String> requiredFieldSet,
        boolean ignoreUnknownValues,
        boolean allowMissingRequiredFields,
        int cdcChangeTypeWireTag,
        int cdcChangeSqnWireTag) {
      this.fullName = fullName;
      this.fieldsByLowerName = fieldsByLowerName;
      this.largeFieldWords = largeFieldWords;
      this.requiredFieldCount = requiredFieldCount;
      this.expectedRequiredMask = expectedRequiredMask;
      this.requiredFieldLowerNames = requiredFieldLowerNames;
      this.requiredFieldSet = requiredFieldSet;
      this.ignoreUnknownValues = ignoreUnknownValues;
      this.allowMissingRequiredFields = allowMissingRequiredFields;
      this.cdcChangeTypeWireTag = cdcChangeTypeWireTag;
      this.cdcChangeSqnWireTag = cdcChangeSqnWireTag;
    }

    byte[] serialize(
        TableRow tableRow, @Nullable String changeType, @Nullable String changeSequenceNum)
        throws SchemaConversionException {
      ProtoWireBuffer writer = ProtoWireBuffer.acquire();
      try {
        writeMap(tableRow, writer, changeType, changeSequenceNum);
        return writer.finishToByteArray();
      } finally {
        writer.release();
      }
    }

    private void writeMap(
        AbstractMap<String, Object> map,
        ProtoWireBuffer writer,
        @Nullable String changeType,
        @Nullable String changeSequenceNum)
        throws SchemaConversionException {
      long seenRequiredMask = 0L;
      @Nullable Set<String> requiredRemainingLarge = null;
      if (!allowMissingRequiredFields && requiredFieldCount > 64) {
        requiredRemainingLarge = new HashSet<>(requiredFieldSet);
      }

      long seenFieldMask = 0L;
      long @Nullable [] seenFieldsLarge = null;

      Set<Map.Entry<String, Object>> entries;
      if (map.getClass() == TableRow.class && ((TableRow) map).getF() == null) {
        entries = ((TableRow) map).getUnknownKeys().entrySet();
      } else {
        entries = map.entrySet();
      }

      for (Map.Entry<String, Object> entry : entries) {
        String rawKey = entry.getKey();
        @Nullable CompiledTableRowField field = fieldsByLowerName.get(rawKey);
        if (field == null) {
          String lowerKey = rawKey.toLowerCase(Locale.getDefault());
          field = fieldsByLowerName.get(lowerKey);
          if (field == null) {
            if (ignoreUnknownValues) {
              continue;
            }
            Object rawVal = entry.getValue();
            boolean isRepeated = rawVal instanceof List;
            boolean isStruct = isStructValue(rawVal);
            String fieldName = fullName.isEmpty() ? lowerKey : fullName + "." + lowerKey;
            throw new SchemaTooNarrowException(
                fieldName,
                "TableRow contained unexpected field with name "
                    + rawKey
                    + " not found in schema for "
                    + fullName,
                isRepeated,
                isStruct);
          }
        }

        // Detect duplicate case-colliding keys (e.g., "Foo" and "foo") in O(1): fall back to
        // DynamicMessage so last-wins semantics match TableRowToStorageApiProto (instead of
        // wire-level concatenation for REPEATED or merging for STRUCT).
        if (field.fieldIndex < 64) {
          long bit = 1L << field.fieldIndex;
          if ((seenFieldMask & bit) != 0L) {
            throw new FallbackToDynamicMessageException();
          }
          seenFieldMask |= bit;
        } else {
          if (seenFieldsLarge == null) {
            seenFieldsLarge = new long[largeFieldWords];
          }
          int word = (field.fieldIndex - 64) >>> 6;
          long bit = 1L << (field.fieldIndex & 63);
          if ((seenFieldsLarge[word] & bit) != 0L) {
            throw new FallbackToDynamicMessageException();
          }
          seenFieldsLarge[word] |= bit;
        }

        if (!allowMissingRequiredFields && field.isRequired) {
          if (requiredRemainingLarge != null) {
            requiredRemainingLarge.remove(field.lowerName);
          } else if (field.requiredBitIndex >= 0) {
            seenRequiredMask |= (1L << field.requiredBitIndex);
          }
        }

        @Nullable Object rawVal = entry.getValue();
        try {
          writeField(field, rawVal, writer);
        } catch (FallbackToDynamicMessageException fallback) {
          throw fallback;
        } catch (Exception e) {
          throw new SchemaDoesntMatchException(
              "Problem converting field " + field.fullName + " expected type: " + field.bqType, e);
        }
      }

      if (changeType != null) {
        Preconditions.checkStateNotNull(cdcChangeTypeWireTag != 0 ? cdcChangeTypeWireTag : null);
        Preconditions.checkStateNotNull(cdcChangeSqnWireTag != 0 ? cdcChangeSqnWireTag : null);
        writer.writeString(cdcChangeTypeWireTag, changeType);
        writer.writeString(cdcChangeSqnWireTag, Preconditions.checkStateNotNull(changeSequenceNum));
      }

      if (!allowMissingRequiredFields && requiredFieldCount > 0) {
        if (requiredFieldCount <= 64) {
          long missingMask = expectedRequiredMask & ~seenRequiredMask;
          if (missingMask != 0L) {
            Set<String> missingFields = new HashSet<>();
            for (int i = 0; i < requiredFieldLowerNames.length; i++) {
              if ((missingMask & (1L << i)) != 0L) {
                String k = requiredFieldLowerNames[i];
                missingFields.add(fullName.isEmpty() ? k : fullName + "." + k);
              }
            }
            throw new SchemaMissingRequiredFieldException(missingFields);
          }
        } else if (requiredRemainingLarge != null && !requiredRemainingLarge.isEmpty()) {
          Set<String> missingFields = new HashSet<>(requiredRemainingLarge.size());
          for (String k : requiredRemainingLarge) {
            missingFields.add(fullName.isEmpty() ? k : fullName + "." + k);
          }
          throw new SchemaMissingRequiredFieldException(missingFields);
        }
      }
    }

    private static boolean isStructValue(@Nullable Object o) {
      if (o instanceof AbstractMap) {
        return true;
      }
      if (o instanceof List) {
        List<?> list = (List<?>) o;
        return !list.isEmpty() && list.get(0) instanceof AbstractMap;
      }
      return false;
    }

    private void writeField(
        CompiledTableRowField field, @Nullable Object bqValue, ProtoWireBuffer writer)
        throws SchemaConversionException {
      if (bqValue == null) {
        if (field.isOptional || allowMissingRequiredFields || field.isRepeated) {
          return;
        }
        throw new SchemaMissingRequiredFieldException(ImmutableSet.of(field.fullName));
      }
      if (field.isRepeated) {
        @SuppressWarnings("unchecked")
        List<@Nullable Object> listValue = (List<@Nullable Object>) bqValue;
        for (int i = 0, n = listValue.size(); i < n; i++) {
          @Nullable Object elem = listValue.get(i);
          if (elem != null) {
            writeSingularField(field, elem, writer);
          }
        }
      } else {
        writeSingularField(field, bqValue, writer);
      }
    }

    @SuppressWarnings("unchecked")
    private void writeSingularField(
        CompiledTableRowField field, Object value, ProtoWireBuffer writer)
        throws SchemaConversionException {
      int wireTag = field.wireTag;
      switch (field.bqType) {
        case STRING:
        case JSON:
        case GEOGRAPHY:
          writer.writeString(wireTag, value instanceof String ? (String) value : value.toString());
          return;
        case INT64:
          {
            long v;
            if (value instanceof Long) {
              v = (Long) value;
            } else if (value instanceof Integer) {
              v = ((Integer) value).longValue();
            } else if (value instanceof String) {
              try {
                v = Long.parseLong((String) value);
              } catch (NumberFormatException e) {
                throw new SingleValueConversionException(
                    value, TableFieldSchema.Type.INT64, field.fullName, e);
              }
            } else if (value instanceof BigDecimal) {
              try {
                v = ((BigDecimal) value).longValueExact();
              } catch (ArithmeticException e) {
                throw new SingleValueConversionException(
                    value, TableFieldSchema.Type.INT64, field.fullName, e);
              }
            } else if (value instanceof BigInteger) {
              try {
                v = ((BigInteger) value).longValueExact();
              } catch (ArithmeticException e) {
                throw new SingleValueConversionException(
                    value, TableFieldSchema.Type.INT64, field.fullName, e);
              }
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeInt64(wireTag, v);
            return;
          }
        case DOUBLE:
          {
            double v;
            if (value instanceof Double) {
              v = (Double) value;
            } else if (value instanceof Number) {
              v = ((Number) value).doubleValue();
            } else if (value instanceof String) {
              v = Double.parseDouble((String) value);
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeDouble(wireTag, v);
            return;
          }
        case BOOL:
          {
            boolean v;
            if (value instanceof Boolean) {
              v = (Boolean) value;
            } else if (value instanceof String) {
              v = Boolean.parseBoolean((String) value);
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeBool(wireTag, v);
            return;
          }
        case BYTES:
          if (value instanceof byte[]) {
            writer.writeByteArray(wireTag, (byte[]) value);
          } else if (value instanceof String) {
            writer.writeBase64Bytes(wireTag, (String) value);
          } else if (value instanceof ByteString) {
            writer.writeByteString(wireTag, (ByteString) value);
          } else {
            throw unexpectedValue(field, value);
          }
          return;
        case TIMESTAMP:
          if (field.timestampPrecision == PICOSECOND_PRECISION) {
            if (value instanceof String) {
              FastTemporalParsers.writeTimestampPicosString(writer, wireTag, (String) value);
            } else if (value instanceof Instant) {
              Instant ts = (Instant) value;
              writer.writeTimestampPicos(wireTag, ts.getEpochSecond(), ts.getNano() * 1000L);
            } else if (value instanceof org.joda.time.Instant) {
              Instant ts = Instant.ofEpochMilli(((org.joda.time.Instant) value).getMillis());
              writer.writeTimestampPicos(wireTag, ts.getEpochSecond(), ts.getNano() * 1000L);
            } else {
              throw new IllegalArgumentException(
                  "Unsupported timestamp value type: " + value.getClass().getName());
            }
            return;
          }
          {
            long micros;
            if (value instanceof String) {
              micros = FastTemporalParsers.parseTimestampMicros((String) value);
            } else if (value instanceof Long) {
              micros = (Long) value;
            } else if (value instanceof Integer) {
              micros = ((Integer) value).longValue();
            } else if (value instanceof Instant) {
              micros = TableRowToStorageApiProto.toEpochMicros((Instant) value);
            } else if (value instanceof org.joda.time.Instant) {
              micros = ((org.joda.time.Instant) value).getMillis() * 1000L;
            } else if (value instanceof Double || value instanceof Float) {
              micros =
                  BigDecimal.valueOf(((Number) value).doubleValue())
                      .scaleByPowerOfTen(6)
                      .setScale(0, RoundingMode.HALF_UP)
                      .longValue();
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeInt64(wireTag, micros);
            return;
          }
        case DATE:
          {
            int days;
            if (value instanceof String) {
              days = FastTemporalParsers.parseDateEpochDay((String) value);
            } else if (value instanceof LocalDate) {
              days = (int) ((LocalDate) value).toEpochDay();
            } else if (value instanceof org.joda.time.LocalDate) {
              days =
                  Days.daysBetween(
                          TableRowToStorageApiProto.JODA_EPOCH_DATE,
                          (org.joda.time.LocalDate) value)
                      .getDays();
            } else if (value instanceof Integer || value instanceof Long) {
              days = ((Number) value).intValue();
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeInt32(wireTag, days);
            return;
          }
        case TIME:
          {
            long packed;
            if (value instanceof String) {
              packed = FastTemporalParsers.parseTimeMicros((String) value);
            } else if (value instanceof Number) {
              packed = ((Number) value).longValue();
            } else if (value instanceof LocalTime) {
              packed = CivilTimeEncoder.encodePacked64TimeMicros((LocalTime) value);
            } else if (value instanceof org.joda.time.LocalTime) {
              packed = CivilTimeEncoder.encodePacked64TimeMicros((org.joda.time.LocalTime) value);
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeInt64(wireTag, packed);
            return;
          }
        case DATETIME:
          {
            long packed;
            if (value instanceof String) {
              packed = FastTemporalParsers.parseDatetimeMicros((String) value);
            } else if (value instanceof Number) {
              packed = ((Number) value).longValue();
            } else if (value instanceof LocalDateTime) {
              packed = CivilTimeEncoder.encodePacked64DatetimeMicros((LocalDateTime) value);
            } else if (value instanceof org.joda.time.LocalDateTime) {
              packed =
                  CivilTimeEncoder.encodePacked64DatetimeMicros(
                      (org.joda.time.LocalDateTime) value);
            } else {
              throw unexpectedValue(field, value);
            }
            writer.writeInt64(wireTag, packed);
            return;
          }
        case NUMERIC:
          {
            @Nullable ByteString bs = TableRowToStorageApiProto.encodeNumeric(value);
            if (bs == null) {
              throw unexpectedValue(field, value);
            }
            writer.writeByteString(wireTag, bs);
            return;
          }
        case BIGNUMERIC:
          {
            @Nullable ByteString bs = TableRowToStorageApiProto.encodeBigNumeric(value);
            if (bs == null) {
              throw unexpectedValue(field, value);
            }
            writer.writeByteString(wireTag, bs);
            return;
          }
        case STRUCT:
          if (!(value instanceof AbstractMap)) {
            throw unexpectedValue(field, value);
          }
          if (value instanceof TableRow
              && (value.getClass() == TableRow.class
                  ? ((TableRow) value).getF() != null
                  : ((TableRow) value).get("f") instanceof List)) {
            throw new FallbackToDynamicMessageException();
          }
          CompiledTableRowSerializer nested =
              Preconditions.checkStateNotNull(field.nestedSerializer);
          int lenPos = writer.beginSubMessage(wireTag);
          nested.writeMap((AbstractMap<String, Object>) value, writer, null, null);
          writer.endSubMessage(lenPos);
          return;
        default:
          throw new RuntimeException("Unknown type " + field.bqType);
      }
    }

    private static SchemaDoesntMatchException unexpectedValue(
        CompiledTableRowField field, @Nullable Object value) {
      return new SchemaDoesntMatchException(
          "Unexpected value: "
              + value
              + ", type: "
              + (value == null ? "null" : value.getClass())
              + ". Table field name: "
              + field.fullName
              + ", type: "
              + field.bqType);
    }
  }

  // =========================================================================
  // 2. Compiled Avro GenericRecord -> Proto bytes serializer
  // =========================================================================

  static final class CompiledGenericRecordSerializer {
    private final org.apache.avro.Schema expectedSchema;
    private final int fieldCount;
    private final AvroFieldWriter[] fieldWriters;
    private final boolean[] nullable;
    private final String[] protoFieldNames;
    private final int cdcChangeTypeWireTag;
    private final int cdcChangeSqnWireTag;

    @FunctionalInterface
    private interface AvroFieldWriter {
      void write(Object value, ProtoWireBuffer writer);
    }

    static CompiledGenericRecordSerializer compile(
        org.apache.avro.Schema avroSchema, Descriptor descriptor) {
      com.google.common.base.Preconditions.checkArgument(
          avroSchema.getType() == org.apache.avro.Schema.Type.RECORD,
          "Expected Avro RECORD schema, got %s",
          avroSchema.getType());
      List<org.apache.avro.Schema.Field> fields = avroSchema.getFields();
      int n = fields.size();
      AvroFieldWriter[] writers = new AvroFieldWriter[n];
      boolean[] nullableArr = new boolean[n];
      String[] protoNames = new String[n];
      Set<String> matchedProtoFields = new HashSet<>(n);
      for (int i = 0; i < n; i++) {
        org.apache.avro.Schema.Field f = fields.get(i);
        @Nullable FieldDescriptor fd = findFieldByLowerName(descriptor, f.name());
        if (fd == null) {
          throw new IllegalArgumentException("Missing proto field " + f.name());
        }
        matchedProtoFields.add(fd.getName());
        // Never allow null to skip a proto2 LABEL_REQUIRED field, even if the Avro schema union
        // permits null. For repeated fields (ARRAY/MAP), only permit null when the Avro schema is
        // explicitly a UNION containing NULL (matching AvroGenericRecordToStorageApiProto).
        boolean avroAllowsNull =
            f.schema().getType() == org.apache.avro.Schema.Type.UNION
                && f.schema().getTypes().stream()
                    .anyMatch(t -> t.getType() == org.apache.avro.Schema.Type.NULL);
        nullableArr[i] = fd.isOptional() || (fd.isRepeated() && avroAllowsNull);
        protoNames[i] = fd.getName();
        writers[i] = compileFieldWriter(fd, f.schema(), false);
      }
      // Verify every proto2 LABEL_REQUIRED field in the descriptor is covered by the Avro schema.
      for (FieldDescriptor fd : descriptor.getFields()) {
        if (fd.isRequired() && !matchedProtoFields.contains(fd.getName())) {
          throw new IllegalArgumentException(
              "Avro schema is missing required proto field " + fd.getName());
        }
      }
      @Nullable FieldDescriptor cdcTypeFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN);
      @Nullable FieldDescriptor cdcSqnFd =
          descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN);
      return new CompiledGenericRecordSerializer(
          avroSchema,
          writers,
          nullableArr,
          protoNames,
          cdcTypeFd != null
              ? ProtoWireBuffer.makeTag(cdcTypeFd.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED)
              : 0,
          cdcSqnFd != null
              ? ProtoWireBuffer.makeTag(cdcSqnFd.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED)
              : 0);
    }

    private CompiledGenericRecordSerializer(
        org.apache.avro.Schema expectedSchema,
        AvroFieldWriter[] fieldWriters,
        boolean[] nullable,
        String[] protoFieldNames,
        int cdcChangeTypeWireTag,
        int cdcChangeSqnWireTag) {
      this.expectedSchema = expectedSchema;
      this.fieldCount = fieldWriters.length;
      this.fieldWriters = fieldWriters;
      this.nullable = nullable;
      this.protoFieldNames = protoFieldNames;
      this.cdcChangeTypeWireTag = cdcChangeTypeWireTag;
      this.cdcChangeSqnWireTag = cdcChangeSqnWireTag;
    }

    @SuppressWarnings("ReferenceEquality")
    boolean matchesSchema(org.apache.avro.Schema schema) {
      return schema == expectedSchema;
    }

    byte[] serialize(
        GenericRecord record, @Nullable String changeType, @Nullable String changeSequenceNum) {
      ProtoWireBuffer writer = ProtoWireBuffer.acquire();
      try {
        writeRecord(record, writer, changeType, changeSequenceNum);
        return writer.finishToByteArray();
      } finally {
        writer.release();
      }
    }

    private void writeRecord(
        GenericRecord record,
        ProtoWireBuffer writer,
        @Nullable String changeType,
        @Nullable String changeSequenceNum) {
      for (int i = 0; i < fieldCount; i++) {
        @Nullable Object v = record.get(i);
        if (v == null) {
          if (!nullable[i]) {
            throw new IllegalArgumentException(
                "Received null value for non-nullable field " + protoFieldNames[i]);
          }
        } else {
          fieldWriters[i].write(v, writer);
        }
      }
      if (changeType != null) {
        com.google.common.base.Preconditions.checkState(
            cdcChangeTypeWireTag != 0 && cdcChangeSqnWireTag != 0,
            "CDC columns are not present in the descriptor.");
        writer.writeString(cdcChangeTypeWireTag, changeType);
        writer.writeString(cdcChangeSqnWireTag, Preconditions.checkStateNotNull(changeSequenceNum));
      }
    }

    private static void requireProtoType(
        FieldDescriptor fd, FieldDescriptor.Type expectedType, boolean insideRepeated) {
      if (!insideRepeated && fd.isRepeated()) {
        throw new IllegalArgumentException(
            "Expected singular proto field for " + fd.getName() + ", found repeated");
      }
      if (fd.getType() != expectedType) {
        throw new IllegalArgumentException(
            "Proto field "
                + fd.getName()
                + " has type "
                + fd.getType()
                + ", expected "
                + expectedType);
      }
    }

    @SuppressWarnings("unchecked")
    private static AvroFieldWriter compileFieldWriter(
        FieldDescriptor fd, org.apache.avro.Schema schema, boolean insideRepeated) {
      int wireTag = ProtoWireBuffer.makeTag(fd.getNumber(), fd.getLiteType().getWireType());
      if (schema.getType() == org.apache.avro.Schema.Type.UNION) {
        TypeWithNullability twn = TypeWithNullability.create(schema);
        com.google.common.base.Preconditions.checkState(
            twn.getType().getType() != org.apache.avro.Schema.Type.UNION,
            "Multiple non-null union types are not supported.");
        return compileFieldWriter(fd, twn.getType(), insideRepeated);
      }
      switch (schema.getType()) {
        case RECORD:
          {
            requireProtoType(fd, FieldDescriptor.Type.MESSAGE, insideRepeated);
            Descriptor nestedDescriptor = fd.getMessageType();
            CompiledGenericRecordSerializer nested = compile(schema, nestedDescriptor);
            return (v, writer) -> {
              GenericRecord nestedRec = (GenericRecord) v;
              if (nested.matchesSchema(nestedRec.getSchema())) {
                int lenPos = writer.beginSubMessage(wireTag);
                nested.writeRecord(nestedRec, writer, null, null);
                writer.endSubMessage(lenPos);
              } else {
                DynamicMessage msg =
                    AvroGenericRecordToStorageApiProto.messageFromGenericRecord(
                        nestedDescriptor, nestedRec, null, (String) null);
                writer.writeByteArray(wireTag, msg.toByteArray());
              }
            };
          }
        case ARRAY:
          {
            if (insideRepeated) {
              throw new IllegalArgumentException("Nested arrays are not supported by BigQuery.");
            }
            if (!fd.isRepeated()) {
              throw new IllegalArgumentException(
                  "Expected repeated proto field for array " + fd.getName());
            }
            org.apache.avro.Schema elemSchema =
                Preconditions.checkArgumentNotNull(schema.getElementType());
            AvroFieldWriter elemWriter = compileFieldWriter(fd, elemSchema, true);
            String fieldName = fd.getName();
            return (v, writer) -> {
              if (v instanceof List) {
                List<@Nullable Object> list = (List<@Nullable Object>) v;
                for (int i = 0, len = list.size(); i < len; i++) {
                  @Nullable Object elem = list.get(i);
                  if (elem == null) {
                    throw new NullPointerException("Null element in repeated field " + fieldName);
                  }
                  elemWriter.write(elem, writer);
                }
              } else {
                for (@Nullable Object elem : (Iterable<@Nullable Object>) v) {
                  if (elem == null) {
                    throw new NullPointerException("Null element in repeated field " + fieldName);
                  }
                  elemWriter.write(elem, writer);
                }
              }
            };
          }
        case MAP:
          {
            if (insideRepeated
                || !fd.isRepeated()
                || fd.getType() != FieldDescriptor.Type.MESSAGE) {
              throw new IllegalArgumentException(
                  "Expected repeated MESSAGE proto field for map " + fd.getName());
            }
            Descriptor entryDesc = fd.getMessageType();
            FieldDescriptor keyFd =
                Preconditions.checkStateNotNull(entryDesc.findFieldByName("key"));
            FieldDescriptor valFd =
                Preconditions.checkStateNotNull(entryDesc.findFieldByName("value"));
            boolean keyRequired = keyFd.isRequired();
            boolean valRequired = valFd.isRequired();
            AvroFieldWriter keyWriter =
                compileFieldWriter(
                    keyFd,
                    org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING),
                    false);
            AvroFieldWriter valWriter =
                compileFieldWriter(
                    valFd, org.apache.avro.Schema.create(schema.getValueType().getType()), false);
            String fieldName = fd.getName();
            return (v, writer) -> {
              Map<@Nullable CharSequence, @Nullable Object> map =
                  (Map<@Nullable CharSequence, @Nullable Object>) v;
              for (Map.Entry<@Nullable CharSequence, @Nullable Object> entry : map.entrySet()) {
                @Nullable CharSequence key = entry.getKey();
                @Nullable Object val = entry.getValue();
                if (key == null && keyRequired) {
                  throw new NullPointerException("Null key in map field " + fieldName);
                }
                if (val == null && valRequired) {
                  throw new NullPointerException("Null value in map field " + fieldName);
                }
                int lenPos = writer.beginSubMessage(wireTag);
                if (key != null) {
                  keyWriter.write(key, writer);
                }
                if (val != null) {
                  valWriter.write(val, writer);
                }
                writer.endSubMessage(lenPos);
              }
            };
          }
        default:
          return compileScalarWriter(fd, wireTag, schema, insideRepeated);
      }
    }

    private static boolean isPureAscii(byte[] bytes, int len) {
      for (int i = 0; i < len; i++) {
        if (bytes[i] < 0) {
          return false;
        }
      }
      return true;
    }

    private static AvroFieldWriter compileScalarWriter(
        FieldDescriptor fd, int wireTag, org.apache.avro.Schema schema, boolean insideRepeated) {
      if (TIMESTAMP_NANOS_LOGICAL_TYPE.equals(schema.getProp("logicalType"))) {
        requireProtoType(fd, FieldDescriptor.Type.MESSAGE, insideRepeated);
        Descriptor msgType = fd.getMessageType();
        @Nullable FieldDescriptor secFd = msgType.findFieldByName("seconds");
        @Nullable FieldDescriptor picoFd = msgType.findFieldByName("picoseconds");
        if (secFd == null
            || picoFd == null
            || secFd.getNumber() != 1
            || picoFd.getNumber() != 2
            || secFd.getType() != FieldDescriptor.Type.INT64
            || picoFd.getType() != FieldDescriptor.Type.INT64) {
          throw new IllegalArgumentException(
              "Proto field " + fd.getName() + " is not a valid TimestampPicos message");
        }
        return (v, writer) -> {
          com.google.common.base.Preconditions.checkArgument(
              v instanceof Long, "Expecting a value as Long type (timestamp-nanos).");
          long nanos = (Long) v;
          long seconds = nanos / NANOS_PER_SECOND;
          long nanoAdj = nanos % NANOS_PER_SECOND;
          if (nanos < 0 && nanoAdj != 0) {
            seconds -= 1;
            nanoAdj += NANOS_PER_SECOND;
          }
          writer.writeTimestampPicos(wireTag, seconds, nanoAdj * PICOS_PER_NANO);
        };
      }
      LogicalType lt = LogicalTypes.fromSchema(schema);
      if (lt != null) {
        switch (lt.getName()) {
          case "date":
            requireProtoType(fd, FieldDescriptor.Type.INT32, insideRepeated);
            return (v, writer) ->
                writer.writeInt32(wireTag, AvroGenericRecordToStorageApiProto.convertDate(v));
          case "time-micros":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, writer) ->
                writer.writeInt64(wireTag, AvroGenericRecordToStorageApiProto.convertTime(v, true));
          case "time-millis":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, writer) ->
                writer.writeInt64(
                    wireTag, AvroGenericRecordToStorageApiProto.convertTime(v, false));
          case "decimal":
            requireProtoType(fd, FieldDescriptor.Type.BYTES, insideRepeated);
            return (v, writer) ->
                writer.writeByteString(
                    wireTag, AvroGenericRecordToStorageApiProto.convertDecimal(lt, v));
          case "timestamp-micros":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, writer) -> {
              if (v instanceof Long) {
                writer.writeInt64(wireTag, (Long) v);
              } else {
                writer.writeInt64(
                    wireTag, AvroGenericRecordToStorageApiProto.convertTimestamp(v, true));
              }
            };
          case "timestamp-millis":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, writer) -> {
              if (v instanceof Long) {
                writer.writeInt64(wireTag, ((Long) v) * 1_000L);
              } else {
                writer.writeInt64(
                    wireTag, AvroGenericRecordToStorageApiProto.convertTimestamp(v, false));
              }
            };
          case "local-timestamp-micros":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, writer) ->
                writer.writeInt64(
                    wireTag, AvroGenericRecordToStorageApiProto.convertDateTime(v, true));
          case "local-timestamp-millis":
            requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
            return (v, writer) ->
                writer.writeInt64(
                    wireTag, AvroGenericRecordToStorageApiProto.convertDateTime(v, false));
          case "uuid":
            requireProtoType(fd, FieldDescriptor.Type.STRING, insideRepeated);
            return (v, writer) ->
                writer.writeString(wireTag, AvroGenericRecordToStorageApiProto.convertUUID(v));
          default:
            throw new IllegalArgumentException("Unsupported logical type " + lt.getName());
        }
      }

      switch (schema.getType()) {
        case LONG:
          requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
          return (v, writer) -> writer.writeInt64(wireTag, (Long) v);
        case INT:
          requireProtoType(fd, FieldDescriptor.Type.INT64, insideRepeated);
          return (v, writer) -> writer.writeInt64(wireTag, (long) (Integer) v);
        case DOUBLE:
          requireProtoType(fd, FieldDescriptor.Type.DOUBLE, insideRepeated);
          return (v, writer) -> writer.writeDouble(wireTag, (Double) v);
        case FLOAT:
          requireProtoType(fd, FieldDescriptor.Type.DOUBLE, insideRepeated);
          return (v, writer) ->
              writer.writeDouble(wireTag, Double.parseDouble(Float.toString((Float) v)));
        case BOOLEAN:
          requireProtoType(fd, FieldDescriptor.Type.BOOL, insideRepeated);
          return (v, writer) -> writer.writeBool(wireTag, (Boolean) v);
        case STRING:
          requireProtoType(fd, FieldDescriptor.Type.STRING, insideRepeated);
          // For pure-ASCII Avro Utf8, writing raw bytes directly avoids UTF-8 -> String -> UTF-8
          // round-trip allocations. Non-ASCII Utf8 falls back to toString() so malformed byte
          // sequences are sanitized identically to AvroGenericRecordToStorageApiProto.
          return (v, writer) -> {
            if (v instanceof Utf8) {
              Utf8 utf8 = (Utf8) v;
              byte[] bytes = utf8.getBytes();
              int len = utf8.getByteLength();
              if (isPureAscii(bytes, len)) {
                writer.writeByteArray(wireTag, bytes, 0, len);
              } else {
                writer.writeString(wireTag, utf8.toString());
              }
            } else {
              writer.writeString(wireTag, v.toString());
            }
          };
        case ENUM:
          requireProtoType(fd, FieldDescriptor.Type.STRING, insideRepeated);
          return (v, writer) -> writer.writeString(wireTag, v.toString());
        case FIXED:
          requireProtoType(fd, FieldDescriptor.Type.BYTES, insideRepeated);
          return (v, writer) -> writer.writeByteArray(wireTag, ((GenericData.Fixed) v).bytes());
        case BYTES:
          requireProtoType(fd, FieldDescriptor.Type.BYTES, insideRepeated);
          return (v, writer) -> {
            if (v instanceof ByteBuffer) {
              writer.writeByteBuffer(wireTag, (ByteBuffer) v);
            } else if (v instanceof byte[]) {
              writer.writeByteArray(wireTag, (byte[]) v);
            } else {
              writer.writeByteString(wireTag, AvroGenericRecordToStorageApiProto.convertBytes(v));
            }
          };
        default:
          throw new RuntimeException("Unexpected avro type " + schema);
      }
    }
  }
}
