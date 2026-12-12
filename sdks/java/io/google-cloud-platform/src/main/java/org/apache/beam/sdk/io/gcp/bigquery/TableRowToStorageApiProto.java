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

import static java.util.stream.Collectors.toList;
import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TIMESTAMP_FORMATTER;

import com.google.api.client.util.ArrayMap;
import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.bigquery.storage.v1.AnnotationsProto;
import com.google.cloud.bigquery.storage.v1.BigDecimalByteStringEncoder;
import com.google.cloud.bigquery.storage.v1.BigQuerySchemaUtil;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Functions;
import com.google.common.base.Predicates;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.hash.HashCode;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.common.io.BaseEncoding;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.RandomAccess;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TimestampPicos;
import org.apache.beam.sdk.util.Preconditions;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Days;

/**
 * Utility methods for converting JSON {@link TableRow} objects to dynamic protocol message, for use
 * with the Storage write API.
 */
public class TableRowToStorageApiProto {

  /**
   * This class collects errors encountered while attempting to convert a json message into its
   * matching protocol-buffer message.
   */
  public static class ErrorCollector {
    private final List<SchemaConversionException> exceptions = Lists.newArrayList();
    private final Predicate<SchemaConversionException> shouldCollect;

    public static final ErrorCollector DONT_COLLECT = new ErrorCollector(Predicates.alwaysFalse());

    public ErrorCollector(Predicate<SchemaConversionException> shouldCollect) {
      this.shouldCollect = shouldCollect;
    }

    void collect(SchemaConversionException exception) throws SchemaConversionException {
      if (shouldCollect.test(exception)) {
        exceptions.add(exception);
      } else {
        throw exception;
      }
    }

    public void mergeInto(ErrorCollector other) throws SchemaConversionException {
      for (SchemaConversionException e : other.exceptions) {
        collect(e);
      }
    }

    List<SchemaConversionException> getExceptions() {
      return exceptions;
    }

    void clear() {
      exceptions.clear();
    }

    boolean isEmpty() {
      return exceptions.isEmpty();
    }
  }

  abstract static class SchemaConversionException extends Exception {
    SchemaConversionException(String msg) {
      super(msg);
    }

    SchemaConversionException(String msg, Exception e) {
      super(msg, e);
    }
  }

  public static class SchemaTooNarrowException extends SchemaConversionException {
    private final String missingField;
    private final boolean isRepeated;
    private final boolean isStruct;

    SchemaTooNarrowException(
        String missingField, String msg, boolean isRepeated, boolean isStruct) {
      super(msg);
      this.missingField = missingField;
      this.isRepeated = isRepeated;
      this.isStruct = isStruct;
    }

    SchemaTooNarrowException(
        String missingField, String msg, Exception e, boolean isRepeated, boolean isStruct) {
      super(msg, e);
      this.missingField = missingField;
      this.isRepeated = isRepeated;
      this.isStruct = isStruct;
    }

    public String getMissingField() {
      return missingField;
    }

    public boolean isRepeated() {
      return isRepeated;
    }

    public boolean isStruct() {
      return isStruct;
    }
  }

  public static class SchemaDoesntMatchException extends SchemaConversionException {
    SchemaDoesntMatchException(String msg) {
      super(msg);
    }

    SchemaDoesntMatchException(String msg, Exception e) {
      super(msg + ". Exception: " + e, e);
    }
  }

  public static class SchemaMissingRequiredFieldException extends SchemaConversionException {
    private final Set<String> missingFields;

    SchemaMissingRequiredFieldException(Set<String> missingFields) {
      super("Missing required fields: " + missingFields);
      this.missingFields = missingFields;
    }

    SchemaMissingRequiredFieldException(Set<String> missingFields, Exception e) {
      super("Missing required fields: " + missingFields + ". Exception: " + e, e);
      this.missingFields = missingFields;
    }

    public Set<String> getMissingFields() {
      return missingFields;
    }
  }

  public static class SingleValueConversionException extends SchemaConversionException {
    SingleValueConversionException(
        Object sourceValue, TableFieldSchema.Type type, String fullName, Exception e) {
      super(
          "Column: "
              + getPrettyFieldName(fullName)
              + " ("
              + type
              + "). "
              + "Value: "
              + sourceValue
              + " ("
              + sourceValue.getClass().getName()
              + "). Reason: "
              + e);
    }

    private static String getPrettyFieldName(String fullName) {
      String rootPrefix = "root.";
      return fullName.startsWith(rootPrefix) ? fullName.substring(rootPrefix.length()) : fullName;
    }
  }

  ///////////////////////////////////
  // Conversion between TableSchema the json class and TableSchema the proto class.

  private static final Map<Mode, TableFieldSchema.Mode> MODE_MAP_JSON_PROTO =
      ImmutableMap.of(
          Mode.NULLABLE, TableFieldSchema.Mode.NULLABLE,
          Mode.REQUIRED, TableFieldSchema.Mode.REQUIRED,
          Mode.REPEATED, TableFieldSchema.Mode.REPEATED);
  private static final Map<TableFieldSchema.Mode, String> MODE_MAP_PROTO_JSON =
      ImmutableMap.of(
          TableFieldSchema.Mode.NULLABLE, "NULLABLE",
          TableFieldSchema.Mode.REQUIRED, "REQUIRED",
          TableFieldSchema.Mode.REPEATED, "REPEATED");

  private static final Map<String, TableFieldSchema.Type> TYPE_MAP_JSON_PROTO =
      ImmutableMap.<String, TableFieldSchema.Type>builder()
          .put("STRUCT", TableFieldSchema.Type.STRUCT)
          .put("RECORD", TableFieldSchema.Type.STRUCT)
          .put("INT64", TableFieldSchema.Type.INT64)
          .put("INTEGER", TableFieldSchema.Type.INT64)
          .put("FLOAT64", TableFieldSchema.Type.DOUBLE)
          .put("FLOAT", TableFieldSchema.Type.DOUBLE)
          .put("STRING", TableFieldSchema.Type.STRING)
          .put("BOOL", TableFieldSchema.Type.BOOL)
          .put("BOOLEAN", TableFieldSchema.Type.BOOL)
          .put("BYTES", TableFieldSchema.Type.BYTES)
          .put("NUMERIC", TableFieldSchema.Type.NUMERIC)
          .put("BIGNUMERIC", TableFieldSchema.Type.BIGNUMERIC)
          .put("GEOGRAPHY", TableFieldSchema.Type.GEOGRAPHY)
          .put("DATE", TableFieldSchema.Type.DATE)
          .put("TIME", TableFieldSchema.Type.TIME)
          .put("DATETIME", TableFieldSchema.Type.DATETIME)
          .put("TIMESTAMP", TableFieldSchema.Type.TIMESTAMP)
          .put("JSON", TableFieldSchema.Type.JSON)
          .build();
  private static final Map<TableFieldSchema.Type, String> TYPE_MAP_PROTO_JSON =
      ImmutableMap.<TableFieldSchema.Type, String>builder()
          .put(TableFieldSchema.Type.STRUCT, "STRUCT")
          .put(TableFieldSchema.Type.INT64, "INT64")
          .put(TableFieldSchema.Type.DOUBLE, "FLOAT64")
          .put(TableFieldSchema.Type.STRING, "STRING")
          .put(TableFieldSchema.Type.BOOL, "BOOL")
          .put(TableFieldSchema.Type.BYTES, "BYTES")
          .put(TableFieldSchema.Type.NUMERIC, "NUMERIC")
          .put(TableFieldSchema.Type.BIGNUMERIC, "BIGNUMERIC")
          .put(TableFieldSchema.Type.GEOGRAPHY, "GEOGRAPHY")
          .put(TableFieldSchema.Type.DATE, "DATE")
          .put(TableFieldSchema.Type.TIME, "TIME")
          .put(TableFieldSchema.Type.DATETIME, "DATETIME")
          .put(TableFieldSchema.Type.TIMESTAMP, "TIMESTAMP")
          .put(TableFieldSchema.Type.JSON, "JSON")
          .build();

  static final DescriptorProto TIMESTAMP_PICOS_DESCRIPTOR_PROTO =
      DescriptorProto.newBuilder()
          .setName("TimestampPicos")
          .addField(
              DescriptorProtos.FieldDescriptorProto.newBuilder()
                  .setName("seconds")
                  .setNumber(1)
                  .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                  .build())
          .addField(
              DescriptorProtos.FieldDescriptorProto.newBuilder()
                  .setName("picoseconds")
                  .setNumber(2)
                  .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
                  .build())
          .build();

  @FunctionalInterface
  public interface ThrowingBiFunction<FirstInputT, SecondInputT, OutputT> {
    OutputT apply(FirstInputT t, SecondInputT u) throws SchemaConversionException;
  }

  @FunctionalInterface
  public interface ThrowingBiConsumer<FirstInputT, SecondInputT> {
    void accept(FirstInputT t, SecondInputT u) throws SchemaConversionException;
  }

  static final DecimalFormat DECIMAL_FORMAT =
      new DecimalFormat("0.0###############", DecimalFormatSymbols.getInstance(Locale.ROOT));

  private static final long PICOSECOND_PRECISION = 12L;
  static final org.joda.time.LocalDate JODA_EPOCH_DATE = new org.joda.time.LocalDate(1970, 1, 1);

  static byte[] decodeBase64Bytes(String value) {
    return Base64.getDecoder().decode(value);
  }

  static long parseTimestampMicrosString(String value) {
    return FastTemporalParsers.parseTimestampMicros(value);
  }

  static int parseDateEpochDayString(String value) {
    return FastTemporalParsers.parseDateEpochDay(value);
  }

  static long parseDatetimeMicrosString(String value) {
    return FastTemporalParsers.parseDatetimeMicros(value);
  }

  static long parseTimeMicrosString(String value) {
    return FastTemporalParsers.parseTimeMicros(value);
  }

  static @Nullable ByteString encodeNumeric(Object value) {
    if (value instanceof String) {
      return BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal((String) value));
    } else if (value instanceof BigDecimal) {
      return BigDecimalByteStringEncoder.encodeToNumericByteString((BigDecimal) value);
    } else if (value instanceof Double || value instanceof Float) {
      return BigDecimalByteStringEncoder.encodeToNumericByteString(
          BigDecimal.valueOf(((Number) value).doubleValue()));
    } else if (value instanceof Short || value instanceof Integer || value instanceof Long) {
      return BigDecimalByteStringEncoder.encodeToNumericByteString(
          BigDecimal.valueOf(((Number) value).longValue()));
    }
    return null;
  }

  static @Nullable ByteString encodeBigNumeric(Object value) {
    if (value instanceof String) {
      return BigDecimalByteStringEncoder.encodeToBigNumericByteString(
          new BigDecimal((String) value));
    } else if (value instanceof BigDecimal) {
      return BigDecimalByteStringEncoder.encodeToBigNumericByteString((BigDecimal) value);
    } else if (value instanceof Double || value instanceof Float) {
      return BigDecimalByteStringEncoder.encodeToBigNumericByteString(
          BigDecimal.valueOf(((Number) value).doubleValue()));
    } else if (value instanceof Short || value instanceof Integer || value instanceof Long) {
      return BigDecimalByteStringEncoder.encodeToBigNumericByteString(
          BigDecimal.valueOf(((Number) value).longValue()));
    }
    return null;
  }

  // Map of functions to convert json values into the value expected in the Vortex proto object.
  static final Map<TableFieldSchema.Type, ThrowingBiFunction<String, Object, @Nullable Object>>
      TYPE_MAP_PROTO_CONVERTERS =
          ImmutableMap
              .<TableFieldSchema.Type, ThrowingBiFunction<String, Object, @Nullable Object>>
                  builder()
              .put(
                  TableFieldSchema.Type.INT64,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      try {
                        return Long.valueOf((String) value);
                      } catch (NumberFormatException e) {
                        throw new SingleValueConversionException(
                            value, TableFieldSchema.Type.INT64, fullName, e);
                      }
                    } else if (value instanceof Integer || value instanceof Long) {
                      return ((Number) value).longValue();
                    } else if (value instanceof BigDecimal) {
                      try {
                        return ((BigDecimal) value).longValueExact();
                      } catch (ArithmeticException e) {
                        throw new SingleValueConversionException(
                            value, TableFieldSchema.Type.INT64, fullName, e);
                      }
                    } else if (value instanceof BigInteger) {
                      try {
                        return ((BigInteger) value).longValueExact();
                      } catch (ArithmeticException e) {
                        throw new SingleValueConversionException(
                            value, TableFieldSchema.Type.INT64, fullName, e);
                      }
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.DOUBLE,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return Double.valueOf((String) value);
                    } else if (value instanceof Number) {
                      return ((Number) value).doubleValue();
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.BOOL,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return Boolean.valueOf((String) value);
                    } else if (value instanceof Boolean) {
                      return value;
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.BYTES,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return ByteString.copyFrom(decodeBase64Bytes((String) value));
                    } else if (value instanceof byte[]) {
                      return ByteString.copyFrom((byte[]) value);
                    } else if (value instanceof ByteString) {
                      return value;
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.TIMESTAMP,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return parseTimestampMicrosString((String) value);
                    } else if (value instanceof Instant) {
                      return toEpochMicros((Instant) value);
                    } else if (value instanceof org.joda.time.Instant) {
                      // joda instant precision is millisecond
                      return ((org.joda.time.Instant) value).getMillis() * 1000L;
                    } else if (value instanceof Integer || value instanceof Long) {
                      return ((Number) value).longValue();
                    } else if (value instanceof Double || value instanceof Float) {
                      // assume value represents number of seconds since epoch
                      return BigDecimal.valueOf(((Number) value).doubleValue())
                          .scaleByPowerOfTen(6)
                          .setScale(0, RoundingMode.HALF_UP)
                          .longValue();
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.DATE,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return parseDateEpochDayString((String) value);
                    } else if (value instanceof LocalDate) {
                      return ((Long) ((LocalDate) value).toEpochDay()).intValue();
                    } else if (value instanceof org.joda.time.LocalDate) {
                      return Days.daysBetween(JODA_EPOCH_DATE, (org.joda.time.LocalDate) value)
                          .getDays();
                    } else if (value instanceof Integer || value instanceof Long) {
                      return ((Number) value).intValue();
                    }
                    return null;
                  })
              .put(TableFieldSchema.Type.NUMERIC, (fullName, value) -> encodeNumeric(value))
              .put(TableFieldSchema.Type.BIGNUMERIC, (fullName, value) -> encodeBigNumeric(value))
              .put(
                  TableFieldSchema.Type.DATETIME,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return parseDatetimeMicrosString((String) value);
                    } else if (value instanceof Number) {
                      return ((Number) value).longValue();
                    } else if (value instanceof LocalDateTime) {
                      return CivilTimeEncoder.encodePacked64DatetimeMicros((LocalDateTime) value);
                    } else if (value instanceof org.joda.time.LocalDateTime) {
                      return CivilTimeEncoder.encodePacked64DatetimeMicros(
                          (org.joda.time.LocalDateTime) value);
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.TIME,
                  (fullName, value) -> {
                    if (value instanceof String) {
                      return parseTimeMicrosString((String) value);
                    } else if (value instanceof Number) {
                      return ((Number) value).longValue();
                    } else if (value instanceof LocalTime) {
                      return CivilTimeEncoder.encodePacked64TimeMicros((LocalTime) value);
                    } else if (value instanceof org.joda.time.LocalTime) {
                      return CivilTimeEncoder.encodePacked64TimeMicros(
                          (org.joda.time.LocalTime) value);
                    }
                    return null;
                  })
              .put(
                  TableFieldSchema.Type.STRING,
                  (fullName, value) -> Preconditions.checkArgumentNotNull(value).toString())
              .put(
                  TableFieldSchema.Type.JSON,
                  (fullName, value) -> Preconditions.checkArgumentNotNull(value).toString())
              .put(
                  TableFieldSchema.Type.GEOGRAPHY,
                  (fullName, value) -> Preconditions.checkArgumentNotNull(value).toString())
              .build();

  static final HashFunction SCHEMA_HASH_FUNCTION = Hashing.goodFastHash(32);

  public static byte[] tableSchemaHash(TableSchema tableSchema) {
    return tableSchemaHash("", tableSchema.getFieldsList()).asBytes();
  }

  private static HashCode tableSchemaHash(String prefix, List<TableFieldSchema> fields) {
    List<HashCode> hashCodes = Lists.newArrayList();
    for (TableFieldSchema tableFieldSchema : fields) {
      String name =
          prefix.isEmpty()
              ? tableFieldSchema.getName()
              : String.join(".", prefix, tableFieldSchema.getName());
      hashCodes.add(SCHEMA_HASH_FUNCTION.hashString(name.toLowerCase(), StandardCharsets.UTF_8));
      hashCodes.add(SCHEMA_HASH_FUNCTION.hashInt(tableFieldSchema.getType().getNumber()));
      hashCodes.add(SCHEMA_HASH_FUNCTION.hashInt(tableFieldSchema.getMode().getNumber()));

      if (tableFieldSchema.getType().equals(TableFieldSchema.Type.STRUCT)) {
        hashCodes.add(tableSchemaHash(name, tableFieldSchema.getFieldsList()));
      }
    }
    if (hashCodes.isEmpty()) {
      return SCHEMA_HASH_FUNCTION.hashInt(0);
    }
    return Hashing.combineOrdered(hashCodes);
  }

  public static TableFieldSchema.Mode modeToProtoMode(
      @Nullable String defaultValueExpression, String mode) {
    TableFieldSchema.Mode resultMode =
        Optional.ofNullable(mode)
            .map(Mode::valueOf)
            .map(MODE_MAP_JSON_PROTO::get)
            .orElse(TableFieldSchema.Mode.NULLABLE);
    if (defaultValueExpression == null) {
      return resultMode;
    } else {
      // If there is a default value expression, treat this field as if it were nullable or
      // repeated.
      return resultMode.equals(TableFieldSchema.Mode.REPEATED)
          ? resultMode
          : TableFieldSchema.Mode.NULLABLE;
    }
  }

  public static String protoModeToJsonMode(TableFieldSchema.Mode protoMode) {
    String jsonMode = MODE_MAP_PROTO_JSON.get(protoMode);
    if (jsonMode == null) {
      throw new RuntimeException("Unknown mode " + protoMode);
    }
    return jsonMode;
  }

  public static String protoTypeToJsonType(TableFieldSchema.Type protoType) {
    String type = TYPE_MAP_PROTO_JSON.get(protoType);
    if (type == null) {
      throw new RuntimeException("Unknown type " + protoType);
    }
    return type;
  }

  public static TableFieldSchema.Type typeToProtoType(String type) {
    TableFieldSchema.Type protoType = TYPE_MAP_JSON_PROTO.get(type);
    if (protoType == null) {
      throw new RuntimeException("Unknown type " + type);
    }
    return protoType;
  }

  public static com.google.api.services.bigquery.model.TableSchema protoSchemaToTableSchema(
      TableSchema protoTableSchema) {
    com.google.api.services.bigquery.model.TableSchema tableSchema =
        new com.google.api.services.bigquery.model.TableSchema();
    List<com.google.api.services.bigquery.model.TableFieldSchema> tableFields =
        Lists.newArrayListWithExpectedSize(protoTableSchema.getFieldsCount());
    for (TableFieldSchema protoTableField : protoTableSchema.getFieldsList()) {
      tableFields.add(protoTableFieldToTableField(protoTableField));
    }
    return tableSchema.setFields(tableFields);
  }

  public static com.google.api.services.bigquery.model.TableFieldSchema protoTableFieldToTableField(
      TableFieldSchema protoTableField) {
    com.google.api.services.bigquery.model.TableFieldSchema tableField =
        new com.google.api.services.bigquery.model.TableFieldSchema();
    tableField = tableField.setName(protoTableField.getName());
    if (!Strings.isNullOrEmpty(tableField.getDescription())) {
      tableField = tableField.setDescription(protoTableField.getDescription());
    }
    if (protoTableField.getMaxLength() != 0) {
      tableField = tableField.setMaxLength(protoTableField.getMaxLength());
    }
    if (protoTableField.getMode() != TableFieldSchema.Mode.MODE_UNSPECIFIED) {
      tableField = tableField.setMode(protoModeToJsonMode(protoTableField.getMode()));
    }
    if (protoTableField.getPrecision() != 0) {
      tableField = tableField.setPrecision(protoTableField.getPrecision());
    }
    if (protoTableField.getScale() != 0) {
      tableField = tableField.setScale(protoTableField.getScale());
    }
    tableField = tableField.setType(protoTypeToJsonType(protoTableField.getType()));
    if (protoTableField.getType().equals(TableFieldSchema.Type.STRUCT)) {
      List<com.google.api.services.bigquery.model.TableFieldSchema> subFields =
          Lists.newArrayListWithExpectedSize(protoTableField.getFieldsCount());
      for (TableFieldSchema subField : protoTableField.getFieldsList()) {
        subFields.add(protoTableFieldToTableField(subField));
      }
      tableField = tableField.setFields(subFields);
    }
    return tableField;
  }

  public static TableSchema schemaToProtoTableSchema(
      com.google.api.services.bigquery.model.TableSchema tableSchema) {
    TableSchema.Builder builder = TableSchema.newBuilder();
    if (tableSchema.getFields() != null) {
      for (com.google.api.services.bigquery.model.TableFieldSchema field :
          tableSchema.getFields()) {
        builder.addFields(tableFieldToProtoTableField(field));
      }
    }
    return builder.build();
  }

  public static TableFieldSchema tableFieldToProtoTableField(
      com.google.api.services.bigquery.model.TableFieldSchema field) {
    TableFieldSchema.Builder builder = TableFieldSchema.newBuilder();
    builder.setName(field.getName().toLowerCase());
    if (field.getDescription() != null) {
      builder.setDescription(field.getDescription());
    }
    if (field.getMaxLength() != null) {
      builder.setMaxLength(field.getMaxLength());
    }
    builder.setMode(modeToProtoMode(field.getDefaultValueExpression(), field.getMode()));
    if (field.getPrecision() != null) {
      builder.setPrecision(field.getPrecision());
    }
    if (field.getScale() != null) {
      builder.setScale(field.getScale());
    }
    if (field.getTimestampPrecision() != null) {
      builder.getTimestampPrecisionBuilder().setValue(field.getTimestampPrecision());
    }
    builder.setType(typeToProtoType(field.getType()));
    if (builder.getType().equals(TableFieldSchema.Type.STRUCT)) {
      for (com.google.api.services.bigquery.model.TableFieldSchema subField : field.getFields()) {
        builder.addFields(tableFieldToProtoTableField(subField));
      }
    }
    return builder.build();
  }

  static boolean needsLowerCase(String s) {
    for (int i = 0, n = s.length(); i < n; i++) {
      char c = s.charAt(i);
      if ((c >= 'A' && c <= 'Z') || c >= 0x80) {
        return true;
      }
    }
    return false;
  }

  static String toLowerCaseIfNeeded(String s) {
    return needsLowerCase(s) ? s.toLowerCase(Locale.ROOT) : s;
  }

  public static class SchemaInformation {
    private final TableFieldSchema tableFieldSchema;
    private final List<SchemaInformation> subFields;
    private final Map<String, SchemaInformation> subFieldsByName;
    private final Iterable<SchemaInformation> parentSchemas;
    final String fullName;
    final String lowerName;
    final String protoFieldName;
    final int fieldIndex;
    final int requiredBitIndex;
    final List<SchemaInformation> requiredSubFields;
    final long allRequiredMask;
    final @Nullable ThrowingBiFunction<String, Object, @Nullable Object> primitiveConverter;

    private SchemaInformation(
        TableFieldSchema tableFieldSchema,
        Iterable<SchemaInformation> parentSchemas,
        @Nullable String parentFullName,
        int fieldIndex,
        int requiredBitIndex) {
      this.tableFieldSchema = tableFieldSchema;
      this.parentSchemas = parentSchemas;
      this.fieldIndex = fieldIndex;
      this.requiredBitIndex = requiredBitIndex;
      String name = tableFieldSchema.getName();
      this.lowerName = toLowerCaseIfNeeded(name);
      this.protoFieldName =
          BigQuerySchemaUtil.isProtoCompatible(this.lowerName)
              ? this.lowerName
              : BigQuerySchemaUtil.generatePlaceholderFieldName(this.lowerName);
      if (parentFullName == null) {
        // Root sentinel node with artificial name "root".
        this.fullName = "";
      } else if (parentFullName.isEmpty()) {
        this.fullName = name;
      } else {
        this.fullName = parentFullName + "." + name;
      }
      this.primitiveConverter = TYPE_MAP_PROTO_CONVERTERS.get(tableFieldSchema.getType());

      List<TableFieldSchema> fieldsList = tableFieldSchema.getFieldsList();
      int count = fieldsList.size();
      this.subFields = Lists.newArrayListWithCapacity(count);
      this.subFieldsByName = Maps.newHashMapWithExpectedSize(count);
      List<SchemaInformation> reqFields = null;
      int reqIdx = 0;
      Iterable<SchemaInformation> childParents =
          Iterables.concat(this.parentSchemas, ImmutableList.of(this));
      for (int i = 0; i < count; i++) {
        TableFieldSchema field = fieldsList.get(i);
        boolean isReq =
            field.getMode() != TableFieldSchema.Mode.NULLABLE
                && field.getMode() != TableFieldSchema.Mode.REPEATED;
        int fieldReqIdx = isReq ? reqIdx++ : -1;
        SchemaInformation schemaInformation =
            new SchemaInformation(field, childParents, this.fullName, i, fieldReqIdx);
        subFields.add(schemaInformation);
        subFieldsByName.put(schemaInformation.lowerName, schemaInformation);
        if (!field.getName().equals(schemaInformation.lowerName)) {
          subFieldsByName.put(field.getName(), schemaInformation);
        }
        if (isReq) {
          if (reqFields == null) {
            reqFields = Lists.newArrayList();
          }
          reqFields.add(schemaInformation);
        }
      }
      this.requiredSubFields = reqFields == null ? Collections.emptyList() : reqFields;
      this.allRequiredMask =
          (reqIdx == 0 || reqIdx > 64) ? 0L : (reqIdx == 64 ? -1L : (1L << reqIdx) - 1L);
    }

    // Returns a SchemaInformation that descends from this one. Does not modify the current
    // SchemaInformation -
    // the new SchemaInformation is traversable upwards only.
    public SchemaInformation createDescendent(TableFieldSchema tableFieldSchema) {
      return new SchemaInformation(
          tableFieldSchema,
          Iterables.concat(this.parentSchemas, ImmutableList.of(this)),
          this.fullName,
          -1,
          -1);
    }

    public String getFullName() {
      return fullName;
    }

    public String getName() {
      return tableFieldSchema.getName();
    }

    public TableFieldSchema.Type getType() {
      return tableFieldSchema.getType();
    }

    public boolean isNullable() {
      return tableFieldSchema.getMode().equals(TableFieldSchema.Mode.NULLABLE);
    }

    public boolean isRepeated() {
      return tableFieldSchema.getMode().equals(TableFieldSchema.Mode.REPEATED);
    }

    public long getTimestampPrecision() {
      return tableFieldSchema.getTimestampPrecision().getValue();
    }

    @Nullable SchemaInformation getSchemaForFieldOrNull(String name) {
      SchemaInformation schemaInformation = subFieldsByName.get(name);
      if (schemaInformation != null) {
        return schemaInformation;
      }
      if (!needsLowerCase(name)) {
        return null;
      }
      return subFieldsByName.get(name.toLowerCase(Locale.ROOT));
    }

    public SchemaInformation getSchemaForField(String name) {
      SchemaInformation schemaInformation = getSchemaForFieldOrNull(name);
      if (schemaInformation == null) {
        throw new RuntimeException("Schema field not found: " + name.toLowerCase());
      }
      return schemaInformation;
    }

    public SchemaInformation getSchemaForField(int i) {
      SchemaInformation schemaInformation = subFields.get(i);
      if (schemaInformation == null) {
        throw new RuntimeException("Schema field not found: " + i);
      }
      return schemaInformation;
    }

    List<SchemaInformation> getSubFields() {
      return subFields;
    }

    public static SchemaInformation fromTableSchema(TableSchema tableSchema) {
      TableFieldSchema root =
          TableFieldSchema.newBuilder()
              .addAllFields(tableSchema.getFieldsList())
              .setName("root")
              .build();
      return new SchemaInformation(root, Collections.emptyList(), null, -1, -1);
    }

    static SchemaInformation fromTableSchema(
        com.google.api.services.bigquery.model.TableSchema jsonTableSchema) {
      return SchemaInformation.fromTableSchema(schemaToProtoTableSchema(jsonTableSchema));
    }
  }

  static final Map<TableFieldSchema.Type, FieldDescriptorProto.Type> PRIMITIVE_TYPES_BQ_TO_PROTO =
      ImmutableMap.<TableFieldSchema.Type, FieldDescriptorProto.Type>builder()
          .put(TableFieldSchema.Type.INT64, FieldDescriptorProto.Type.TYPE_INT64)
          .put(TableFieldSchema.Type.DOUBLE, FieldDescriptorProto.Type.TYPE_DOUBLE)
          .put(TableFieldSchema.Type.STRING, FieldDescriptorProto.Type.TYPE_STRING)
          .put(TableFieldSchema.Type.BOOL, FieldDescriptorProto.Type.TYPE_BOOL)
          .put(TableFieldSchema.Type.BYTES, FieldDescriptorProto.Type.TYPE_BYTES)
          .put(TableFieldSchema.Type.NUMERIC, FieldDescriptorProto.Type.TYPE_BYTES)
          .put(TableFieldSchema.Type.BIGNUMERIC, FieldDescriptorProto.Type.TYPE_BYTES)
          .put(
              TableFieldSchema.Type.GEOGRAPHY,
              FieldDescriptorProto.Type.TYPE_STRING) // Pass through the JSON encoding.
          .put(TableFieldSchema.Type.DATE, FieldDescriptorProto.Type.TYPE_INT32)
          .put(TableFieldSchema.Type.TIME, FieldDescriptorProto.Type.TYPE_INT64)
          .put(TableFieldSchema.Type.DATETIME, FieldDescriptorProto.Type.TYPE_INT64)
          .put(TableFieldSchema.Type.JSON, FieldDescriptorProto.Type.TYPE_STRING)
          .build();

  static final Map<Descriptors.FieldDescriptor.Type, TableFieldSchema.Type>
      PRIMITIVE_TYPES_PROTO_TO_BQ =
          ImmutableMap.<Descriptors.FieldDescriptor.Type, TableFieldSchema.Type>builder()
              .put(Descriptors.FieldDescriptor.Type.INT32, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.FIXED32, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.UINT32, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.SFIXED32, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.SINT32, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.INT64, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.FIXED64, TableFieldSchema.Type.NUMERIC)
              .put(FieldDescriptor.Type.UINT64, TableFieldSchema.Type.NUMERIC)
              .put(FieldDescriptor.Type.SFIXED64, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.SINT64, TableFieldSchema.Type.INT64)
              .put(FieldDescriptor.Type.DOUBLE, TableFieldSchema.Type.DOUBLE)
              .put(FieldDescriptor.Type.FLOAT, TableFieldSchema.Type.DOUBLE)
              .put(FieldDescriptor.Type.STRING, TableFieldSchema.Type.STRING)
              .put(FieldDescriptor.Type.BOOL, TableFieldSchema.Type.BOOL)
              .put(FieldDescriptor.Type.BYTES, TableFieldSchema.Type.BYTES)
              .build();

  public static Descriptor getDescriptorFromTableSchema(
      com.google.api.services.bigquery.model.TableSchema jsonSchema,
      boolean respectRequired,
      boolean includeCdcColumns)
      throws DescriptorValidationException {
    return getDescriptorFromTableSchema(
        schemaToProtoTableSchema(jsonSchema), respectRequired, includeCdcColumns);
  }

  /**
   * Given a BigQuery TableSchema, returns a protocol-buffer Descriptor that can be used to write
   * data using the BigQuery Storage API.
   */
  public static Descriptor getDescriptorFromTableSchema(
      TableSchema tableSchema, boolean respectRequired, boolean includeCdcColumns)
      throws DescriptorValidationException {
    return wrapDescriptorProto(
        descriptorSchemaFromTableSchema(tableSchema, respectRequired, includeCdcColumns));
  }

  public static Descriptor wrapDescriptorProto(DescriptorProto descriptorProto)
      throws DescriptorValidationException {
    FileDescriptorProto fileDescriptorProto =
        FileDescriptorProto.newBuilder().addMessageType(descriptorProto).build();
    FileDescriptor fileDescriptor =
        FileDescriptor.buildFrom(fileDescriptorProto, new FileDescriptor[0]);

    return Iterables.getOnlyElement(fileDescriptor.getMessageTypes());
  }

  private static final List<String> TABLE_ROW_MODEL_FIELDS =
      ImmutableList.copyOf(new TableRow().getClassInfo().getNames());
  static final boolean TABLE_ROW_HAS_ONLY_F =
      TABLE_ROW_MODEL_FIELDS.size() == 1 && TABLE_ROW_MODEL_FIELDS.contains("f");

  static Map<String, Object> unknownFieldMap(TableRow row, String key) {
    // Model fields need GenericData's reflective access and its setter/removal semantics.
    return TABLE_ROW_MODEL_FIELDS.contains(key) ? row : row.getUnknownKeys();
  }

  @SuppressWarnings("nullness")
  static void setUnknownField(TableRow row, String key, @Nullable Object value) {
    if (TABLE_ROW_MODEL_FIELDS.contains(key)) {
      row.set(key, value);
    } else {
      row.getUnknownKeys().put(key, value);
    }
  }

  static boolean isUnknownMapEmpty(Map<?, ?> map) {
    if (TABLE_ROW_HAS_ONLY_F && map instanceof TableRow) {
      TableRow row = (TableRow) map;
      // A non-null model field counts as an entry, even when its cell list is empty.
      return row.getUnknownKeys().isEmpty() && row.getF() == null;
    }
    // Preserve Map implementations and any future TableRow model fields.
    return map.isEmpty();
  }

  static final class LazyUnknownFields {
    @Nullable TableRow row;
  }

  static @Nullable FieldDescriptor resolveFieldDescriptor(
      Descriptor descriptor, SchemaInformation fieldSchemaInfo) {
    List<FieldDescriptor> fields = descriptor.getFields();
    int idx = fieldSchemaInfo.fieldIndex;
    if (idx >= 0 && idx < fields.size()) {
      FieldDescriptor candidate = fields.get(idx);
      if (candidate.getName().equals(fieldSchemaInfo.protoFieldName)) {
        return candidate;
      }
    }
    return descriptor.findFieldByName(fieldSchemaInfo.protoFieldName);
  }

  private static FieldDescriptor resolveCdcField(
      Descriptor descriptor, String columnName, int offsetFromEnd) {
    List<FieldDescriptor> fields = descriptor.getFields();
    int idx = fields.size() - offsetFromEnd;
    if (idx >= 0) {
      FieldDescriptor candidate = fields.get(idx);
      if (candidate.getName().equals(columnName)) {
        return candidate;
      }
    }
    return Preconditions.checkStateNotNull(descriptor.findFieldByName(columnName));
  }

  private static boolean isStructValue(@Nullable Object o) {
    if (o instanceof AbstractMap) {
      return true;
    }
    if (o instanceof List) {
      List<?> list = (List<?>) o;
      if (!list.isEmpty() && list.get(0) instanceof AbstractMap) {
        return true;
      }
    }
    return false;
  }

  private static boolean isUnknownListEmpty(List<?> list) {
    if (list instanceof RandomAccess) {
      for (int i = 0, n = list.size(); i < n; i++) {
        Object row = list.get(i);
        if (row != null && !isUnknownMapEmpty((Map<?, ?>) row)) {
          return false;
        }
      }
      return true;
    }
    for (Object row : list) {
      if (row != null && !isUnknownMapEmpty((Map<?, ?>) row)) {
        return false;
      }
    }
    return true;
  }

  static void recordUnknownField(
      @Nullable TableRow unknownFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      String key,
      @Nullable Object value) {
    if (unknownFields != null) {
      setUnknownField(unknownFields, key, value);
    } else if (lazyUnknownOut != null) {
      TableRow row = lazyUnknownOut.row;
      if (row == null) {
        row = new TableRow();
        lazyUnknownOut.row = row;
      }
      setUnknownField(row, key, value);
    }
  }

  /**
   * Given a BigQuery row map, returns a protocol-buffer message for the BigQuery Storage API.
   *
   * <p>When {@code allowMissingRequiredFields} is true, this method returns a partial
   * protocol-buffer message if required fields are absent. When it is false, required-field
   * validation and its conversion errors remain unchanged.
   */
  public static @Nullable DynamicMessage messageFromMap(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      AbstractMap<String, Object> map,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable TableRow unknownFields,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    return messageFromMapInternal(
        schemaInformation,
        descriptor,
        map,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        unknownFields,
        null,
        changeType,
        changeSequenceNum,
        collectedExceptions);
  }

  private static @Nullable DynamicMessage messageFromMapInternal(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      AbstractMap<String, Object> map,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable TableRow unknownFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    DynamicMessage.@Nullable Builder builder = null;
    if (descriptor != null) {
      builder = DynamicMessage.newBuilder(descriptor);
    }

    int requiredCount = allowMissingRequiredFields ? 0 : schemaInformation.requiredSubFields.size();
    long remainingRequiredMask =
        (requiredCount > 0 && requiredCount <= 64) ? schemaInformation.allRequiredMask : 0L;
    @Nullable Set<String> remainingRequiredSet = null;
    if (requiredCount > 64) {
      remainingRequiredSet = new HashSet<>(requiredCount * 2);
      for (int i = 0; i < requiredCount; i++) {
        remainingRequiredSet.add(schemaInformation.requiredSubFields.get(i).lowerName);
      }
    }

    Map<String, Object> entriesMap = map;
    if (TABLE_ROW_HAS_ONLY_F && map.getClass() == TableRow.class) {
      TableRow row = (TableRow) map;
      if (row.getF() == null) {
        entriesMap = row.getUnknownKeys();
      }
    }

    if (entriesMap instanceof ArrayMap) {
      ArrayMap<String, Object> arrayMap = (ArrayMap<String, Object>) entriesMap;
      for (int i = 0, n = arrayMap.size(); i < n; i++) {
        String rawKey = arrayMap.getKey(i);
        Object rawValue = arrayMap.getValue(i);
        remainingRequiredMask =
            processMapEntry(
                schemaInformation,
                descriptor,
                builder,
                rawKey,
                rawValue,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                unknownFields,
                lazyUnknownOut,
                collectedExceptions,
                remainingRequiredMask,
                remainingRequiredSet);
      }
    } else {
      for (final Map.Entry<String, Object> entry : entriesMap.entrySet()) {
        remainingRequiredMask =
            processMapEntry(
                schemaInformation,
                descriptor,
                builder,
                entry.getKey(),
                entry.getValue(),
                ignoreUnknownValues,
                allowMissingRequiredFields,
                unknownFields,
                lazyUnknownOut,
                collectedExceptions,
                remainingRequiredMask,
                remainingRequiredSet);
      }
    }

    if (changeType != null) {
      Descriptor nonNullDescriptor = Preconditions.checkArgumentNotNull(descriptor);
      DynamicMessage.Builder nonNullBuilder = Preconditions.checkArgumentNotNull(builder);
      nonNullBuilder.setField(
          resolveCdcField(nonNullDescriptor, StorageApiCDC.CHANGE_TYPE_COLUMN, 2), changeType);
      nonNullBuilder.setField(
          resolveCdcField(nonNullDescriptor, StorageApiCDC.CHANGE_SQN_COLUMN, 1),
          Preconditions.checkStateNotNull(changeSequenceNum));
    }

    if (remainingRequiredMask != 0L) {
      String prefix = schemaInformation.getFullName();
      Set<String> missingFields = new HashSet<>();
      long mask = remainingRequiredMask;
      while (mask != 0L) {
        int bit = Long.numberOfTrailingZeros(mask);
        String key = schemaInformation.requiredSubFields.get(bit).lowerName;
        missingFields.add(prefix.isEmpty() ? key : prefix + "." + key);
        mask &= mask - 1L;
      }
      SchemaConversionException e = new SchemaMissingRequiredFieldException(missingFields);
      collectedExceptions.collect(e); // Throws if not collected.
    } else if (remainingRequiredSet != null && !remainingRequiredSet.isEmpty()) {
      String prefix = schemaInformation.getFullName();
      Set<String> missingFields = new HashSet<>(remainingRequiredSet.size() * 2);
      for (String key : remainingRequiredSet) {
        missingFields.add(prefix.isEmpty() ? key : prefix + "." + key);
      }
      SchemaConversionException e = new SchemaMissingRequiredFieldException(missingFields);
      collectedExceptions.collect(e); // Throws if not collected.
    }
    if (!collectedExceptions.isEmpty()) {
      return null;
    }
    try {
      DynamicMessage.Builder nonNullBuilder = Preconditions.checkArgumentNotNull(builder);
      return allowMissingRequiredFields ? nonNullBuilder.buildPartial() : nonNullBuilder.build();
    } catch (Exception e) {
      throw new SchemaDoesntMatchException(
          "Couldn't convert schema for " + schemaInformation.getFullName(), e);
    }
  }

  private static long processMapEntry(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      DynamicMessage.@Nullable Builder builder,
      String rawKey,
      @Nullable Object rawValue,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable TableRow unknownFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      ErrorCollector collectedExceptions,
      long remainingRequiredMask,
      @Nullable Set<String> remainingRequiredSet)
      throws SchemaConversionException {
    @Nullable SchemaInformation fieldSchemaInformation =
        schemaInformation.getSchemaForFieldOrNull(rawKey);
    @Nullable FieldDescriptor fieldDescriptor = null;
    String key;
    if (fieldSchemaInformation != null) {
      key = fieldSchemaInformation.lowerName;
      if (remainingRequiredMask != 0L && fieldSchemaInformation.requiredBitIndex >= 0) {
        remainingRequiredMask &= ~(1L << fieldSchemaInformation.requiredBitIndex);
      } else if (remainingRequiredSet != null) {
        remainingRequiredSet.remove(key);
      }
      if (descriptor != null) {
        fieldDescriptor = resolveFieldDescriptor(descriptor, fieldSchemaInformation);
      }
    } else {
      key = toLowerCaseIfNeeded(rawKey);
      if (remainingRequiredSet != null) {
        remainingRequiredSet.remove(key);
      }
      if (descriptor != null) {
        String protoFieldName =
            BigQuerySchemaUtil.isProtoCompatible(key)
                ? key
                : BigQuerySchemaUtil.generatePlaceholderFieldName(key);
        fieldDescriptor = descriptor.findFieldByName(protoFieldName);
      }
    }

    if (fieldDescriptor == null) {
      recordUnknownField(unknownFields, lazyUnknownOut, key, rawValue);
      if (ignoreUnknownValues) {
        return remainingRequiredMask;
      }
      handleUnknownFieldError(
          schemaInformation,
          rawKey,
          key,
          rawValue,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          collectedExceptions);
      return remainingRequiredMask;
    }

    if (fieldSchemaInformation == null) {
      // Preserve exact exception if descriptor had a field missing from schemaInformation.
      fieldSchemaInformation = schemaInformation.getSchemaForField(rawKey);
    }

    try {
      boolean isStruct = fieldSchemaInformation.getType() == TableFieldSchema.Type.STRUCT;
      @Nullable Object value;
      if (!isStruct || (unknownFields == null && lazyUnknownOut == null)) {
        value =
            messageValueFromFieldValueInternal(
                fieldSchemaInformation,
                fieldDescriptor,
                rawValue,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                null,
                null,
                null,
                collectedExceptions);
      } else if (unknownFields != null) {
        final FieldDescriptor fd = fieldDescriptor;
        Supplier<@Nullable TableRow> getNestedUnknown =
            () -> {
              TableRow nestedUnknown = new TableRow();
              if (fd.isRepeated()) {
                ((List<TableRow>)
                        unknownFieldMap(unknownFields, key)
                            .computeIfAbsent(key, k -> new ArrayList<TableRow>()))
                    .add(nestedUnknown);
                return nestedUnknown;
              }
              return (TableRow)
                  unknownFieldMap(unknownFields, key).computeIfAbsent(key, k -> nestedUnknown);
            };
        value =
            messageValueFromFieldValueInternal(
                fieldSchemaInformation,
                fieldDescriptor,
                rawValue,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                getNestedUnknown,
                null,
                null,
                collectedExceptions);
        // Clean up empty unknownFields placeholder added for STRUCT fields.
        Map<String, Object> parentUnknown = unknownFieldMap(unknownFields, key);
        Object nestedUnknown = parentUnknown.get(key);
        if ((nestedUnknown instanceof Map && isUnknownMapEmpty((Map<?, ?>) nestedUnknown))
            || (nestedUnknown instanceof List && isUnknownListEmpty((List<?>) nestedUnknown))) {
          parentUnknown.remove(key);
        }
      } else {
        // Lazy unknown collection for STRUCT fields: allocate nothing unless an unknown appears.
        value =
            messageValueFromFieldValueInternal(
                fieldSchemaInformation,
                fieldDescriptor,
                rawValue,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                null,
                lazyUnknownOut,
                key,
                collectedExceptions);
      }
      if (value != null) {
        Preconditions.checkArgumentNotNull(builder).setField(fieldDescriptor, value);
      }
    } catch (Exception e) {
      throw new SchemaDoesntMatchException(
          "Problem converting field "
              + fieldSchemaInformation.getFullName()
              + " expected type: "
              + fieldSchemaInformation.getType(),
          e);
    }
    return remainingRequiredMask;
  }

  static void handleUnknownFieldError(
      SchemaInformation schemaInformation,
      String rawKey,
      String key,
      @Nullable Object rawValue,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    String prefix = schemaInformation.getFullName();
    String fieldName = prefix.isEmpty() ? key : prefix + "." + key;
    boolean isRepeated = rawValue instanceof List;
    SchemaConversionException exception =
        new SchemaTooNarrowException(
            fieldName,
            "TableRow contained unexpected field with name "
                + rawKey
                + " not found in schema for "
                + prefix,
            isRepeated,
            isStructValue(rawValue));
    collectedExceptions.collect(exception); // Throws if not collected.

    if (isRepeated) {
      List<Object> list = (List<Object>) rawValue;
      if (list != null) {
        for (Object o : list) {
          possiblyHandleNestedUnknownStruct(
              schemaInformation,
              key,
              o,
              ignoreUnknownValues,
              allowMissingRequiredFields,
              collectedExceptions);
        }
      }
    } else {
      possiblyHandleNestedUnknownStruct(
          schemaInformation,
          key,
          rawValue,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          collectedExceptions);
    }
  }

  private static void possiblyHandleNestedUnknownStruct(
      SchemaInformation schemaInformation,
      String lowerName,
      @Nullable Object o,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    if (o != null && isStructValue(o)) {
      TableFieldSchema recursiveFieldSchema =
          TableFieldSchema.newBuilder()
              .setType(TableFieldSchema.Type.STRUCT)
              .setName(lowerName)
              .build();
      messageValueFromFieldValueInternal(
          schemaInformation.createDescendent(recursiveFieldSchema),
          null,
          o,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          null,
          null,
          null,
          collectedExceptions);
    }
  }

  /**
   * Forwards {@code changeSequenceNum} to {@link #messageFromTableRow(SchemaInformation,
   * Descriptor, TableRow, boolean, boolean, TableRow, String, String, ErrorCollector)} via {@link
   * Long#toHexString}.
   *
   * <p>When {@code allowMissingRequiredFields} is true, this method returns a partial
   * protocol-buffer message if required fields are absent. When it is false, required-field
   * validation and its conversion errors remain unchanged.
   */
  public static @Nullable DynamicMessage messageFromTableRow(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      final @Nullable TableRow unknownFields,
      @Nullable String changeType,
      long changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    return messageFromTableRow(
        schemaInformation,
        descriptor,
        tableRow,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        unknownFields,
        changeType,
        Long.toHexString(changeSequenceNum),
        collectedExceptions);
  }

  /**
   * Given a BigQuery TableRow, returns a protocol-buffer message that can be used to write data
   * using the BigQuery Storage API.
   *
   * <p>When {@code allowMissingRequiredFields} is true, this method returns a partial
   * protocol-buffer message if required fields are absent. When it is false, required-field
   * validation and its conversion errors remain unchanged.
   */
  public static @Nullable DynamicMessage messageFromTableRow(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      final @Nullable TableRow unknownFields,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    return messageFromTableRowInternal(
        schemaInformation,
        descriptor,
        tableRow,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        unknownFields,
        null,
        changeType,
        changeSequenceNum,
        collectedExceptions);
  }

  static @Nullable DynamicMessage messageFromTableRowLazyUnknowns(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    return messageFromTableRowInternal(
        schemaInformation,
        descriptor,
        tableRow,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        null,
        lazyUnknownOut,
        changeType,
        changeSequenceNum,
        collectedExceptions);
  }

  static List<TableCell> allocateEmptyUnknownCells(int size) {
    List<TableCell> unknownValues = Lists.newArrayListWithExpectedSize(size);
    for (int i = 0; i < size; ++i) {
      // TableCell accepts a null value, but the API client is not annotated.
      @SuppressWarnings("nullness")
      TableCell nullCell = new TableCell().setV(null);
      unknownValues.add(nullCell);
    }
    return unknownValues;
  }

  private static @Nullable DynamicMessage messageFromTableRowInternal(
      SchemaInformation schemaInformation,
      @Nullable Descriptor descriptor,
      TableRow tableRow,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      final @Nullable TableRow unknownFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String changeType,
      @Nullable String changeSequenceNum,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    @Nullable Object fValue =
        (tableRow.getClass() == TableRow.class) ? tableRow.getF() : tableRow.get("f");
    if (fValue instanceof List) {
      if (descriptor == null) {
        // This only happens if we are recursively finding unknown field names. We don't support
        // this for list cells
        // (all we have is field position in that case) so just bail out.
        return null;
      }
      List<AbstractMap<String, Object>> cells = (List<AbstractMap<String, Object>>) fValue;
      if (!(cells instanceof RandomAccess)) {
        cells = new ArrayList<>(cells);
      }
      DynamicMessage.Builder builder = DynamicMessage.newBuilder(descriptor);
      List<FieldDescriptor> descriptorFields = descriptor.getFields();
      int cellsToProcess = cells.size();
      if (cells.size() > descriptorFields.size()) {
        if (ignoreUnknownValues) {
          cellsToProcess = descriptorFields.size();
        } else {
          SchemaConversionException exception =
              new SchemaTooNarrowException(
                  // In this scenario the row does not contain field names, so we can't record the
                  // name of the new column.
                  "",
                  "TableRow contained too many fields and ignoreUnknownValues not set in "
                      + schemaInformation.getName(),
                  false,
                  false);
          collectedExceptions.collect(exception); // Throws if not collected.
          cellsToProcess = descriptorFields.size();
        }
      }

      if (unknownFields != null) {
        unknownFields.setF(allocateEmptyUnknownCells(cells.size()));
      }
      @Nullable List<TableCell> lazyUnknownCells = null;

      for (int i = 0; i < cellsToProcess; ++i) {
        AbstractMap<String, Object> cell = cells.get(i);
        FieldDescriptor fieldDescriptor = descriptorFields.get(i);
        SchemaInformation fieldSchemaInformation = schemaInformation.getSchemaForField(i);
        @Nullable Object cellValue =
            (cell instanceof TableCell) ? ((TableCell) cell).getV() : cell.get("v");
        try {
          boolean isStruct = fieldSchemaInformation.getType() == TableFieldSchema.Type.STRUCT;
          @Nullable Object value;
          if (!isStruct || (unknownFields == null && lazyUnknownOut == null)) {
            value =
                messageValueFromFieldValueInternal(
                    fieldSchemaInformation,
                    fieldDescriptor,
                    cellValue,
                    ignoreUnknownValues,
                    allowMissingRequiredFields,
                    null,
                    null,
                    null,
                    collectedExceptions);
          } else if (unknownFields != null) {
            final int finalIndex = i;
            Supplier<@Nullable TableRow> getNestedUnknown =
                () -> {
                  // TODO(reuvenlax): We should probably assume a List instead of a TableRow if the
                  // field is repeated.
                  @Nullable TableRow nested =
                      (TableRow) unknownFields.getF().get(finalIndex).getV();
                  if (nested == null) {
                    nested = new TableRow();
                    unknownFields.getF().set(finalIndex, new TableCell().setV(nested));
                  }
                  return nested;
                };
            value =
                messageValueFromFieldValueInternal(
                    fieldSchemaInformation,
                    fieldDescriptor,
                    cellValue,
                    ignoreUnknownValues,
                    allowMissingRequiredFields,
                    getNestedUnknown,
                    null,
                    null,
                    collectedExceptions);
          } else {
            LazyUnknownFields nonNullLazy = Preconditions.checkStateNotNull(lazyUnknownOut);
            @Nullable TableRow saved = nonNullLazy.row;
            nonNullLazy.row = null;
            value =
                messageValueFromFieldValueInternal(
                    fieldSchemaInformation,
                    fieldDescriptor,
                    cellValue,
                    ignoreUnknownValues,
                    allowMissingRequiredFields,
                    null,
                    nonNullLazy,
                    null,
                    collectedExceptions);
            @Nullable TableRow nestedUnknown = nonNullLazy.row;
            nonNullLazy.row = saved;
            if (nestedUnknown != null) {
              if (lazyUnknownCells == null) {
                lazyUnknownCells = allocateEmptyUnknownCells(cells.size());
              }
              lazyUnknownCells.set(i, new TableCell().setV(nestedUnknown));
            }
          }
          if (value != null) {
            builder.setField(fieldDescriptor, value);
          }
        } catch (Exception e) {
          throw new SchemaDoesntMatchException(
              "Problem converting field "
                  + fieldSchemaInformation.getFullName()
                  + " expected type: "
                  + fieldSchemaInformation.getType(),
              e);
        }
      }
      if (changeType != null) {
        builder.setField(
            resolveCdcField(descriptor, StorageApiCDC.CHANGE_TYPE_COLUMN, 2), changeType);
        builder.setField(
            resolveCdcField(descriptor, StorageApiCDC.CHANGE_SQN_COLUMN, 1),
            Preconditions.checkStateNotNull(changeSequenceNum));
      }

      // If there are unknown fields, copy them into the output.
      if (unknownFields != null) {
        for (int i = cellsToProcess; i < cells.size(); ++i) {
          AbstractMap<String, Object> cell = cells.get(i);
          @Nullable Object cellValue =
              (cell instanceof TableCell) ? ((TableCell) cell).getV() : cell.get("v");
          // TableCell accepts a null value, but the API client is not annotated.
          @SuppressWarnings("nullness")
          TableCell unknownCell = new TableCell().setV(cellValue);
          unknownFields.getF().set(i, unknownCell);
        }
      } else if (lazyUnknownOut != null) {
        if (cellsToProcess < cells.size()) {
          if (lazyUnknownCells == null) {
            lazyUnknownCells = allocateEmptyUnknownCells(cells.size());
          }
          for (int i = cellsToProcess; i < cells.size(); ++i) {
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

      if (!collectedExceptions.isEmpty()) {
        return null;
      }

      try {
        return allowMissingRequiredFields ? builder.buildPartial() : builder.build();
      } catch (Exception e) {
        throw new SchemaDoesntMatchException(
            "Could convert schema for " + schemaInformation.getFullName(), e);
      }
    } else {
      return messageFromMapInternal(
          schemaInformation,
          descriptor,
          tableRow,
          ignoreUnknownValues,
          allowMissingRequiredFields,
          unknownFields,
          lazyUnknownOut,
          changeType,
          changeSequenceNum,
          collectedExceptions);
    }
  }

  static TableSchema tableSchemaFromDescriptor(Descriptor descriptor) {
    List<TableFieldSchema> tableFields =
        descriptor.getFields().stream()
            .map(f -> tableFieldSchemaFromDescriptorField(f))
            .collect(toList());
    return TableSchema.newBuilder().addAllFields(tableFields).build();
  }

  private static String fieldNameFromProtoFieldDescriptor(FieldDescriptor fieldDescriptor) {
    if (fieldDescriptor.getOptions().hasExtension(AnnotationsProto.columnName)) {
      return fieldDescriptor.getOptions().getExtension(AnnotationsProto.columnName);
    } else {
      return fieldDescriptor.getName();
    }
  }

  static TableFieldSchema tableFieldSchemaFromDescriptorField(FieldDescriptor fieldDescriptor) {
    TableFieldSchema.Builder tableFieldSchemaBuilder = TableFieldSchema.newBuilder();
    tableFieldSchemaBuilder =
        tableFieldSchemaBuilder.setName(fieldNameFromProtoFieldDescriptor(fieldDescriptor));

    switch (fieldDescriptor.getType()) {
      case MESSAGE:
        if (fieldDescriptor.getMessageType().getName().equals("TimestampPicos")) {
          tableFieldSchemaBuilder.setType(TableFieldSchema.Type.TIMESTAMP);
          tableFieldSchemaBuilder.setPrecision(PICOSECOND_PRECISION);
        } else {
          tableFieldSchemaBuilder = tableFieldSchemaBuilder.setType(TableFieldSchema.Type.STRUCT);
          TableSchema nestedTableField =
              tableSchemaFromDescriptor(fieldDescriptor.getMessageType());
          tableFieldSchemaBuilder =
              tableFieldSchemaBuilder.addAllFields(nestedTableField.getFieldsList());
        }
        break;
      default:
        TableFieldSchema.Type type = PRIMITIVE_TYPES_PROTO_TO_BQ.get(fieldDescriptor.getType());
        if (type == null) {
          throw new UnsupportedOperationException(
              "proto type " + fieldDescriptor.getType() + " is unsupported.");
        }
        tableFieldSchemaBuilder = tableFieldSchemaBuilder.setType(type);
    }

    if (fieldDescriptor.isRepeated()) {
      tableFieldSchemaBuilder = tableFieldSchemaBuilder.setMode(TableFieldSchema.Mode.REPEATED);
    } else if (fieldDescriptor.isRequired()) {
      tableFieldSchemaBuilder = tableFieldSchemaBuilder.setMode(TableFieldSchema.Mode.REQUIRED);
    } else {
      tableFieldSchemaBuilder = tableFieldSchemaBuilder.setMode(TableFieldSchema.Mode.NULLABLE);
    }
    return tableFieldSchemaBuilder.build();
  }

  @VisibleForTesting
  static DescriptorProto descriptorSchemaFromTableSchema(
      com.google.api.services.bigquery.model.TableSchema tableSchema,
      boolean respectRequired,
      boolean includeCdcColumns) {
    return descriptorSchemaFromTableSchema(
        schemaToProtoTableSchema(tableSchema), respectRequired, includeCdcColumns);
  }

  @VisibleForTesting
  static DescriptorProto descriptorSchemaFromTableSchema(
      TableSchema tableSchema, boolean respectRequired, boolean includeCdcColumns) {
    return descriptorSchemaFromTableFieldSchemas(
        tableSchema.getFieldsList(), respectRequired, includeCdcColumns);
  }

  private static DescriptorProto descriptorSchemaFromTableFieldSchemas(
      Iterable<TableFieldSchema> tableFieldSchemas,
      boolean respectRequired,
      boolean includeCdcColumns) {
    DescriptorProto.Builder descriptorBuilder = DescriptorProto.newBuilder();
    // Create a unique name for the descriptor ('-' characters cannot be used).
    descriptorBuilder.setName("D" + UUID.randomUUID().toString().replace("-", "_"));
    int i = 1;
    for (TableFieldSchema fieldSchema : tableFieldSchemas) {
      fieldDescriptorFromTableField(fieldSchema, i++, descriptorBuilder, respectRequired);
    }
    if (includeCdcColumns) {
      FieldDescriptorProto.Builder fieldDescriptorBuilder = FieldDescriptorProto.newBuilder();
      fieldDescriptorBuilder = fieldDescriptorBuilder.setName(StorageApiCDC.CHANGE_TYPE_COLUMN);
      fieldDescriptorBuilder = fieldDescriptorBuilder.setNumber(i++);
      fieldDescriptorBuilder =
          fieldDescriptorBuilder.setType(FieldDescriptorProto.Type.TYPE_STRING);
      fieldDescriptorBuilder = fieldDescriptorBuilder.setLabel(Label.LABEL_OPTIONAL);
      descriptorBuilder.addField(fieldDescriptorBuilder.build());

      fieldDescriptorBuilder = FieldDescriptorProto.newBuilder();
      fieldDescriptorBuilder = fieldDescriptorBuilder.setName(StorageApiCDC.CHANGE_SQN_COLUMN);
      fieldDescriptorBuilder = fieldDescriptorBuilder.setNumber(i++);
      fieldDescriptorBuilder =
          fieldDescriptorBuilder.setType(FieldDescriptorProto.Type.TYPE_STRING);
      fieldDescriptorBuilder = fieldDescriptorBuilder.setLabel(Label.LABEL_OPTIONAL);
      descriptorBuilder.addField(fieldDescriptorBuilder.build());
    }
    return descriptorBuilder.build();
  }

  private static void fieldDescriptorFromTableField(
      TableFieldSchema fieldSchema,
      int fieldNumber,
      DescriptorProto.Builder descriptorBuilder,
      boolean respectRequired) {
    if (StorageApiCDC.COLUMNS.contains(fieldSchema.getName())) {
      throw new RuntimeException(
          "Reserved field name " + fieldSchema.getName() + " in user schema.");
    }
    FieldDescriptorProto.Builder fieldDescriptorBuilder = FieldDescriptorProto.newBuilder();
    final String fieldName = fieldSchema.getName().toLowerCase();
    fieldDescriptorBuilder = fieldDescriptorBuilder.setName(fieldName);
    fieldDescriptorBuilder = fieldDescriptorBuilder.setNumber(fieldNumber);
    if (!BigQuerySchemaUtil.isProtoCompatible(fieldName)) {
      fieldDescriptorBuilder =
          fieldDescriptorBuilder.setName(
              BigQuerySchemaUtil.generatePlaceholderFieldName(fieldName));

      Message.Builder fieldOptionBuilder = DescriptorProtos.FieldOptions.newBuilder();
      fieldOptionBuilder =
          fieldOptionBuilder.setField(AnnotationsProto.columnName.getDescriptor(), fieldName);
      fieldDescriptorBuilder =
          fieldDescriptorBuilder.setOptions(
              (DescriptorProtos.FieldOptions) fieldOptionBuilder.build());
    }
    switch (fieldSchema.getType()) {
      case STRUCT:
        DescriptorProto nested =
            descriptorSchemaFromTableFieldSchemas(
                fieldSchema.getFieldsList(), respectRequired, false);
        descriptorBuilder.addNestedType(nested);
        fieldDescriptorBuilder =
            fieldDescriptorBuilder
                .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                .setTypeName(nested.getName());
        break;
      case TIMESTAMP:
        if (fieldSchema.getTimestampPrecision().getValue() == PICOSECOND_PRECISION) {
          boolean typeAlreadyExists =
              descriptorBuilder.getNestedTypeList().stream()
                  .anyMatch(d -> TIMESTAMP_PICOS_DESCRIPTOR_PROTO.getName().equals(d.getName()));

          if (!typeAlreadyExists) {
            descriptorBuilder.addNestedType(TIMESTAMP_PICOS_DESCRIPTOR_PROTO);
          }
          fieldDescriptorBuilder =
              fieldDescriptorBuilder
                  .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                  .setTypeName(TIMESTAMP_PICOS_DESCRIPTOR_PROTO.getName());
        } else {
          // Microsecond precision - use simple INT64
          fieldDescriptorBuilder =
              fieldDescriptorBuilder.setType(FieldDescriptorProto.Type.TYPE_INT64);
        }
        break;

      default:
        FieldDescriptorProto.@Nullable Type type =
            PRIMITIVE_TYPES_BQ_TO_PROTO.get(fieldSchema.getType());
        if (type == null) {
          throw new UnsupportedOperationException(
              "Converting BigQuery type " + fieldSchema.getType() + " to Beam type is unsupported");
        }
        fieldDescriptorBuilder = fieldDescriptorBuilder.setType(type);
    }

    if (fieldSchema.getMode() == TableFieldSchema.Mode.REPEATED) {
      fieldDescriptorBuilder = fieldDescriptorBuilder.setLabel(Label.LABEL_REPEATED);
    } else if (!respectRequired || fieldSchema.getMode() != TableFieldSchema.Mode.REQUIRED) {
      fieldDescriptorBuilder = fieldDescriptorBuilder.setLabel(Label.LABEL_OPTIONAL);
    } else {
      fieldDescriptorBuilder = fieldDescriptorBuilder.setLabel(Label.LABEL_REQUIRED);
    }
    descriptorBuilder.addField(fieldDescriptorBuilder.build());
  }

  /**
   * mergeNewFields(original, newFields) unlike proto merge or concatenating proto bytes is merging
   * the main differences is skipping primitive fields that are already set and merging structs and
   * lists recursively. Method mutates input.
   *
   * @param original original table row
   * @param newRow
   * @return merged table row
   */
  private static TableRow mergeNewFields(TableRow original, TableRow newRow) {
    if (original == null) {
      return newRow;
    }
    if (newRow == null) {
      return original;
    }

    for (Map.Entry<String, Object> entry : newRow.entrySet()) {
      String key = entry.getKey();
      Object value2 = entry.getValue();
      Object value1 = original.get(key);

      if (value1 == null) {
        original.set(key, value2);
      } else {
        if (value1 instanceof List && value2 instanceof List) {
          List<?> list1 = (List<?>) value1;
          List<?> list2 = (List<?>) value2;
          if (!list1.isEmpty()
              && list1.get(0) instanceof TableRow
              && !list2.isEmpty()
              && list2.get(0) instanceof TableRow) {
            original.set(key, mergeRepeatedStructs((List<TableRow>) list1, (List<TableRow>) list2));
          } else {
            // primitive lists
            original.set(key, value2);
          }
        } else if (value1 instanceof TableRow && value2 instanceof TableRow) {
          original.set(key, mergeNewFields((TableRow) value1, (TableRow) value2));
        }
      }
    }

    return original;
  }

  private static List<TableRow> mergeRepeatedStructs(List<TableRow> list1, List<TableRow> list2) {
    List<TableRow> mergedList = new ArrayList<>();
    int length = Math.min(list1.size(), list2.size());

    for (int i = 0; i < length; i++) {
      TableRow orig = (i < list1.size()) ? list1.get(i) : null;
      TableRow delta = (i < list2.size()) ? list2.get(i) : null;
      // fail if any is shorter
      Preconditions.checkArgumentNotNull(orig);
      Preconditions.checkArgumentNotNull(delta);

      mergedList.add(mergeNewFields(orig, delta));
    }
    return mergedList;
  }

  public static ByteString mergeNewFields(
      ByteString tableRowProto,
      DescriptorProtos.DescriptorProto descriptorProto,
      TableSchema tableSchema,
      SchemaInformation schemaInformation,
      TableRow unknownFields,
      boolean ignoreUnknownValues)
      throws TableRowToStorageApiProto.SchemaConversionException {
    if (unknownFields == null || unknownFields.isEmpty()) {
      // nothing to do here
      return tableRowProto;
    }
    try {
      return mergeNewFields(
          tableRowProto,
          wrapDescriptorProto(descriptorProto),
          TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, false, false),
          schemaInformation,
          unknownFields,
          ignoreUnknownValues);
    } catch (DescriptorValidationException e) {
      throw new RuntimeException(e);
    }
  }

  public static ByteString mergeNewFields(
      ByteString tableRowProto,
      Descriptor descriptor,
      Descriptor descriptorIgnoreRequired,
      SchemaInformation schemaInformation,
      TableRow unknownFields,
      boolean ignoreUnknownValues)
      throws TableRowToStorageApiProto.SchemaConversionException {
    if (unknownFields == null || unknownFields.isEmpty()) {
      // nothing to do here
      return tableRowProto;
    }
    // check if unknownFields contains repeated struct, merge
    boolean hasRepeatedStruct =
        unknownFields.entrySet().stream()
            .anyMatch(
                entry ->
                    entry.getValue() instanceof List
                        && !((List<?>) entry.getValue()).isEmpty()
                        && ((List<?>) entry.getValue()).get(0) instanceof TableRow);
    if (!hasRepeatedStruct) {
      ByteString unknownFieldsProto =
          Preconditions.checkArgumentNotNull(
                  messageFromTableRow(
                      schemaInformation,
                      descriptorIgnoreRequired,
                      unknownFields,
                      ignoreUnknownValues,
                      true,
                      null,
                      null,
                      null,
                      ErrorCollector.DONT_COLLECT))
              .toByteString();
      return tableRowProto.concat(unknownFieldsProto);
    }

    DynamicMessage message;
    try {
      message = DynamicMessage.parseFrom(descriptor, tableRowProto);
    } catch (InvalidProtocolBufferException e) {
      throw new RuntimeException(e);
    }
    TableRow original =
        TableRowToStorageApiProto.tableRowFromMessage(
            schemaInformation, message, true, Predicates.alwaysTrue());
    Map<String, Descriptors.FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(Descriptors.FieldDescriptor::getName, Functions.identity()));
    // recover cdc data
    String cdcType = null;
    String sequence = null;
    if (fieldDescriptors.get(StorageApiCDC.CHANGE_TYPE_COLUMN) != null
        && fieldDescriptors.get(StorageApiCDC.CHANGE_SQN_COLUMN) != null) {
      cdcType =
          (String)
              message.getField(
                  Preconditions.checkStateNotNull(
                      fieldDescriptors.get(StorageApiCDC.CHANGE_TYPE_COLUMN)));
      sequence =
          (String)
              message.getField(
                  Preconditions.checkStateNotNull(
                      fieldDescriptors.get(StorageApiCDC.CHANGE_SQN_COLUMN)));
    }
    TableRow merged = TableRowToStorageApiProto.mergeNewFields(original, unknownFields);
    DynamicMessage dynamicMessage =
        Preconditions.checkArgumentNotNull(
            TableRowToStorageApiProto.messageFromTableRow(
                schemaInformation,
                descriptor,
                merged,
                ignoreUnknownValues,
                false,
                null,
                cdcType,
                sequence,
                ErrorCollector.DONT_COLLECT));
    return dynamicMessage.toByteString();
  }

  private static @Nullable Object messageValueFromFieldValueInternal(
      SchemaInformation schemaInformation,
      @Nullable FieldDescriptor
          fieldDescriptor, // Null in the case of recursively finding missing fields.
      @Nullable Object bqValue,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable Supplier<@Nullable TableRow> getUnknownNestedFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      @Nullable String parentUnknownKey,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    boolean isOptional = fieldDescriptor == null || fieldDescriptor.isOptional();
    boolean isRepeated = fieldDescriptor != null && fieldDescriptor.isRepeated();
    if (bqValue == null) {
      if (isOptional || allowMissingRequiredFields) {
        return null;
      } else if (isRepeated) {
        return Collections.emptyList();
      } else {
        SchemaConversionException exception =
            new SchemaMissingRequiredFieldException(
                ImmutableSet.of(schemaInformation.getFullName()));
        collectedExceptions.collect(exception); // Throws if not collected.
        return null;
      }
    }
    if (isRepeated) {
      List<@Nullable Object> listValue =
          Preconditions.checkArgumentNotNull((List<@Nullable Object>) bqValue);
      List<@Nullable Object> protoList = Lists.newArrayListWithCapacity(listValue.size());
      if (lazyUnknownOut != null
          && parentUnknownKey != null
          && schemaInformation.getType() == TableFieldSchema.Type.STRUCT) {
        @Nullable TableRow savedParent = lazyUnknownOut.row;
        @Nullable List<TableRow> repeatedUnknowns = null;
        int nonNullIndex = 0;
        int size = listValue.size();
        if (listValue instanceof RandomAccess) {
          for (int idx = 0; idx < size; idx++) {
            @Nullable Object o = listValue.get(idx);
            if (o != null) { // repeated field cannot contain null.
              lazyUnknownOut.row = null;
              protoList.add(
                  singularFieldToProtoValueInternal(
                      schemaInformation,
                      fieldDescriptor,
                      o,
                      ignoreUnknownValues,
                      allowMissingRequiredFields,
                      null,
                      lazyUnknownOut,
                      collectedExceptions));
              @Nullable TableRow itemUnknown = lazyUnknownOut.row;
              if (itemUnknown != null) {
                if (repeatedUnknowns == null) {
                  repeatedUnknowns = new ArrayList<>(size);
                  for (int k = 0; k < nonNullIndex; k++) {
                    repeatedUnknowns.add(new TableRow());
                  }
                }
                repeatedUnknowns.add(itemUnknown);
              } else if (repeatedUnknowns != null) {
                repeatedUnknowns.add(new TableRow());
              }
              nonNullIndex++;
            }
          }
        } else {
          for (@Nullable Object o : listValue) {
            if (o != null) { // repeated field cannot contain null.
              lazyUnknownOut.row = null;
              protoList.add(
                  singularFieldToProtoValueInternal(
                      schemaInformation,
                      fieldDescriptor,
                      o,
                      ignoreUnknownValues,
                      allowMissingRequiredFields,
                      null,
                      lazyUnknownOut,
                      collectedExceptions));
              @Nullable TableRow itemUnknown = lazyUnknownOut.row;
              if (itemUnknown != null) {
                if (repeatedUnknowns == null) {
                  repeatedUnknowns = new ArrayList<>(size);
                  for (int k = 0; k < nonNullIndex; k++) {
                    repeatedUnknowns.add(new TableRow());
                  }
                }
                repeatedUnknowns.add(itemUnknown);
              } else if (repeatedUnknowns != null) {
                repeatedUnknowns.add(new TableRow());
              }
              nonNullIndex++;
            }
          }
        }
        lazyUnknownOut.row = savedParent;
        if (repeatedUnknowns != null) {
          TableRow parentRow = lazyUnknownOut.row;
          if (parentRow == null) {
            parentRow = new TableRow();
            lazyUnknownOut.row = parentRow;
          }
          unknownFieldMap(parentRow, parentUnknownKey).put(parentUnknownKey, repeatedUnknowns);
        }
      } else if (listValue instanceof RandomAccess) {
        for (int idx = 0, size = listValue.size(); idx < size; idx++) {
          @Nullable Object o = listValue.get(idx);
          if (o != null) { // repeated field cannot contain null.
            protoList.add(
                singularFieldToProtoValueInternal(
                    schemaInformation,
                    fieldDescriptor,
                    o,
                    ignoreUnknownValues,
                    allowMissingRequiredFields,
                    getUnknownNestedFields,
                    lazyUnknownOut,
                    collectedExceptions));
          }
        }
      } else {
        for (@Nullable Object o : listValue) {
          if (o != null) { // repeated field cannot contain null.
            protoList.add(
                singularFieldToProtoValueInternal(
                    schemaInformation,
                    fieldDescriptor,
                    o,
                    ignoreUnknownValues,
                    allowMissingRequiredFields,
                    getUnknownNestedFields,
                    lazyUnknownOut,
                    collectedExceptions));
          }
        }
      }
      return protoList;
    }
    if (lazyUnknownOut != null
        && parentUnknownKey != null
        && schemaInformation.getType() == TableFieldSchema.Type.STRUCT) {
      @Nullable TableRow savedParent = lazyUnknownOut.row;
      lazyUnknownOut.row = null;
      @Nullable Object result =
          singularFieldToProtoValueInternal(
              schemaInformation,
              fieldDescriptor,
              Preconditions.checkStateNotNull(bqValue),
              ignoreUnknownValues,
              allowMissingRequiredFields,
              null,
              lazyUnknownOut,
              collectedExceptions);
      @Nullable TableRow nestedUnknown = lazyUnknownOut.row;
      lazyUnknownOut.row = savedParent;
      if (nestedUnknown != null) {
        TableRow parentRow = lazyUnknownOut.row;
        if (parentRow == null) {
          parentRow = new TableRow();
          lazyUnknownOut.row = parentRow;
        }
        setUnknownField(parentRow, parentUnknownKey, nestedUnknown);
      }
      return result;
    }
    return singularFieldToProtoValueInternal(
        schemaInformation,
        fieldDescriptor,
        Preconditions.checkStateNotNull(bqValue),
        ignoreUnknownValues,
        allowMissingRequiredFields,
        getUnknownNestedFields,
        lazyUnknownOut,
        collectedExceptions);
  }

  @VisibleForTesting
  static @Nullable Object singularFieldToProtoValue(
      SchemaInformation schemaInformation,
      @Nullable FieldDescriptor fieldDescriptor,
      Object value,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      Supplier<@Nullable TableRow> getUnknownNestedFields,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    return singularFieldToProtoValueInternal(
        schemaInformation,
        fieldDescriptor,
        value,
        ignoreUnknownValues,
        allowMissingRequiredFields,
        getUnknownNestedFields,
        null,
        collectedExceptions);
  }

  private static @Nullable Object singularFieldToProtoValueInternal(
      SchemaInformation schemaInformation,
      @Nullable FieldDescriptor fieldDescriptor,
      Object value,
      boolean ignoreUnknownValues,
      boolean allowMissingRequiredFields,
      @Nullable Supplier<@Nullable TableRow> getUnknownNestedFields,
      @Nullable LazyUnknownFields lazyUnknownOut,
      ErrorCollector collectedExceptions)
      throws SchemaConversionException {
    @Nullable Object converted = null;
    TableFieldSchema.Type fieldType = schemaInformation.getType();
    if (fieldType == TableFieldSchema.Type.STRUCT) {
      Descriptor nestedDescriptor =
          fieldDescriptor == null ? null : fieldDescriptor.getMessageType();
      @Nullable TableRow nestedUnknown =
          getUnknownNestedFields == null ? null : getUnknownNestedFields.get();
      if (value instanceof TableRow) {
        TableRow tableRow = (TableRow) value;
        converted =
            messageFromTableRowInternal(
                schemaInformation,
                nestedDescriptor,
                tableRow,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                nestedUnknown,
                lazyUnknownOut,
                null,
                null,
                collectedExceptions);
      } else if (value instanceof AbstractMap) {
        // This will handle nested rows.
        AbstractMap<String, Object> map = ((AbstractMap<String, Object>) value);
        converted =
            messageFromMapInternal(
                schemaInformation,
                nestedDescriptor,
                map,
                ignoreUnknownValues,
                allowMissingRequiredFields,
                nestedUnknown,
                lazyUnknownOut,
                null,
                null,
                collectedExceptions);
      }
      if (!collectedExceptions.isEmpty()) {
        return null;
      }
    } else if (fieldType == TableFieldSchema.Type.TIMESTAMP
        && schemaInformation.getTimestampPrecision() == PICOSECOND_PRECISION) {

      long seconds;
      long picoseconds;

      if (value instanceof String) {
        TimestampPicos parsed = TimestampPicos.fromString((String) value);
        seconds = parsed.seconds;
        picoseconds = parsed.picoseconds;

      } else if (value instanceof Instant || value instanceof org.joda.time.Instant) {
        Instant timestamp =
            value instanceof Instant
                ? (Instant) value
                : Instant.ofEpochMilli(((org.joda.time.Instant) value).getMillis());
        seconds = timestamp.getEpochSecond();
        picoseconds = timestamp.getNano() * 1000L;
      } else {
        throw new IllegalArgumentException(
            "Unsupported timestamp value type: " + value.getClass().getName());
      }

      Descriptor messageType = Preconditions.checkArgumentNotNull(fieldDescriptor).getMessageType();
      List<FieldDescriptor> picosFields = messageType.getFields();
      FieldDescriptor secondsField =
          (picosFields.size() >= 2 && "seconds".equals(picosFields.get(0).getName()))
              ? picosFields.get(0)
              : Preconditions.checkStateNotNull(messageType.findFieldByName("seconds"));
      FieldDescriptor picosField =
          (picosFields.size() >= 2 && "picoseconds".equals(picosFields.get(1).getName()))
              ? picosFields.get(1)
              : Preconditions.checkStateNotNull(messageType.findFieldByName("picoseconds"));
      converted =
          DynamicMessage.newBuilder(messageType)
              .setField(secondsField, seconds)
              .setField(picosField, picoseconds)
              .build();

    } else {
      @Nullable ThrowingBiFunction<String, Object, @Nullable Object> converter =
          schemaInformation.primitiveConverter;
      if (converter == null) {
        throw new RuntimeException("Unknown type " + fieldType);
      }
      converted = converter.apply(schemaInformation.getFullName(), value);
    }
    if (converted == null) {
      throw new SchemaDoesntMatchException(
          "Unexpected value: "
              + value
              + ", type: "
              + (value == null ? "null" : value.getClass())
              + ". Table field name: "
              + schemaInformation.getFullName()
              + ", type: "
              + fieldType);
    }
    return converted;
  }

  static long toEpochMicros(Instant timestamp) {
    // i.e 1970-01-01T00:01:01.000040Z: 61 * 1000_000L + 40000/1000 = 61000040
    return timestamp.getEpochSecond() * 1000_000L + timestamp.getNano() / 1000;
  }

  @VisibleForTesting
  public static TableRow tableRowFromMessage(
      SchemaInformation schemaInformation,
      Message message,
      boolean includeCdcColumns,
      Predicate<String> includeField) {
    return tableRowFromMessage(schemaInformation, message, includeCdcColumns, includeField, "");
  }

  public static TableRow tableRowFromMessage(
      SchemaInformation schemaInformation,
      Message message,
      boolean includeCdcColumns,
      Predicate<String> includeField,
      String namePrefix) {
    // We first try to create a map-style TableRow for backwards compatibility with existing usage.
    // However this will
    // fail if there is a column name "f". If it fails, we then instead create a list-style
    // TableRow.
    Optional<TableRow> tableRow =
        tableRowFromMessageNoF(
            schemaInformation, message, includeCdcColumns, includeField, namePrefix);
    return tableRow.orElseGet(
        () ->
            tableRowFromMessageUseSetF(
                schemaInformation, message, includeCdcColumns, includeField, ""));
  }

  private static Optional<TableRow> tableRowFromMessageNoF(
      SchemaInformation schemaInformation,
      Message message,
      boolean includeCdcColumns,
      Predicate<String> includeField,
      String namePrefix) {
    TableRow tableRow = new TableRow();
    for (Map.Entry<FieldDescriptor, Object> field : message.getAllFields().entrySet()) {
      StringBuilder fullName = new StringBuilder();
      FieldDescriptor fieldDescriptor = field.getKey();
      String fieldName = fieldNameFromProtoFieldDescriptor(fieldDescriptor);
      if ("f".equals(fieldName)) {
        // TableRow.put won't work as expected if the fields in named "f." Fail the call, and force
        // a retry using
        // the setF codepath.
        return Optional.empty();
      }
      fullName = fullName.append(namePrefix).append(fieldName);
      Object fieldValue = field.getValue();
      if ((includeCdcColumns || !StorageApiCDC.COLUMNS.contains(fullName.toString()))
          && includeField.test(fieldName)) {
        SchemaInformation fieldSchemaInformation = schemaInformation.getSchemaForField(fieldName);
        Object convertedFieldValue =
            jsonValueFromMessageValue(
                fieldSchemaInformation,
                fieldDescriptor,
                fieldValue,
                true,
                includeField,
                fullName.append(".").toString(),
                false);
        if (convertedFieldValue instanceof Optional) {
          Optional<?> optional = (Optional<?>) convertedFieldValue;
          if (!optional.isPresent()) {
            // Some nested message had a field named "f." Fail.
            return Optional.empty();
          } else {
            convertedFieldValue = optional.get();
          }
        }
        tableRow.put(fieldName, convertedFieldValue);
      }
    }
    return Optional.of(tableRow);
  }

  public static TableRow tableRowFromMessageUseSetF(
      SchemaInformation schemaInformation,
      Message message,
      boolean includeCdcColumns,
      Predicate<String> includeField,
      String namePrefix) {
    List<TableCell> tableCells =
        Lists.newArrayListWithCapacity(message.getDescriptorForType().getFields().size());

    for (FieldDescriptor fieldDescriptor : message.getDescriptorForType().getFields()) {
      TableCell tableCell = new TableCell();
      boolean isPresent =
          (fieldDescriptor.isRepeated() && message.getRepeatedFieldCount(fieldDescriptor) > 0)
              || (!fieldDescriptor.isRepeated() && message.hasField(fieldDescriptor));
      if (isPresent) {
        StringBuilder fullName = new StringBuilder();
        String fieldName = fieldNameFromProtoFieldDescriptor(fieldDescriptor);
        fullName = fullName.append(namePrefix).append(fieldName);
        if ((includeCdcColumns || !StorageApiCDC.COLUMNS.contains(fullName.toString()))
            && includeField.test(fieldName)) {
          SchemaInformation fieldSchemaInformation = schemaInformation.getSchemaForField(fieldName);
          Object fieldValue = message.getField(fieldDescriptor);
          Object converted =
              jsonValueFromMessageValue(
                  fieldSchemaInformation,
                  fieldDescriptor,
                  fieldValue,
                  true,
                  includeField,
                  fullName.append(".").toString(),
                  true);
          tableCell.setV(converted);
        }
      }
      tableCells.add(tableCell);
    }

    TableRow tableRow = new TableRow();
    tableRow.setF(tableCells);

    return tableRow;
  }

  // Our process for generating descriptors modifies the names of nested descriptors for wrapper
  // types, so we record them here.
  private static final Set<String> FLOAT_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_FloatValue", "FloatValue");
  private static final Set<String> DOUBLE_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_DoubleValue", "DoubleValue");
  private static final Set<String> BOOL_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_BoolValue", "BoolValue");
  private static final Set<String> INT32_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_Int32Value", "Int32Value");
  private static final Set<String> INT64_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_Int64Value", "Int64Value");
  private static final Set<String> UINT32_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_UInt32Value", "UInt32Value");
  private static final Set<String> UINT64_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_UInt64Value", "UInt64Value");
  private static final Set<String> BYTES_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_BytesValue", "BytesValue");
  private static final Set<String> TIMESTAMP_VALUE_DESCRIPTOR_NAMES =
      ImmutableSet.of("google_protobuf_Timestamp", "Timestamp");

  // Translate a proto message value into a json value. If useSetF==false, this will fail with
  // Optional.empty() if
  // any fields named "f" are found (due to restrictions on the TableRow class). In that case, the
  // top level will retry
  // with useSetF==true. We fallback this way in order to maintain backwards compatibility with
  // existing users.
  public static Object jsonValueFromMessageValue(
      SchemaInformation schemaInformation,
      FieldDescriptor fieldDescriptor,
      Object fieldValue,
      boolean expandRepeated,
      Predicate<String> includeField,
      String prefix,
      boolean useSetF) {
    if (expandRepeated && fieldDescriptor.isRepeated()) {
      List<Object> valueList = (List<Object>) fieldValue;
      List<Object> expanded = Lists.newArrayListWithCapacity(valueList.size());
      for (Object value : valueList) {
        Object translatedValue =
            jsonValueFromMessageValue(
                schemaInformation, fieldDescriptor, value, false, includeField, prefix, useSetF);
        if (!useSetF && translatedValue instanceof Optional) {
          Optional<?> optional = (Optional<?>) translatedValue;
          if (!optional.isPresent()) {
            // A nested element contained an "f" column. Fail the call.
            return Optional.empty();
          }
          translatedValue = optional.get();
        }
        expanded.add(translatedValue);
      }
      return expanded;
    }

    // BigQueryIO supports direct proto writes - i.e. we allow the user to pass in their own proto
    // and skip our
    // conversion layer, as long as the proto conforms to the types supported by the BigQuery
    // Storage Write API.
    // For many schema types, the Storage Write API supports different proto field types (often with
    // different
    // encodings), so the mapping of schema type -> proto type is one to many. To read the data out
    // of the proto,
    // we need to examine both the schema type and the proto field type.
    switch (schemaInformation.getType()) {
      case DOUBLE:
        switch (fieldDescriptor.getType()) {
          case FLOAT:
          case DOUBLE:
          case STRING:
            return DECIMAL_FORMAT.format(Double.parseDouble(fieldValue.toString()));
          case MESSAGE:
            // Handle the various number wrapper types.
            Message doubleMessage = (Message) fieldValue;
            if (FLOAT_VALUE_DESCRIPTOR_NAMES.contains(fieldDescriptor.getMessageType().getName())) {
              float floatValue =
                  (float)
                      doubleMessage.getField(
                          doubleMessage.getDescriptorForType().findFieldByName("value"));

              return DECIMAL_FORMAT.format(floatValue);
            } else if (DOUBLE_VALUE_DESCRIPTOR_NAMES.contains(
                fieldDescriptor.getMessageType().getName())) {
              double doubleValue =
                  (double)
                      doubleMessage.getField(
                          doubleMessage.getDescriptorForType().findFieldByName("value"));
              return DECIMAL_FORMAT.format(doubleValue);
            } else {
              throw new RuntimeException(
                  "Not implemented yet " + fieldDescriptor.getMessageType().getName());
            }
          default:
            return fieldValue.toString();
        }
      case BOOL:
        // Wrapper type.
        if (fieldDescriptor.getType().equals(FieldDescriptor.Type.MESSAGE)) {
          Message boolMessage = (Message) fieldValue;
          if (BOOL_VALUE_DESCRIPTOR_NAMES.contains(fieldDescriptor.getMessageType().getName())) {
            return boolMessage
                .getField(boolMessage.getDescriptorForType().findFieldByName("value"))
                .toString();
          } else {
            throw new RuntimeException(
                "Not implemented yet " + fieldDescriptor.getMessageType().getName());
          }
        }
        return fieldValue.toString();
      case JSON:
      case GEOGRAPHY:
        // The above types have native representations in JSON for all their
        // possible values.
      case STRING:
        return fieldValue.toString();
      case INT64:
        switch (fieldDescriptor.getType()) {
          case MESSAGE:
            // Wrapper types.
            Message message = (Message) fieldValue;
            if (INT32_VALUE_DESCRIPTOR_NAMES.contains(fieldDescriptor.getMessageType().getName())) {
              return message
                  .getField(message.getDescriptorForType().findFieldByName("value"))
                  .toString();
            } else if (INT64_VALUE_DESCRIPTOR_NAMES.contains(
                fieldDescriptor.getMessageType().getName())) {
              return message
                  .getField(message.getDescriptorForType().findFieldByName("value"))
                  .toString();
            } else if (UINT32_VALUE_DESCRIPTOR_NAMES.contains(
                fieldDescriptor.getMessageType().getName())) {
              return message
                  .getField(message.getDescriptorForType().findFieldByName("value"))
                  .toString();
            } else if (UINT64_VALUE_DESCRIPTOR_NAMES.contains(
                fieldDescriptor.getMessageType().getName())) {
              return message
                  .getField(message.getDescriptorForType().findFieldByName("value"))
                  .toString();
            } else {
              throw new RuntimeException(
                  "Not implemented yet " + fieldDescriptor.getMessageType().getFullName());
            }
          default:
            return fieldValue.toString();
        }
      case BYTES:
        switch (fieldDescriptor.getType()) {
          case BYTES:
            return BaseEncoding.base64().encode(((ByteString) fieldValue).toByteArray());
          case STRING:
            return BaseEncoding.base64()
                .encode(((String) fieldValue).getBytes(StandardCharsets.UTF_8));
          case MESSAGE:
            Message message = (Message) fieldValue;
            if (BYTES_VALUE_DESCRIPTOR_NAMES.contains(fieldDescriptor.getMessageType().getName())) {
              ByteString byteString =
                  (ByteString)
                      message.getField(message.getDescriptorForType().findFieldByName("value"));
              return BaseEncoding.base64().encode(byteString.toByteArray());
            }
            throw new RuntimeException(
                "Not implemented " + fieldDescriptor.getMessageType().getFullName());
          default:
            return fieldValue.toString();
        }
      case TIMESTAMP:
        if (isProtoFieldTypeInteger(fieldDescriptor.getType())) {
          long epochMicros = Long.valueOf(fieldValue.toString());
          long epochSeconds = epochMicros / 1_000_000L;
          long nanoAdjustment = (epochMicros % 1_000_000L) * 1_000L;
          Instant instant = Instant.ofEpochSecond(epochSeconds, nanoAdjustment);
          return LocalDateTime.ofInstant(instant, ZoneOffset.UTC).format(TIMESTAMP_FORMATTER);
        } else if (fieldDescriptor.getType().equals(FieldDescriptor.Type.MESSAGE)) {
          Message message = (Message) fieldValue;
          String messageName = fieldDescriptor.getMessageType().getName();
          if (TIMESTAMP_VALUE_DESCRIPTOR_NAMES.contains(
              fieldDescriptor.getMessageType().getName())) {
            Descriptor descriptor = message.getDescriptorForType();
            long seconds = (long) message.getField(descriptor.findFieldByName("seconds"));
            int nanos = (int) message.getField(descriptor.findFieldByName("nanos"));
            Instant instant = Instant.ofEpochSecond(seconds, nanos);
            return LocalDateTime.ofInstant(instant, ZoneOffset.UTC).format(TIMESTAMP_FORMATTER);
          } else if (messageName.equals("TimestampPicos")) {
            Descriptor descriptor = message.getDescriptorForType();
            long seconds = (long) message.getField(descriptor.findFieldByName("seconds"));
            long picoseconds = (long) message.getField(descriptor.findFieldByName("picoseconds"));

            // Convert to ISO timestamp string with picoseconds
            Instant instant = Instant.ofEpochSecond(seconds);
            String baseTimestamp = instant.toString(); // "2024-01-15T10:30:45Z"

            // Format picoseconds as 12-digit string
            String picosPart = String.format("%012d", picoseconds);

            // Insert before 'Z': "2024-01-15T10:30:45Z" → "2024-01-15T10:30:45.123456789012Z"
            return baseTimestamp.replace("Z", "." + picosPart + "Z");
          } else {
            throw new RuntimeException(
                "Not implemented yet " + fieldDescriptor.getMessageType().getFullName());
          }
        } else {
          return fieldValue.toString();
        }

      case DATE:
        if (isProtoFieldTypeInteger(fieldDescriptor.getType())) {
          int intDate = Integer.parseInt(fieldValue.toString());
          return LocalDate.ofEpochDay(intDate).toString();
        } else {
          return fieldValue.toString();
        }
      case NUMERIC:
        switch (fieldDescriptor.getType()) {
          case BYTES:
            ByteString numericByteString = (ByteString) fieldValue;
            return BigDecimalByteStringEncoder.decodeNumericByteString(numericByteString)
                .stripTrailingZeros()
                .toString();
          default:
            return fieldValue.toString();
        }
      case BIGNUMERIC:
        switch (fieldDescriptor.getType()) {
          case BYTES:
            ByteString numericByteString = (ByteString) fieldValue;
            return BigDecimalByteStringEncoder.decodeBigNumericByteString(numericByteString)
                .stripTrailingZeros()
                .toString();
          default:
            return fieldValue.toString();
        }

      case DATETIME:
        if (isProtoFieldTypeInteger(fieldDescriptor.getType())) {
          long packedDateTime = Long.valueOf(fieldValue.toString());
          return CivilTimeEncoder.decodePacked64DatetimeMicrosAsJavaTime(packedDateTime)
              .format(BigQueryUtils.BIGQUERY_DATETIME_FORMATTER);
        } else {
          return fieldValue.toString();
        }

      case TIME:
        if (isProtoFieldTypeInteger(fieldDescriptor.getType())) {
          long packedTime = Long.valueOf(fieldValue.toString());
          return CivilTimeEncoder.decodePacked64TimeMicrosAsJavaTime(packedTime).toString();
        } else {
          return fieldValue.toString();
        }
      case STRUCT:
        return useSetF
            ? tableRowFromMessageUseSetF(
                schemaInformation, (Message) fieldValue, false, includeField, prefix)
            : tableRowFromMessageNoF(
                schemaInformation, (Message) fieldValue, false, includeField, prefix);
      default:
        return fieldValue.toString();
    }
  }

  private static boolean isProtoFieldTypeInteger(FieldDescriptor.Type type) {
    switch (type) {
      case INT32:
      case INT64:
      case UINT32:
      case UINT64:
      case SFIXED32:
      case SFIXED64:
      case SINT64:
        return true;
      default:
        return false;
    }
  }
}
