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
package org.apache.beam.sdk.io.iceberg;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_DATE;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_TIME;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.chrono.IsoChronology;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.FixedPrecisionNumeric;
import org.apache.beam.sdk.schemas.logicaltypes.Geography;
import org.apache.beam.sdk.schemas.logicaltypes.Geometry;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NullType;
import org.apache.beam.sdk.schemas.logicaltypes.PassThroughLogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.util.construction.TransformUpgrader;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.TableIdentifierParser;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.UUIDUtil;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTime;
import org.joda.time.Instant;

/** Utilities for converting between Beam and Iceberg types, made public for user's convenience. */
public class IcebergUtils {
  private IcebergUtils() {}

  @Internal
  public static boolean isMainBranch(@Nullable String branch) {
    return branch == null || SnapshotRef.MAIN_BRANCH.equals(branch);
  }

  @Internal
  public static void validateBranchName(@Nullable String branch) {
    checkArgument(branch == null || !branch.isBlank(), "Iceberg branch name cannot be blank");
  }

  /** Returns the branch head, or null if main has no snapshots yet. */
  @Internal
  public static @Nullable Snapshot branchHead(Table table, @Nullable String branch) {
    if (branch == null || SnapshotRef.MAIN_BRANCH.equals(branch)) {
      return table.currentSnapshot();
    }
    SnapshotRef ref =
        checkArgumentNotNull(
            table.refs().get(branch),
            "Branch '%s' does not exist on table %s",
            branch,
            table.name());
    checkArgument(ref.isBranch(), "'%s' is a tag, not a branch on table %s", branch, table.name());
    return checkStateNotNull(
        table.snapshot(ref.snapshotId()),
        "Cannot load snapshot %s for branch '%s' on table %s",
        ref.snapshotId(),
        branch,
        table.name());
  }

  @Internal
  public static void commitToBranch(
      Table table, SnapshotUpdate<?> update, @Nullable String branch) {
    if (branch != null && !isMainBranch(branch)) {
      update.toBranch(branch);
      // Iceberg can recreate a missing branch from main. Check after each metadata refresh,
      // including retries, in case someone dropped the branch while we were writing.
      update.validateWith(ancestors -> branchHead(table, branch) != null);
    }
    update.commit();
  }

  private static final Map<Schema.TypeName, Type> BEAM_TYPES_TO_ICEBERG_TYPES =
      ImmutableMap.<Schema.TypeName, Type>builder()
          .put(Schema.TypeName.BOOLEAN, Types.BooleanType.get())
          .put(Schema.TypeName.INT32, Types.IntegerType.get())
          .put(Schema.TypeName.INT64, Types.LongType.get())
          .put(Schema.TypeName.FLOAT, Types.FloatType.get())
          .put(Schema.TypeName.DOUBLE, Types.DoubleType.get())
          .put(Schema.TypeName.STRING, Types.StringType.get())
          .put(Schema.TypeName.BYTES, Types.BinaryType.get())
          .put(Schema.TypeName.DATETIME, Types.TimestampType.withZone())
          .build();

  private static final Map<String, Type> BEAM_LOGICAL_TYPES_TO_ICEBERG_TYPES =
      ImmutableMap.<String, Type>builder()
          .put(SqlTypes.DATE.getIdentifier(), Types.DateType.get())
          .put(SqlTypes.TIME.getIdentifier(), Types.TimeType.get())
          .put(SqlTypes.UUID.getIdentifier(), Types.UUIDType.get())
          .put(MicrosInstant.IDENTIFIER, Types.TimestampType.withZone())
          .put(NanosInstant.IDENTIFIER, Types.TimestampNanoType.withZone())
          .put(EnumerationType.IDENTIFIER, Types.StringType.get())
          .put(NullType.IDENTIFIER, Types.UnknownType.get())
          .build();

  /** The Java type a Row holds for each logical type that an Iceberg column maps to. */
  private static final Map<String, Class<?>> LOGICAL_TYPE_VALUE_CLASSES =
      ImmutableMap.<String, Class<?>>builder()
          .put(SqlTypes.DATE.getIdentifier(), LocalDate.class)
          .put(SqlTypes.TIME.getIdentifier(), LocalTime.class)
          .put(SqlTypes.DATETIME.getIdentifier(), LocalDateTime.class)
          .put(Timestamp.IDENTIFIER, java.time.Instant.class)
          .build();

  private static final DateTimeFormatter TIMESTAMP_SPACE_FORMATTER =
      new DateTimeFormatterBuilder()
          .parseCaseInsensitive()
          .append(ISO_LOCAL_DATE)
          .appendLiteral(' ')
          .append(ISO_LOCAL_TIME)
          .toFormatter()
          .withResolverStyle(ResolverStyle.STRICT)
          .withChronology(IsoChronology.INSTANCE);

  private static final DateTimeFormatter TIMESTAMPTZ_SPACE_FORMATTER =
      new DateTimeFormatterBuilder()
          .append(TIMESTAMP_SPACE_FORMATTER)
          .parseLenient()
          .appendOffsetId()
          .parseStrict()
          .toFormatter()
          .withResolverStyle(ResolverStyle.STRICT)
          .withChronology(IsoChronology.INSTANCE);

  // Parse timestamptz strings that end with a space and a zone ID instead of an offset, e.g.
  // "2024-10-08T13:18:20.053 UTC" and "2024-10-08 13:18:20.053 America/New_York".
  private static final DateTimeFormatter TIMESTAMPTZ_ZONE_ID_FORMATTER =
      zoneIdFormatter(ISO_LOCAL_DATE_TIME);

  private static final DateTimeFormatter TIMESTAMPTZ_SPACE_ZONE_ID_FORMATTER =
      zoneIdFormatter(TIMESTAMP_SPACE_FORMATTER);

  private static DateTimeFormatter zoneIdFormatter(DateTimeFormatter localDateTimeFormatter) {
    return new DateTimeFormatterBuilder()
        .append(localDateTimeFormatter)
        .appendLiteral(' ')
        .parseCaseSensitive()
        .appendZoneRegionId()
        .toFormatter()
        .withResolverStyle(ResolverStyle.STRICT)
        .withChronology(IsoChronology.INSTANCE);
  }

  /** Iceberg's nanosecond timestamps are a long of nanoseconds from the epoch. */
  private static final java.time.Instant MIN_NANOS =
      java.time.Instant.ofEpochSecond(0, Long.MIN_VALUE);

  private static final java.time.Instant MAX_NANOS =
      java.time.Instant.ofEpochSecond(0, Long.MAX_VALUE);

  private static Schema.FieldType icebergTypeToBeamFieldType(
      final Type type, @Nullable String updateCompatibilityVersion) {
    switch (type.typeId()) {
      case BOOLEAN:
        return Schema.FieldType.BOOLEAN;
      case INTEGER:
        return Schema.FieldType.INT32;
      case LONG:
        return Schema.FieldType.INT64;
      case FLOAT:
        return Schema.FieldType.FLOAT;
      case DOUBLE:
        return Schema.FieldType.DOUBLE;
      case DATE:
        return Schema.FieldType.logicalType(SqlTypes.DATE);
      case TIME:
        return Schema.FieldType.logicalType(SqlTypes.TIME);
      case TIMESTAMP:
        Types.TimestampType ts = (Types.TimestampType) type.asPrimitiveType();
        if (ts.shouldAdjustToUTC()) {
          // timestamptz. The micros-precision Timestamp logical type preserves microseconds, while
          // the legacy DATETIME (joda) mapping truncates to millis. Gated for update compatibility.
          if (updateCompatibilityVersion != null
              && !updateCompatibilityVersion.isEmpty()
              && TransformUpgrader.compareVersions(updateCompatibilityVersion, "2.76.0") < 0) {
            return Schema.FieldType.DATETIME;
          }
          return Schema.FieldType.logicalType(Timestamp.MICROS);
        }
        return Schema.FieldType.logicalType(SqlTypes.DATETIME);
      case TIMESTAMP_NANO:
        return ((Types.TimestampNanoType) type).shouldAdjustToUTC()
            ? Schema.FieldType.logicalType(Timestamp.NANOS)
            : Schema.FieldType.logicalType(org.apache.beam.sdk.schemas.logicaltypes.DateTime.NANOS);
      case STRING:
        return Schema.FieldType.STRING;
      case UUID:
      case BINARY:
      case FIXED:
        return Schema.FieldType.BYTES;
      case DECIMAL:
        return Schema.FieldType.DECIMAL;
      case UNKNOWN:
        // always nullable, also as a list element or map value
        return Schema.FieldType.logicalType(new NullType()).withNullable(true);
      case GEOMETRY:
        return Schema.FieldType.logicalType(Geometry.of(((Types.GeometryType) type).crs()));
      case GEOGRAPHY:
        Types.GeographyType geography = (Types.GeographyType) type;
        return Schema.FieldType.logicalType(
            Geography.of(
                geography.crs(), Geography.EdgeAlgorithm.valueOf(geography.algorithm().name())));
      case STRUCT:
        return Schema.FieldType.row(
            icebergStructTypeToBeamSchema(type.asStructType(), updateCompatibilityVersion));
      case LIST:
        Types.ListType listType = type.asListType();
        Schema.FieldType elementType =
            icebergTypeToBeamFieldType(listType.elementType(), updateCompatibilityVersion);
        return Schema.FieldType.array(
            elementType.withNullable(
                nullableIfOptional(listType.isElementOptional(), updateCompatibilityVersion)));
      case MAP:
        Types.MapType mapType = type.asMapType();
        Schema.FieldType valueType =
            icebergTypeToBeamFieldType(mapType.valueType(), updateCompatibilityVersion);
        return Schema.FieldType.map(
            icebergTypeToBeamFieldType(mapType.keyType(), updateCompatibilityVersion),
            valueType.withNullable(
                nullableIfOptional(mapType.isValueOptional(), updateCompatibilityVersion)));
      default:
        throw new RuntimeException("Unrecognized Iceberg Type: " + type.typeId());
    }
  }

  /**
   * Whether an optional list element or map value maps to a nullable Beam type. Before 2.80.0 it
   * did not, and a pipeline updated from an earlier version keeps that encoding.
   */
  private static boolean nullableIfOptional(
      boolean optional, @Nullable String updateCompatibilityVersion) {
    if (!optional) {
      return false;
    }
    return updateCompatibilityVersion == null
        || updateCompatibilityVersion.isEmpty()
        || TransformUpgrader.compareVersions(updateCompatibilityVersion, "2.80.0") >= 0;
  }

  private static Schema.Field icebergFieldToBeamField(
      final Types.NestedField field, @Nullable String updateCompatibilityVersion) {
    return Schema.Field.of(
            field.name(), icebergTypeToBeamFieldType(field.type(), updateCompatibilityVersion))
        .withNullable(field.isOptional());
  }

  /** Converts an Iceberg {@link org.apache.iceberg.Schema} to a Beam {@link Schema}. */
  public static Schema icebergSchemaToBeamSchema(final org.apache.iceberg.Schema schema) {
    return icebergSchemaToBeamSchema(schema, null);
  }

  /**
   * Converts an Iceberg {@link org.apache.iceberg.Schema} to a Beam {@link Schema}, accounting for
   * update compatibility.
   */
  public static Schema icebergSchemaToBeamSchema(
      final org.apache.iceberg.Schema schema, @Nullable String updateCompatibilityVersion) {
    Schema.Builder builder = Schema.builder();
    for (Types.NestedField f : schema.columns()) {
      builder.addField(icebergFieldToBeamField(f, updateCompatibilityVersion));
    }
    return builder.build();
  }

  private static Schema icebergStructTypeToBeamSchema(
      final Types.StructType struct, @Nullable String updateCompatibilityVersion) {
    Schema.Builder builder = Schema.builder();
    for (Types.NestedField f : struct.fields()) {
      builder.addField(icebergFieldToBeamField(f, updateCompatibilityVersion));
    }
    return builder.build();
  }

  /**
   * Represents a {@link Type} and the most recent field ID used to build it.
   *
   * <p>Iceberg Schema fields are required to have unique IDs. This includes unique IDs for a {@link
   * org.apache.iceberg.types.Type.NestedType}'s components (e.g. {@link Types.ListType}'s
   * collection type, {@link Types.MapType}'s key type and value type, and {@link
   * Types.StructType}'s nested fields). The {@code maxId} in this object represents the most recent
   * ID used after building this type. This helps signal that the next {@link
   * org.apache.iceberg.types.Type.NestedType} we construct should have an ID greater than this one.
   */
  @VisibleForTesting
  static class TypeAndMaxId {
    int maxId;
    Type type;

    TypeAndMaxId(int id, Type object) {
      this.maxId = id;
      this.type = object;
    }
  }

  /**
   * Takes a Beam {@link Schema.FieldType} and an index intended as a starting point for Iceberg
   * {@link org.apache.iceberg.types.Type.NestedType}s. Returns an Iceberg {@link Type} and the
   * maximum index after building that type.
   *
   * <p>Returns this information in an {@link TypeAndMaxId} object.
   */
  @VisibleForTesting
  static TypeAndMaxId beamFieldTypeToIcebergFieldType(
      Schema.FieldType beamType, int nestedFieldId) {
    if (BEAM_TYPES_TO_ICEBERG_TYPES.containsKey(beamType.getTypeName())) {
      // we don't use nested field ID for primitive types. decrement it so the caller can use it for
      // other types.
      return new TypeAndMaxId(
          --nestedFieldId, BEAM_TYPES_TO_ICEBERG_TYPES.get(beamType.getTypeName()));
    } else if (beamType.getTypeName().isLogicalType()) {
      Schema.LogicalType<?, ?> logicalType = checkArgumentNotNull(beamType.getLogicalType());
      if (logicalType instanceof FixedPrecisionNumeric) {
        Row args = Preconditions.checkArgumentNotNull(logicalType.getArgument());
        Integer precision = Preconditions.checkArgumentNotNull(args.getInt32("precision"));
        Integer scale = Preconditions.checkArgumentNotNull(args.getInt32("scale"));
        return new TypeAndMaxId(--nestedFieldId, Types.DecimalType.of(precision, scale));
      }
      if (logicalType instanceof PassThroughLogicalType) {
        return beamFieldTypeToIcebergFieldType(logicalType.getBaseType(), nestedFieldId);
      }
      String logicalTypeIdentifier = logicalType.getIdentifier();
      @Nullable Type type = BEAM_LOGICAL_TYPES_TO_ICEBERG_TYPES.get(logicalTypeIdentifier);
      if (type == null) {
        boolean withZone = beamType.isLogicalType(Timestamp.IDENTIFIER);
        if (withZone || beamType.isLogicalType(SqlTypes.DATETIME.getIdentifier())) {
          // precision 7 to 9 creates a nanos column, and 0 to 6 a micros column
          if (holdsNanos(beamType)) {
            type =
                withZone
                    ? Types.TimestampNanoType.withZone()
                    : Types.TimestampNanoType.withoutZone();
          } else {
            type = withZone ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone();
          }
        } else if (beamType.isLogicalType(Geometry.IDENTIFIER)) {
          String crs = checkArgumentNotNull(logicalType.getArgument());
          // Iceberg can't read a ')' back from geometry(<crs>), and trims spaces
          checkArgument(
              !crs.contains(")") && crs.equals(crs.trim()),
              "Iceberg doesn't support a geometry CRS with ')' or leading or trailing spaces: '%s'",
              crs);
          type = Types.GeometryType.of(crs);
        } else if (beamType.isLogicalType(Geography.IDENTIFIER)) {
          Geography geography = (Geography) logicalType;
          String crs = geography.getCrs();
          // Iceberg can't read a comma back from geography(<crs>, <algorithm>), and trims spaces
          checkArgument(
              !crs.contains(",") && crs.equals(crs.trim()),
              "Iceberg doesn't support a geography CRS with a comma"
                  + " or leading or trailing spaces: '%s'",
              crs);
          type =
              Types.GeographyType.of(crs, EdgeAlgorithm.valueOf(geography.getAlgorithm().name()));
        } else {
          throw new RuntimeException("Unsupported Beam logical type " + logicalTypeIdentifier);
        }
      }
      return new TypeAndMaxId(--nestedFieldId, type);
    } else if (beamType.getTypeName().isCollectionType()) { // ARRAY or ITERABLE
      Schema.FieldType beamCollectionType =
          Preconditions.checkArgumentNotNull(beamType.getCollectionElementType());

      // nestedFieldId is reserved for the list's collection type.
      // we increment here because further nested fields should use unique ID's
      TypeAndMaxId listInfo =
          beamFieldTypeToIcebergFieldType(beamCollectionType, nestedFieldId + 1);
      Type icebergCollectionType = listInfo.type;

      boolean elementTypeIsNullable =
          Preconditions.checkArgumentNotNull(beamType.getCollectionElementType()).getNullable();

      Type listType =
          elementTypeIsNullable
              ? Types.ListType.ofOptional(nestedFieldId, icebergCollectionType)
              : Types.ListType.ofRequired(nestedFieldId, icebergCollectionType);

      return new TypeAndMaxId(listInfo.maxId, listType);
    } else if (beamType.getTypeName().isMapType()) { // MAP
      // key and value IDs need to be unique
      int keyId = nestedFieldId;
      int valueId = keyId + 1;

      // nested field IDs should be unique
      nestedFieldId = valueId + 1;
      Schema.FieldType beamKeyType = Preconditions.checkArgumentNotNull(beamType.getMapKeyType());
      TypeAndMaxId keyInfo = beamFieldTypeToIcebergFieldType(beamKeyType, nestedFieldId);
      Type icebergKeyType = keyInfo.type;

      nestedFieldId = keyInfo.maxId + 1;
      Schema.FieldType beamValueType =
          Preconditions.checkArgumentNotNull(beamType.getMapValueType());
      TypeAndMaxId valueInfo = beamFieldTypeToIcebergFieldType(beamValueType, nestedFieldId);
      Type icebergValueType = valueInfo.type;

      Type mapType =
          beamValueType.getNullable()
              ? Types.MapType.ofOptional(keyId, valueId, icebergKeyType, icebergValueType)
              : Types.MapType.ofRequired(keyId, valueId, icebergKeyType, icebergValueType);

      return new TypeAndMaxId(valueInfo.maxId, mapType);
    } else if (beamType.getTypeName().isCompositeType()) { // ROW
      // Nested field IDs need to be unique from the field that contains this StructType
      Schema nestedSchema = Preconditions.checkArgumentNotNull(beamType.getRowSchema());
      List<Types.NestedField> nestedFields = new ArrayList<>(nestedSchema.getFieldCount());

      int icebergFieldId = nestedFieldId;
      nestedFieldId = icebergFieldId + nestedSchema.getFieldCount();
      for (Schema.Field beamField : nestedSchema.getFields()) {
        TypeAndMaxId typeAndMaxId =
            beamFieldTypeToIcebergFieldType(beamField.getType(), nestedFieldId);
        Types.NestedField icebergField =
            Types.NestedField.of(
                icebergFieldId++,
                beamField.getType().getNullable(),
                beamField.getName(),
                typeAndMaxId.type);

        nestedFields.add(icebergField);
        nestedFieldId = typeAndMaxId.maxId + 1;
      }

      Type structType = Types.StructType.of(nestedFields);

      return new TypeAndMaxId(nestedFieldId - 1, structType);
    }

    return new TypeAndMaxId(nestedFieldId, Types.StringType.get());
  }

  /**
   * Converts a Beam {@link Schema} to an Iceberg {@link org.apache.iceberg.Schema}.
   *
   * <p>The following unsupported Beam types will be defaulted to {@link Types.StringType}:
   * <li>{@link Schema.TypeName.DECIMAL}
   */
  public static org.apache.iceberg.Schema beamSchemaToIcebergSchema(final Schema schema) {
    List<Types.NestedField> fields = new ArrayList<>(schema.getFieldCount());
    int nestedFieldId = schema.getFieldCount() + 1;
    int icebergFieldId = 1;
    for (Schema.Field beamField : schema.getFields()) {
      TypeAndMaxId typeAndMaxId =
          beamFieldTypeToIcebergFieldType(beamField.getType(), nestedFieldId);
      Types.NestedField icebergField =
          Types.NestedField.of(
              icebergFieldId++,
              beamField.getType().getNullable(),
              beamField.getName(),
              typeAndMaxId.type);

      fields.add(icebergField);
      nestedFieldId = typeAndMaxId.maxId + 1;
    }
    return new org.apache.iceberg.Schema(fields.toArray(new Types.NestedField[fields.size()]));
  }

  /** Converts a Beam {@link Row} to an Iceberg {@link Record}. */
  public static Record beamRowToIcebergRecord(org.apache.iceberg.Schema schema, Row row) {
    if (row.getSchema().getFieldCount() != schema.columns().size()) {
      throw new IllegalStateException(
          String.format(
              "Beam Row schema and Iceberg schema have different sizes.%n\tBeam Row columns: %s%n\tIceberg schema columns: %s",
              row.getSchema().getFieldNames(),
              schema.columns().stream().map(Types.NestedField::name).collect(Collectors.toList())));
    }
    return copyRowIntoRecord(GenericRecord.create(schema), row);
  }

  private static Record copyRowIntoRecord(Record baseRecord, Row value) {
    Record rec = baseRecord.copy();
    for (Types.NestedField f : rec.struct().fields()) {
      copyFieldIntoRecord(rec, f, value);
    }
    return rec;
  }

  private static void copyFieldIntoRecord(Record rec, Types.NestedField field, Row value) {
    String name = field.name();
    switch (field.type().typeId()) {
      case BOOLEAN:
        Optional.ofNullable(value.getBoolean(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case INTEGER:
        Optional.ofNullable(value.getInt32(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case LONG:
        Optional.ofNullable(value.getInt64(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case FLOAT:
        Optional.ofNullable(value.getFloat(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case DOUBLE:
        Optional.ofNullable(value.getDouble(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case DATE:
        Optional.ofNullable(value.getLogicalTypeValue(name, LocalDate.class))
            .ifPresent(v -> rec.setField(name, v));
        break;
      case TIME:
        Optional.ofNullable(value.getLogicalTypeValue(name, LocalTime.class))
            .ifPresent(v -> rec.setField(name, v));
        break;
      case TIMESTAMP:
      case TIMESTAMP_NANO:
        Object val = value.getValue(name);
        if (val == null) {
          break;
        }
        rec.setField(name, getIcebergTimestampValue(name, field.type(), val));
        break;
      case STRING:
        Object beamValue = value.getValue(name);
        if (beamValue instanceof EnumerationType.Value) { // EnumerationType
          EnumerationType enumType =
              value.getSchema().getField(name).getType().getLogicalType(EnumerationType.class);
          rec.setField(name, enumType.toString((EnumerationType.Value) beamValue));
        } else { // FieldType.STRING, or a String-backed PassThroughLogicalType
          Optional.ofNullable((String) beamValue).ifPresent(v -> rec.setField(name, v));
        }
        break;
      case UUID:
        Object uuid = value.getValue(name);
        if (uuid != null) {
          rec.setField(name, uuid instanceof UUID ? uuid : UUIDUtil.convert((byte[]) uuid));
        }
        break;
      case FIXED:
        Optional.ofNullable(value.getBytes(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case BINARY:
      case GEOMETRY:
      case GEOGRAPHY:
        Optional.ofNullable(value.getBytes(name))
            .ifPresent(v -> rec.setField(name, ByteBuffer.wrap(v)));
        break;
      case DECIMAL:
        Optional.ofNullable(value.getDecimal(name)).ifPresent(v -> rec.setField(name, v));
        break;
      case STRUCT:
        Optional.ofNullable(value.getRow(name))
            .ifPresent(
                row ->
                    rec.setField(
                        name,
                        copyRowIntoRecord(GenericRecord.create(field.type().asStructType()), row)));
        break;
      case LIST:
      case MAP:
        Optional.ofNullable(toIcebergValue(name, field.type(), value.getValue(name)))
            .ifPresent(v -> rec.setField(name, v));
        break;
      default:
        // no conversion for this type, so only a null can be written
        if (value.getValue(name) != null) {
          throw new UnsupportedOperationException(
              String.format(
                  "Cannot write field '%s': Iceberg type %s is not supported.",
                  name, field.type()));
        }
        break;
    }
  }

  /** Converts a Beam value to the form Iceberg expects, recursing through lists and maps. */
  private static @Nullable Object toIcebergValue(
      String name, Type type, @Nullable Object beamValue) {
    if (beamValue == null) {
      return null;
    }
    switch (type.typeId()) {
      case TIMESTAMP:
      case TIMESTAMP_NANO:
        return getIcebergTimestampValue(name, type, beamValue);
      case UUID:
        return beamValue instanceof UUID ? beamValue : UUIDUtil.convert((byte[]) beamValue);
      case BINARY:
      case GEOMETRY:
      case GEOGRAPHY:
        return ByteBuffer.wrap((byte[]) beamValue);
      case STRUCT:
        return beamRowToIcebergRecord(type.asStructType().asSchema(), (Row) beamValue);
      case LIST:
        Types.ListType listType = type.asListType();
        Type elementType = listType.elementType();
        Iterable<?> beamList = (Iterable<?>) beamValue;
        if (!needsConversion(elementType)) {
          checkArgument(
              listType.isElementOptional() || !Iterables.contains(beamList, null),
              NULL_LIST_ELEMENT_WRITE_MESSAGE,
              name);
          return beamValue;
        }
        List<@Nullable Object> icebergList = new ArrayList<>();
        for (Object element : beamList) {
          checkArgument(
              element != null || listType.isElementOptional(),
              NULL_LIST_ELEMENT_WRITE_MESSAGE,
              name);
          icebergList.add(toIcebergValue(name, elementType, element));
        }
        return icebergList;
      case MAP:
        Types.MapType mapType = type.asMapType();
        Map<?, ?> beamMap = (Map<?, ?>) beamValue;
        if (!needsConversion(mapType.keyType()) && !needsConversion(mapType.valueType())) {
          checkArgument(
              mapType.isValueOptional() || !Iterables.contains(beamMap.values(), null),
              NULL_MAP_VALUE_WRITE_MESSAGE,
              name);
          return beamValue;
        }
        Map<Object, @Nullable Object> icebergMap = new HashMap<>();
        for (Map.Entry<?, ?> entry : beamMap.entrySet()) {
          checkArgument(
              entry.getValue() != null || mapType.isValueOptional(),
              NULL_MAP_VALUE_WRITE_MESSAGE,
              name);
          icebergMap.put(
              checkStateNotNull(toIcebergValue(name, mapType.keyType(), entry.getKey())),
              toIcebergValue(name, mapType.valueType(), entry.getValue()));
        }
        return icebergMap;
      default:
        return beamValue;
    }
  }

  private static final String NULL_LIST_ELEMENT_WRITE_MESSAGE =
      "Received a null list element in field '%s'; the table requires its list elements.";
  private static final String NULL_MAP_VALUE_WRITE_MESSAGE =
      "Received a null map value in field '%s'; the table requires its map values.";

  /** Whether {@link #toIcebergValue} converts values of this type. */
  private static boolean needsConversion(Type type) {
    Type.TypeID id = type.typeId();
    return type.isNestedType()
        || id == Type.TypeID.TIMESTAMP
        || id == Type.TypeID.TIMESTAMP_NANO
        || id == Type.TypeID.UUID
        || id == Type.TypeID.BINARY
        || id == Type.TypeID.GEOMETRY
        || id == Type.TypeID.GEOGRAPHY;
  }

  /** A Beam value for a nanos timestamp field, as Iceberg's internal nanos from the epoch. */
  static long timestampNanos(String name, Type type, Object beamValue) {
    Object value = getIcebergTimestampValue(name, type, beamValue);
    return value instanceof OffsetDateTime
        ? DateTimeUtil.nanosFromTimestamptz((OffsetDateTime) value)
        : DateTimeUtil.nanosFromTimestamp((LocalDateTime) value);
  }

  /**
   * Returns the value for field {@code name} of an Iceberg timestamp.
   *
   * <p>If `timestamp`, we resolve incoming values to a {@link LocalDateTime}.
   *
   * <p>If `timestamptz`, we resolve to a UTC {@link OffsetDateTime}. Iceberg already resolves all
   * incoming timestamps to UTC, so there is no harm in doing it from our side.
   *
   * <p>Valid types are:
   *
   * <ul>
   *   <li>{@link SqlTypes.DATETIME} --> {@link LocalDateTime}
   *   <li>{@link Schema.FieldType.DATETIME} --> {@link Instant}
   *   <li>{@link Schema.FieldType.INT64} --> {@link Long}
   *   <li>{@link Schema.FieldType.STRING} --> {@link String}
   * </ul>
   *
   * <p>{@code timestamp_ns} and {@code timestamptz_ns} take the same types except INT64, and refuse
   * a value outside their range.
   */
  private static Object getIcebergTimestampValue(String name, Type type, Object beamValue) {
    boolean nanos = type.typeId() == Type.TypeID.TIMESTAMP_NANO;
    if (nanos && beamValue instanceof Long) {
      throw new UnsupportedOperationException(
          String.format(
              "Cannot write field '%s': INT64 values are not supported for Iceberg type %s. "
                  + "Use a timestamp type such as Timestamp.NANOS.",
              name, type));
    }
    boolean shouldAdjustToUtc =
        nanos
            ? ((Types.TimestampNanoType) type).shouldAdjustToUTC()
            : ((Types.TimestampType) type).shouldAdjustToUTC();
    Object icebergValue;
    // timestamptz
    if (shouldAdjustToUtc) {
      if (beamValue instanceof java.time.Instant) { // MicrosInstant
        icebergValue = ((java.time.Instant) beamValue).atOffset(ZoneOffset.UTC);
      } else if (beamValue instanceof LocalDateTime) { // SqlTypes.DATETIME
        icebergValue = OffsetDateTime.of((LocalDateTime) beamValue, ZoneOffset.UTC);
      } else if (beamValue instanceof Instant) { // FieldType.DATETIME
        icebergValue =
            DateTimeUtil.timestamptzFromMicros(((Instant) beamValue).getMillis() * 1000L);
      } else if (beamValue instanceof Long) { // FieldType.INT64
        icebergValue = DateTimeUtil.timestamptzFromMicros((Long) beamValue);
      } else if (beamValue instanceof String) { // FieldType.STRING
        String value = (String) beamValue;
        if (hasZoneId(value)) {
          icebergValue =
              ZonedDateTime.parse(
                      value,
                      hasSpaceSeparator(value)
                          ? TIMESTAMPTZ_SPACE_ZONE_ID_FORMATTER
                          : TIMESTAMPTZ_ZONE_ID_FORMATTER)
                  .withZoneSameInstant(ZoneOffset.UTC)
                  .toOffsetDateTime();
        } else {
          OffsetDateTime offsetDateTime =
              hasSpaceSeparator(value)
                  ? OffsetDateTime.parse(value, TIMESTAMPTZ_SPACE_FORMATTER)
                  : OffsetDateTime.parse(value);
          icebergValue = offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC);
        }
      } else {
        throw new UnsupportedOperationException(
            "Unsupported Beam type for Iceberg timestamp with timezone: " + beamValue.getClass());
      }
    } else {
      // timestamp
      if (beamValue instanceof java.time.Instant) { // MicrosInstant
        icebergValue = LocalDateTime.ofInstant((java.time.Instant) beamValue, ZoneOffset.UTC);
      } else if (beamValue instanceof LocalDateTime) { // SqlType.DATETIME
        icebergValue = beamValue;
      } else if (beamValue instanceof Instant) { // FieldType.DATETIME
        icebergValue = DateTimeUtil.timestampFromMicros(((Instant) beamValue).getMillis() * 1000L);
      } else if (beamValue instanceof Long) { // FieldType.INT64
        icebergValue = DateTimeUtil.timestampFromMicros((Long) beamValue);
      } else if (beamValue instanceof String) { // FieldType.STRING
        String value = (String) beamValue;
        icebergValue =
            hasSpaceSeparator(value)
                ? LocalDateTime.parse(value, TIMESTAMP_SPACE_FORMATTER)
                : LocalDateTime.parse(value);
      } else {
        throw new UnsupportedOperationException(
            "Unsupported Beam type for Iceberg timestamp with timezone: " + beamValue.getClass());
      }
    }
    if (nanos) {
      java.time.Instant instant =
          shouldAdjustToUtc
              ? ((OffsetDateTime) icebergValue).toInstant()
              : ((LocalDateTime) icebergValue).toInstant(ZoneOffset.UTC);
      if (instant.isBefore(MIN_NANOS) || instant.isAfter(MAX_NANOS)) {
        throw new IllegalArgumentException(
            String.format(
                "Cannot write field '%s': %s is outside the range of Iceberg type %s, %s to %s.",
                name, icebergValue, type, MIN_NANOS, MAX_NANOS));
      }
    }
    return icebergValue;
  }

  private static boolean hasSpaceSeparator(String timestamp) {
    return timestamp.length() > 10 && timestamp.charAt(10) == ' ';
  }

  // A space after the date and time, as in "2024-10-08 13:18:20.053 UTC", comes before a zone ID.
  private static boolean hasZoneId(String timestamp) {
    return timestamp.lastIndexOf(' ') > 10;
  }

  /** Converts a {@link StructLike} to a Beam {@link Row}. */
  public static Row structToRow(Schema schema, StructLike struct) {
    checkState(
        schema.getFieldCount() == struct.size(),
        "Struct of size %s does not match expected schema size %s",
        struct.size(),
        schema.getFieldCount());
    List<@Nullable Object> values = new ArrayList<>(schema.getFieldCount());
    for (int i = 0; i < schema.getFieldCount(); i++) {
      Schema.Field field = schema.getField(i);
      @Nullable Object icebergValue = struct.get(i, Object.class);
      addIcebergValue(values, field, icebergValue);
    }
    return Row.withSchema(schema).attachValues(values);
  }

  /** Converts an Iceberg {@link Record} to a Beam {@link Row}. */
  public static Row icebergRecordToBeamRow(Schema schema, Record record) {
    List<@Nullable Object> values = new ArrayList<>(schema.getFieldCount());
    for (Schema.Field field : schema.getFields()) {
      @Nullable Object icebergValue = record.getField(field.getName());
      addIcebergValue(values, field, icebergValue);
    }
    return Row.withSchema(schema).attachValues(values);
  }

  /**
   * Converts an Iceberg value and adds it to {@code values}. The values are attached to a Row
   * without the checks and conversions in {@link Row.Builder#build()}, so each one must already be
   * the type Beam stores for its field, such as a {@link org.joda.time.Instant} for {@link
   * Schema.FieldType#DATETIME}.
   */
  private static void addIcebergValue(
      List<@Nullable Object> values, Schema.Field field, @Nullable Object icebergValue) {
    boolean isNullable = field.getType().getNullable();
    if (icebergValue == null) {
      if (isNullable) {
        values.add(null);
        return;
      }
      throw new RuntimeException(
          String.format("Received null value for required field '%s'.", field.getName()));
    }
    values.add(toBeamValue(field.getName(), field.getType(), icebergValue));
  }

  // A read with an updateCompatibilityVersion below 2.80.0 maps optional elements and values to
  // non-null Beam types, so it refuses their nulls.
  private static final String NULL_ELEMENT_MESSAGE =
      "Received null value for %s in field '%s'. Reading null list elements and map values needs "
          + "updateCompatibilityVersion 2.80.0 or later (or unset), and a table that declares them "
          + "optional.";

  /** Converts an Iceberg value to the form Beam expects, recursing through lists and maps. */
  private static @Nullable Object toBeamValue(
      String fieldName, Schema.FieldType type, @Nullable Object icebergValue) {
    if (icebergValue == null) {
      checkArgument(type.getNullable(), NULL_ELEMENT_MESSAGE, type, fieldName);
      return null;
    }
    switch (type.getTypeName()) {
      case BYTE:
      case INT16:
      case INT32:
      case INT64:
      case DECIMAL: // Iceberg and Beam both use BigDecimal
      case FLOAT: // Iceberg and Beam both use float
      case DOUBLE: // Iceberg and Beam both use double
      case STRING: // Iceberg and Beam both use String
      case BOOLEAN: // Iceberg and Beam both use boolean
        return icebergValue;
      case ARRAY:
      case ITERABLE:
        checkState(
            icebergValue instanceof Iterable,
            "Expected Iterable type for field '%s' but received %s",
            fieldName,
            icebergValue.getClass());
        Schema.FieldType elementType = checkStateNotNull(type.getCollectionElementType());
        if (!needsConversion(elementType)) {
          checkArgument(
              elementType.getNullable() || !Iterables.contains((Iterable<?>) icebergValue, null),
              NULL_ELEMENT_MESSAGE,
              elementType,
              fieldName);
          return icebergValue;
        }
        List<@Nullable Object> beamList = new ArrayList<>();
        for (Object element : (Iterable<?>) icebergValue) {
          beamList.add(toBeamValue(fieldName, elementType, element));
        }
        return beamList;
      case MAP:
        checkState(
            icebergValue instanceof Map,
            "Expected Map type for field '%s' but received %s",
            fieldName,
            icebergValue.getClass());
        Schema.FieldType keyType = checkStateNotNull(type.getMapKeyType());
        Schema.FieldType valueType = checkStateNotNull(type.getMapValueType());
        if (!needsConversion(keyType) && !needsConversion(valueType)) {
          checkArgument(
              valueType.getNullable()
                  || !Iterables.contains(((Map<?, ?>) icebergValue).values(), null),
              NULL_ELEMENT_MESSAGE,
              valueType,
              fieldName);
          return icebergValue;
        }
        Map<Object, @Nullable Object> beamMap = new HashMap<>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) icebergValue).entrySet()) {
          beamMap.put(
              checkStateNotNull(toBeamValue(fieldName, keyType, entry.getKey())),
              toBeamValue(fieldName, valueType, entry.getValue()));
        }
        return beamMap;
      case DATETIME:
        // Iceberg uses a long for micros.
        // Beam DATETIME uses joda's Instant, which only supports millis,
        // so we do lose some precision here
        return getJodaInstant(icebergValue);
      case BYTES:
        // Beam uses byte[]. Iceberg represents `binary` as a ByteBuffer but `fixed` as a byte[].
        if (icebergValue instanceof UUID) {
          return UUIDUtil.convert((UUID) icebergValue);
        } else if (icebergValue instanceof ByteBuffer) {
          return ((ByteBuffer) icebergValue).array();
        } else if (icebergValue instanceof byte[]) {
          return (byte[]) icebergValue;
        } else {
          throw new UnsupportedOperationException(
              "Unsupported Iceberg type for Beam type BYTES: " + icebergValue.getClass());
        }
      case ROW:
        Schema nestedSchema =
            checkArgumentNotNull(
                type.getRowSchema(),
                "Corrupted schema: Row type did not have associated nested schema.");
        if (icebergValue instanceof Record) {
          return icebergRecordToBeamRow(nestedSchema, (Record) icebergValue);
        } else if (icebergValue instanceof StructLike) {
          return structToRow(nestedSchema, (StructLike) icebergValue);
        } else {
          throw new UnsupportedOperationException(
              "Unsupported row type: " + icebergValue.getClass());
        }
      case LOGICAL_TYPE:
        Object logicalValue = getLogicalTypeValue(icebergValue, type);
        // For the logical types Iceberg columns map to, a class check catches the values build()
        // would reject, without its round trip through the base type, which builds a Row for
        // every timestamp. Any other logical type gets that round trip.
        @SuppressWarnings("unchecked")
        Schema.LogicalType<Object, Object> logicalType =
            (Schema.LogicalType<Object, Object>) checkStateNotNull(type.getLogicalType());
        if (icebergValue instanceof ByteBuffer
            && logicalType.getBaseType().getTypeName() == Schema.TypeName.BYTES) {
          // Iceberg's binary value is the base value of a BYTES logical type, like a geometry
          return logicalType.toInputType(ByteBuffers.toByteArray((ByteBuffer) icebergValue));
        }
        @Nullable Class<?> valueClass = LOGICAL_TYPE_VALUE_CLASSES.get(logicalType.getIdentifier());
        return valueClass != null
            ? valueClass.cast(logicalValue)
            : logicalType.toInputType(logicalType.toBaseType(logicalValue));
      default:
        throw new UnsupportedOperationException("Unsupported Beam type: " + type.getTypeName());
    }
  }

  /** Whether {@link #toBeamValue} converts values of this type. */
  private static boolean needsConversion(Schema.FieldType type) {
    Schema.TypeName name = type.getTypeName();
    return name.isCollectionType()
        || name.isMapType()
        || name.isCompositeType()
        || name == Schema.TypeName.BYTES
        || name == Schema.TypeName.DATETIME
        || name == Schema.TypeName.LOGICAL_TYPE;
  }

  private static Instant getJodaInstant(Object icebergValue) {
    long micros;
    if (icebergValue instanceof OffsetDateTime) {
      micros = DateTimeUtil.microsFromTimestamptz((OffsetDateTime) icebergValue);
    } else if (icebergValue instanceof LocalDateTime) {
      micros = DateTimeUtil.microsFromTimestamp((LocalDateTime) icebergValue);
    } else if (icebergValue instanceof Long) {
      micros = (long) icebergValue;
    } else if (icebergValue instanceof String) {
      return DateTime.parse((String) icebergValue).toInstant();
    } else {
      throw new UnsupportedOperationException(
          "Unsupported Iceberg type for Beam type DATETIME: " + icebergValue.getClass());
    }
    return new Instant(micros / 1000L);
  }

  private static Object getLogicalTypeValue(Object icebergValue, Schema.FieldType type) {
    if (icebergValue instanceof String) {
      String strValue = (String) icebergValue;
      if (type.isLogicalType(SqlTypes.DATE.getIdentifier())) {
        return LocalDate.parse(strValue);
      } else if (type.isLogicalType(SqlTypes.TIME.getIdentifier())) {
        return LocalTime.parse(strValue);
      } else if (type.isLogicalType(SqlTypes.DATETIME.getIdentifier())) {
        return LocalDateTime.parse(strValue);
      } else if (type.isLogicalType(Timestamp.IDENTIFIER)) {
        return OffsetDateTime.parse(strValue).toInstant();
      }
    } else if (icebergValue instanceof Long) {
      if (type.isLogicalType(SqlTypes.TIME.getIdentifier())) {
        return DateTimeUtil.timeFromMicros((Long) icebergValue);
      } else if (type.isLogicalType(SqlTypes.DATETIME.getIdentifier())) {
        return holdsNanos(type)
            ? DateTimeUtil.timestampFromNanos((Long) icebergValue)
            : DateTimeUtil.timestampFromMicros((Long) icebergValue);
      } else if (type.isLogicalType(Timestamp.IDENTIFIER)) {
        // timestamptz stored as micros since epoch -> java.time.Instant (micros preserved).
        return (holdsNanos(type)
                ? DateTimeUtil.timestamptzFromNanos((Long) icebergValue)
                : DateTimeUtil.timestamptzFromMicros((Long) icebergValue))
            .toInstant();
      }
    } else if (icebergValue instanceof Integer
        && type.isLogicalType(SqlTypes.DATE.getIdentifier())) {
      return DateTimeUtil.dateFromDays((Integer) icebergValue);
    } else if (icebergValue instanceof OffsetDateTime) {
      OffsetDateTime odt = (OffsetDateTime) icebergValue;
      if (type.isLogicalType(SqlTypes.DATETIME.getIdentifier())) {
        return odt.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
      } else if (type.isLogicalType(Timestamp.IDENTIFIER)) {
        return odt.toInstant();
      }
    }
    // LocalDateTime, LocalDate, LocalTime
    return icebergValue;
  }

  /**
   * Whether a timestamp type has a precision of 7 to 9, so its column and Longs are nanos. A
   * DateTime without a precision, like SqlTypes.DATETIME, means micros.
   */
  private static boolean holdsNanos(Schema.FieldType type) {
    Object precision = checkStateNotNull(checkStateNotNull(type.getLogicalType()).getArgument());
    return precision instanceof Integer && (Integer) precision > 6;
  }

  /** Serializes a table identifier without losing dots or other special characters in each part. */
  public static String tableIdentifierToString(TableIdentifier tableIdentifier) {
    TableIdentifier identifier = checkArgumentNotNull(tableIdentifier);
    return requiresJsonTableIdentifier(identifier)
        ? TableIdentifierParser.toJson(identifier)
        : identifier.toString();
  }

  /** Parses either Iceberg's JSON table identifier representation or the legacy dotted form. */
  public static TableIdentifier parseTableIdentifier(String table) {
    if (looksLikeJsonObject(table)) {
      return TableIdentifierParser.fromJson(table);
    }

    return TableIdentifier.parse(table);
  }

  private static boolean looksLikeJsonObject(@Nullable String value) {
    if (value == null) {
      return false;
    }

    int start = 0;
    while (start < value.length() && Character.isWhitespace(value.charAt(start))) {
      start++;
    }
    if (start == value.length() || value.charAt(start) != '{') {
      return false;
    }

    int end = value.length() - 1;
    while (end >= 0 && Character.isWhitespace(value.charAt(end))) {
      end--;
    }

    return end >= 0 && value.charAt(end) == '}';
  }

  private static boolean requiresJsonTableIdentifier(TableIdentifier identifier) {
    if (looksLikeJsonObject(identifier.toString())) {
      return true;
    }

    for (String level : identifier.namespace().levels()) {
      if (level.contains(".")) {
        return true;
      }
    }

    return identifier.name().contains(".");
  }

  static <T> boolean isUnbounded(PCollection<T> input) {
    return input.isBounded().equals(PCollection.IsBounded.UNBOUNDED);
  }

  static boolean validDirectWriteLimit(@Nullable Integer directWriteByteLimit) {
    return directWriteByteLimit != null && directWriteByteLimit >= 0;
  }
}
