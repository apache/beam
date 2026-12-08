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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.iceberg.data.IdentityPartitionConverters.convertConstant;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Maps;
import org.apache.iceberg.ChangelogScanTask;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.GenericDataUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.checkerframework.checker.nullness.qual.Nullable;

class PartitionUtils {
  private static final Pattern HOUR = Pattern.compile("^hour\\(([a-zA-Z0-9_-]+)\\)$");
  private static final Pattern DAY = Pattern.compile("^day\\(([a-zA-Z0-9_-]+)\\)$");
  private static final Pattern MONTH = Pattern.compile("^month\\(([a-zA-Z0-9_-]+)\\)$");
  private static final Pattern YEAR = Pattern.compile("^year\\(([a-zA-Z0-9_-]+)\\)$");
  private static final Pattern TRUNCATE =
      Pattern.compile("^truncate\\(([a-zA-Z0-9_-]+),\\s*(\\d+)\\)$");
  private static final Pattern BUCKET =
      Pattern.compile("^bucket\\(([a-zA-Z0-9_-]+),\\s*(\\d+)\\)$");
  private static final Pattern VOID = Pattern.compile("^void\\(([^)]+)\\)$");
  private static final Pattern IDENTITY = Pattern.compile("^([a-zA-Z0-9_-]+)$");

  private static final Map<
          Pattern, BiFunction<PartitionSpec.Builder, Matcher, PartitionSpec.Builder>>
      TRANSFORMATIONS =
          ImmutableMap.of(
              HOUR,
              (builder, matcher) -> builder.hour(checkStateNotNull(matcher.group(1))),
              DAY,
              (builder, matcher) -> builder.day(checkStateNotNull(matcher.group(1))),
              MONTH,
              (builder, matcher) -> builder.month(checkStateNotNull(matcher.group(1))),
              YEAR,
              (builder, matcher) -> builder.year(checkStateNotNull(matcher.group(1))),
              TRUNCATE,
              (builder, matcher) ->
                  builder.truncate(
                      checkStateNotNull(matcher.group(1)),
                      Integer.parseInt(checkStateNotNull(matcher.group(2)))),
              BUCKET,
              (builder, matcher) ->
                  builder.bucket(
                      checkStateNotNull(matcher.group(1)),
                      Integer.parseInt(checkStateNotNull(matcher.group(2)))),
              VOID,
              (builder, matcher) -> builder.alwaysNull(checkStateNotNull(matcher.group(1))),
              IDENTITY,
              (builder, matcher) -> builder.identity(checkStateNotNull(matcher.group(1))));

  static PartitionSpec toPartitionSpec(
      @Nullable List<String> fields, org.apache.beam.sdk.schemas.Schema beamSchema) {
    return toPartitionSpec(fields, IcebergUtils.beamSchemaToIcebergSchema(beamSchema));
  }

  static PartitionSpec toPartitionSpec(@Nullable List<String> fields, Schema schema) {
    if (fields == null) {
      return PartitionSpec.unpartitioned();
    }
    PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);

    for (String field : fields) {
      boolean matched = false;
      for (Map.Entry<Pattern, BiFunction<PartitionSpec.Builder, Matcher, PartitionSpec.Builder>>
          entry : TRANSFORMATIONS.entrySet()) {
        Matcher matcher = entry.getKey().matcher(field);
        if (matcher.find()) {
          builder = entry.getValue().apply(builder, matcher);
          matched = true;
          break;
        }
      }
      if (!matched) {
        throw new IllegalArgumentException(
            "Could not find a partition transform for '" + field + "'.");
      }
    }

    return builder.build();
  }

  private static final Map<Pattern, Function<Matcher, Term>> TERMS =
      ImmutableMap.of(
          HOUR,
          matcher -> Expressions.hour(checkStateNotNull(matcher.group(1))),
          DAY,
          matcher -> Expressions.day(checkStateNotNull(matcher.group(1))),
          MONTH,
          matcher -> Expressions.month(checkStateNotNull(matcher.group(1))),
          YEAR,
          matcher -> Expressions.year(checkStateNotNull(matcher.group(1))),
          TRUNCATE,
          matcher ->
              Expressions.truncate(
                  checkStateNotNull(matcher.group(1)),
                  Integer.parseInt(checkStateNotNull(matcher.group(2)))),
          BUCKET,
          matcher ->
              Expressions.bucket(
                  checkStateNotNull(matcher.group(1)),
                  Integer.parseInt(checkStateNotNull(matcher.group(2)))),
          IDENTITY,
          matcher -> Expressions.ref(checkStateNotNull(matcher.group(1))));

  static Term toIcebergTerm(String field) {
    for (Map.Entry<Pattern, Function<Matcher, Term>> entry : TERMS.entrySet()) {
      Matcher matcher = entry.getKey().matcher(field);
      if (matcher.find()) {
        return entry.getValue().apply(matcher);
      }
    }

    throw new IllegalArgumentException("Could not find a partition term for '" + field + "'.");
  }

  /**
   * Reads a partition tuple written by {@link SingleValueParser#toJson}. That method writes NaN and
   * infinite values as quoted strings and {@link SingleValueParser#fromJson} rejects them, so this
   * turns them back into numbers first.
   */
  static StructLike partitionFromJson(Types.StructType partitionType, String json) {
    return JsonUtil.parse(
        json,
        node -> {
          ObjectNode tuple = (ObjectNode) node;
          for (Types.NestedField field : partitionType.fields()) {
            String id = String.valueOf(field.fieldId());
            boolean isFloatingPoint =
                field.type().typeId() == Type.TypeID.FLOAT
                    || field.type().typeId() == Type.TypeID.DOUBLE;
            if (isFloatingPoint && tuple.path(id).isTextual()) {
              tuple.put(id, Double.parseDouble(tuple.get(id).textValue()));
            }
          }
          return (StructLike) SingleValueParser.fromJson(partitionType, tuple);
        });
  }

  /**
   * Copied over from Apache Iceberg's <a
   * href="https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/util/PartitionUtil.java">PartitionUtil</a>.
   *
   * <p>Needed to accommodate CDC reads, where scans produce {@link ChangelogScanTask}s instead of
   * {@link ContentScanTask}s.
   */
  public static Map<Integer, ?> constantsMap(
      PartitionSpec spec, ContentFile<?> file, @Nullable Long dataSequenceNumber) {
    Preconditions.checkState(
        spec.specId() == file.specId(),
        "File spec ID (%s) does not match PartitionSpec ID (%s)",
        file.specId(),
        spec.specId());
    StructLike partitionData = file.partition();

    // use java.util.HashMap because partition data may contain null values
    Map<Integer, Object> idToConstant = Maps.newHashMap();

    // add first_row_id as _row_id
    if (file.firstRowId() != null) {
      idToConstant.put(
          MetadataColumns.ROW_ID.fieldId(),
          convertConstant(Types.LongType.get(), file.firstRowId()));
    }

    // When reconstructing a DataFile, we lose the ability to attach its dataSequenceNumber,
    // so we pipe it along the util methods to include it here.
    dataSequenceNumber =
        dataSequenceNumber != null ? dataSequenceNumber : file.dataSequenceNumber();
    idToConstant.put(
        MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId(),
        convertConstant(Types.LongType.get(), dataSequenceNumber));

    // add _file
    idToConstant.put(
        MetadataColumns.FILE_PATH.fieldId(),
        convertConstant(Types.StringType.get(), file.location()));

    // add _spec_id
    idToConstant.put(
        MetadataColumns.SPEC_ID.fieldId(), convertConstant(Types.IntegerType.get(), file.specId()));

    List<Types.NestedField> partitionFields = spec.partitionType().fields();
    List<PartitionField> fields = spec.fields();
    for (int pos = 0; pos < fields.size(); pos += 1) {
      PartitionField field = fields.get(pos);
      if (field.transform().isIdentity()) {
        Type type = partitionFields.get(pos).type();
        Object value = partitionData.get(pos, Object.class);
        // convertConstant has no nanos case, and filters fail on the Long it leaves
        Object converted =
            type.typeId() == Type.TypeID.TIMESTAMP_NANO
                ? GenericDataUtil.internalToGeneric(type, value)
                : convertConstant(type, value);
        idToConstant.put(field.sourceId(), converted);
      }
    }

    return idToConstant;
  }
}
