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
package org.apache.beam.sdk.schemas.logicaltypes;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.variant.Variant;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A portable logical type for semi-structured data ({@code beam:logical_type:variant:v1}).
 *
 * <p>The Java value is a {@link Variant}. The representation type is {@code ROW<metadata: BYTES,
 * value: BYTES>} holding the <a
 * href="https://github.com/apache/parquet-format/blob/master/VariantEncoding.md">Parquet Variant
 * binary encoding</a>, the same bytes used by Apache Iceberg v3, Apache Spark and Apache Flink.
 *
 * <p>On the wire a value is encoded as that row. A Java SDK that does not know this URN decodes the
 * field as an unknown logical type over the row; the Python and Go SDKs do not support this URN yet
 * and reject schemas that use it.
 *
 * <p>Schemas are not inferred for {@link Variant} fields of POJOs, JavaBeans or AutoValue classes
 * yet; declare such fields explicitly with {@link SqlTypes#VARIANT}.
 *
 * <p>Use {@link SqlTypes#VARIANT} to refer to this type in a schema:
 *
 * <pre>{@code
 * Schema schema = Schema.builder()
 *     .addInt64Field("id")
 *     .addLogicalTypeField("payload", SqlTypes.VARIANT)
 *     .build();
 * }</pre>
 */
public class VariantLogicalType implements Schema.LogicalType<Variant, Row> {
  private static final long serialVersionUID = 1L;
  public static final String IDENTIFIER =
      SchemaApi.LogicalTypes.Enum.VARIANT
          .getValueDescriptor()
          .getOptions()
          .getExtension(RunnerApi.beamUrn);

  public static final String METADATA_FIELD = "metadata";
  public static final String VALUE_FIELD = "value";

  /** The representation (base) schema: {@code ROW<metadata: BYTES, value: BYTES>}. */
  public static final Schema BASE_SCHEMA =
      Schema.builder().addByteArrayField(METADATA_FIELD).addByteArrayField(VALUE_FIELD).build();

  private static final Schema.FieldType BASE_TYPE = Schema.FieldType.row(BASE_SCHEMA);

  // Kept as an instance field so cloning a schema copies this instance's base schema instead of
  // mutating static BASE_SCHEMA's UUID.
  private final Schema baseSchema;

  @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
  private transient volatile Schema.@Nullable FieldType cachedBaseType;

  public VariantLogicalType() {
    this.baseSchema = BASE_SCHEMA;
    this.cachedBaseType = BASE_TYPE;
  }

  @Override
  public String getIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Schema.@Nullable FieldType getArgumentType() {
    return null;
  }

  @Override
  public Schema.FieldType getBaseType() {
    Schema.FieldType baseType = cachedBaseType;
    if (baseType == null) {
      baseType = Schema.FieldType.row(baseSchema);
      cachedBaseType = baseType;
    }
    return baseType;
  }

  @Override
  public Row toBaseType(Variant input) {
    // metadata() and value() are never null, so the values can be attached without validation.
    return Row.attachValues(baseSchema, input.metadata(), input.value());
  }

  @Override
  public Variant toInputType(Row base) {
    byte[] metadata = base.getBytes(METADATA_FIELD);
    byte[] value = base.getBytes(VALUE_FIELD);
    if (metadata == null || value == null) {
      String missing =
          metadata == null && value == null
              ? "metadata and value"
              : (metadata == null ? "metadata" : "value");
      throw new IllegalArgumentException(
          "Variant representation row must have non-null metadata and value; null: " + missing);
    }
    return Variant.of(metadata, value);
  }
}
