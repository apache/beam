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
    return BASE_TYPE;
  }

  @Override
  public Row toBaseType(Variant input) {
    // metadata() and value() are never null, so the values can be attached without validation.
    return Row.attachValues(BASE_SCHEMA, input.metadata(), input.value());
  }

  /**
   * Reads the fields by position when the row has the canonical {@code (metadata, value)} layout,
   * and by name otherwise, so a row whose schema lists the fields in another order is still read
   * correctly.
   */
  @Override
  @SuppressWarnings("ReferenceEquality")
  public Variant toInputType(Row base) {
    Schema baseSchema = base.getSchema();
    boolean positional =
        baseSchema == BASE_SCHEMA
            || (baseSchema.getFieldCount() == 2
                && METADATA_FIELD.equals(baseSchema.getField(0).getName())
                && VALUE_FIELD.equals(baseSchema.getField(1).getName()));
    byte[] metadata = positional ? base.getBytes(0) : base.getBytes(METADATA_FIELD);
    byte[] value = positional ? base.getBytes(1) : base.getBytes(VALUE_FIELD);
    if (metadata == null || value == null) {
      throw new IllegalArgumentException(
          "Variant representation row must have non-null metadata and value, got " + base);
    }
    return Variant.of(metadata, value);
  }
}
