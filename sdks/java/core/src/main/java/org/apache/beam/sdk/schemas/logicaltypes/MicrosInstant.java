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

import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.time.Instant;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A timestamp represented as microseconds since the epoch.
 *
 * <p>WARNING: This logical type exists solely for interoperability with other type systems such as
 * SQL and other Beam SDKs. It should never be used in a native Java context where the {@code
 * java.time.Instant} instances it describes may have higher than microsecond precision. Ignoring
 * this will likely result in an {@code AssertionError} at pipeline execution time.
 *
 * <p>For a more faithful logical type to use with {@code java.time.Instant}, see {@link
 * NanosInstant}.
 */
public class MicrosInstant implements Schema.LogicalType<Instant, Row> {
  public static final String IDENTIFIER =
      SchemaApi.LogicalTypes.Enum.MICROS_INSTANT
          .getValueDescriptor()
          .getOptions()
          .getExtension(RunnerApi.beamUrn);
  private static final Schema SCHEMA =
      Schema.builder().addInt64Field("seconds").addInt32Field("micros").build();
  private static final Schema.FieldType BASE_TYPE = Schema.FieldType.row(SCHEMA);

  // Kept as an instance field for Java serialization compatibility with pre-existing streams.
  private final Schema schema;

  @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
  private transient volatile Schema.@Nullable FieldType cachedBaseType;

  public MicrosInstant() {
    this.schema = SCHEMA;
    this.cachedBaseType = BASE_TYPE;
  }

  @Override
  public Row toBaseType(Instant input) {
    int nano = input.getNano();
    if (nano % 1000 != 0) {
      throw new AssertionError(
          "micros_instant logical type encountered a Java "
              + "Instant with greater than microsecond precision.");
    }
    return Row.attachValues(schema, input.getEpochSecond(), nano / 1000);
  }

  @Override
  public Instant toInputType(Row row) {
    return Instant.ofEpochSecond(
        checkArgumentNotNull(
            row.getInt64(0), "While trying to convert to Instant: Row missing seconds field"),
        checkArgumentNotNull(
                row.getInt32(1), "While trying to convert to Instant: Row missing micros field")
            * 1000L);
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
      baseType = Schema.FieldType.row(schema);
      cachedBaseType = baseType;
    }
    return baseType;
  }
}
