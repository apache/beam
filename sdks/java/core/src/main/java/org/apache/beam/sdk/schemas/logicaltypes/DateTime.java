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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * A datetime without a time-zone.
 *
 * <p>It cannot represent an instant on the time-line without additional information such as an
 * offset or time-zone.
 *
 * <p>Its input type is a {@link LocalDateTime}, and base type is a {@link Row} containing Date
 * field and Time field. Date field is the same as the base type of {@link Date}, which is a Long
 * that represents incrementing count of days where day 0 is 1970-01-01 (ISO). Time field is the
 * same as the base type of {@link Time}, which is a Long that represents a count of time in
 * nanoseconds.
 *
 * <p>The precision is the number of digits in the fraction of a second, from 0 to 9. A DateTime
 * with a precision refuses values with finer digits. A DateTime without one, like {@link
 * SqlTypes#DATETIME}, keeps every digit.
 */
public class DateTime implements Schema.LogicalType<LocalDateTime, Row> {
  // The UID from before DateTime had a precision, so instances that earlier versions serialized
  // still deserialize.
  private static final long serialVersionUID = -3033263475478247643L;

  public static final String IDENTIFIER =
      SchemaApi.LogicalTypes.Enum.DATETIME
          .getValueDescriptor()
          .getOptions()
          .getExtension(RunnerApi.beamUrn);
  public static final String DATE_FIELD_NAME = "Date";
  public static final String TIME_FIELD_NAME = "Time";
  public static final Schema DATETIME_SCHEMA =
      Schema.builder().addInt64Field(DATE_FIELD_NAME).addInt64Field(TIME_FIELD_NAME).build();
  private static final Schema.FieldType BASE_TYPE = Schema.FieldType.row(DATETIME_SCHEMA);

  static final int MAX_PRECISION = 9;

  private static final int[] SCALING_FACTORS = {
    1_000_000_000, 100_000_000, 10_000_000, 1_000_000, 100_000, 10_000, 1_000, 100, 10, 1
  };
  private static final DateTime UNSPECIFIED = new DateTime();
  private static final DateTime[] INSTANCES = new DateTime[MAX_PRECISION + 1];

  static {
    for (int i = 0; i <= MAX_PRECISION; i++) {
      INSTANCES[i] = new DateTime(i);
    }
  }

  public static final DateTime MILLIS = INSTANCES[3];
  public static final DateTime MICROS = INSTANCES[6];
  public static final DateTime NANOS = INSTANCES[9];

  // Both are 0 without a precision. Instances serialized before DateTime had one also read as 0.
  private final int precision;
  private final int scalingFactor;

  /** A DateTime without a precision, which keeps every digit. */
  public DateTime() {
    this.precision = 0;
    this.scalingFactor = 0;
  }

  private DateTime(int precision) {
    checkArgument(
        precision >= 0 && precision <= MAX_PRECISION,
        "DateTime precision must be between 0 and %s (inclusive), but was %s.",
        MAX_PRECISION,
        precision);
    this.precision = precision;
    this.scalingFactor = SCALING_FACTORS[precision];
  }

  public static DateTime of(int precision) {
    if (precision < 0 || precision > MAX_PRECISION) {
      throw invalidPrecision(precision);
    }
    return INSTANCES[precision];
  }

  private static IllegalArgumentException invalidPrecision(int precision) {
    return new IllegalArgumentException(
        String.format(
            "DateTime precision must be between 0 and %s (inclusive), but was %s.",
            MAX_PRECISION, precision));
  }

  /**
   * Reads the STRING argument that a DateTime without a precision has. It's always empty, and Beam
   * 2.78 and earlier send it too.
   */
  @Internal
  public static DateTime of(String argument) {
    checkArgument(
        argument.isEmpty(), "DateTime's STRING argument must be empty, but was %s.", argument);
    return UNSPECIFIED;
  }

  private boolean hasPrecision() {
    return scalingFactor != 0;
  }

  @Override
  public String getIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Schema.FieldType getArgumentType() {
    return hasPrecision() ? Schema.FieldType.INT32 : Schema.FieldType.STRING;
  }

  @Override
  public Object getArgument() {
    return hasPrecision() ? precision : "";
  }

  @Override
  public Schema.FieldType getBaseType() {
    return BASE_TYPE;
  }

  @Override
  @SuppressWarnings("JavaLocalDateTimeGetNano")
  public Row toBaseType(LocalDateTime input) {
    // scalingFactor = 10^(9 - precision) always divides 1_000_000_000, so nano-of-second suffices.
    checkState(
        scalingFactor <= 1 || input.getNano() % scalingFactor == 0,
        "DateTime logical type was configured with precision %s, but encountered %s, which has "
            + "finer digits.",
        precision,
        input);
    return Row.attachValues(
        DATETIME_SCHEMA, input.toLocalDate().toEpochDay(), input.toLocalTime().toNanoOfDay());
  }

  @Override
  @SuppressWarnings("ReferenceEquality")
  public LocalDateTime toInputType(Row base) {
    Schema baseSchema = base.getSchema();
    boolean positional =
        baseSchema == DATETIME_SCHEMA
            || (baseSchema.getFieldCount() == 2
                && DATE_FIELD_NAME.equals(baseSchema.getField(0).getName())
                && TIME_FIELD_NAME.equals(baseSchema.getField(1).getName()));
    long nanoOfDay =
        checkArgumentNotNull(
            positional ? base.getInt64(1) : base.getInt64(TIME_FIELD_NAME),
            "While trying to convert to LocalDateTime: Row missing time field");
    checkArgument(
        scalingFactor <= 1 || ((int) (nanoOfDay % 1_000_000_000L)) % scalingFactor == 0,
        "While trying to convert to LocalDateTime: time field %s has digits finer than precision "
            + "%s. This likely indicates data corruption or a precision mismatch.",
        nanoOfDay,
        precision);
    return LocalDateTime.of(
        LocalDate.ofEpochDay(
            checkArgumentNotNull(
                positional ? base.getInt64(0) : base.getInt64(DATE_FIELD_NAME),
                "While trying to convert to LocalDateTime: Row missing date field")),
        LocalTime.ofNanoOfDay(nanoOfDay));
  }
}
