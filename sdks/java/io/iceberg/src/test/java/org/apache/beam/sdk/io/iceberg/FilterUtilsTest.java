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

import static org.apache.beam.sdk.io.iceberg.FilterUtils.convert;
import static org.apache.beam.sdk.io.iceberg.FilterUtils.getReferencedFieldNames;
import static org.apache.iceberg.expressions.Expressions.and;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.greaterThan;
import static org.apache.iceberg.expressions.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.in;
import static org.apache.iceberg.expressions.Expressions.isNull;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.notEqual;
import static org.apache.iceberg.expressions.Expressions.notIn;
import static org.apache.iceberg.expressions.Expressions.notNull;
import static org.apache.iceberg.expressions.Expressions.or;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.apache.iceberg.util.DateTimeUtil.daysFromDate;
import static org.apache.iceberg.util.DateTimeUtil.microsFromTime;
import static org.apache.iceberg.util.DateTimeUtil.microsFromTimestamp;
import static org.apache.iceberg.util.DateTimeUtil.nanosFromTimestamp;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParseException;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionParser;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Test class for {@link FilterUtils}. */
public class FilterUtilsTest {
  @Test
  public void testIsNull() {
    TestCase.expecting(isNull("fiELd_1"))
        .fromFilter("\"fiELd_1\" IS NULL")
        .withFieldType(Types.IntegerType.get())
        .validate();
  }

  @Test
  public void testIsNotNull() {
    TestCase.expecting(notNull("fiELd_1"))
        .fromFilter("\"fiELd_1\" IS NOT NULL")
        .withFieldType(Types.IntegerType.get())
        .validate();
  }

  @Test
  public void testNullPredicatesResolveColumnNames() {
    Schema schema = new Schema(optional(1, "category", Types.StringType.get()));
    for (String column : Arrays.asList("category", "CATEGORY", "\"CaTeGoRy\"")) {
      TestCase.expecting(isNull("category"))
          .fromFilter(column + " IS NULL")
          .withSchema(schema)
          .validate();
      TestCase.expecting(notNull("category"))
          .fromFilter(column + " IS NOT NULL")
          .withSchema(schema)
          .validate();
    }
  }

  @Test
  public void testNullPredicatesResolveNestedColumnNames() {
    Schema schema =
        new Schema(
            optional(
                1, "Nested", Types.StructType.of(optional(2, "Leaf", Types.StringType.get()))));
    TestCase.expecting(isNull("Nested.Leaf"))
        .fromFilter("nested.leaf IS NULL")
        .withSchema(schema)
        .validate();
    TestCase.expecting(notNull("Nested.Leaf"))
        .fromFilter("nested.leaf IS NOT NULL")
        .withSchema(schema)
        .validate();
  }

  @Test
  public void testBareNestedBooleanUsesCanonicalPath() {
    Types.StructType nestedType =
        Types.StructType.of(optional(2, "Enabled", Types.BooleanType.get()));
    Schema schema =
        new Schema(
            optional(1, "Nested", nestedType), optional(3, "Enabled", Types.BooleanType.get()));
    for (String filter : Arrays.asList("nested.enabled", "\"nEsTeD\".\"eNaBlEd\"")) {
      TestCase.expecting(equal("Nested.Enabled", true))
          .fromFilter(filter)
          .withSchema(schema)
          .validate();
      Evaluator evaluator = new Evaluator(schema.asStruct(), convert(filter, schema));
      Record row = GenericRecord.create(schema);
      Record nested = GenericRecord.create(nestedType);
      row.setField("Nested", nested);
      for (Boolean value : Arrays.asList(true, false, null)) {
        nested.setField("Enabled", value);
        row.setField("Enabled", !Boolean.TRUE.equals(value));
        assertEquals(filter + " nested=" + value, Boolean.TRUE.equals(value), evaluator.eval(row));
      }
      row.setField("Nested", null);
      row.setField("Enabled", true);
      assertEquals(filter + " null parent", false, evaluator.eval(row));
    }
  }

  @Test
  public void testLessThan() {
    // integer
    TestCase.expecting(lessThan("field_1", 30))
        .fromFilter("\"field_1\" < 30")
        .withFieldType(Types.IntegerType.get())
        .validate();

    // float
    TestCase.expecting(lessThan("field_1", 30.58f))
        .fromFilter("\"field_1\" < 30.58")
        .withFieldType(Types.FloatType.get())
        .validate();

    // string
    TestCase.expecting(lessThan("field_1", "xyz"))
        .fromFilter("\"field_1\" < 'xyz'")
        .withFieldType(Types.StringType.get())
        .validate();

    // date string
    TestCase.expecting(lessThan("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" < '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // date
    TestCase.expecting(lessThan("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" < DATE '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // time string
    TestCase.expecting(lessThan("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" < '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // time
    TestCase.expecting(lessThan("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" < TIME '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // datetime - timestamp string
    TestCase.expecting(
            lessThan(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" < '2025-05-03T10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - timestamp
    TestCase.expecting(
            lessThan(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" < TIMESTAMP '2025-05-03 10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date string
    TestCase.expecting(
            lessThan("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" < '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date
    TestCase.expecting(
            lessThan("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" < DATE '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();
  }

  @Test
  public void testNestedField() {
    // nested integer
    TestCase.expecting(lessThan("nested.field", 30))
        .fromFilter("\"nested\".\"field\" < 30")
        .withSchema(
            new Schema(
                Types.NestedField.required(
                    1,
                    "nested",
                    Types.StructType.of(
                        Types.NestedField.required(2, "field", Types.IntegerType.get())))))
        .validate();
  }

  @Test
  public void testLessThanOrEqual() {
    // integer
    TestCase.expecting(lessThanOrEqual("field_1", 30))
        .fromFilter("\"field_1\" <= 30")
        .withFieldType(Types.IntegerType.get())
        .validate();

    // float
    TestCase.expecting(lessThanOrEqual("field_1", 30.58f))
        .fromFilter("\"field_1\" <= 30.58")
        .withFieldType(Types.FloatType.get())
        .validate();

    // string
    TestCase.expecting(lessThanOrEqual("field_1", "xyz"))
        .fromFilter("\"field_1\" <= 'xyz'")
        .withFieldType(Types.StringType.get())
        .validate();

    // date string
    TestCase.expecting(lessThanOrEqual("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" <= '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // date
    TestCase.expecting(lessThanOrEqual("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" <= DATE '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // time string
    TestCase.expecting(lessThanOrEqual("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" <= '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // time
    TestCase.expecting(lessThanOrEqual("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" <= TIME '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // datetime - timestamp string
    TestCase.expecting(
            lessThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" <= '2025-05-03T10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - timestamp
    TestCase.expecting(
            lessThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" <= TIMESTAMP '2025-05-03 10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date string
    TestCase.expecting(
            lessThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" <= '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date
    TestCase.expecting(
            lessThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" <= DATE '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();
  }

  @Test
  public void testGreaterThan() {
    // integer
    TestCase.expecting(greaterThan("field_1", 30))
        .fromFilter("\"field_1\" > 30")
        .withFieldType(Types.IntegerType.get())
        .validate();

    // float
    TestCase.expecting(greaterThan("field_1", 30.58f))
        .fromFilter("\"field_1\" > 30.58")
        .withFieldType(Types.FloatType.get())
        .validate();

    // string
    TestCase.expecting(greaterThan("field_1", "xyz"))
        .fromFilter("\"field_1\" > 'xyz'")
        .withFieldType(Types.StringType.get())
        .validate();

    // date string
    TestCase.expecting(greaterThan("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" > '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // date
    TestCase.expecting(greaterThan("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" > DATE '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // time string
    TestCase.expecting(greaterThan("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" > '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // time
    TestCase.expecting(greaterThan("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" > TIME '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // datetime - timestamp string
    TestCase.expecting(
            greaterThan(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" > '2025-05-03T10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - timestamp
    TestCase.expecting(
            greaterThan(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" > TIMESTAMP '2025-05-03 10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date string
    TestCase.expecting(
            greaterThan("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" > '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date
    TestCase.expecting(
            greaterThan("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" > DATE '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();
  }

  @Test
  public void testGreaterThanOrEqual() {
    // integer
    TestCase.expecting(greaterThanOrEqual("field_1", 30))
        .fromFilter("\"field_1\" >= 30")
        .withFieldType(Types.IntegerType.get())
        .validate();

    // float
    TestCase.expecting(greaterThanOrEqual("field_1", 30.58f))
        .fromFilter("\"field_1\" >= 30.58")
        .withFieldType(Types.FloatType.get())
        .validate();

    // string
    TestCase.expecting(greaterThanOrEqual("field_1", "xyz"))
        .fromFilter("\"field_1\" >= 'xyz'")
        .withFieldType(Types.StringType.get())
        .validate();

    // date string
    TestCase.expecting(greaterThanOrEqual("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" >= '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // date
    TestCase.expecting(greaterThanOrEqual("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" >= DATE '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // time string
    TestCase.expecting(
            greaterThanOrEqual("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" >= '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // time
    TestCase.expecting(
            greaterThanOrEqual("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" >= TIME '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // datetime - timestamp string
    TestCase.expecting(
            greaterThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" >= '2025-05-03T10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - timestamp
    TestCase.expecting(
            greaterThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" >= TIMESTAMP '2025-05-03 10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date string
    TestCase.expecting(
            greaterThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" >= '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date
    TestCase.expecting(
            greaterThanOrEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" >= DATE '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();
  }

  @Test
  public void testEquals() {
    // integer
    TestCase.expecting(equal("field_1", 30))
        .fromFilter("\"field_1\" = 30")
        .withFieldType(Types.IntegerType.get())
        .validate();

    // float
    TestCase.expecting(equal("field_1", 30.58f))
        .fromFilter("\"field_1\" = 30.58")
        .withFieldType(Types.FloatType.get())
        .validate();

    // string
    TestCase.expecting(equal("field_1", "xyz"))
        .fromFilter("\"field_1\" = 'xyz'")
        .withFieldType(Types.StringType.get())
        .validate();

    // date string
    TestCase.expecting(equal("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" = '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // date
    TestCase.expecting(equal("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" = DATE '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // time string
    TestCase.expecting(equal("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" = '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // time
    TestCase.expecting(equal("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" = TIME '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // datetime - timestamp string
    TestCase.expecting(
            equal("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" = '2025-05-03T10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - timestamp
    TestCase.expecting(
            equal("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" = TIMESTAMP '2025-05-03 10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date string
    TestCase.expecting(
            equal("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" = '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date
    TestCase.expecting(
            equal("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" = DATE '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();
  }

  @Test
  public void testNotEquals() {
    // integer
    TestCase.expecting(notEqual("field_1", 30))
        .fromFilter("\"field_1\" <> 30")
        .withFieldType(Types.IntegerType.get())
        .validate();

    // float
    TestCase.expecting(notEqual("field_1", 30.58f))
        .fromFilter("\"field_1\" <> 30.58")
        .withFieldType(Types.FloatType.get())
        .validate();

    // string
    TestCase.expecting(notEqual("field_1", "xyz"))
        .fromFilter("\"field_1\" <> 'xyz'")
        .withFieldType(Types.StringType.get())
        .validate();

    // date string
    TestCase.expecting(notEqual("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" <> '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // date
    TestCase.expecting(notEqual("field_1", daysFromDate(LocalDate.parse("2025-05-03"))))
        .fromFilter("\"field_1\" <> DATE '2025-05-03'")
        .withFieldType(Types.DateType.get())
        .validate();

    // time string
    TestCase.expecting(notEqual("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" <> '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // time
    TestCase.expecting(notEqual("field_1", microsFromTime(LocalTime.parse("10:30:05.123"))))
        .fromFilter("\"field_1\" <> TIME '10:30:05.123'")
        .withFieldType(Types.TimeType.get())
        .validate();

    // datetime - timestamp string
    TestCase.expecting(
            notEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" <> '2025-05-03T10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - timestamp
    TestCase.expecting(
            notEqual(
                "field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123"))))
        .fromFilter("\"field_1\" <> TIMESTAMP '2025-05-03 10:30:05.123'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date string
    TestCase.expecting(
            notEqual("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" <> '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();

    // datetime - date
    TestCase.expecting(
            notEqual("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00:00"))))
        .fromFilter("\"field_1\" <> DATE '2025-05-03'")
        .withFieldType(Types.TimestampType.withoutZone())
        .validate();
  }

  @Test
  public void testIn() {
    // string
    TestCase.expecting(in("field_1", Arrays.asList("xyz", "abc", "123", "foo")))
        .fromFilter("\"field_1\" IN ('xyz', 'abc', '123', 'foo')")
        .withFieldType(Types.StringType.get())
        .validate();

    // integer
    TestCase.expecting(in("field_1", Arrays.asList(1, 2, 3, 4, 5)))
        .fromFilter("\"field_1\" IN (1, 2, 3, 4, 5)")
        .withFieldType(Types.IntegerType.get())
        .validate();
  }

  @Test
  public void testNotIn() {
    // string
    TestCase.expecting(notIn("field_1", Arrays.asList("xyz", "abc", "123", "foo")))
        .fromFilter("\"field_1\" NOT IN ('xyz', 'abc', '123', 'foo')")
        .withFieldType(Types.StringType.get())
        .validate();

    // integer
    TestCase.expecting(notIn("field_1", Arrays.asList(1, 2, 3, 4, 5)))
        .fromFilter("\"field_1\" NOT IN (1, 2, 3, 4, 5)")
        .withFieldType(Types.IntegerType.get())
        .validate();
  }

  /** A Long literal would read as micros on a nanos column, so these carry their unit. */
  @Test
  public void testNanosLiterals() {
    Literal<Long> nanos =
        Expressions.nanos(nanosFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123456789")));
    // a timestamptz_ns literal is read at UTC, as a timestamptz one is
    for (Type type :
        Arrays.asList(Types.TimestampNanoType.withoutZone(), Types.TimestampNanoType.withZone())) {
      TestCase.expecting(lessThan("field_1", nanos))
          .fromFilter("\"field_1\" < '2025-05-03T10:30:05.123456789'")
          .withFieldType(type)
          .validate();
      TestCase.expecting(greaterThan("field_1", nanos))
          .fromFilter("TIMESTAMP '2025-05-03 10:30:05.123456789' < \"field_1\"")
          .withFieldType(type)
          .validate();
      // IN stays IN, though Iceberg 1.12 can plan it wrong on identity-partitioned nanos columns
      TestCase.expecting(in("field_1", nanos, Expressions.nanos(0L)))
          .fromFilter("\"field_1\" IN ('2025-05-03T10:30:05.123456789', DATE '1970-01-01')")
          .withFieldType(type)
          .validate();
      Schema schema = new Schema(required(1, "field_1", type));
      assertThrows(RuntimeException.class, () -> convert("\"field_1\" < 5", schema));
    }
  }

  /**
   * A micros column holds nothing between the two microseconds around a finer literal, so the
   * literal rounds to the one that keeps the same rows. No row equals it, and every row, null ones
   * included as with {@code notEqual}, differs from it.
   */
  @Test
  public void testLiteralFinerThanMicrosColumn() {
    String finer = "'2025-05-03T10:30:05.123456789'";
    long below = microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123456"));
    ImmutableMap<String, Expression> cases =
        ImmutableMap.<String, Expression>builder()
            .put("\"field_1\" < " + finer, lessThan("field_1", below + 1))
            .put("\"field_1\" <= " + finer, lessThanOrEqual("field_1", below))
            .put("\"field_1\" > " + finer, greaterThan("field_1", below))
            .put("\"field_1\" >= " + finer, greaterThanOrEqual("field_1", below + 1))
            .put(
                "TIMESTAMP '2025-05-03 10:30:05.123456789' < \"field_1\"",
                greaterThan("field_1", below))
            .put("\"field_1\" = " + finer, Expressions.alwaysFalse())
            .put("\"field_1\" <> " + finer, Expressions.alwaysTrue())
            .put(
                "\"field_1\" IN ('2025-05-03', " + finer + ")",
                in("field_1", microsFromTimestamp(LocalDateTime.parse("2025-05-03T00:00"))))
            .put("\"field_1\" IN (" + finer + ")", Expressions.alwaysFalse())
            .put("\"field_1\" NOT IN (" + finer + ")", Expressions.alwaysTrue())
            // floors toward the past, also before 1970
            .put("\"field_1\" < '1969-12-31T23:59:59.999999500'", lessThan("field_1", 0L))
            .build();
    for (Type type :
        Arrays.asList(Types.TimestampType.withoutZone(), Types.TimestampType.withZone())) {
      Schema schema = new Schema(required(1, "field_1", type));
      cases.forEach(
          (filter, expected) ->
              TestCase.expecting(expected).fromFilter(filter).withSchema(schema).validate());
    }
  }

  @Test
  public void testTimeComparisonsPreserveSubmicrosecondPrecision() {
    Schema schema = new Schema(optional(1, "Clock", Types.TimeType.get()));
    List<String> operators = Arrays.asList("<", "<=", ">", ">=", "=", "<>");
    for (String time :
        Arrays.asList(
            "00:00:00",
            "00:00:00.000000001",
            "10:30:05.123456",
            "10:30:05.123456789",
            "23:59:59.999999",
            "23:59:59.999999001",
            "23:59:59.999999999")) {
      long nanos = LocalTime.parse(time).toNanoOfDay();
      long below = nanos / 1000;
      for (String literal : Arrays.asList("'" + time + "'", "TIME '" + time + "'")) {
        for (boolean reversed : Arrays.asList(false, true)) {
          for (int i = 0; i < operators.size(); i++) {
            String filter =
                reversed
                    ? literal + " " + operators.get(i) + " clock"
                    : "clock " + operators.get(i) + " " + literal;
            Expression converted = convert(filter, schema);
            Expression bound = Binder.bind(schema.asStruct(), converted, true);
            String json = ExpressionParser.toJson(bound);
            Expression roundTrip = ExpressionParser.fromJson(json, schema);
            Expression rebound = Binder.bind(schema.asStruct(), roundTrip, true);
            assertTrue(filter, bound.isEquivalentTo(rebound));
            assertEquals(filter, json, ExpressionParser.toJson(rebound));
            Evaluator evaluator = new Evaluator(schema.asStruct(), roundTrip);
            for (Long micros :
                Arrays.asList(null, 0L, 1L, Math.max(0L, below - 1), below, below + 1)) {
              if (micros != null && micros >= 86_400_000_000L) {
                continue;
              }
              Record row = GenericRecord.create(schema);
              row.setField("Clock", micros);
              int comparison = micros == null ? 0 : Long.compare(micros * 1000, nanos);
              if (reversed) {
                comparison = -comparison;
              }
              boolean[] matches = {
                comparison < 0,
                comparison <= 0,
                comparison > 0,
                comparison >= 0,
                comparison == 0,
                comparison != 0
              };
              assertEquals(
                  filter + " micros=" + micros, micros != null && matches[i], evaluator.eval(row));
            }
          }
        }
      }
    }
  }

  @Test
  public void testTimeMembershipPreservesPrecisionAndSqlNullSemantics() {
    Schema schema = new Schema(optional(1, "Clock", Types.TimeType.get()));
    for (String time :
        Arrays.asList("00:00:00.000000001", "10:30:05.123456789", "23:59:59.999999999")) {
      long below = LocalTime.parse(time).toNanoOfDay() / 1000;
      String aligned = "TIME '" + LocalTime.ofNanoOfDay(below * 1000) + "'";
      for (String finer : Arrays.asList("'" + time + "'", "TIME '" + time + "'")) {
        for (Long micros : Arrays.asList(null, 0L, below, Math.min(below + 1, 86_399_999_999L))) {
          Record row = GenericRecord.create(schema);
          row.setField("Clock", micros);
          boolean nonNull = micros != null;
          boolean equalToAligned = nonNull && micros == below;
          ImmutableMap<String, Boolean> cases =
              ImmutableMap.<String, Boolean>builder()
                  .put("clock IN (" + finer + ")", false)
                  .put("clock NOT IN (" + finer + ")", nonNull)
                  .put("clock IN (" + finer + ", " + aligned + ")", equalToAligned)
                  .put("clock NOT IN (" + finer + ", " + aligned + ")", nonNull && !equalToAligned)
                  .put("clock IN (" + finer + ", NULL)", false)
                  .put("clock NOT IN (" + finer + ", NULL)", false)
                  .put("clock IN (" + finer + ", " + aligned + ", NULL)", equalToAligned)
                  .put("clock NOT IN (" + finer + ", " + aligned + ", NULL)", false)
                  .put("clock IN (NULL)", false)
                  .put("clock NOT IN (NULL)", false)
                  .build();
          cases.forEach(
              (filter, expected) ->
                  assertEquals(
                      filter + " micros=" + micros,
                      expected.booleanValue(),
                      new Evaluator(schema.asStruct(), convert(filter, schema)).eval(row)));
        }
      }
    }
  }

  /**
   * Under SQL, NOT IN, <>, < and <= are unknown on a null value and leave the row out, also with
   * the column on the right and when the comparison converts to a constant.
   */
  @Test
  public void testComparisonsLeaveOutNullRows() {
    Schema schema =
        new Schema(
            optional(1, "n", Types.IntegerType.get()),
            optional(2, "ts", Types.TimestampType.withoutZone()));
    Record nulls = GenericRecord.create(schema);
    List<String> filters =
        Arrays.asList(
            "\"n\" NOT IN (1, 2)",
            "\"n\" <> 1",
            "\"n\" < 1",
            "\"n\" <= 1",
            "1 > \"n\"",
            "\"ts\" <> '2025-05-03T10:30:05.123456789'");
    List<String> keepingNulls = new ArrayList<>();
    for (String filter : filters) {
      Evaluator evaluator = new Evaluator(schema.asStruct(), convert(filter, schema));
      if (evaluator.eval(nulls)) {
        keepingNulls.add(filter);
      }
    }
    assertEquals(ImmutableList.of(), keepingNulls);
  }

  @Test
  public void testNullComparisonsSelectNoRowsAcrossTypes() {
    Map<Type, Object> values =
        ImmutableMap.<Type, Object>builder()
            .put(Types.BooleanType.get(), true)
            .put(Types.IntegerType.get(), 1)
            .put(Types.LongType.get(), 1L)
            .put(Types.FloatType.get(), 1.0f)
            .put(Types.DoubleType.get(), 1.0d)
            .put(Types.DecimalType.of(9, 2), new BigDecimal("1.00"))
            .put(Types.StringType.get(), "value")
            .put(Types.DateType.get(), 1)
            .put(Types.TimeType.get(), 1L)
            .put(Types.TimestampType.withoutZone(), 1L)
            .put(Types.TimestampType.withZone(), 1L)
            .put(Types.TimestampNanoType.withoutZone(), 1L)
            .put(Types.TimestampNanoType.withZone(), 1L)
            .build();
    values.forEach(
        (type, value) -> {
          Schema schema = new Schema(optional(1, "Field", type));
          for (String operator : Arrays.asList("=", "<>", "<", "<=", ">", ">=")) {
            for (String filter :
                Arrays.asList("field " + operator + " NULL", "NULL " + operator + " field")) {
              Expression converted = convert(filter, schema);
              String context = type + ": " + filter;
              assertEquals(context, Expression.Operation.FALSE, converted.op());
              Evaluator evaluator = new Evaluator(schema.asStruct(), converted);
              for (Object fieldValue : Arrays.asList(null, value)) {
                Record row = GenericRecord.create(schema);
                row.setField("Field", fieldValue);
                assertEquals(context + " value=" + fieldValue, false, evaluator.eval(row));
              }
            }
          }
          for (String filter : Arrays.asList("field IS NULL", "field IS NOT NULL")) {
            boolean isNullPredicate = filter.equals("field IS NULL");
            Expression converted = convert(filter, schema);
            Expression expected = isNullPredicate ? isNull("Field") : notNull("Field");
            assertTrue(
                type + ": " + filter,
                Binder.bind(schema.asStruct(), expected, true)
                    .isEquivalentTo(Binder.bind(schema.asStruct(), converted, true)));
            Evaluator evaluator = new Evaluator(schema.asStruct(), converted);
            for (Object fieldValue : Arrays.asList(null, value)) {
              Record row = GenericRecord.create(schema);
              row.setField("Field", fieldValue);
              assertEquals(
                  type + ": " + filter + " value=" + fieldValue,
                  isNullPredicate == (fieldValue == null),
                  evaluator.eval(row));
            }
          }
        });
  }

  @Test
  public void testBangEqualRemainsUnsupportedByDefaultCalciteConformance() {
    Schema schema = new Schema(optional(1, "n", Types.IntegerType.get()));
    for (String filter : Arrays.asList("n != NULL", "NULL != n")) {
      RuntimeException exception =
          assertThrows(RuntimeException.class, () -> convert(filter, schema));
      assertTrue(exception.getCause() instanceof SqlParseException);
      assertTrue(exception.getCause().getMessage().contains("Bang equal '!=' is not allowed"));
      IllegalArgumentException syntaxException =
          assertThrows(IllegalArgumentException.class, () -> FilterUtils.validateSyntax(filter));
      assertTrue(syntaxException.getCause() instanceof SqlParseException);
    }
  }

  @Test
  public void testNullComparisonsInBooleanCombinations() {
    Schema schema = new Schema(optional(1, "n", Types.IntegerType.get()));
    for (String comparison : Arrays.asList("n = NULL", "NULL <> n", "n < NULL", "NULL >= n")) {
      for (Integer value : Arrays.asList(null, 1, 2)) {
        Record row = GenericRecord.create(schema);
        row.setField("n", value);
        boolean isOne = Integer.valueOf(1).equals(value);
        ImmutableMap<String, Boolean> cases =
            ImmutableMap.<String, Boolean>builder()
                .put("(" + comparison + ") AND n = 1", false)
                .put("n = 1 AND (" + comparison + ")", false)
                .put("(" + comparison + ") OR n = 1", isOne)
                .put("n = 1 OR (" + comparison + ")", isOne)
                .put("(" + comparison + ") OR n IS NULL", value == null)
                .put("((" + comparison + ") OR n = 1) AND n IS NOT NULL", isOne)
                .build();
        cases.forEach(
            (filter, expected) ->
                assertEquals(
                    filter + " value=" + value,
                    expected.booleanValue(),
                    new Evaluator(schema.asStruct(), convert(filter, schema)).eval(row)));
      }
    }
  }

  @Test
  public void testAnd() {
    TestCase.expecting(
            and(
                and(
                    and(
                        and(
                            and(
                                and(
                                    and(and(and(IS_NULL, NOT_NULL), LESS_THAN), LESS_THAN_OR_EQUAL),
                                    GREATER_THAN),
                                GREATER_THAN_OR_EQUAL),
                            EQUAL),
                        NOT_EQUAL),
                    IN),
                NOT_IN))
        .fromFilter(
            "\"field_1\" IS NULL AND "
                + "\"field_2\" IS NOT NULL AND "
                + "\"field_3\" < 'xyz' AND "
                + "\"field_4\" <= 123 AND "
                + "\"field_5\" > 123.456 AND "
                + "\"field_6\" >= '2025-05-03' AND "
                + "\"field_7\" = '10:30:05.123' AND "
                + "\"field_8\" <> '2025-05-03T10:30:05.123' AND "
                + "\"field_9\" IN ('xyz', 'abc', '123', 'foo') AND "
                + "\"field_10\" NOT IN (1, 2, 3, 4, 5)")
        .withSchema(SCHEMA)
        .validate();
  }

  @Test
  public void testOr() {
    TestCase.expecting(
            or(
                or(
                    or(
                        or(
                            or(
                                or(
                                    or(or(or(IS_NULL, NOT_NULL), LESS_THAN), LESS_THAN_OR_EQUAL),
                                    GREATER_THAN),
                                GREATER_THAN_OR_EQUAL),
                            EQUAL),
                        NOT_EQUAL),
                    IN),
                NOT_IN))
        .fromFilter(
            "\"field_1\" IS NULL OR "
                + "\"field_2\" IS NOT NULL OR "
                + "\"field_3\" < 'xyz' OR "
                + "\"field_4\" <= 123 OR "
                + "\"field_5\" > 123.456 OR "
                + "\"field_6\" >= '2025-05-03' OR "
                + "\"field_7\" = '10:30:05.123' OR "
                + "\"field_8\" <> '2025-05-03T10:30:05.123' OR "
                + "\"field_9\" IN ('xyz', 'abc', '123', 'foo') OR "
                + "\"field_10\" NOT IN (1, 2, 3, 4, 5)")
        .withSchema(SCHEMA)
        .validate();
  }

  @Test
  public void testAndOr() {
    TestCase.expecting(
            or(
                or(
                    or(
                        or(and(IS_NULL, NOT_NULL), and(LESS_THAN, LESS_THAN_OR_EQUAL)),
                        and(GREATER_THAN, GREATER_THAN_OR_EQUAL)),
                    and(EQUAL, NOT_EQUAL)),
                and(IN, NOT_IN)))
        .fromFilter(
            "\"field_1\" IS NULL AND "
                + "\"field_2\" IS NOT NULL OR "
                + "\"field_3\" < 'xyz' AND "
                + "\"field_4\" <= 123 OR "
                + "\"field_5\" > 123.456 AND "
                + "\"field_6\" >= '2025-05-03' OR "
                + "\"field_7\" = '10:30:05.123' AND "
                + "\"field_8\" <> '2025-05-03T10:30:05.123' OR "
                + "\"field_9\" IN ('xyz', 'abc', '123', 'foo') AND "
                + "\"field_10\" NOT IN (1, 2, 3, 4, 5)")
        .withSchema(SCHEMA)
        .validate();
  }

  @Test
  public void testScanFiles() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.IntegerType.get()), required(2, "str", Types.StringType.get()));
    Table table = warehouse.createTable(TableIdentifier.parse("default.table"), schema);

    List<Record> recs =
        IntStream.range(0, 100)
            .mapToObj(
                i -> {
                  GenericRecord rec = GenericRecord.create(schema);
                  rec.setField("id", i);
                  rec.setField("str", "value_" + i);
                  return rec;
                })
            .collect(Collectors.toList());

    ImmutableList<DataFile> files =
        ImmutableList.of(
            warehouse.writeRecords("file_0.parquet", schema, recs.subList(0, 10)),
            warehouse.writeRecords("file_10.parquet", schema, recs.subList(10, 20)),
            warehouse.writeRecords("file_20.parquet", schema, recs.subList(20, 30)),
            warehouse.writeRecords("file_30.parquet", schema, recs.subList(30, 40)),
            warehouse.writeRecords("file_40.parquet", schema, recs.subList(40, 50)),
            warehouse.writeRecords("file_50.parquet", schema, recs.subList(50, 60)),
            warehouse.writeRecords("file_60.parquet", schema, recs.subList(60, 70)),
            warehouse.writeRecords("file_70.parquet", schema, recs.subList(70, 80)),
            warehouse.writeRecords("file_80.parquet", schema, recs.subList(80, 90)),
            warehouse.writeRecords("file_90.parquet", schema, recs.subList(90, 100)));

    AppendFiles append = table.newAppend();
    files.forEach(append::appendFile);
    append.commit();

    TableScan scan =
        table.newScan().project(schema).filter(FilterUtils.convert("\"id\" < 58", schema));

    Set<String> expectedFiles =
        ImmutableSet.of(
            "file_0.parquet",
            "file_10.parquet",
            "file_20.parquet",
            "file_30.parquet",
            "file_40.parquet",
            "file_50.parquet");
    ImmutableSet.Builder<String> actualFiles = ImmutableSet.builder();
    for (FileScanTask task : scan.planFiles()) {
      String fileName = Iterables.getLast(Splitter.on('/').split(task.file().path().toString()));
      actualFiles.add(fileName);
    }
    assertEquals(expectedFiles, actualFiles.build());
  }

  @Test
  public void testUnknownColumnsHaveClearErrors() {
    Schema schema =
        new Schema(
            optional(1, "Enabled", Types.BooleanType.get()),
            optional(
                2, "Nested", Types.StructType.of(optional(3, "Leaf", Types.IntegerType.get()))));
    for (String column : Arrays.asList("\"Missing\"", "\"Nested\".\"Missing\"")) {
      for (String filter :
          Arrays.asList(
              column,
              column + " IS NULL",
              column + " IS NOT NULL",
              column + " IN (1, NULL)",
              column + " NOT IN (NULL)",
              column + " < 1",
              "1 > " + column,
              column + " = NULL",
              "NULL <> " + column,
              "enabled AND (" + column + " = 1 OR nested.leaf IS NULL)")) {
        RuntimeException exception =
            assertThrows(RuntimeException.class, () -> convert(filter, schema));
        assertTrue(exception.getMessage().contains(filter));
        assertTrue(
            filter + ": " + exception.getCause(),
            exception.getCause() instanceof IllegalArgumentException);
        assertEquals(
            "Unknown filter column: " + column.replace("\"", ""),
            exception.getCause().getMessage());
      }
    }
  }

  @Test
  public void testValidateSyntaxAcceptsExpressionsWithoutSchemaValidation() {
    for (String filter :
        Arrays.asList(
            "missing_field",
            "\"Nested\".\"Enabled\"",
            "clock IN (TIME '10:30:05.123456789', NULL)",
            "category NOT IN ('a', 'b', NULL)",
            "missing_field IS NOT NULL",
            "(a = 1 AND b IS NULL) OR c <> 'value'",
            "enabled AND (nested.enabled OR other)")) {
      FilterUtils.validateSyntax(filter);
    }
    for (String operator : Arrays.asList("=", "<>", "<", "<=", ">", ">=")) {
      for (String literal : Arrays.asList("-1", "TRUE", "NULL", "'value'", "DATE '2025-05-03'")) {
        FilterUtils.validateSyntax("missing_field " + operator + " " + literal);
        FilterUtils.validateSyntax(literal + " " + operator + " missing_field");
      }
    }
  }

  @Test
  public void testValidateSyntaxRejectsUnsupportedGrammarRecursively() {
    for (String unsupported :
        Arrays.asList(
            "NOT enabled",
            "n BETWEEN 1 AND 2",
            "category LIKE 'a%'",
            "ABS(n) = 1",
            "CAST(n AS INTEGER) = 1",
            "n + 1 = 2",
            "n = other",
            "1 = 1",
            "n IN (other)",
            "n NOT IN (1, 2 + 3)",
            "1 IN (1, 2)",
            "n IN (SELECT n FROM t)",
            "(n = 1) IS NULL",
            "NULL IS NOT NULL",
            "TRUE")) {
      for (String filter :
          Arrays.asList(
              unsupported,
              "enabled AND (" + unsupported + ")",
              "(" + unsupported + ") OR enabled",
              "enabled OR (n = 1 AND (" + unsupported + "))")) {
        IllegalArgumentException exception =
            assertThrows(
                filter, IllegalArgumentException.class, () -> FilterUtils.validateSyntax(filter));
        assertNull(filter, exception.getCause());
      }
    }
  }

  @Test
  public void testValidateSyntaxRejectsInvalidExpressionsWithCause() {
    for (String filter :
        Arrays.asList("category =", "a = 1 AND", "a IN (1,)", "a = 1; DROP TABLE t")) {
      IllegalArgumentException exception =
          assertThrows(IllegalArgumentException.class, () -> FilterUtils.validateSyntax(filter));
      assertTrue(exception.getMessage().contains(filter));
      assertTrue(exception.getCause() instanceof SqlParseException);
    }
  }

  @Test
  public void testReferencedFieldsInFilter() {
    List<Pair<String, Set<String>>> cases =
        Arrays.asList(
            Pair.of("field_1 < 35", Sets.newHashSet("FIELD_1")),
            Pair.of("\"field_1\" in (1, 2, 3)", Sets.newHashSet("field_1")),
            Pair.of("field_1 < 35 and \"fiELd_2\" = TRUE", Sets.newHashSet("FIELD_1", "fiELd_2")),
            Pair.of("\"nested\".\"inner\" = 'abc'", Sets.newHashSet("nested.inner")),
            Pair.of(
                "(\"field_1\" < 35 and \"field_2\" = TRUE) or \"field_3\" in ('a', 'b')",
                Sets.newHashSet("field_1", "field_2", "field_3")));

    for (Pair<String, Set<String>> pair : cases) {
      assertEquals(pair.getRight(), getReferencedFieldNames(pair.getLeft()));
    }
  }

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private static class TestCase {
    private @Nullable String filter;
    private @Nullable Schema schema;
    private final Expression expected;

    private TestCase(Expression expression) {
      this.expected = expression;
    }

    TestCase fromFilter(String filter) {
      this.filter = filter;
      return this;
    }

    TestCase withFieldType(Type type) {
      String fieldName = ((UnboundPredicate<?>) expected).ref().name();
      this.schema = new Schema(Types.NestedField.required(1, fieldName, type));
      return this;
    }

    TestCase withSchema(Schema schema) {
      this.schema = schema;
      return this;
    }

    static TestCase expecting(Expression expression) {
      return new TestCase(expression);
    }

    void validate() {
      Preconditions.checkState(
          schema != null && filter != null, "TestCase has not been fully initialized yet");
      // The fields here are required, so binding drops the not-null check that FilterUtils adds to
      // NOT IN, <>, < and <=.
      Expression actual = Binder.bind(schema.asStruct(), convert(filter, schema), true);
      assertTrue(filter, Binder.bind(schema.asStruct(), expected, true).isEquivalentTo(actual));
    }
  }

  private static final Expression IS_NULL = isNull("field_1");
  private static final Expression NOT_NULL = notNull("field_2");
  private static final Expression LESS_THAN = lessThan("field_3", "xyz");
  private static final Expression LESS_THAN_OR_EQUAL = lessThanOrEqual("field_4", 123);
  private static final Expression GREATER_THAN = greaterThan("field_5", 123.456f);
  private static final Expression GREATER_THAN_OR_EQUAL =
      greaterThanOrEqual("field_6", daysFromDate(LocalDate.parse("2025-05-03")));
  private static final Expression EQUAL =
      equal("field_7", microsFromTime(LocalTime.parse("10:30:05.123")));
  private static final Expression NOT_EQUAL =
      notEqual("field_8", microsFromTimestamp(LocalDateTime.parse("2025-05-03T10:30:05.123")));
  private static final Expression IN = in("field_9", Arrays.asList("xyz", "abc", "123", "foo"));
  private static final Expression NOT_IN = notIn("field_10", Arrays.asList(1, 2, 3, 4, 5));

  private static final Schema SCHEMA =
      new Schema(
          required(1, "field_1", Types.StringType.get()),
          required(2, "field_2", Types.StringType.get()),
          required(3, "field_3", Types.StringType.get()),
          required(4, "field_4", Types.IntegerType.get()),
          required(5, "field_5", Types.FloatType.get()),
          required(6, "field_6", Types.DateType.get()),
          required(7, "field_7", Types.TimeType.get()),
          required(8, "field_8", Types.TimestampType.withoutZone()),
          required(9, "field_9", Types.StringType.get()),
          required(10, "field_10", Types.IntegerType.get()));
}
