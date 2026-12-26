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
package org.apache.beam.sdk.extensions.sql.impl.transform;

import static org.junit.Assert.assertEquals;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for the {@code AVG} aggregations in {@link BeamBuiltinAggregations}. */
@RunWith(JUnit4.class)
public class BeamBuiltinAggregationsTest {

  @SuppressWarnings("unchecked")
  private static <T> T avg(FieldType type, List<T> inputs) {
    CombineFn<T, Object, T> fn =
        (CombineFn<T, Object, T>) BeamBuiltinAggregations.create("AVG", type);
    Object accumulator = fn.createAccumulator();
    for (T input : inputs) {
      accumulator = fn.addInput(accumulator, input);
    }
    return fn.extractOutput(accumulator);
  }

  /** An average of a single row is that row, with no rounding to 10 significant digits (#39751). */
  @Test
  public void testAverageOfOneRowIsThatRow() {
    for (long value : new long[] {Long.MAX_VALUE, Long.MIN_VALUE, 1786500000123L}) {
      assertEquals(Long.valueOf(value), avg(FieldType.INT64, Arrays.asList(value)));
    }
    assertEquals(
        Integer.valueOf(Integer.MIN_VALUE), avg(FieldType.INT32, Arrays.asList(Integer.MIN_VALUE)));
    assertEquals(
        new BigDecimal("123456789.99"),
        avg(FieldType.DECIMAL, Arrays.asList(new BigDecimal("123456789.99"))));
  }

  @Test
  public void testIntegerAverageTruncatesTowardZero() {
    assertEquals(Integer.valueOf(1), avg(FieldType.INT32, Arrays.asList(1, 2)));
    assertEquals(Integer.valueOf(-1), avg(FieldType.INT32, Arrays.asList(-1, -2)));
    assertEquals(
        Short.valueOf((short) 2), avg(FieldType.INT16, Arrays.asList((short) 2, (short) 3)));
    assertEquals(Byte.valueOf((byte) -2), avg(FieldType.BYTE, Arrays.asList((byte) -2, (byte) -3)));
    // The sum overflows a long, the average does not.
    assertEquals(
        Long.valueOf(Long.MAX_VALUE - 1),
        avg(FieldType.INT64, Arrays.asList(Long.MAX_VALUE, Long.MAX_VALUE - 1)));
  }

  @Test
  public void testDecimalAverageKeepsPrecision() {
    assertEquals(
        new BigDecimal("1234567890123.5"),
        avg(
            FieldType.DECIMAL,
            Arrays.asList(new BigDecimal("1234567890123"), new BigDecimal("1234567890124"))));
  }

  @Test
  public void testAverageOfNoRowsIsNull() {
    assertEquals(null, avg(FieldType.INT64, Arrays.<Long>asList()));
  }
}
