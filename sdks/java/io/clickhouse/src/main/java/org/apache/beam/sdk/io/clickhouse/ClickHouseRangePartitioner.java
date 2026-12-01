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
package org.apache.beam.sdk.io.clickhouse;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import java.util.Iterator;
import java.util.NoSuchElementException;

/** Generates non-overlapping ranges covering an inclusive numeric interval. */
final class ClickHouseRangePartitioner {
  private ClickHouseRangePartitioner() {}

  static long inclusiveCardinality(long lower, long upper) {
    checkArgument(lower <= upper, "Lower bound must be less than or equal to upper bound");
    try {
      return Math.addExact(Math.subtractExact(upper, lower), 1L);
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException(
          "Inclusive range cardinality must fit in a signed long; this is a v1 implementation restriction");
    }
  }

  static int effectivePartitionCount(long cardinality, int requestedPartitions) {
    checkArgument(requestedPartitions >= 1, "Partition count must be at least 1");
    return (int) Math.min(requestedPartitions, cardinality);
  }

  /** Distributes remainder values to the final partitions without computing upper + 1. */
  static Iterable<ClickHouseReadRange> partition(long lower, long upper, int requestedPartitions) {
    long cardinality = inclusiveCardinality(lower, upper);
    int count = effectivePartitionCount(cardinality, requestedPartitions);
    long baseSize = cardinality / count;
    long remainder = cardinality % count;
    return () ->
        new Iterator<ClickHouseReadRange>() {
          private int index;
          private long nextLower = lower;

          @Override
          public boolean hasNext() {
            return index < count;
          }

          @Override
          public ClickHouseReadRange next() {
            if (!hasNext()) {
              throw new NoSuchElementException();
            }
            if (index == count - 1) {
              index++;
              return ClickHouseReadRange.of(nextLower, upper, true);
            }
            long size = Math.addExact(baseSize, index >= count - remainder ? 1L : 0L);
            long boundary = Math.addExact(nextLower, size);
            ClickHouseReadRange range = ClickHouseReadRange.of(nextLower, boundary, false);
            nextLower = boundary;
            index++;
            return range;
          }
        };
  }
}
