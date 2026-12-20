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
package org.apache.beam.runners.spark.io;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.beam.runners.core.construction.SerializablePipelineOptions;
import org.apache.beam.runners.spark.coders.CoderHelpers;
import org.apache.beam.runners.spark.stateful.StateSpecFunctions;
import org.apache.beam.sdk.io.CountingSource;
import org.apache.beam.sdk.io.Source;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.spark.streaming.State;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import scala.Option;
import scala.Tuple2;

public class MicrobatchSourceTest {
  @Test
  public void twoRecordsPerBatch() throws Exception {
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            CountingSource.unbounded(), Duration.standardSeconds(5), 1, 2, 0, 1, 60000);
    Source.Reader<Long> reader = source.getOrCreateReader(PipelineOptionsFactory.create(), null);
    try {
      for (long first : new long[] {0L, 2L}) {
        assertTrue(reader.start());
        assertEquals(Long.valueOf(first), reader.getCurrent());
        assertTrue(reader.advance());
        assertEquals(Long.valueOf(first + 1), reader.getCurrent());
        assertFalse(reader.advance());
      }
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void emptyStartDoesNotConsumeBudget() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    UnboundedSource<Long, UnboundedSource.CheckpointMark> source = mock(UnboundedSource.class);
    UnboundedSource.UnboundedReader<Long> delegate = mock(UnboundedSource.UnboundedReader.class);
    when(source.createReader(options, null)).thenReturn(delegate);
    when(delegate.start()).thenReturn(false);
    when(delegate.advance()).thenReturn(true);
    when(delegate.getCheckpointMark())
        .thenReturn(UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK);
    Source.Reader<Long> reader =
        new MicrobatchSource<>(source, Duration.standardSeconds(5), 1, 2, 0, 1, 60000)
            .getOrCreateReader(options, null);
    try {
      assertTrue(reader.start());
      assertTrue(reader.advance());
      assertFalse(reader.advance());
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void splitsRespectZeroQuotasAcrossBatches() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    try {
      for (int limit : new int[] {0, 1, 0, 2}) {
        MicrobatchSource<Long, CountingSource.CounterMark> source =
            new MicrobatchSource<>(
                CountingSource.unbounded(), Duration.standardSeconds(5), 4, limit, 0, 1, 60000);
        int count = 0;
        for (Source<Long> split : source.split(options)) {
          Source.Reader<Long> reader =
              ((MicrobatchSource<Long, CountingSource.CounterMark>) split)
                  .getOrCreateReader(options, null);
          if (reader.start()) {
            count++;
          }
          assertFalse(reader.advance());
        }
        assertEquals(limit, count);
      }
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void zeroQuotaPreservesCheckpointAndWatermark() throws Exception {
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            CountingSource.unbounded(), Duration.standardSeconds(5), 1, 0, 0, 1, 60000);
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    Instant watermark = new Instant(1234L);
    byte[] checkpoint =
        CoderHelpers.toByteArray(
            new CountingSource.CounterMark(42L, watermark), source.getCheckpointMarkCoder());
    when(state.exists()).thenReturn(true);
    when(state.get()).thenReturn(new Tuple2<>(checkpoint, watermark));
    SparkUnboundedSource.Metadata metadata =
        StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
                new SerializablePipelineOptions(PipelineOptionsFactory.create()), "zeroQuota")
            .apply(source, Option.empty(), state)
            ._2();
    assertEquals(0L, metadata.getNumRecords());
    assertEquals(watermark, metadata.getLowWatermark());
    assertEquals(watermark, metadata.getHighWatermark());
    verify(state, never()).update(any());
  }

  @Test
  public void firstRecordCountsTowardBatchLimit() throws Exception {
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            CountingSource.unbounded(), Duration.standardSeconds(5), 1, 1, 0, 1, 60000);
    Source.Reader<Long> reader = source.getOrCreateReader(PipelineOptionsFactory.create(), null);
    try {
      assertTrue(reader.start());
      assertEquals(Long.valueOf(0), reader.getCurrent());
      assertFalse(reader.advance());

      assertTrue(reader.start());
      assertEquals(Long.valueOf(1), reader.getCurrent());
      assertFalse(reader.advance());
    } finally {
      MicrobatchSource.clearCache();
    }
  }
}
