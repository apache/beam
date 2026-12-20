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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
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
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.spark.streaming.State;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import scala.Option;
import scala.Tuple2;

public class MicrobatchSourceTest {
  @Test
  public void twoRecordsPerBatch() throws Exception {
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            CountingSource.unbounded(), Duration.standardSeconds(5), 1, 2, 0, 1, 60000, 0L);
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
        new MicrobatchSource<>(source, Duration.standardSeconds(5), 1, 2, 0, 1, 60000, 0L)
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
  public void singleRecordBudgetRotatesAcrossAllSplits() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    try {
      for (long epoch = 0; epoch < 8; epoch++) {
        MicrobatchSource<Long, CountingSource.CounterMark> source =
            new MicrobatchSource<>(
                CountingSource.unbounded(), Duration.standardSeconds(5), 4, 1, 0, 1, 60000, epoch);
        int count = 0;
        for (Source<Long> split : source.split(options)) {
          Source.Reader<Long> reader =
              ((MicrobatchSource<Long, CountingSource.CounterMark>) split)
                  .getOrCreateReader(options, null);
          if (reader.start()) {
            assertEquals(Long.valueOf(epoch), reader.getCurrent());
            count++;
          }
          assertFalse(reader.advance());
        }
        assertEquals(1, count);
      }
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void cachedReaderRespectsChangingQuotasWithoutSkippingRecords() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    try {
      long expected = 0;
      long epoch = 0;
      for (int limit : new int[] {0, 1, 0, 1, 2, 1}) {
        MicrobatchSource<Long, CountingSource.CounterMark> source = batch(limit, epoch++);
        Source.Reader<Long> reader = source.getOrCreateReader(options, null);
        assertSame(source, reader.getCurrentSource());
        boolean available = reader.start();
        for (int i = 0; i < limit; i++) {
          assertTrue(available);
          assertEquals(Long.valueOf(expected++), reader.getCurrent());
          available = reader.advance();
        }
        assertFalse(available);
      }
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  private static MicrobatchSource<Long, CountingSource.CounterMark> batch(int limit, long epoch) {
    return new MicrobatchSource<>(
        CountingSource.unbounded(), Duration.standardSeconds(5), 1, limit, 0, 1, 60000, epoch);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void idleBatchesKeepOnlyContinuouslyOwnedReaders() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    try {
      Source.Reader<Long> first = batch(1, 0).getOrCreateReader(options, null);
      assertTrue(first.start());
      assertFalse(first.advance());
      StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
              new SerializablePipelineOptions(options), "idle")
          .apply(batch(0, 1), Option.empty(), state);
      Source.Reader<Long> next = batch(1, 2).getOrCreateReader(options, null);
      assertSame(first, next);
      assertTrue(next.start());
      assertEquals(Long.valueOf(1), next.getCurrent());
      assertFalse(next.advance());

      // Another executor processed epoch 3. Do not revive our stale reader at epoch 4.
      StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
              new SerializablePipelineOptions(options), "idle")
          .apply(batch(0, 4), Option.empty(), state);
      Source.Reader<Long> resumed =
          batch(1, 5)
              .getOrCreateReader(options, new CountingSource.CounterMark(42L, new Instant(1234L)));
      assertNotSame(first, resumed);
      assertTrue(resumed.start());
      assertEquals(Long.valueOf(43), resumed.getCurrent());
      assertFalse(resumed.advance());
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void retryRestartsAtTheSameCheckpointAfterAPartialRead() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CountingSource.CounterMark mark = new CountingSource.CounterMark(42L, new Instant(1234L));
    try {
      Source.Reader<Long> first = batch(2, 5).getOrCreateReader(options, mark);
      assertTrue(first.start());
      assertEquals(Long.valueOf(43), first.getCurrent());

      Source.Reader<Long> retry = batch(1, 5).getOrCreateReader(options, mark);
      assertNotSame(first, retry);
      assertTrue(retry.start());
      assertEquals(Long.valueOf(43), retry.getCurrent());
      assertFalse(retry.advance());
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void taskExcludesOtherAttemptsUntilCheckpointIsSaved() {
    PipelineOptions options = PipelineOptionsFactory.create();
    MicrobatchSource<Long, CountingSource.CounterMark> split = batch(1, 5);
    Object lock = split.readerLock();
    assertSame(lock, batch(2, 5).readerLock());
    assertSame(lock, batch(0, 6).readerLock());
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    when(state.exists())
        .thenAnswer(
            invocation -> {
              assertTrue(Thread.holdsLock(lock));
              return false;
            });
    doAnswer(
            invocation -> {
              assertTrue(Thread.holdsLock(lock));
              return null;
            })
        .when(state)
        .update(any());
    try {
      StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
              new SerializablePipelineOptions(options), "retry")
          .apply(split, Option.empty(), state);
      verify(state).update(any());
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void emptyInitialCheckpointAndZeroQuotaNeverReadOrFinalize() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    UnboundedSource<Long, UnboundedSource.CheckpointMark> delegate = mock(UnboundedSource.class);
    UnboundedSource.UnboundedReader<Long> inner = mock(UnboundedSource.UnboundedReader.class);
    MicrobatchSource<Long, UnboundedSource.CheckpointMark> source =
        new MicrobatchSource<>(delegate, Duration.standardSeconds(5), 1, 0, 0, 1, 60000, 0L);
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    Tuple2<Iterable<byte[]>, SparkUnboundedSource.Metadata> result =
        StateSpecFunctions.<Long, UnboundedSource.CheckpointMark>mapSourceFunction(
                new SerializablePipelineOptions(options), "empty")
            .apply(source, Option.apply(EmptyCheckpointMark.get()), state);
    assertFalse(result._1().iterator().hasNext());
    verify(state, never()).update(any());
    verify(delegate, never()).createReader(any(), any());

    when(delegate.createReader(options, null)).thenReturn(inner);
    try {
      Source.Reader<Long> reader = source.getOrCreateReader(options, null);
      assertFalse(reader.start());
      assertFalse(reader.advance());
      verify(inner, never()).start();
      verify(inner, never()).advance();
      verify(inner, never()).getCheckpointMark();
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void remainderWrapsAcrossLastAndFirstSplitsAtNegativeEpoch() throws Exception {
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            CountingSource.unbounded(), Duration.standardSeconds(5), 4, 2, 0, 1, 60000, -1L);
    boolean[] budgets = new boolean[4];
    int i = 0;
    for (Source<Long> split : source.split(PipelineOptionsFactory.create())) {
      budgets[i++] = ((MicrobatchSource<?, ?>) split).hasRecordBudget();
    }
    assertArrayEquals(new boolean[] {true, false, false, true}, budgets);
  }

  @Test
  public void positiveRatesScaleToFractionalBatchDurations() {
    assertEquals(1L, SourceDStream.recordsPerBatch(1L, 100L));
    assertEquals(29L, SourceDStream.recordsPerBatch(100L, 290L));
    assertEquals(57L, SourceDStream.recordsPerBatch(100L, 570L));
    assertEquals(4L, SourceDStream.recordsPerBatch(3L, 1500L));
    assertEquals(Long.MAX_VALUE, SourceDStream.recordsPerBatch(Long.MAX_VALUE, 2000L));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void zeroQuotaStoresInitialCheckpointWithoutOpeningReader() throws Exception {
    UnboundedSource<Long, CountingSource.CounterMark> delegate = mock(UnboundedSource.class);
    when(delegate.getCheckpointMarkCoder())
        .thenReturn(CountingSource.unbounded().getCheckpointMarkCoder());
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(delegate, Duration.standardSeconds(5), 1, 0, 0, 1, 60000, 0L);
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    CountingSource.CounterMark mark = new CountingSource.CounterMark(42L, new Instant(1234L));
    Tuple2<Iterable<byte[]>, SparkUnboundedSource.Metadata> result =
        StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
                new SerializablePipelineOptions(PipelineOptionsFactory.create()), "zeroQuota")
            .apply(source, Option.apply(mark), state);
    assertFalse(result._1().iterator().hasNext());
    assertEquals(0L, result._2().getNumRecords());
    ArgumentCaptor<Tuple2<byte[], Instant>> saved = ArgumentCaptor.forClass(Tuple2.class);
    verify(state).update(saved.capture());
    assertArrayEquals(
        CoderHelpers.toByteArray(mark, source.getCheckpointMarkCoder()), saved.getValue()._1());
    assertEquals(BoundedWindow.TIMESTAMP_MIN_VALUE, saved.getValue()._2());
    verify(delegate, never()).createReader(any(), any());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void zeroQuotaPreservesCheckpointAndWatermark() throws Exception {
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            CountingSource.unbounded(), Duration.standardSeconds(5), 1, 0, 0, 1, 60000, 0L);
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    Instant watermark = new Instant(1234L);
    // A skipped batch must not attempt to decode even an opaque checkpoint.
    byte[] checkpoint = new byte[0];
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
            CountingSource.unbounded(), Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 0L);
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
