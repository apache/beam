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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import org.apache.beam.runners.core.construction.SerializablePipelineOptions;
import org.apache.beam.runners.spark.SparkContextRule;
import org.apache.beam.runners.spark.coders.CoderHelpers;
import org.apache.beam.runners.spark.stateful.StateSpecFunctions;
import org.apache.beam.sdk.io.CountingSource;
import org.apache.beam.sdk.io.Source;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.spark.Partition;
import org.apache.spark.rdd.RDD;
import org.apache.spark.streaming.State;
import org.apache.spark.streaming.Time;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.ClassRule;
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
      reader.close();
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
      reader.close();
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
          MicrobatchSource<Long, CountingSource.CounterMark>.Reader reader =
              ((MicrobatchSource<Long, CountingSource.CounterMark>) split)
                  .checkoutReader(options, null, null);
          if (reader.start()) {
            assertEquals(Long.valueOf(epoch), reader.getCurrent());
            count++;
          }
          assertFalse(reader.advance());
          reader.cacheAfterCommit(null);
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
        MicrobatchSource<Long, CountingSource.CounterMark>.Reader reader =
            source.checkoutReader(options, null, null);
        assertSame(source, reader.getCurrentSource());
        boolean available = reader.start();
        for (int i = 0; i < limit; i++) {
          assertTrue(available);
          assertEquals(Long.valueOf(expected++), reader.getCurrent());
          available = reader.advance();
        }
        assertFalse(available);
        reader.cacheAfterCommit(null);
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
      MicrobatchSource<Long, CountingSource.CounterMark>.Reader first =
          batch(1, 0).checkoutReader(options, null, null);
      assertTrue(first.start());
      assertFalse(first.advance());
      first.cacheAfterCommit(null);
      StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
              new SerializablePipelineOptions(options), "idle")
          .apply(batch(0, 1), Option.empty(), state);
      Source.Reader<Long> next = batch(1, 2).checkoutReader(options, null, null);
      assertSame(first, next);
      assertTrue(next.start());
      assertEquals(Long.valueOf(1), next.getCurrent());
      assertFalse(next.advance());
      first.cacheAfterCommit(null);

      // Another executor processed epoch 3. Do not revive our stale reader at epoch 4.
      StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
              new SerializablePipelineOptions(options), "idle")
          .apply(batch(0, 4), Option.empty(), state);
      Source.Reader<Long> resumed =
          batch(1, 5)
              .checkoutReader(
                  options, new CountingSource.CounterMark(42L, new Instant(1234L)), null);
      assertNotSame(first, resumed);
      assertTrue(resumed.start());
      assertEquals(Long.valueOf(43), resumed.getCurrent());
      assertFalse(resumed.advance());
      resumed.close();
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void directReaderUsesItsCheckpointWithoutDisturbingIdleReader() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CountingSource.CounterMark mark = new CountingSource.CounterMark(42L, new Instant(1234L));
    for (byte[] checkpoint : new byte[][] {null, {1}}) {
      try {
        MicrobatchSource<Long, CountingSource.CounterMark>.Reader idle =
            batch(1, 0).checkoutReader(options, null, null);
        idle.cacheAfterCommit(checkpoint);
        MicrobatchSource<Long, CountingSource.CounterMark> next = batch(1, 1);
        try (Source.Reader<Long> direct = next.getOrCreateReader(options, mark)) {
          assertNotSame(idle, direct);
          assertTrue(direct.start());
          assertEquals(Long.valueOf(43), direct.getCurrent());
        }
        try (Source.Reader<Long> reused = next.checkoutReader(options, null, checkpoint)) {
          assertSame(idle, reused);
          assertFalse(next.hasCacheEntry());
        }
      } finally {
        MicrobatchSource.clearCache();
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void duplicateCommitDoesNotCloseOrReplaceTheCachedReader() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    UnboundedSource.UnboundedReader<Long> delegate = mock(UnboundedSource.UnboundedReader.class);
    MicrobatchSource<Long, CountingSource.CounterMark> source =
        new MicrobatchSource<>(
            sourceAt41(delegate), Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 5);
    try {
      MicrobatchSource<Long, CountingSource.CounterMark>.Reader reader =
          source.checkoutReader(options, null, null);
      reader.cacheAfterCommit(new byte[] {1});
      reader.cacheAfterCommit(new byte[] {2});
      verify(delegate, never()).close();
      try (Source.Reader<Long> next = batch(1, 6).checkoutReader(options, null, new byte[] {1})) {
        assertSame(reader, next);
      }
      verify(delegate).close();
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void retryRestartsAtTheSameCheckpointAfterAPartialRead() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CountingSource.CounterMark mark = new CountingSource.CounterMark(42L, new Instant(1234L));
    try (Source.Reader<Long> first = batch(2, 5).getOrCreateReader(options, mark)) {
      assertTrue(first.start());
      assertEquals(Long.valueOf(43), first.getCurrent());

      try (Source.Reader<Long> retry = batch(1, 5).getOrCreateReader(options, mark)) {
        assertNotSame(first, retry);
        assertTrue(retry.start());
        assertEquals(Long.valueOf(43), retry.getCurrent());
        assertFalse(retry.advance());
      }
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
    try (Source.Reader<Long> reader = source.getOrCreateReader(options, null)) {
      assertFalse(reader.start());
      assertFalse(reader.advance());
      verify(inner, never()).start();
      verify(inner, never()).advance();
      verify(inner, never()).getCheckpointMark();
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

  @SuppressWarnings("unchecked")
  private static State<Tuple2<byte[], Instant>> stateAt(long offset) {
    State<Tuple2<byte[], Instant>> state = mock(State.class);
    Instant timestamp = new Instant(1234L);
    byte[] mark =
        CoderHelpers.toByteArray(
            new CountingSource.CounterMark(offset, timestamp),
            CountingSource.unbounded().getCheckpointMarkCoder());
    when(state.exists()).thenReturn(true);
    when(state.get()).thenReturn(new Tuple2<>(mark, timestamp));
    return state;
  }

  private static void readAt(
      MicrobatchSource<Long, CountingSource.CounterMark> source,
      State<Tuple2<byte[], Instant>> state) {
    StateSpecFunctions.<Long, CountingSource.CounterMark>mapSourceFunction(
            new SerializablePipelineOptions(PipelineOptionsFactory.create()), "recovery")
        .apply(source, Option.empty(), state);
  }

  @SuppressWarnings("unchecked")
  private static void assertNextOffset(long epoch) {
    State<Tuple2<byte[], Instant>> state = stateAt(42L);
    readAt(batch(1, epoch), state);
    ArgumentCaptor<Tuple2<byte[], Instant>> saved = ArgumentCaptor.forClass(Tuple2.class);
    verify(state).update(saved.capture());
    assertEquals(
        43L,
        CoderHelpers.fromByteArray(
                saved.getValue()._1(), CountingSource.unbounded().getCheckpointMarkCoder())
            .getLastEmitted());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void failedStartIsClosedBeforeTheNextEpoch() throws Exception {
    UnboundedSource<Long, CountingSource.CounterMark> source = mock(UnboundedSource.class);
    UnboundedSource.UnboundedReader<Long> reader = mock(UnboundedSource.UnboundedReader.class);
    when(source.getCheckpointMarkCoder())
        .thenReturn(CountingSource.unbounded().getCheckpointMarkCoder());
    when(source.getOutputCoder()).thenReturn(CountingSource.unbounded().getOutputCoder());
    when(source.createReader(any(), any())).thenReturn(reader);
    IOException failure = new IOException("start failed");
    RuntimeException closeFailure = new IllegalStateException("close failed");
    when(reader.start()).thenThrow(failure);
    doThrow(closeFailure).when(reader).close();
    try {
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  readAt(
                      new MicrobatchSource<>(
                          source, Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 5),
                      stateAt(40)));
      assertSame(failure, thrown.getCause());
      assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
      verify(reader).close();
      assertNextOffset(6);
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @SuppressWarnings("unchecked")
  private static UnboundedSource<Long, CountingSource.CounterMark> sourceAt41(
      UnboundedSource.UnboundedReader<Long> reader) throws IOException {
    UnboundedSource<Long, CountingSource.CounterMark> source = mock(UnboundedSource.class);
    when(source.getCheckpointMarkCoder())
        .thenReturn(CountingSource.unbounded().getCheckpointMarkCoder());
    when(source.getOutputCoder()).thenReturn(CountingSource.unbounded().getOutputCoder());
    when(source.createReader(any(), any())).thenReturn(reader);
    when(reader.start()).thenReturn(true);
    when(reader.getCurrent()).thenReturn(41L);
    when(reader.getCurrentTimestamp()).thenReturn(new Instant(1234L));
    when(reader.getWatermark()).thenReturn(new Instant(1234L));
    when(reader.getCheckpointMark())
        .thenReturn(new CountingSource.CounterMark(41L, new Instant(1234L)));
    return source;
  }

  @Test
  @SuppressWarnings("unchecked")
  public void failedStateUpdateCannotAdvanceTheNextBatch() throws Exception {
    UnboundedSource.UnboundedReader<Long> reader = mock(UnboundedSource.UnboundedReader.class);
    MicrobatchSource<Long, CountingSource.CounterMark> split =
        new MicrobatchSource<>(
            sourceAt41(reader), Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 5);
    State<Tuple2<byte[], Instant>> state = stateAt(40);
    IllegalStateException failure = new IllegalStateException("save failed");
    doThrow(failure).when(state).update(any());
    // A reader can report the original error again on close. Do not self-suppress it.
    doThrow(failure).when(reader).close();
    try {
      assertSame(failure, assertThrows(IllegalStateException.class, () -> readAt(split, state)));
      verify(reader).close();

      // A successful attempt saved the same checkpoint. Never reuse the failed reader.
      when(reader.advance()).thenReturn(true);
      readAt(batch(1, 6), stateAt(41));
      verify(reader, never()).advance();
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @SuppressWarnings("unchecked")
  private static UnboundedSource.UnboundedReader<Long> cacheReaderWithCloseFailure(
      Exception failure) throws IOException {
    UnboundedSource.UnboundedReader<Long> reader = mock(UnboundedSource.UnboundedReader.class);
    doThrow(failure).when(reader).close();
    readAt(
        new MicrobatchSource<>(
            sourceAt41(reader), Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 5),
        stateAt(40));
    return reader;
  }

  @Test
  public void staleReaderCloseFailureDoesNotAbortCheckout() throws Exception {
    try {
      UnboundedSource.UnboundedReader<Long> reader =
          cacheReaderWithCloseFailure(new IllegalStateException("close failed"));
      assertNextOffset(6);
      verify(reader).close();
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void staleReaderCloseFailureDoesNotAbortIdleBatch() throws Exception {
    try {
      UnboundedSource.UnboundedReader<Long> reader =
          cacheReaderWithCloseFailure(new IOException("close failed"));
      readAt(batch(0, 6), stateAt(42));
      assertFalse(batch(0, 6).hasCacheEntry());
      verify(reader).close();
      assertNextOffset(7);
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  public void speculativeAttemptMustMatchSparkCheckpoint() {
    try {
      readAt(batch(1, 5), stateAt(40));
      assertNextOffset(6);
      readAt(batch(1, 7), stateAt(40));
      readAt(batch(0, 8), stateAt(42));
      assertNextOffset(9);
    } finally {
      MicrobatchSource.clearCache();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void cacheEvictionCannotCloseAReaderDuringCheckpointing() throws Exception {
    UnboundedSource.UnboundedReader<Long> reader = mock(UnboundedSource.UnboundedReader.class);
    UnboundedSource<Long, CountingSource.CounterMark> source = sourceAt41(reader);
    State<Tuple2<byte[], Instant>> state = stateAt(41);
    doAnswer(
            invocation -> {
              MicrobatchSource.clearCache();
              verify(reader, never()).close();
              return null;
            })
        .when(state)
        .update(any());
    try {
      readAt(
          new MicrobatchSource<>(source, Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 4),
          stateAt(39));
      // Reuse the saved reader, then force the removal listener during the next update.
      when(reader.advance()).thenReturn(true);
      readAt(
          new MicrobatchSource<>(source, Duration.standardSeconds(5), 1, 1, 0, 1, 60000, 5), state);
      verify(reader).advance();
    } finally {
      MicrobatchSource.clearCache();
    }
    verify(reader).close();
  }

  @ClassRule
  public static SparkContextRule spark = new SparkContextRule("local[2]", Collections.emptyMap());

  @Test
  public void computeRotatesPerTickAndReplaysTheSameSplitOnRetry() {
    JavaStreamingContext jssc =
        new JavaStreamingContext(
            spark.getSparkContext(), new org.apache.spark.streaming.Duration(500));
    try {
      SourceDStream<Long, CountingSource.CounterMark> stream =
          new SourceDStream<>(
              jssc.ssc(),
              CountingSource.unbounded(),
              new SerializablePipelineOptions(PipelineOptionsFactory.create()),
              1L);
      for (long millis : new long[] {500, 1000, 1000, 1500}) {
        RDD<Tuple2<Source<Long>, CountingSource.CounterMark>> rdd =
            stream.compute(new Time(millis)).get();
        Partition[] partitions = rdd.getPartitions();
        assertEquals(2, partitions.length);
        for (Partition partition : partitions) {
          Source<Long> split = rdd.compute(partition, null).next()._1();
          assertEquals(
              partition.index() == (millis / 500) % 2,
              ((MicrobatchSource<?, ?>) split).hasRecordBudget());
        }
      }
    } finally {
      jssc.stop(false);
    }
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
      reader.close();
    }
  }
}
