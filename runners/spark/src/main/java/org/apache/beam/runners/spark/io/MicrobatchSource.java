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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalListener;
import com.google.common.cache.RemovalNotification;
import com.google.common.collect.Interner;
import com.google.common.collect.Interners;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.Source;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.util.BackOff;
import org.apache.beam.sdk.util.FluentBackoff;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link Source} that accommodates Spark's micro-batch oriented nature and wraps an {@link
 * UnboundedSource}.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class MicrobatchSource<T, CheckpointMarkT extends UnboundedSource.CheckpointMark>
    extends Source<T> {

  private static final Logger LOG = LoggerFactory.getLogger(MicrobatchSource.class);
  // Separate task attempts deserialize distinct sources for the same split. Canonicalize
  // by sourceId and splitId, without retaining a split after its readers expire.
  private static final Interner<MicrobatchSource<?, ?>> SPLIT_LOCKS = Interners.newWeakInterner();
  private static volatile Cache<MicrobatchSource<?, ?>, AtomicReference<Source.Reader<?>>>
      readerCache;

  private final UnboundedSource<T, CheckpointMarkT> source;
  private final Duration maxReadTime;
  private final int numInitialSplits;
  private final long maxNumRecords;
  private final long batchEpoch;
  private final int sourceId;
  private final double readerCacheInterval;

  // each split of the underlying UnboundedSource is associated with a (consistent) id
  // to match it's corresponding CheckpointMark state.
  private final int splitId;

  MicrobatchSource(
      final UnboundedSource<T, CheckpointMarkT> source,
      final Duration maxReadTime,
      final int numInitialSplits,
      final long maxNumRecords,
      final int splitId,
      final int sourceId,
      final double readerCacheInterval,
      final long batchEpoch) {
    this.source = source;
    this.maxReadTime = maxReadTime;
    this.numInitialSplits = numInitialSplits;
    this.maxNumRecords = maxNumRecords;
    this.batchEpoch = batchEpoch;
    this.splitId = splitId;
    this.sourceId = sourceId;
    this.readerCacheInterval = readerCacheInterval;
  }

  private static synchronized void initReaderCache(final long readerCacheInterval) {
    if (readerCache == null) {
      LOG.info("Creating reader cache. Cache interval = {} ms.", readerCacheInterval);
      readerCache =
          CacheBuilder.newBuilder()
              .expireAfterAccess(readerCacheInterval, TimeUnit.MILLISECONDS)
              .removalListener(new ReaderCacheRemovalListener())
              .build();
    }
  }

  /**
   * Divide the given number of records into {@code numSplits} approximately equal parts that sum to
   * {@code numRecords}. Rotate the remainder so even a one-record batch serves every split over
   * time.
   */
  private long[] splitNumRecords(final long numRecords, final int numSplits) {
    final long[] splitNumRecords = new long[numSplits];
    for (int i = 0; i < numSplits; i++) {
      splitNumRecords[i] = numRecords / numSplits;
    }
    long offset = Math.floorMod(batchEpoch, numSplits);
    for (int i = 0; i < numRecords % numSplits; i++) {
      splitNumRecords[(int) ((offset + i) % numSplits)]++;
    }
    return splitNumRecords;
  }

  List<? extends Source<T>> split(final PipelineOptions options) throws Exception {
    final List<MicrobatchSource<T, CheckpointMarkT>> result = new ArrayList<>();
    final List<? extends UnboundedSource<T, CheckpointMarkT>> splits =
        source.split(numInitialSplits, options);
    final int numSplits = splits.size();
    final long[] numRecords = splitNumRecords(maxNumRecords, numSplits);
    for (int i = 0; i < numSplits; i++) {
      // splits must be stable, and cannot change during consecutive executions
      // for example: Kafka should not add partitions if more then one topic is read.
      result.add(
          new MicrobatchSource<>(
              splits.get(i),
              maxReadTime,
              1,
              numRecords[i],
              i,
              sourceId,
              readerCacheInterval,
              batchEpoch));
    }
    return result;
  }

  /** Hold this executor-local lock through the entire read and checkpoint update for a split. */
  public Object readerLock() {
    return SPLIT_LOCKS.intern(this);
  }

  /** Keep an owned split alive during a zero-quota batch without creating a new reader. */
  public void skipBatch(byte[] checkpoint) {
    synchronized (readerLock()) {
      Reader reader = takeIdleReader(checkpoint);
      if (reader != null) {
        reader.cacheAfterCommit(checkpoint);
      }
    }
  }

  @SuppressWarnings("unchecked")
  private @Nullable Reader takeIdleReader(byte[] checkpoint) {
    AtomicReference<Source.Reader<?>> entry =
        readerCache == null ? null : readerCache.getIfPresent(this);
    if (entry == null) {
      return null;
    }
    // Only one of the task and the expiration listener may take ownership of the reader.
    Reader reader = (Reader) entry.getAndSet(null);
    readerCache.invalidate(this);
    if (reader == null) {
      return null;
    }
    // A speculative attempt can finish at a different offset than the task Spark accepted.
    if (reader.currentSource.batchEpoch != batchEpoch - 1
        || !Arrays.equals(reader.committedCheckpoint, checkpoint)) {
      try {
        reader.close();
      } catch (IOException | RuntimeException e) {
        LOG.warn("Failed to close stale cached reader for split [{}].", getId(), e);
      }
      return null;
    }
    reader.currentSource = this;
    reader.checkedOut = true;
    return reader;
  }

  /**
   * Check out a reader while holding {@link #readerLock()}. Close it on failure or call {@link
   * Reader#cacheAfterCommit(byte[])} after saving its checkpoint.
   */
  public Reader checkoutReader(
      PipelineOptions options, CheckpointMarkT checkpointMark, byte[] checkpoint)
      throws IOException {
    synchronized (readerLock()) {
      initReaderCache((long) readerCacheInterval);
      Reader reader = takeIdleReader(checkpoint);
      if (reader == null) {
        reader = new Reader(source.createReader(options, checkpointMark));
        reader.checkedOut = true;
      }
      return reader;
    }
  }

  /**
   * Check {@link #hasRecordBudget()} before reading a split. A zero budget leaves a new underlying
   * reader unstarted, so callers must not query its watermark or checkpoint. Direct callers get a
   * standalone reader at the requested checkpoint and must close it when finished.
   */
  public Source.Reader<T> getOrCreateReader(
      final PipelineOptions options, final CheckpointMarkT checkpointMark) throws IOException {
    return new Reader(source.createReader(options, checkpointMark));
  }

  @Override
  public void validate() {
    source.validate();
  }

  @Override
  public Coder<T> getOutputCoder() {
    return source.getOutputCoder();
  }

  public Coder<CheckpointMarkT> getCheckpointMarkCoder() {
    return source.getCheckpointMarkCoder();
  }

  /** Whether this split has a record budget for the current batch. */
  public boolean hasRecordBudget() {
    return maxNumRecords > 0;
  }

  public String getId() {
    return sourceId + "_" + splitId;
  }

  @Override
  public boolean equals(@Nullable Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof MicrobatchSource)) {
      return false;
    }
    MicrobatchSource<?, ?> that = (MicrobatchSource<?, ?>) o;
    if (sourceId != that.sourceId) {
      return false;
    }
    return splitId == that.splitId;
  }

  @Override
  public int hashCode() {
    int result = sourceId;
    result = 31 * result + splitId;
    return result;
  }

  /**
   * Mostly based on {@link org.apache.beam.sdk.io.BoundedReadFromUnboundedSource}'s <code>
   * UnboundedToBoundedSourceAdapter</code>, with some adjustments for Spark specifics.
   *
   * <p>This Reader reads until one of the following thresholds has been reached:
   *
   * <ol>
   *   <li>max records (per batch)
   *   <li>max read duration (per batch)
   * </ol>
   */
  public class Reader extends Source.Reader<T> {
    private long recordsRead = 0L;
    private MicrobatchSource<T, CheckpointMarkT> currentSource = MicrobatchSource.this;
    private Instant readEndTime;
    private final FluentBackoff backoffFactory;
    private final UnboundedSource.UnboundedReader<T> unboundedReader;
    private boolean started;
    private boolean checkedOut;
    private byte[] committedCheckpoint;

    /** Transfer ownership to the idle cache only after Spark accepts the state update. */
    public void cacheAfterCommit(byte[] checkpoint) {
      synchronized (currentSource.readerLock()) {
        // A second put would evict and close the reader we just returned.
        if (!checkedOut) {
          return;
        }
        checkedOut = false;
        committedCheckpoint = checkpoint == null ? null : checkpoint.clone();
        readerCache.put(currentSource, new AtomicReference<>(this));
      }
    }

    private Reader(final UnboundedSource.UnboundedReader<T> unboundedReader) {
      this.unboundedReader = unboundedReader;
      backoffFactory =
          FluentBackoff.DEFAULT
              .withInitialBackoff(Duration.millis(10))
              .withMaxBackoff(maxReadTime.minus(Duration.millis(1)))
              .withMaxCumulativeBackoff(maxReadTime.minus(Duration.millis(1)));
    }

    private boolean startIfNeeded() throws IOException {
      if (started) {
        return false;
      }
      boolean available = unboundedReader.start();
      started = true;
      return available;
    }

    private void prepareForNewBatchReading() {
      readEndTime = Instant.now().plus(maxReadTime);
      recordsRead = 0L;
    }

    @Override
    public boolean start() throws IOException {
      LOG.debug(
          "MicrobatchReader-{}: Starting a microbatch read from an unbounded source with a max "
              + "read time of {} millis, and max number of records {}.",
          splitId,
          maxReadTime,
          currentSource.maxNumRecords);

      prepareForNewBatchReading();
      if (!currentSource.hasRecordBudget()) {
        return false;
      }

      // either start a new read, or continue an existing one
      if (startIfNeeded()) {
        recordsRead++;
        return true;
      }
      return advanceWithBackoff();
    }

    @Override
    public boolean advance() throws IOException {
      if (!currentSource.hasRecordBudget()) {
        return false;
      }
      if (recordsRead >= currentSource.maxNumRecords) {
        finalizeCheckpoint();
        return false;
      } else {
        return advanceWithBackoff();
      }
    }

    private boolean advanceWithBackoff() throws IOException {
      // Try reading from the source with exponential backoff
      final BackOff backoff = backoffFactory.backoff();
      long nextSleep = backoff.nextBackOffMillis();
      while (nextSleep != BackOff.STOP) {
        if (readEndTime != null && Instant.now().isAfter(readEndTime)) {
          finalizeCheckpoint();
          return false;
        }
        if (unboundedReader.advance()) {
          recordsRead++;
          return true;
        }
        Uninterruptibles.sleepUninterruptibly(nextSleep, TimeUnit.MILLISECONDS);
        nextSleep = backoff.nextBackOffMillis();
      }
      finalizeCheckpoint();
      return false;
    }

    private void finalizeCheckpoint() throws IOException {
      unboundedReader.getCheckpointMark().finalizeCheckpoint();
      LOG.debug(
          "MicrobatchReader-{}: finalized CheckpointMark successfully after "
              + "reading {} records.",
          splitId,
          recordsRead);
    }

    @Override
    public T getCurrent() throws NoSuchElementException {
      return unboundedReader.getCurrent();
    }

    @Override
    public Instant getCurrentTimestamp() throws NoSuchElementException {
      return unboundedReader.getCurrentTimestamp();
    }

    @Override
    public void close() throws IOException {
      unboundedReader.close();
    }

    @Override
    public Source<T> getCurrentSource() {
      return currentSource;
    }

    @SuppressWarnings("unchecked")
    public CheckpointMarkT getCheckpointMark() {
      return (CheckpointMarkT) unboundedReader.getCheckpointMark();
    }

    public Instant getWatermark() {
      return unboundedReader.getWatermark();
    }
  }

  /** Listener to be called when a reader is removed from {@link MicrobatchSource#readerCache}. */
  private static class ReaderCacheRemovalListener
      implements RemovalListener<MicrobatchSource<?, ?>, AtomicReference<Source.Reader<?>>> {

    @Override
    public void onRemoval(
        final RemovalNotification<MicrobatchSource<?, ?>, AtomicReference<Source.Reader<?>>>
            notification) {
      try {
        Source.Reader<?> reader = notification.getValue().getAndSet(null);
        if (reader != null) {
          reader.close();
        }
      } catch (final IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @VisibleForTesting
  boolean hasCacheEntry() {
    return readerCache != null && readerCache.asMap().containsKey(this);
  }

  @VisibleForTesting
  public static void clearCache() {
    synchronized (MicrobatchSource.class) {
      if (readerCache != null) {
        readerCache.invalidateAll();
      }
    }
  }
}
