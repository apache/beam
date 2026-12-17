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
package org.apache.beam.runners.spark.translation;

import java.util.concurrent.TimeUnit;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder;
import org.apache.spark.api.java.JavaSparkContext$;
import org.apache.spark.rdd.RDD;
import org.apache.spark.streaming.StreamingContext;
import org.apache.spark.streaming.Time;
import org.apache.spark.streaming.dstream.ConstantInputDStream;
import org.apache.spark.streaming.dstream.QueueInputDStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;

/**
 * A specialized {@link ConstantInputDStream} that emits its RDD exactly once. Alternative to {@link
 * QueueInputDStream} when checkpointing is required.
 *
 * <p>Features:
 *
 * <ul>
 *   <li>Supports checkpointing
 *   <li>Guarantees single emission of data
 *   <li>Returns empty RDD after first emission
 * </ul>
 *
 * @param <T> The type of elements in the RDD
 */
public class SingleEmitInputDStream<T> extends ConstantInputDStream<T> {

  // Matches the pre-existing default serialVersionUID so Spark checkpoints written prior to
  // adding forceWatermarkSync and watermarkSyncTimeoutMs deserialize cleanly (defaulting to
  // false and 0L, respectively).
  private static final long serialVersionUID = -5142818036475991641L;

  private static final Logger LOG = LoggerFactory.getLogger(SingleEmitInputDStream.class);
  private static final long DEFAULT_WATERMARK_SYNC_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(60);

  private boolean emitted = false;
  private final boolean forceWatermarkSync;
  private final long watermarkSyncTimeoutMs;
  private transient boolean pendingWatermarkSync = false;
  private transient long emittedBatchTimeMs = 0L;
  private transient volatile boolean stopped = false;

  public SingleEmitInputDStream(StreamingContext ssc, RDD<T> rdd) {
    this(ssc, rdd, false);
  }

  /**
   * Creates a {@link SingleEmitInputDStream}.
   *
   * <p>When {@code forceWatermarkSync} is {@code true}, {@link
   * GlobalWatermarkHolder.WatermarkAdvancingStreamingListener} must be registered on {@code ssc} so
   * {@link GlobalWatermarkHolder#getLastWatermarkedBatchTime()} advances after the initial emitted
   * batch completes (assuming {@code validTime.milliseconds() > 0}, matching Spark's epoch-ms batch
   * times and {@link GlobalWatermarkHolder}'s {@code 0} sentinel). Synchronization occurs once
   * between the initial emitted batch and the following batch (subsequent batches return an empty
   * RDD without blocking Spark's {@code JobGenerator}), and is bounded by {@code 60000} ms (60
   * seconds) (shared across streams for the same emitted batch time, and exiting early if {@link
   * #stop()} is called or the underlying {@code SparkContext} is stopped). Note that during Spark's
   * graceful shutdown ({@code StreamingContext.stop(false, true)}), {@code JobGenerator} drains
   * in-flight batch generation before invoking {@link #stop()}, so if the initial batch failed
   * without firing {@code onBatchCompleted}, the wait is bounded by the timeout.
   */
  public SingleEmitInputDStream(StreamingContext ssc, RDD<T> rdd, boolean forceWatermarkSync) {
    this(ssc, rdd, forceWatermarkSync, DEFAULT_WATERMARK_SYNC_TIMEOUT_MS);
  }

  /**
   * Creates a {@link SingleEmitInputDStream} with a custom watermark synchronization timeout.
   *
   * <p>Values {@code <= 0} fall back to {@code 60000} ms (60 seconds). See {@link
   * #SingleEmitInputDStream(StreamingContext, RDD, boolean)} for watermark synchronization
   * semantics.
   */
  public SingleEmitInputDStream(
      StreamingContext ssc, RDD<T> rdd, boolean forceWatermarkSync, long watermarkSyncTimeoutMs) {
    super(ssc, rdd, JavaSparkContext$.MODULE$.fakeClassTag());
    this.forceWatermarkSync = forceWatermarkSync;
    this.watermarkSyncTimeoutMs = watermarkSyncTimeoutMs;
  }

  @Override
  public void stop() {
    this.stopped = true;
    super.stop();
  }

  @Override
  public Option<RDD<T>> compute(Time validTime) {
    if (this.emitted) {
      if (pendingWatermarkSync
          && validTime != null
          && validTime.milliseconds() > emittedBatchTimeMs) {
        waitForEmittedBatch(validTime);
        pendingWatermarkSync = false;
      }
      // Only return Option.empty() when SparkContext itself is stopped (emptyRDD() would throw).
      // Returning Option.empty() while SparkContext is still alive (e.g., after stop() during
      // graceful shutdown) causes UnionDStream.compute() to fail with "Could not generate RDD
      // from a parent for unifying".
      if (isContextStopped()) {
        return Option.empty();
      }
      try {
        return Option.apply(this.emptyRDD());
      } catch (IllegalStateException e) {
        if (isContextStopped()) {
          return Option.empty();
        }
        throw e;
      }
    } else {
      this.emitted = true;
      if (forceWatermarkSync && validTime != null && validTime.milliseconds() > 0) {
        emittedBatchTimeMs = validTime.milliseconds();
        pendingWatermarkSync = true;
      }
      return super.compute(validTime);
    }
  }

  private void waitForEmittedBatch(Time validTime) {
    long timeoutMs =
        watermarkSyncTimeoutMs > 0 ? watermarkSyncTimeoutMs : DEFAULT_WATERMARK_SYNC_TIMEOUT_MS;
    long startNanos = System.nanoTime();
    long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (!stopped
        && !isContextStopped()
        && GlobalWatermarkHolder.hasWatermarks()
        && GlobalWatermarkHolder.getLastWatermarkedBatchTime() < emittedBatchTimeMs
        && GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime() < emittedBatchTimeMs) {
      if (System.nanoTime() - startNanos >= timeoutNanos) {
        GlobalWatermarkHolder.markWatermarkSyncTimedOut(emittedBatchTimeMs);
        LOG.warn(
            "Timed out after {} ms waiting for watermark to advance to emitted batch time {} "
                + "(lastWatermarkedBatchTime={}); continuing batch {}.",
            timeoutMs,
            emittedBatchTimeMs,
            GlobalWatermarkHolder.getLastWatermarkedBatchTime(),
            validTime.milliseconds());
        break;
      }
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
  }

  private boolean isContextStopped() {
    // Do not call ssc.getState() here: it synchronizes on StreamingContext, which deadlocks
    // against StreamingContext.stop() -> DStreamGraph.stop() while JobGenerator holds DStreamGraph.
    StreamingContext ssc = this.context();
    return ssc != null && ssc.sparkContext() != null && ssc.sparkContext().isStopped();
  }

  private RDD<T> emptyRDD() {
    return this.context().sparkContext().emptyRDD(JavaSparkContext$.MODULE$.fakeClassTag());
  }
}
