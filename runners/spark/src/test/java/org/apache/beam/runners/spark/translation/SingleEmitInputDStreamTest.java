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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import java.io.IOException;
import java.io.ObjectStreamClass;
import java.io.Serializable;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.runners.spark.ClearWatermarksRule;
import org.apache.beam.runners.spark.SparkContextRule;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.SparkWatermarks;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.WatermarkAdvancingStreamingListener;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.JavaSparkContext$;
import org.apache.spark.rdd.RDD;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.Time;
import org.apache.spark.streaming.api.java.JavaBatchInfo;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.api.java.JavaStreamingListenerBatchCompleted;
import org.apache.spark.streaming.api.java.JavaStreamingListenerWrapper;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import scala.Option;

/**
 * Tests for {@link SingleEmitInputDStream} class which ensures data is emitted exactly once in
 * Spark streaming context.
 */
public class SingleEmitInputDStreamTest implements Serializable {
  @Rule public transient SparkContextRule sparkContext = new SparkContextRule();
  @Rule public transient ClearWatermarksRule clearWatermarksRule = new ClearWatermarksRule();
  @Rule public transient TemporaryFolder temporaryFolder = new TemporaryFolder();
  private final Duration checkpointDuration = new Duration(500L);

  /** Creates a temporary directory for storing checkpoints before each test execution. */
  @Before
  public void init() {
    try {
      temporaryFolder.create();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void singleEmitInputDStreamShouldBeEmitOnlyOnce() {
    // Initialize Spark contexts
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);

    // Create test data and wrap it in SingleEmitInputDStream
    final SingleEmitInputDStream<String> singleEmitInputDStream = singleEmitInputDSTream(jsc, jssc);
    singleEmitInputDStream.checkpoint(checkpointDuration);

    // First computation: should return the original data
    Option<RDD<String>> rddOption = singleEmitInputDStream.compute(null);
    RDD<String> rdd = rddOption.get();
    JavaRDD<String> javaRDD = JavaRDD.fromRDD(rdd, JavaSparkContext$.MODULE$.fakeClassTag());
    List<String> collect = javaRDD.collect();
    assertNotNull(collect);
    assertThat(collect, hasItems("foo", "bar"));

    // Second computation: should return empty RDD since data was already emitted
    rddOption = singleEmitInputDStream.compute(null);
    rdd = rddOption.get();
    javaRDD = JavaRDD.fromRDD(rdd, JavaSparkContext$.MODULE$.fakeClassTag());
    collect = javaRDD.collect();
    assertNotNull(collect);
    assertThat(collect, empty());
  }

  private SingleEmitInputDStream<String> singleEmitInputDSTream(
      JavaSparkContext jsc, JavaStreamingContext jssc) {
    final JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));
    final SingleEmitInputDStream<String> singleEmitInputDStream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd());
    return singleEmitInputDStream;
  }

  @Test
  public void singleEmitInputDStreamShouldBeEmptyAfterCheckpointRecovery()
      throws InterruptedException {
    // Set up checkpoint directory
    String checkpointPath = temporaryFolder.getRoot().getPath();

    // Initialize Spark contexts with checkpoint configuration
    JavaSparkContext jsc = sparkContext.getSparkContext();
    jsc.setCheckpointDir(checkpointPath);
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    jssc.checkpoint(checkpointPath);

    // Create test data and configure SingleEmitInputDStream
    final SingleEmitInputDStream<String> singleEmitInputDStream = singleEmitInputDSTream(jsc, jssc);
    singleEmitInputDStream.checkpoint(checkpointDuration);

    // Register output operation required by Spark Streaming
    singleEmitInputDStream.print();

    // Compute initial RDD and verify original data is present
    Option<RDD<String>> rddOption = singleEmitInputDStream.compute(null);
    RDD<String> rdd = rddOption.get();

    JavaRDD<String> javaRDD = JavaRDD.fromRDD(rdd, JavaSparkContext$.MODULE$.fakeClassTag());
    List<String> collect = javaRDD.collect();
    assertNotNull(collect);
    assertThat(collect, hasItems("foo", "bar"));

    // Start streaming context to create checkpoint data
    jssc.start();
    // Wait for checkpoint to be created and written
    jssc.awaitTerminationOrTimeout(1000);
    // Ensure clean shutdown and checkpoint writing
    jssc.stop(true, true);

    // Recover streaming context from checkpoint
    JavaStreamingContext recoveredJssc =
        JavaStreamingContext.getOrCreate(
            checkpointPath,
            () -> {
              throw new RuntimeException(
                  "Should not create new context, should recover from checkpoint");
            });

    try {
      // Extract recovered DStream from the restored context
      @SuppressWarnings("unchecked")
      SingleEmitInputDStream<String> recoveredDStream =
          (SingleEmitInputDStream<String>) recoveredJssc.ssc().graph().getInputStreams()[0];

      // Compute RDD from recovered DStream and verify it's empty
      Option<RDD<String>> recoveredRddOption = recoveredDStream.compute(null);
      RDD<String> recoveredRdd = recoveredRddOption.get();
      JavaRDD<String> recoveredJavaRdd =
          JavaRDD.fromRDD(recoveredRdd, JavaSparkContext$.MODULE$.fakeClassTag());
      List<String> recoveredCollect = recoveredJavaRdd.collect();

      // Verify that recovered DStream produces empty results
      assertNotNull(recoveredCollect);
      assertThat(recoveredCollect, empty());

    } finally {
      // Ensure recovered context is properly cleaned up
      recoveredJssc.stop(true, true);
    }
  }

  @Test
  public void singleEmitInputDStreamWaitsForWatermarkWhenForceWatermarkSyncEnabled()
      throws Exception {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));
    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true);

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    // First batch records emittedBatchTimeMs = 1000 and emits data immediately.
    Option<RDD<String>> first = dstream.compute(new Time(1000L));
    List<String> firstCollect =
        JavaRDD.fromRDD(first.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect();
    assertThat(firstCollect, hasItems("foo", "bar"));

    // Second batch must block until WatermarkAdvancingStreamingListener completes batch 1000.
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicReference<Option<RDD<String>>> secondRef = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              started.countDown();
              secondRef.set(dstream.compute(new Time(2000L)));
              finished.countDown();
            });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertFalse(
          "compute(T2) should block while lastWatermarkedBatchTime < T1",
          finished.await(150, TimeUnit.MILLISECONDS));

      completeBatch(1000L);
      assertTrue(finished.await(5, TimeUnit.SECONDS));
    } finally {
      worker.interrupt();
      worker.join(5000);
    }

    List<String> secondCollect =
        JavaRDD.fromRDD(secondRef.get().get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect();
    assertThat(secondCollect, empty());

    // Subsequent batches (Batch 2+) must not block JobGenerator even while
    // lastWatermarkedBatchTime (1000) < previous batch time (2000).
    Option<RDD<String>> third = dstream.compute(new Time(3000L));
    List<String> thirdCollect =
        JavaRDD.fromRDD(third.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect();
    assertThat(thirdCollect, empty());
  }

  @Test
  public void singleEmitInputDStreamPreservesSerialVersionUid() {
    assertThat(
        ObjectStreamClass.lookup(SingleEmitInputDStream.class).getSerialVersionUID(),
        is(-5142818036475991641L));
  }

  @Test
  public void singleEmitInputDStreamReturnsImmediatelyWhenNoWatermarks() {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));
    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true);

    assertFalse(GlobalWatermarkHolder.hasWatermarks());
    Option<RDD<String>> first = dstream.compute(new Time(1000L));
    assertThat(
        JavaRDD.fromRDD(first.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(),
        hasItems("foo", "bar"));

    // Even though lastWatermarkedBatchTime (0) < 1000, no watermarks exist so this returns
    // immediately.
    long startNanos = System.nanoTime();
    Option<RDD<String>> second = dstream.compute(new Time(2000L));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertThat(elapsedMs, is(lessThan(5_000L)));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));
    assertThat(
        JavaRDD.fromRDD(second.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(), empty());
  }

  @Test
  public void singleEmitInputDStreamDoesNotWaitWhenForceWatermarkSyncDisabled() {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));
    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), false);

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));
    dstream.compute(new Time(1000L));

    // Must not wait when forceWatermarkSync is false.
    long startNanos = System.nanoTime();
    Option<RDD<String>> second = dstream.compute(new Time(2000L));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertThat(elapsedMs, is(lessThan(5_000L)));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));
    assertThat(
        JavaRDD.fromRDD(second.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(), empty());
  }

  @Test
  public void singleEmitInputDStreamPropagatesInterruptWhileWaitingForWatermark() throws Exception {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));
    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true);

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));
    dstream.compute(new Time(1000L));

    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicBoolean wasInterrupted = new AtomicBoolean(false);
    Thread worker =
        new Thread(
            () -> {
              started.countDown();
              dstream.compute(new Time(2000L));
              wasInterrupted.set(Thread.currentThread().isInterrupted());
              finished.countDown();
            });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertFalse(finished.await(50, TimeUnit.MILLISECONDS));

      worker.interrupt();
      assertTrue(finished.await(5, TimeUnit.SECONDS));
    } finally {
      worker.interrupt();
      worker.join(5000);
    }
    assertThat(wasInterrupted.get(), is(true));
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), is(0L));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));

    // Batch 2 must return promptly even though both lastWatermarkedBatchTime and
    // lastTimedOutWatermarkBatchTime are still 0, isolating the pendingWatermarkSync = false reset.
    long thirdStartNanos = System.nanoTime();
    Option<RDD<String>> third = dstream.compute(new Time(3000L));
    long thirdElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - thirdStartNanos);
    assertThat(thirdElapsedMs, is(lessThan(5_000L)));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));
    assertThat(
        JavaRDD.fromRDD(third.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(), empty());
  }

  @Test
  public void singleEmitInputDStreamRespectsTimeoutAndSharesAcrossStreams() {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    // Timeout safeguard waits for the configured timeout before exiting when watermarks never
    // advance, clears pendingWatermarkSync so Batch 2+ do not wait again, and shares the timeout
    // across other SingleEmitInputDStream instances for the same emitted batch time.
    long timeoutMs = 500L;
    SingleEmitInputDStream<String> firstStream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true, timeoutMs);
    SingleEmitInputDStream<String> secondStream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true, 30_000L);
    firstStream.compute(new Time(1000L));
    secondStream.compute(new Time(1000L));

    long secondStartNanos = System.nanoTime();
    Option<RDD<String>> timedOutSecond = firstStream.compute(new Time(2000L));
    long secondElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - secondStartNanos);
    assertThat(secondElapsedMs, is(greaterThanOrEqualTo(timeoutMs - 50L)));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(1000L));
    assertThat(
        JavaRDD.fromRDD(timedOutSecond.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(),
        empty());

    // Batch 2 must return promptly even though lastWatermarkedBatchTime is still 0 < 1000.
    long thirdStartNanos = System.nanoTime();
    Option<RDD<String>> timedOutThird = firstStream.compute(new Time(3000L));
    long thirdElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - thirdStartNanos);
    assertThat(thirdElapsedMs, is(lessThan(2_500L)));
    assertThat(
        JavaRDD.fromRDD(timedOutThird.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(),
        empty());

    // Second stream sharing emittedBatchTimeMs = 1000 must not stack another 30s timeout.
    long peerStartNanos = System.nanoTime();
    Option<RDD<String>> peerSecond = secondStream.compute(new Time(2000L));
    long peerElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - peerStartNanos);
    assertThat(peerElapsedMs, is(lessThan(2_500L)));
    assertThat(
        JavaRDD.fromRDD(peerSecond.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(),
        empty());
  }

  @Test
  public void singleEmitInputDStreamNegativeTimeoutFallsBackToDefault() throws Exception {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true, -1L);
    dstream.compute(new Time(1000L));

    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    Thread worker =
        new Thread(
            () -> {
              started.countDown();
              dstream.compute(new Time(2000L));
              finished.countDown();
            });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertFalse(finished.await(150, TimeUnit.MILLISECONDS));

      completeBatch(1000L);
      assertTrue(finished.await(5, TimeUnit.SECONDS));
    } finally {
      worker.interrupt();
      worker.join(5000);
    }
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));
  }

  @Test
  public void singleEmitInputDStreamUnblocksWhenStopped() throws Exception {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    SingleEmitInputDStream<String> stoppableDStream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true, 30_000L);
    stoppableDStream.compute(new Time(1000L));
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicReference<Option<RDD<String>>> resultRef = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              started.countDown();
              resultRef.set(stoppableDStream.compute(new Time(2000L)));
              finished.countDown();
            });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertFalse(finished.await(50, TimeUnit.MILLISECONDS));

      stoppableDStream.stop();
      assertTrue(finished.await(5, TimeUnit.SECONDS));
    } finally {
      worker.interrupt();
      worker.join(5000);
    }
    assertTrue(resultRef.get().isDefined());
    assertThat(
        JavaRDD.fromRDD(resultRef.get().get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(),
        empty());
  }

  @Test
  public void singleEmitInputDStreamUnblocksWhenSparkContextStopped() throws Exception {
    JavaSparkContext jsc = sparkContext.getSparkContext();
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true, 30_000L);
    dstream.compute(new Time(1000L));

    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    AtomicReference<Option<RDD<String>>> resultRef = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              started.countDown();
              resultRef.set(dstream.compute(new Time(2000L)));
              finished.countDown();
            });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertFalse(finished.await(50, TimeUnit.MILLISECONDS));

      // Stopping the underlying SparkContext without calling dstream.stop() must unblock the wait
      // and return Option.empty() instead of calling emptyRDD() on a stopped SparkContext.
      jsc.stop();
      assertTrue(finished.await(5, TimeUnit.SECONDS));
    } finally {
      worker.interrupt();
      worker.join(5000);
    }
    assertTrue(resultRef.get().isEmpty());
  }

  @Test
  public void singleEmitInputDStreamWithForceWatermarkSyncAfterCheckpointRecovery()
      throws Exception {
    String checkpointPath = temporaryFolder.getRoot().getPath();

    JavaSparkContext jsc = sparkContext.getSparkContext();
    jsc.setCheckpointDir(checkpointPath);
    JavaStreamingContext jssc = new JavaStreamingContext(jsc, checkpointDuration);
    jssc.checkpoint(checkpointPath);
    jssc.addStreamingListener(
        new JavaStreamingListenerWrapper(new WatermarkAdvancingStreamingListener()));

    JavaRDD<String> stringRDD = jsc.parallelize(Lists.newArrayList("foo", "bar"));
    SingleEmitInputDStream<String> dstream =
        new SingleEmitInputDStream<>(jssc.ssc(), stringRDD.rdd(), true);
    dstream.checkpoint(checkpointDuration);
    dstream.print();

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    // Start streaming context without a pre-start compute(null) so Batch 0 emits with a real Time
    // and exercises live watermark synchronization via WatermarkAdvancingStreamingListener.
    try {
      jssc.start();
      jssc.awaitTerminationOrTimeout(1500);
    } finally {
      jssc.stop(true, true);
    }
    assertTrue(
        "Expected WatermarkAdvancingStreamingListener to advance watermarks during live batches",
        GlobalWatermarkHolder.getLastWatermarkedBatchTime() > 0L);

    GlobalWatermarkHolder.clear();
    JavaStreamingContext recoveredJssc =
        JavaStreamingContext.getOrCreate(
            checkpointPath,
            () -> {
              throw new RuntimeException(
                  "Should not create new context, should recover from checkpoint");
            });

    try {
      @SuppressWarnings("unchecked")
      SingleEmitInputDStream<String> recoveredDStream =
          (SingleEmitInputDStream<String>) recoveredJssc.ssc().graph().getInputStreams()[0];

      GlobalWatermarkHolder.add(
          1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

      // Recovered DStream has already emitted before checkpointing, so subsequent batches return
      // empty RDDs immediately without blocking even when GlobalWatermarkHolder has watermarks.
      long startNanos = System.nanoTime();
      Option<RDD<String>> recoveredFirst = recoveredDStream.compute(new Time(1000L));
      assertThat(
          JavaRDD.fromRDD(recoveredFirst.get(), JavaSparkContext$.MODULE$.fakeClassTag()).collect(),
          empty());

      Option<RDD<String>> recoveredSecond = recoveredDStream.compute(new Time(2000L));
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
      assertThat(elapsedMs, is(lessThan(5_000L)));
      assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));
      assertThat(
          JavaRDD.fromRDD(recoveredSecond.get(), JavaSparkContext$.MODULE$.fakeClassTag())
              .collect(),
          empty());
    } finally {
      recoveredJssc.stop(true, true);
    }
  }

  private static void completeBatch(long batchTimeMs) {
    JavaBatchInfo batchInfo = mock(JavaBatchInfo.class);
    when(batchInfo.batchTime()).thenReturn(new Time(batchTimeMs));
    JavaStreamingListenerBatchCompleted event = mock(JavaStreamingListenerBatchCompleted.class);
    when(event.batchInfo()).thenReturn(batchInfo);
    new WatermarkAdvancingStreamingListener().onBatchCompleted(event);
  }
}
