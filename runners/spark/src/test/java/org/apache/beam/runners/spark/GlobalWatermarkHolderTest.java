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
package org.apache.beam.runners.spark;

import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.IsEqual.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.SparkWatermarks;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.WatermarkAdvancingStreamingListener;
import org.apache.beam.sdk.testing.RegexMatcher;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.spark.SparkEnv;
import org.apache.spark.storage.BlockId;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.streaming.Time;
import org.apache.spark.streaming.api.java.JavaBatchInfo;
import org.apache.spark.streaming.api.java.JavaStreamingListenerBatchCompleted;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import scala.reflect.ClassTag;

/** A test suite for the propagation of watermarks in the Spark runner. */
public class GlobalWatermarkHolderTest {

  // Watermark holder requires valid SparkEnv
  @ClassRule public static SparkContextRule contextRule = new SparkContextRule();

  @Rule public ClearWatermarksRule clearWatermarksRule = new ClearWatermarksRule();

  @Rule public ExpectedException thrown = ExpectedException.none();

  private static final String INSTANT_PATTERN =
      "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}.[0-9]{3}Z";

  @Test
  public void testLowHighWatermarksAdvance() {
    Instant instant = new Instant(0);
    // low == high.

    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(5)), instant));
    GlobalWatermarkHolder.advance();
    // low < high.
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(10)),
            instant.plus(Duration.millis(15)),
            instant.plus(Duration.millis(100))));
    GlobalWatermarkHolder.advance();

    // assert watermarks in Broadcast.
    SparkWatermarks currentWatermarks = GlobalWatermarkHolder.get(0L).get(1);
    assertThat(currentWatermarks.getLowWatermark(), equalTo(instant.plus(Duration.millis(10))));
    assertThat(currentWatermarks.getHighWatermark(), equalTo(instant.plus(Duration.millis(15))));
    assertThat(
        currentWatermarks.getSynchronizedProcessingTime(),
        equalTo(instant.plus(Duration.millis(100))));

    // assert illegal watermark advance.
    thrown.expect(IllegalStateException.class);
    thrown.expectMessage(
        RegexMatcher.matches(
            "Low watermark "
                + INSTANT_PATTERN
                + " cannot be later then high watermark "
                + INSTANT_PATTERN));
    // low > high -> not allowed!
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(25)),
            instant.plus(Duration.millis(20)),
            instant.plus(Duration.millis(200))));
    GlobalWatermarkHolder.advance();
  }

  @Test
  public void testSynchronizedTimeMonotonic() {
    Instant instant = new Instant(0);

    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));
    GlobalWatermarkHolder.advance();

    thrown.expect(IllegalStateException.class);
    thrown.expectMessage("Synchronized processing time must advance.");
    // no actual advancement of watermarks - fine by Watermarks
    // but not by synchronized processing time.
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));
    GlobalWatermarkHolder.advance();
  }

  @Test
  public void testMultiSource() {
    Instant instant = new Instant(0);

    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));
    GlobalWatermarkHolder.add(
        2,
        new SparkWatermarks(
            instant.plus(Duration.millis(3)), instant.plus(Duration.millis(6)), instant));

    GlobalWatermarkHolder.advance();

    // assert watermarks for source 1.
    SparkWatermarks watermarksForSource1 = GlobalWatermarkHolder.get(0L).get(1);
    assertThat(watermarksForSource1.getLowWatermark(), equalTo(instant.plus(Duration.millis(5))));
    assertThat(watermarksForSource1.getHighWatermark(), equalTo(instant.plus(Duration.millis(10))));

    // assert watermarks for source 2.
    SparkWatermarks watermarksForSource2 = GlobalWatermarkHolder.get(0L).get(2);
    assertThat(watermarksForSource2.getLowWatermark(), equalTo(instant.plus(Duration.millis(3))));
    assertThat(watermarksForSource2.getHighWatermark(), equalTo(instant.plus(Duration.millis(6))));
  }

  @Test
  public void testWatermarkRetainedForSourceWithoutUpdate() {
    Instant instant = new Instant(0);

    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));
    GlobalWatermarkHolder.add(
        2,
        new SparkWatermarks(
            instant.plus(Duration.millis(3)), instant.plus(Duration.millis(6)), instant));

    GlobalWatermarkHolder.advance();

    // only source 1 reports progress in the next batch.
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(8)),
            instant.plus(Duration.millis(12)),
            instant.plus(Duration.millis(100))));

    GlobalWatermarkHolder.advance();

    // source 1 advanced.
    SparkWatermarks watermarksForSource1 = GlobalWatermarkHolder.get(0L).get(1);
    assertThat(watermarksForSource1.getLowWatermark(), equalTo(instant.plus(Duration.millis(8))));
    assertThat(watermarksForSource1.getHighWatermark(), equalTo(instant.plus(Duration.millis(12))));

    // source 2 had no update; its last known watermarks must be retained.
    SparkWatermarks watermarksForSource2 = GlobalWatermarkHolder.get(0L).get(2);
    assertThat(watermarksForSource2, notNullValue());
    assertThat(watermarksForSource2.getLowWatermark(), equalTo(instant.plus(Duration.millis(3))));
    assertThat(watermarksForSource2.getHighWatermark(), equalTo(instant.plus(Duration.millis(6))));
  }

  @Test
  public void testCompletedSourceAgesOut() {
    Instant instant = new Instant(0);

    // source 1 completes: its high watermark reaches the end of time.
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), BoundedWindow.TIMESTAMP_MAX_VALUE, instant));
    GlobalWatermarkHolder.add(
        2,
        new SparkWatermarks(
            instant.plus(Duration.millis(3)), instant.plus(Duration.millis(6)), instant));

    GlobalWatermarkHolder.advance();

    // the batch that completed the source still reports it.
    assertThat(GlobalWatermarkHolder.get(0L).get(1), notNullValue());

    GlobalWatermarkHolder.add(
        2,
        new SparkWatermarks(
            instant.plus(Duration.millis(8)),
            instant.plus(Duration.millis(12)),
            instant.plus(Duration.millis(100))));

    GlobalWatermarkHolder.advance();

    // a completed source is dropped so its last low watermark stops pinning the minimum.
    assertThat(GlobalWatermarkHolder.get(0L).containsKey(1), equalTo(false));
    assertThat(GlobalWatermarkHolder.get(0L).get(2), notNullValue());
  }

  @Test
  public void testHasWatermarksLifecycle() {
    assertThat(GlobalWatermarkHolder.hasWatermarks(), equalTo(false));

    Instant instant = new Instant(0);
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));
    assertThat(GlobalWatermarkHolder.hasWatermarks(), equalTo(true));

    GlobalWatermarkHolder.advance();
    assertThat(GlobalWatermarkHolder.hasWatermarks(), equalTo(true));

    GlobalWatermarkHolder.clear();
    assertThat(GlobalWatermarkHolder.hasWatermarks(), equalTo(false));
  }

  @Test
  @SuppressWarnings("rawtypes")
  public void testClearInvalidatesWatermarkCache() {
    // Populate watermarkCache with an empty map and a long TTL (30s).
    assertThat(GlobalWatermarkHolder.get(60_000L).isEmpty(), equalTo(true));

    Instant instant = new Instant(0);
    Map<Integer, SparkWatermarks> expected = new HashMap<>();
    expected.put(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));
    BlockId blockId = BlockId.apply("broadcast_0WATERMARKS");
    ClassTag<Map> tag = scala.reflect.ClassManifestFactory.fromClass(Map.class);
    SparkEnv.get()
        .blockManager()
        .putSingle(blockId, expected, StorageLevel.MEMORY_ONLY(), true, tag);

    // Before clear(), watermarkCache still returns the stale cached empty map.
    assertThat(GlobalWatermarkHolder.get(60_000L).isEmpty(), equalTo(true));

    // clear() must invalidate/reset watermarkCache so a subsequent get() reloads from BlockManager.
    GlobalWatermarkHolder.clear();
    SparkEnv.get()
        .blockManager()
        .putSingle(blockId, expected, StorageLevel.MEMORY_ONLY(), true, tag);

    SparkWatermarks reloaded = GlobalWatermarkHolder.get(60_000L).get(1);
    assertThat(reloaded, notNullValue());
    assertThat(reloaded.getLowWatermark(), equalTo(instant.plus(Duration.millis(5))));
    assertThat(reloaded.getHighWatermark(), equalTo(instant.plus(Duration.millis(10))));
  }

  @Test
  public void testWatermarkAdvancingListenerUpdatesAndClearResetsLastBatchTime() {
    Instant instant = new Instant(0);
    GlobalWatermarkHolder.add(
        1,
        new SparkWatermarks(
            instant.plus(Duration.millis(5)), instant.plus(Duration.millis(10)), instant));

    JavaBatchInfo batchInfo = mock(JavaBatchInfo.class);
    when(batchInfo.batchTime()).thenReturn(new Time(1000L));
    JavaStreamingListenerBatchCompleted event = mock(JavaStreamingListenerBatchCompleted.class);
    when(event.batchInfo()).thenReturn(batchInfo);

    WatermarkAdvancingStreamingListener listener = new WatermarkAdvancingStreamingListener();
    listener.onBatchCompleted(event);

    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), equalTo(1000L));
    assertThat(GlobalWatermarkHolder.get(0L).get(1), notNullValue());

    GlobalWatermarkHolder.markWatermarkSyncTimedOut(1000L);
    GlobalWatermarkHolder.markWatermarkSyncTimedOut(500L);
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), equalTo(1000L));

    GlobalWatermarkHolder.clear();
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), equalTo(0L));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), equalTo(0L));
    assertThat(GlobalWatermarkHolder.hasWatermarks(), equalTo(false));
    assertThat(GlobalWatermarkHolder.get(0L).isEmpty(), equalTo(true));

    // A trailing async batch-completed event from a pre-clear() listener must be ignored even
    // after a new run registers watermarks.
    listener.onBatchCompleted(event);
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), equalTo(0L));

    GlobalWatermarkHolder.add(
        2,
        new SparkWatermarks(
            instant.plus(Duration.millis(15)), instant.plus(Duration.millis(20)), instant));
    listener.onBatchCompleted(event);
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), equalTo(0L));
    assertThat(GlobalWatermarkHolder.get(0L).isEmpty(), equalTo(true));

    // A fresh listener created after clear() must still advance lastWatermarkedBatchTime even when
    // sourceTimes is empty (e.g., TestDStream / WatermarkSyncedDStream on batch 0).
    GlobalWatermarkHolder.clear();
    new WatermarkAdvancingStreamingListener().onBatchCompleted(event);
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), equalTo(1000L));
  }
}
