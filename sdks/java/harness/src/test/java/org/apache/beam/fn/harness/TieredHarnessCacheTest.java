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
package org.apache.beam.fn.harness;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.apache.beam.fn.harness.Cache.Shrinkable;
import org.apache.beam.fn.harness.Caches.ClearableCache;
import org.apache.beam.fn.harness.Caches.CompositeKey;
import org.apache.beam.fn.harness.Caches.CompositeKeyPrefix;
import org.apache.beam.runners.core.cache.TieredCacheBonusTuner;
import org.apache.beam.runners.core.cache.TieredCachePolicy;
import org.apache.beam.sdk.options.ExperimentalOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.SdkHarnessOptions;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.util.WeightedValue;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit and concurrency tests for {@link TieredHarnessCache} and its {@link Caches} integration. */
@RunWith(JUnit4.class)
public class TieredHarnessCacheTest {

  private static final long MB = 1L << 20;

  @Rule public transient Timeout globalTimeout = Timeout.seconds(120);

  private static CompositeKey rootKey(Object k) {
    return CompositeKeyPrefix.ROOT.valueKey(k);
  }

  private static final class WeightedShrinkable implements Shrinkable<Object>, Weighted {
    private final long weight;
    private final Supplier<Object> onShrink;

    WeightedShrinkable(long weight, Supplier<Object> onShrink) {
      this.weight = weight;
      this.onShrink = onShrink;
    }

    @Override
    public Object shrink() {
      return onShrink.get();
    }

    @Override
    public long getWeight() {
      return weight;
    }
  }

  @Test
  public void testFromOptionsDefaultOffAndExperimentParsingAndClamping() {
    // Default off: Guava backend.
    PipelineOptions defaultOpts = PipelineOptionsFactory.create();
    defaultOpts.as(SdkHarnessOptions.class).setMaxCacheMemoryUsageMb(64);
    Cache<String, String> defaultCache = Caches.fromOptions(defaultOpts);
    assertNull(Caches.getTieredBackendForTesting(defaultCache));

    // Experiment enabled with defaults.
    PipelineOptions enabledOpts = PipelineOptionsFactory.create();
    enabledOpts.as(SdkHarnessOptions.class).setMaxCacheMemoryUsageMb(64);
    enabledOpts
        .as(ExperimentalOptions.class)
        .setExperiments(Collections.singletonList(Caches.ENABLE_TIERED_CACHE_EXPERIMENT));
    Cache<String, String> tieredDefault = Caches.fromOptions(enabledOpts);
    TieredHarnessCache backend = Caches.getTieredBackendForTesting(tieredDefault);
    assertNotNull(backend);
    assertEquals(64L * MB, backend.maxWeightInBytes());
    assertEquals(
        TieredHarnessCache.DEFAULT_LARGE_ENTRY_THRESHOLD_BYTES, backend.largeEntryThresholdBytes());
    assertEquals(TieredHarnessCache.DEFAULT_SMALL_PROTECT_PERCENT, backend.smallProtectPercent());
    assertEquals(TieredHarnessCache.ADAPTIVE_BONUS, backend.fixedBonusBytes());
    assertEquals(0L, backend.currentBonusBytes());

    // Custom values and clamping + prefix non-collision.
    PipelineOptions customOpts = PipelineOptionsFactory.create();
    customOpts.as(SdkHarnessOptions.class).setMaxCacheMemoryUsageMb(32);
    customOpts
        .as(ExperimentalOptions.class)
        .setExperiments(
            Arrays.asList(
                Caches.ENABLE_TIERED_CACHE_EXPERIMENT,
                "other_" + Caches.TIERED_CACHE_LARGE_ENTRY_BYTES_EXPERIMENT + "=999999",
                Caches.TIERED_CACHE_LARGE_ENTRY_BYTES_EXPERIMENT + "=16",
                Caches.TIERED_CACHE_SMALL_PROTECT_PERCENT_EXPERIMENT + "=80",
                Caches.TIERED_CACHE_FIXED_BONUS_BYTES_EXPERIMENT + "=4096"));
    TieredHarnessCache clamped = Caches.getTieredBackendForTesting(Caches.fromOptions(customOpts));
    assertNotNull(clamped);
    assertEquals(64L, clamped.largeEntryThresholdBytes());
    assertEquals(50, clamped.smallProtectPercent());
    assertEquals(4096L, clamped.fixedBonusBytes());
    assertEquals(4096L, clamped.currentBonusBytes());

    // Invalid numeric values fall back safely to defaults.
    PipelineOptions invalidOpts = PipelineOptionsFactory.create();
    invalidOpts.as(SdkHarnessOptions.class).setMaxCacheMemoryUsageMb(16);
    invalidOpts
        .as(ExperimentalOptions.class)
        .setExperiments(
            Arrays.asList(
                Caches.ENABLE_TIERED_CACHE_EXPERIMENT,
                Caches.TIERED_CACHE_LARGE_ENTRY_BYTES_EXPERIMENT + "=not-a-number",
                Caches.TIERED_CACHE_SMALL_PROTECT_PERCENT_EXPERIMENT + "=abc",
                Caches.TIERED_CACHE_FIXED_BONUS_BYTES_EXPERIMENT + "=xyz"));
    TieredHarnessCache fallback =
        Caches.getTieredBackendForTesting(Caches.fromOptions(invalidOpts));
    assertNotNull(fallback);
    assertEquals(
        TieredHarnessCache.DEFAULT_LARGE_ENTRY_THRESHOLD_BYTES,
        fallback.largeEntryThresholdBytes());
    assertEquals(TieredHarnessCache.DEFAULT_SMALL_PROTECT_PERCENT, fallback.smallProtectPercent());
    assertEquals(TieredHarnessCache.ADAPTIVE_BONUS, fallback.fixedBonusBytes());
  }

  @Test
  public void testBasicSubCacheClearableAndNoopContracts() {
    // Noop & tiny caches store nothing and track nothing.
    for (long budget : new long[] {0L, 32L, 64L}) {
      ClearableCache<String, String> tiny =
          new ClearableCache<>(Caches.forMaximumBytesTiered(budget));
      tiny.put("k", "v");
      assertNull(tiny.peek("k"));
      assertEquals("loaded", tiny.computeIfAbsent("k", unused -> "loaded"));
      assertNull(tiny.peek("k"));
      assertEquals(0, tiny.trackedKeyCount());
      tiny.clear();
    }

    // Eternal tiered cache + nested SubCache + ClearableCache.
    Cache<String, String> parent = Caches.forMaximumBytesTiered(Long.MAX_VALUE);
    ClearableCache<String, String> outer = new ClearableCache<>(parent);
    ClearableCache<String, String> inner = new ClearableCache<>(Caches.subCache(outer, "inner"));
    Cache<String, String> child = Caches.subCache(inner, "leaf");

    parent.put("parentOnly", "pVal");
    parent.put("shared", "orig");
    outer.put("shared", "overwrittenByOuter");
    assertEquals("pVal", outer.computeIfAbsent("parentOnly", unused -> "mustNotRun"));
    inner.put("innerKey", "iVal");
    child.computeIfAbsent("leafKey", unused -> "lVal");

    assertEquals(3, outer.trackedKeyCount());
    assertEquals(2, inner.trackedKeyCount());

    inner.clear();
    assertNull(inner.peek("innerKey"));
    assertNull(child.peek("leafKey"));
    assertEquals("overwrittenByOuter", outer.peek("shared"));
    assertEquals(0, inner.trackedKeyCount());
    assertEquals(1, outer.trackedKeyCount());

    // Overwriting a tracked entry directly via parent untracks it from outer.
    parent.put("shared", "reownedByParent");
    assertEquals(0, outer.trackedKeyCount());
    outer.clear();
    assertEquals("reownedByParent", parent.peek("shared"));
    assertEquals("pVal", parent.peek("parentOnly"));

    // Failed puts / throwing loaders must not leak tracked keys or weight.
    long weightBefore = Caches.estimatedWeightInBytes(parent);
    assertThrows(NullPointerException.class, () -> outer.put("kNull", null));
    assertThrows(
        IllegalStateException.class,
        () ->
            outer.computeIfAbsent(
                "kBoom",
                unused -> {
                  throw new IllegalStateException("boom");
                }));
    assertThrows(
        NullPointerException.class, () -> outer.computeIfAbsent("kNullLoad", unused -> null));
    assertEquals(0, outer.trackedKeyCount());
    assertEquals(weightBefore, Caches.estimatedWeightInBytes(parent));
  }

  @Test
  public void testPutThrowingKeyEqualsAndByteStringKeyReplacementZeroDrift() throws Exception {
    Cache<Object, Object> parent = Caches.forMaximumBytesTiered(16 * MB);
    ClearableCache<Object, Object> cache = new ClearableCache<>(Caches.subCache(parent, "ns"));

    class BrokenKey {
      final boolean throwOnEquals;

      BrokenKey(boolean throwOnEquals) {
        this.throwOnEquals = throwOnEquals;
      }

      @Override
      public int hashCode() {
        return 42;
      }

      @Override
      public boolean equals(Object other) {
        if (throwOnEquals) {
          throw new IllegalStateException("broken equals");
        }
        return this == other;
      }
    }

    BrokenKey good = new BrokenKey(false);
    cache.put(good, "v1");
    long weightAfterGood = Caches.estimatedWeightInBytes(parent);
    assertEquals(1, cache.trackedKeyCount());

    BrokenKey bad = new BrokenKey(true);
    assertThrows(IllegalStateException.class, () -> cache.put(bad, "v2"));
    assertEquals(weightAfterGood, Caches.estimatedWeightInBytes(parent));
    assertEquals(1, cache.trackedKeyCount());

    cache.clear();
    assertEquals(0, cache.trackedKeyCount());
    assertEquals(0L, Caches.estimatedWeightInBytes(parent));

    // ByteString literal vs bounded replacement has zero weight drift.
    Cache<ByteString, String> bsCache = Caches.forMaximumBytesTiered(16 * MB);
    ByteString literalKey = ByteString.copyFromUtf8("abcd");
    ByteString boundedKey;
    try (ByteStringOutputStream bsos = new ByteStringOutputStream()) {
      bsos.write(new byte[] {'a', 'b', 'c', 'd'});
      boundedKey = bsos.toByteString();
    }
    assertEquals(literalKey, boundedKey);
    assertNotEquals(literalKey.getClass(), boundedKey.getClass());
    bsCache.put(literalKey, "v1");
    bsCache.put(boundedKey, "v2");
    assertEquals("v2", bsCache.peek(literalKey));
    bsCache.remove(literalKey);
    assertEquals(0L, Caches.estimatedWeightInBytes(bsCache));
  }

  @Test
  public void testRecursiveComputeIfAbsentDoesNotDeadlock() {
    Cache<String, String> cache = Caches.forMaximumBytesTiered(16 * MB);
    Cache<String, String> child = Caches.subCache(cache, "nested");
    String result =
        cache.computeIfAbsent(
            "outer",
            k -> {
              String inner =
                  cache.computeIfAbsent(
                      "inner",
                      k2 -> {
                        child.put("sideEffect", "stored");
                        return "innerVal";
                      });
              return k + ":" + inner + ":" + child.peek("sideEffect");
            });
    assertEquals("outer:innerVal:stored", result);
    assertEquals("innerVal", cache.peek("inner"));
    assertEquals("stored", child.peek("sideEffect"));
  }

  @Test
  public void testDescribeStatsMatchesContract() {
    Cache<WeightedValue<Integer>, WeightedShrinkable> cache =
        Caches.forMaximumBytesTiered(1000 * MB);
    for (int i = 0; i < 100; ++i) {
      cache.computeIfAbsent(
          WeightedValue.of(i, MB), (key) -> new WeightedShrinkable(2 * MB, () -> null));
      cache.peek(WeightedValue.of(i, MB));
      cache.put(WeightedValue.of(100 + i, MB), new WeightedShrinkable(2 * MB, () -> null));
    }

    String stats = cache.describeStats();
    assertThat(stats, containsString("used/max 600/1000 MB"));
    assertThat(stats, anyOf(containsString("hit 50.00%"), containsString("hit 50,00%")));
    assertThat(stats, containsString("lookups 200"));
    assertThat(stats, containsString("avg load time"));
    assertThat(stats, containsString("loads 100"));
    assertThat(stats, containsString("evictions 0"));
    assertThat(stats, containsString("tiered("));

    // Evict all 200 prior entries with a 999 MB shrinkable entry.
    WeightedShrinkable big =
        new WeightedShrinkable(899 * MB, () -> WeightedValue.of("shrunk", 449 * MB));
    cache.put(WeightedValue.of(1000, 100 * MB), big);
    assertThat(cache.describeStats(), containsString("used/max 999/1000 MB"));
    assertThat(cache.describeStats(), containsString("evictions 200"));

    // Trigger shrink: 100 + 449 + 1 + 55 = 605 MB, evictions = 201.
    cache.put(WeightedValue.of(1001, MB), new WeightedShrinkable(55 * MB, () -> null));
    assertThat(cache.describeStats(), containsString("used/max 605/1000 MB"));
    assertThat(cache.describeStats(), containsString("evictions 201"));

    // Composite key namespace weight is included: +34 + 8 + 3 = 650 MB.
    Caches.subCache(cache, WeightedValue.of("subCache", 34 * MB))
        .put(WeightedValue.of("subCacheKey", 8 * MB), WeightedValue.of("subCacheValue", 3 * MB));
    assertThat(cache.describeStats(), containsString("used/max 650/1000 MB"));
  }

  @Test
  public void testShrinkableOversizedNonShrinkingAndClearRaces() {
    // 1. Basic shrink on eviction.
    WeightedValue<String> shrinkKey = WeightedValue.of("shrinkable", MB);
    Shrinkable<Object> shrinkable = () -> WeightedValue.of("wasShrunk", 1);
    Cache<Object, Object> c1 = Caches.forMaximumBytesTiered(3 * MB - 1);
    c1.put(shrinkKey, WeightedValue.of(shrinkable, MB));
    assertSame(shrinkable, c1.peek(shrinkKey));
    c1.put(WeightedValue.of("other", 1), WeightedValue.of("value", MB));
    assertEquals("wasShrunk", c1.peek(shrinkKey));

    // 2. Oversized Shrinkable inserted directly shrinks until it fits.
    Cache<Object, Object> c2 = Caches.forMaximumBytesTiered(4 * MB);
    c2.put("k", new WeightedShrinkable(6 * MB, () -> WeightedValue.of("fits", 2 * MB)));
    assertEquals("fits", c2.peek("k"));

    // 3. Oversized non-shrinkable removes stale previous value.
    c2.put("k", WeightedValue.of("tooBig", 8 * MB));
    assertNull(c2.peek("k"));

    // 4. Pathological Shrinkable returning >= old weight is dropped without looping.
    Cache<Object, Object> c3 = Caches.forMaximumBytesTiered(3 * MB);
    AtomicInteger badShrinks = new AtomicInteger();
    c3.put(
        "bad",
        new WeightedShrinkable(
            2 * MB,
            () -> {
              badShrinks.incrementAndGet();
              return WeightedValue.of("notSmaller", 2 * MB);
            }));
    c3.put("push", WeightedValue.of("p", 2 * MB));
    assertEquals(1, badShrinks.get());
    assertNull(c3.peek("bad"));
    assertEquals("p", c3.peek("push"));

    // 5. Cleared during shrink() must not resurrect.
    Cache<Object, Object> p5 = Caches.forMaximumBytesTiered(10 * MB);
    ClearableCache<String, Object> clr5 = new ClearableCache<>(Caches.subCache(p5, "bundle"));
    ClearableCache<String, Object> out5 = new ClearableCache<>(Caches.subCache(p5, "outer"));
    clr5.put(
        "k",
        new WeightedShrinkable(
            8 * MB,
            () -> {
              clr5.clear();
              return new WeightedShrinkable(2 * MB, () -> null);
            }));
    out5.put("big", WeightedValue.of("payload", 8 * MB));
    assertNull(clr5.peek("k"));
    assertEquals(0, clr5.trackedKeyCount());
    out5.clear();
    assertEquals(0L, Caches.estimatedWeightInBytes(p5));

    // 6. Does not clobber fresh post-clear entry.
    Cache<Object, Object> p6 = Caches.forMaximumBytesTiered(10 * MB);
    ClearableCache<String, Object> clr6 = new ClearableCache<>(Caches.subCache(p6, "bundle"));
    ClearableCache<String, Object> out6 = new ClearableCache<>(Caches.subCache(p6, "outer"));
    Weighted postClearIntercept =
        () -> {
          clr6.clear();
          clr6.put("k", "fresh-after-clear");
          return 1 * MB;
        };
    clr6.put("k", new WeightedShrinkable(8 * MB, () -> postClearIntercept));
    out6.put("big", WeightedValue.of("payload", 8 * MB));
    assertEquals("fresh-after-clear", clr6.peek("k"));
    assertEquals(1, clr6.trackedKeyCount());
    clr6.clear();
    out6.clear();
    assertEquals(0L, Caches.estimatedWeightInBytes(p6));

    // 7. Does not clobber concurrent fresh put.
    Cache<Object, Object> p7 = Caches.forMaximumBytesTiered(10 * MB);
    ClearableCache<String, Object> clr7 = new ClearableCache<>(Caches.subCache(p7, "bundle"));
    ClearableCache<String, Object> out7 = new ClearableCache<>(Caches.subCache(p7, "outer"));
    Weighted concurrentPutIntercept =
        () -> {
          clr7.put("k", "fresh-concurrent");
          return 1 * MB;
        };
    clr7.put("k", new WeightedShrinkable(8 * MB, () -> concurrentPutIntercept));
    out7.put("big", WeightedValue.of("payload", 8 * MB));
    assertEquals("fresh-concurrent", clr7.peek("k"));
    assertEquals(1, clr7.trackedKeyCount());
    clr7.clear();
    out7.clear();
    assertEquals(0L, Caches.estimatedWeightInBytes(p7));

    // 8. Cleared between epoch check and putIfAbsent does not resurrect.
    Cache<Object, Object> p8 = Caches.forMaximumBytesTiered(10 * MB);
    ClearableCache<String, Object> clr8 = new ClearableCache<>(Caches.subCache(p8, "bundle"));
    ClearableCache<String, Object> out8 = new ClearableCache<>(Caches.subCache(p8, "outer"));
    Weighted clearedMidPut =
        () -> {
          clr8.clear();
          return 1 * MB;
        };
    clr8.put("k", new WeightedShrinkable(8 * MB, () -> clearedMidPut));
    out8.put("big", WeightedValue.of("payload", 8 * MB));
    assertNull(clr8.peek("k"));
    assertEquals(0, clr8.trackedKeyCount());
    out8.clear();
    assertEquals(0L, Caches.estimatedWeightInBytes(p8));
  }

  @Test
  public void testSmallProvenTransitionsPeekMissToPutAndSizeClasses() {
    Cache<Object, Object> cache = Caches.forMaximumBytesTiered(10 * MB, 4096L, 5, 0L);
    TieredHarnessCache backend = Caches.getTieredBackendForTesting(cache);
    assertNotNull(backend);

    // 1. Write-only put() starts in SMALL_NEW.
    cache.put("wo", WeightedValue.of("v", 100L));
    assertEquals(TieredCachePolicy.SMALL_NEW, backend.entryListIndexForTesting(rootKey("wo")));

    // 2. Subsequent peek() hit promotes to SMALL_PROVEN_0 (< 512 B total).
    assertEquals("v", cache.peek("wo"));
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE, backend.entryListIndexForTesting(rootKey("wo")));

    // 3. Updating a proven small entry via put() preserves proven status.
    cache.put("wo", WeightedValue.of("v2", 100L));
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE, backend.entryListIndexForTesting(rootKey("wo")));

    // 4. peek() miss followed immediately by put() on the SAME key (StateFetchingIterators /
    //    MultimapSideInput pattern) marks READ_FETCHED -> immediately SMALL_PROVEN.
    assertNull(cache.peek("fetched"));
    cache.put("fetched", WeightedValue.of("loaded", 600L));
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE + 1,
        backend.entryListIndexForTesting(rootKey("fetched")));

    // 5. Pipelined peek() misses on two keys followed by puts promote BOTH to SMALL_PROVEN, while
    //    putting an unrelated un-missed key stays in SMALL_NEW.
    assertNull(cache.peek("pipeA"));
    assertNull(cache.peek("pipeB"));
    cache.put("unrelated", WeightedValue.of("u", 100L));
    cache.put("pipeA", WeightedValue.of("pa", 100L));
    cache.put("pipeB", WeightedValue.of("pb", 100L));
    assertEquals(
        TieredCachePolicy.SMALL_NEW, backend.entryListIndexForTesting(rootKey("unrelated")));
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE, backend.entryListIndexForTesting(rootKey("pipeA")));
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE, backend.entryListIndexForTesting(rootKey("pipeB")));

    // 6. computeIfAbsent() miss promotes small entry immediately to SMALL_PROVEN.
    cache.computeIfAbsent("cia", unused -> WeightedValue.of("c", 1500L));
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE + 2, backend.entryListIndexForTesting(rootKey("cia")));

    // 7. Entry exceeding threshold lives in LARGE; shrinking back moves to SMALL_NEW.
    cache.put("big", WeightedValue.of("b", 5000L));
    assertEquals(TieredCachePolicy.LARGE, backend.entryListIndexForTesting(rootKey("big")));
    cache.put("big", WeightedValue.of("smallNow", 100L));
    assertEquals(TieredCachePolicy.SMALL_NEW, backend.entryListIndexForTesting(rootKey("big")));
  }

  @Test
  public void testSmallStateProtectionFloorAndHotLargeVsColdSmall() {
    // 1. 10% small protection floor: small state <= 10% of 100 KB (10 KB) is protected against
    //    large churn even though the small entry is the oldest entry in the cache.
    Cache<Object, Object> protectedCache = Caches.forMaximumBytesTiered(100_000L, 4096L, 10, 0L);
    protectedCache.put("tinyHot", WeightedValue.of("s", 200L));
    for (int i = 0; i < 30; i++) {
      protectedCache.put("big-" + i, WeightedValue.of("b" + i, 20_000L));
    }
    assertEquals("s", protectedCache.peek("tinyHot"));

    // 2. Hot large entry (e.g. a hot side input) is NOT evicted by cold one-shot small scan keys.
    Cache<Object, Object> hotLargeCache = Caches.forMaximumBytesTiered(20_000L, 1024L, 5, 0L);
    hotLargeCache.put("hotSideInput", WeightedValue.of("side", 8_000L));
    for (int i = 0; i < 100; i++) {
      hotLargeCache.put("cold-" + i, WeightedValue.of("c", 300L));
      assertEquals("side", hotLargeCache.peek("hotSideInput"));
    }
    assertEquals("side", hotLargeCache.peek("hotSideInput"));
  }

  @Test
  public void testFixedBonusRetainsProvenSmallOverLargeChurn() {
    long budget = 40_000L;
    // Without bonus (0) and 0% small protection, large churn evicts older proven small entries.
    Cache<Object, Object> plainLru = Caches.forMaximumBytesTiered(budget, 1024L, 0, 0L);
    // With 16 KB bonus, proven small entries (~300 B) get ~32x multiplier and survive large churn.
    Cache<Object, Object> withBonus = Caches.forMaximumBytesTiered(budget, 1024L, 0, 16_384L);

    for (Cache<Object, Object> c : Arrays.asList(plainLru, withBonus)) {
      for (int i = 0; i < 10; i++) {
        final int idx = i;
        c.computeIfAbsent("hot-" + idx, unused -> WeightedValue.of("h" + idx, 150L));
      }
      // Churn 8 large entries (8 KB each = 64 KB > 40 KB budget).
      for (int i = 0; i < 8; i++) {
        c.put("large-" + i, WeightedValue.of("l" + i, 8_000L));
      }
    }
    int plainSurvivors = 0;
    int bonusSurvivors = 0;
    for (int i = 0; i < 10; i++) {
      if (plainLru.peek("hot-" + i) != null) {
        plainSurvivors++;
      }
      if (withBonus.peek("hot-" + i) != null) {
        bonusSurvivors++;
      }
    }
    assertEquals(0, plainSurvivors);
    assertEquals(10, bonusSurvivors);
  }

  @Test
  public void testAdaptiveTunerStepsUpOnMixedWorkloadAndResetsWithoutPressure() {
    long maxWeight = 400_000L;
    AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
    Cache<Object, Object> cache =
        Caches.forMaximumBytesTiered(maxWeight, 1024L, 0, -1L, fakeNanos::get);
    TieredHarnessCache backend = Caches.getTieredBackendForTesting(cache);
    assertNotNull(backend);
    assertEquals(0L, backend.currentBonusBytes());

    backend.stepTunerForTesting(fakeNanos.get()); // initialize tuner clock

    // Workload: 300 hot small entries (~400 B each -> ~120 KB total; ~10+ sampled across distinct
    // variance buckets at sampleUnit=12.5 KB) repeatedly read via peek-miss-then-put, while large
    // 25 KB streaming buffers churn continuously (never re-read).
    int smallCount = 300;
    int largeSeq = 0;
    for (int step = 0; step < 6; step++) {
      for (int round = 0; round < 15; round++) {
        for (int s = 0; s < smallCount; s++) {
          String k = "small-" + s;
          if (cache.peek(k) == null) {
            cache.put(k, WeightedValue.of("sv-" + s, 300L));
          }
        }
        // Push 18 churning large entries (450 KB > 400 KB budget).
        for (int l = 0; l < 18; l++) {
          cache.put("churn-" + largeSeq++, WeightedValue.of("lv", 25_000L));
        }
      }
      backend.stepTunerForTesting(
          fakeNanos.addAndGet(TieredCacheBonusTuner.STEP_INTERVAL_NANOS + 1L));
    }
    assertTrue(
        "Expected adaptive tuner to adopt positive bonusBytes, got "
            + backend.currentBonusBytes()
            + " ("
            + cache.describeStats()
            + ")",
        backend.currentBonusBytes() > 0L);

    // Once eviction pressure disappears (working set fits easily), EWMA misses decay below
    // MIN_BASELINE_MISSES and the tuner steps back down one level per interval to 0.
    for (int step = 0; step < 14; step++) {
      for (int i = 0; i < 400; i++) {
        String k = "fit-" + (i % 5);
        if (cache.peek(k) == null) {
          cache.put(k, WeightedValue.of("fv", 15_000L));
        }
      }
      backend.stepTunerForTesting(
          fakeNanos.addAndGet(TieredCacheBonusTuner.STEP_INTERVAL_NANOS + 1L));
    }
    assertEquals(0L, backend.currentBonusBytes());
  }

  @Test
  public void testWeightTrackingDoesNotOverflowNearLongMaxValue() {
    Cache<Object, Object> cache = Caches.forMaximumBytesTiered(Long.MAX_VALUE);
    long halfPlus = 5_000_000_000_000_000_000L;
    cache.put("k1", WeightedValue.of("v1", halfPlus));
    cache.put("k2", WeightedValue.of("v2", halfPlus));
    // 5e18 + 5e18 > Long.MAX_VALUE -> k1 must be evicted rather than wrapping negative.
    assertNull(cache.peek("k1"));
    assertEquals("v2", cache.peek("k2"));
  }

  @Test
  public void testConcurrentMixedWorkloadWithShrinkableClearableAndAdaptiveTuner()
      throws Exception {
    long maxWeight = 256 * 1024L;
    Cache<Object, Object> root = Caches.forMaximumBytesTiered(maxWeight);
    ClearableCache<Object, Object> sharedClearable =
        new ClearableCache<>(Caches.subCache(root, "shared"));
    int threads = 8;
    int opsPerThread = 600;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<?>> futures = new ArrayList<>();
    try {
      for (int t = 0; t < threads; t++) {
        final int tid = t;
        futures.add(
            pool.submit(
                () -> {
                  try {
                    start.await();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                  }
                  Random rng = new Random(tid * 1009L + 7L);
                  ClearableCache<Object, Object> threadBundle =
                      new ClearableCache<>(Caches.subCache(root, "bundle-" + tid));
                  for (int i = 0; i < opsPerThread; i++) {
                    int op = rng.nextInt(10);
                    String key = "k-" + rng.nextInt(64);
                    if (op < 3) {
                      Object v = sharedClearable.peek(key);
                      if (v == null && rng.nextBoolean()) {
                        sharedClearable.put(
                            key, WeightedValue.of("v-" + i, 128L + rng.nextInt(8192)));
                      }
                    } else if (op < 5) {
                      sharedClearable.computeIfAbsent(
                          "cia-" + rng.nextInt(32),
                          k -> {
                            // Exercise nested recursive computeIfAbsent on a sibling key.
                            threadBundle.computeIfAbsent(
                                "nested-" + rng.nextInt(16), unused -> WeightedValue.of("n", 256L));
                            return WeightedValue.of("loaded-" + k, 256L + rng.nextInt(4096));
                          });
                    } else if (op < 7) {
                      long w = 4096L + rng.nextInt(32_768);
                      threadBundle.put(
                          "shr-" + rng.nextInt(16),
                          new WeightedShrinkable(
                              w, () -> w > 2048L ? WeightedValue.of("shrunk", w / 2) : null));
                    } else if (op == 7) {
                      sharedClearable.remove(key);
                    } else if (op == 8) {
                      threadBundle.clear();
                    } else if (tid == 0 && (i & 31) == 0) {
                      sharedClearable.clear();
                    }
                  }
                  threadBundle.clear();
                  assertEquals(0, threadBundle.trackedKeyCount());
                }));
      }
      start.countDown();
      for (Future<?> f : futures) {
        f.get(60, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
    }

    sharedClearable.clear();
    assertEquals(0, sharedClearable.trackedKeyCount());
    assertEquals(0L, Caches.estimatedWeightInBytes(root));
  }
}
