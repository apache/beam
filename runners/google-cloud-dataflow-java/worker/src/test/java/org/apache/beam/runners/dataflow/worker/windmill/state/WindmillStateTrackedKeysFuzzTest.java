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
package org.apache.beam.runners.dataflow.worker.windmill.state;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItemCommitRequest;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.MultimapState;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.SetState;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.state.WatermarkHoldState;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Model-based randomized fuzz test comparing {@link WindmillStateInternals} backed by {@link
 * TieredWindmillStateCache} with tracked {@code is_new_key}, write elision, and tight per-cell
 * cache limits against a clean uncached baseline across all state kinds, evictions, cache-token
 * flips, commit failures, and {@code is_new_key} resets when the backend is empty.
 */
@RunWith(JUnit4.class)
public class WindmillStateTrackedKeysFuzzTest {

  private static final String COMP = "comp";
  private static final String[] FAMILIES = {"f1", "f2"};
  private static final ByteString KEY = ByteString.copyFromUtf8("fuzzKey");
  private static final long SHARDING_KEY = 7L;
  private static final WindmillComputationKey COMP_KEY =
      WindmillComputationKey.create(COMP, KEY, SHARDING_KEY);

  private static final StateTag<ValueState<String>> VAL1 =
      StateTags.value("v1", StringUtf8Coder.of());
  private static final StateTag<ValueState<String>> VAL2 =
      StateTags.value("v2", StringUtf8Coder.of());
  private static final StateTag<BagState<String>> BAG1 = StateTags.bag("b1", StringUtf8Coder.of());
  private static final StateTag<CombiningState<Integer, int[], Integer>> COMB1 =
      StateTags.combiningValueFromInputInternal("c1", VarIntCoder.of(), Sum.ofIntegers());
  private static final StateTag<WatermarkHoldState> HOLD_EARLIEST =
      StateTags.watermarkStateInternal("he", TimestampCombiner.EARLIEST);
  private static final StateTag<WatermarkHoldState> HOLD_LATEST =
      StateTags.watermarkStateInternal("hl", TimestampCombiner.LATEST);
  private static final StateTag<MapState<String, String>> MAP1 =
      StateTags.map("m1", StringUtf8Coder.of(), StringUtf8Coder.of());
  private static final StateTag<SetState<String>> SET1 = StateTags.set("s1", StringUtf8Coder.of());
  private static final StateTag<MultimapState<String, String>> MM1 =
      StateTags.multimap("mm1", StringUtf8Coder.of(), StringUtf8Coder.of());
  private static final StateTag<OrderedListState<String>> OL1 =
      StateTags.orderedList("ol1", StringUtf8Coder.of());

  private static final StateNamespace[] NAMESPACES = {
    StateNamespaces.global(),
    StateNamespaces.window(
        IntervalWindow.getCoder(),
        new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(100))),
    StateNamespaces.window(
        IntervalWindow.getCoder(),
        new IntervalWindow(Instant.ofEpochMilli(100), Instant.ofEpochMilli(200))),
    StateNamespaces.window(
        IntervalWindow.getCoder(),
        new IntervalWindow(Instant.ofEpochMilli(200), Instant.ofEpochMilli(300))),
  };

  private static Closeable noopScope() {
    return () -> {};
  }

  private static String randomPayload(Random rng) {
    // Mix tiny values with oversized payloads to force per-cell and whole-entry cache drops.
    int len = rng.nextInt(10) == 0 ? 400 + rng.nextInt(600) : rng.nextInt(12);
    char c = (char) ('a' + rng.nextInt(26));
    StringBuilder sb = new StringBuilder(len);
    for (int i = 0; i < len; i++) {
      sb.append(c);
    }
    return sb.toString();
  }

  private static final class Harness {
    final InMemoryWindmillStateBackend backend = new InMemoryWindmillStateBackend();
    final WindmillStateCache cache;
    long workToken = 1L;
    long totalFetchRounds = 0L;

    Harness(WindmillStateCache cache) {
      this.cache = cache;
    }

    WindmillStateInternals<String> open(
        String family, boolean isNewKey, Instant watermark, WindmillStateCache.ForKey forKey) {
      return new WindmillStateInternals<>(
          "fuzzKey",
          family,
          backend.newReader(KEY, SHARDING_KEY, workToken),
          isNewKey,
          forKey.forFamily(family, watermark),
          WindmillTagEncodingV1.instance(),
          WindmillStateTrackedKeysFuzzTest::noopScope);
    }

    void persist(WindmillStateInternals<String> internals, long cacheToken, boolean apply) {
      WorkItemCommitRequest.Builder b =
          WorkItemCommitRequest.newBuilder()
              .setKey(KEY)
              .setShardingKey(SHARDING_KEY)
              .setWorkToken(workToken)
              .setCacheToken(cacheToken);
      internals.persist(b);
      totalFetchRounds += backend.getRecordedRequests().size();
      backend.clearRecorded();
      if (apply) {
        backend.applyCommit(b.build());
      }
    }
  }

  @Test
  public void testRandomizedEquivalence() {
    for (boolean mapViaMultimap : new boolean[] {true, false}) {
      for (long seed = 1L; seed <= 20L; seed++) {
        runSeed(seed, mapViaMultimap);
      }
    }
  }

  private static void runSeed(long seed, boolean mapViaMultimap) {
    Random rng = new Random(seed * 31L + (mapViaMultimap ? 100 : 0));
    // Deterministic compaction to keep combining state counts identical when comparing.
    WindmillStateInternals.COMPACT_NOW.set(() -> false);
    try {
      // Reference baseline: write elision off, cache hygiene off, tracked keys off, normal Guava.
      Harness ref =
          new Harness(
              WindmillStateCache.builder()
                  .setSizeMb(16)
                  .setSupportMapViaMultimap(mapViaMultimap)
                  .setEnableWriteElision(false)
                  .setEnableCacheHygiene(false)
                  .setEnableTrackedNewKeys(false)
                  .build());
      // Candidate: all optimizations on, tight entry cap to stress partial/full drops & evictions.
      Harness opt =
          new Harness(
              WindmillStateCache.builder()
                  .setSizeMb(1)
                  .setSupportMapViaMultimap(mapViaMultimap)
                  .setEnableWriteElision(true)
                  .setEnableCacheHygiene(true)
                  .setEnableTieredCache(true)
                  .setLargeCellThresholdBytes(256L)
                  .setEnableTrackedNewKeys(true)
                  .setMaxCachedEntryBytes(900L)
                  .build());

      // Also track a strictly-no-fewer-rounds check when using identical cache size/backend.
      long cacheToken = 1L;
      long watermarkMs = 0L;
      int workItems = 200;

      for (int wi = 0; wi < workItems; wi++) {
        if (rng.nextInt(15) == 0) {
          cacheToken++;
        }
        // Randomly invalidate only the candidate cache (simulating worker LRU eviction / restart).
        if (rng.nextInt(12) == 0) {
          opt.cache.forComputation(COMP).invalidate(KEY, SHARDING_KEY);
        }
        // Occasionally trigger a full backend reset on both sides (with a cache-token bump,
        // matching
        // Windmill key recycling) to exercise repeated is_new_key transitions.
        if (rng.nextInt(30) == 0) {
          ref.backend.clearAll();
          opt.backend.clearAll();
          cacheToken++;
        }
        boolean isNewKey = ref.backend.isEmpty() && (wi == 0 || rng.nextInt(2) == 0);
        if (isNewKey) {
          assertTrue(
              "seed=" + seed + " wi=" + wi + " opt backend not empty when ref is empty",
              opt.backend.isEmpty());
        }
        watermarkMs += rng.nextInt(25);
        Instant watermark = Instant.ofEpochMilli(watermarkMs);

        long ct = cacheToken;
        long token = ++ref.workToken;
        opt.workToken = token;
        WindmillStateCache.ForKey refKey =
            ref.cache.forComputation(COMP).forKey(COMP_KEY, ct, token, isNewKey);
        WindmillStateCache.ForKey optKey =
            opt.cache.forComputation(COMP).forKey(COMP_KEY, ct, token, isNewKey);

        Map<String, WindmillStateInternals<String>> refByFamily = new HashMap<>();
        Map<String, WindmillStateInternals<String>> optByFamily = new HashMap<>();
        int ops = 1 + rng.nextInt(10);
        boolean commitFails = rng.nextInt(10) == 0;
        boolean failBeforePersist = commitFails && rng.nextBoolean();

        for (int op = 0; op < ops; op++) {
          String family = FAMILIES[rng.nextInt(FAMILIES.length)];
          StateNamespace ns = NAMESPACES[rng.nextInt(NAMESPACES.length)];
          WindmillStateInternals<String> rs =
              refByFamily.computeIfAbsent(family, f -> ref.open(f, isNewKey, watermark, refKey));
          WindmillStateInternals<String> os =
              optByFamily.computeIfAbsent(family, f -> opt.open(f, isNewKey, watermark, optKey));
          String ctx =
              "seed="
                  + seed
                  + " mvmm="
                  + mapViaMultimap
                  + " wi="
                  + wi
                  + " op="
                  + op
                  + " fam="
                  + family
                  + " ns="
                  + ns;
          int kind = rng.nextInt(9);
          int action = rng.nextInt(5);
          switch (kind) {
            case 0:
            case 1:
              {
                StateTag<ValueState<String>> tag = kind == 0 ? VAL1 : VAL2;
                if (action == 0) {
                  assertEquals(
                      ctx + " val.read", rs.state(ns, tag).read(), os.state(ns, tag).read());
                } else if (action <= 2) {
                  String p = randomPayload(rng);
                  // Windmill treats empty TagValue bytes (StringUtf8Coder("")) as absent/null on
                  // refetch while retaining "" in-memory while cached; normalize to non-empty.
                  if (p.isEmpty()) {
                    p = "z";
                  }
                  rs.state(ns, tag).write(p);
                  os.state(ns, tag).write(p);
                } else if (action == 3) {
                  rs.state(ns, tag).clear();
                  os.state(ns, tag).clear();
                } else {
                  rs.state(ns, tag).readLater();
                  os.state(ns, tag).readLater();
                }
                break;
              }
            case 2:
              {
                if (action == 0) {
                  assertEquals(
                      ctx + " bag.read",
                      toList(rs.state(ns, BAG1).read()),
                      toList(os.state(ns, BAG1).read()));
                } else if (action <= 2) {
                  String p = randomPayload(rng);
                  rs.state(ns, BAG1).add(p);
                  os.state(ns, BAG1).add(p);
                } else if (action == 3) {
                  rs.state(ns, BAG1).clear();
                  os.state(ns, BAG1).clear();
                } else {
                  assertEquals(
                      ctx + " bag.isEmpty",
                      rs.state(ns, BAG1).isEmpty().read(),
                      os.state(ns, BAG1).isEmpty().read());
                }
                break;
              }
            case 3:
              {
                if (action == 0) {
                  assertEquals(
                      ctx + " comb.read", rs.state(ns, COMB1).read(), os.state(ns, COMB1).read());
                } else if (action <= 2) {
                  int v = rng.nextInt(50) - 25;
                  rs.state(ns, COMB1).add(v);
                  os.state(ns, COMB1).add(v);
                } else if (action == 3) {
                  rs.state(ns, COMB1).clear();
                  os.state(ns, COMB1).clear();
                } else {
                  rs.state(ns, COMB1).readLater();
                  os.state(ns, COMB1).readLater();
                }
                break;
              }
            case 4:
              {
                StateTag<WatermarkHoldState> tag = rng.nextBoolean() ? HOLD_EARLIEST : HOLD_LATEST;
                if (action == 0) {
                  assertEquals(
                      ctx + " hold.read", rs.state(ns, tag).read(), os.state(ns, tag).read());
                } else if (action <= 2) {
                  Instant ts = Instant.ofEpochMilli(1000L + rng.nextInt(100) * 10L);
                  rs.state(ns, tag).add(ts);
                  os.state(ns, tag).add(ts);
                } else {
                  rs.state(ns, tag).clear();
                  os.state(ns, tag).clear();
                }
                break;
              }
            case 5:
              {
                String mk = "k" + rng.nextInt(4);
                if (action == 0) {
                  assertEquals(
                      ctx + " map.get",
                      rs.state(ns, MAP1).get(mk).read(),
                      os.state(ns, MAP1).get(mk).read());
                } else if (action == 1) {
                  String p = randomPayload(rng);
                  // Avoid empty string in WindmillMap (appliance treats empty TagValue as absent).
                  if (p.isEmpty()) {
                    p = "x";
                  }
                  rs.state(ns, MAP1).put(mk, p);
                  os.state(ns, MAP1).put(mk, p);
                } else if (action == 2) {
                  rs.state(ns, MAP1).remove(mk);
                  os.state(ns, MAP1).remove(mk);
                } else if (action == 3) {
                  rs.state(ns, MAP1).clear();
                  os.state(ns, MAP1).clear();
                } else {
                  assertEquals(
                      ctx + " map.entries",
                      toMap(rs.state(ns, MAP1).entries().read()),
                      toMap(os.state(ns, MAP1).entries().read()));
                }
                break;
              }
            case 6:
              {
                String sk = "s" + rng.nextInt(4);
                if (action == 0) {
                  assertEquals(
                      ctx + " set.contains",
                      rs.state(ns, SET1).contains(sk).read(),
                      os.state(ns, SET1).contains(sk).read());
                } else if (action == 1) {
                  rs.state(ns, SET1).add(sk);
                  os.state(ns, SET1).add(sk);
                } else if (action == 2) {
                  rs.state(ns, SET1).remove(sk);
                  os.state(ns, SET1).remove(sk);
                } else if (action == 3) {
                  rs.state(ns, SET1).clear();
                  os.state(ns, SET1).clear();
                } else {
                  assertEquals(
                      ctx + " set.read",
                      toSet(rs.state(ns, SET1).read()),
                      toSet(os.state(ns, SET1).read()));
                }
                break;
              }
            case 7:
              {
                String mk = "mk" + rng.nextInt(4);
                if (action == 0) {
                  assertEquals(
                      ctx + " mm.get",
                      sortedList(rs.state(ns, MM1).get(mk).read()),
                      sortedList(os.state(ns, MM1).get(mk).read()));
                } else if (action == 1) {
                  String p = randomPayload(rng);
                  rs.state(ns, MM1).put(mk, p);
                  os.state(ns, MM1).put(mk, p);
                } else if (action == 2) {
                  rs.state(ns, MM1).remove(mk);
                  os.state(ns, MM1).remove(mk);
                } else if (action == 3) {
                  rs.state(ns, MM1).clear();
                  os.state(ns, MM1).clear();
                } else {
                  assertEquals(
                      ctx + " mm.keys",
                      toSet(rs.state(ns, MM1).keys().read()),
                      toSet(os.state(ns, MM1).keys().read()));
                }
                break;
              }
            case 8:
              {
                if (action == 0) {
                  assertEquals(
                      ctx + " ol.read",
                      sortedTimestamped(rs.state(ns, OL1).read()),
                      sortedTimestamped(os.state(ns, OL1).read()));
                } else if (action <= 2) {
                  Instant ts = Instant.ofEpochMilli(100L + rng.nextInt(20) * 5L);
                  String p = randomPayload(rng);
                  rs.state(ns, OL1).add(TimestampedValue.of(p, ts));
                  os.state(ns, OL1).add(TimestampedValue.of(p, ts));
                } else if (action == 3) {
                  rs.state(ns, OL1).clear();
                  os.state(ns, OL1).clear();
                } else {
                  int a = rng.nextInt(20);
                  int b = a + 1 + rng.nextInt(20 - a);
                  Instant start = Instant.ofEpochMilli(100L + a * 5L);
                  Instant end = Instant.ofEpochMilli(100L + b * 5L);
                  rs.state(ns, OL1).clearRange(start, end);
                  os.state(ns, OL1).clearRange(start, end);
                }
                break;
              }
            default:
              throw new AssertionError();
          }
        }

        if (failBeforePersist) {
          ref.cache.forComputation(COMP).invalidate(KEY, SHARDING_KEY);
          opt.cache.forComputation(COMP).invalidate(KEY, SHARDING_KEY);
          ref.backend.clearRecorded();
          opt.backend.clearRecorded();
          continue;
        }

        for (String family : refByFamily.keySet()) {
          ref.persist(refByFamily.get(family), cacheToken, !commitFails);
          opt.persist(optByFamily.get(family), cacheToken, !commitFails);
        }

        if (commitFails) {
          ref.cache.forComputation(COMP).invalidate(KEY, SHARDING_KEY);
          opt.cache.forComputation(COMP).invalidate(KEY, SHARDING_KEY);
        }
      }

      // Final full read-back from cold caches on both backends to confirm persisted equivalence.
      long finalToken = ++ref.workToken;
      opt.workToken = finalToken;
      cacheToken++;
      Instant finalWm = Instant.ofEpochMilli(watermarkMs);
      WindmillStateCache.ForKey refKey =
          ref.cache.forComputation(COMP).forKey(COMP_KEY, cacheToken, finalToken, false);
      WindmillStateCache.ForKey optKey =
          opt.cache.forComputation(COMP).forKey(COMP_KEY, cacheToken, finalToken, false);
      for (String family : FAMILIES) {
        WindmillStateInternals<String> rs = ref.open(family, false, finalWm, refKey);
        WindmillStateInternals<String> os = opt.open(family, false, finalWm, optKey);
        for (StateNamespace ns : NAMESPACES) {
          assertEquals(rs.state(ns, VAL1).read(), os.state(ns, VAL1).read());
          assertEquals(rs.state(ns, VAL2).read(), os.state(ns, VAL2).read());
          assertEquals(toList(rs.state(ns, BAG1).read()), toList(os.state(ns, BAG1).read()));
          assertEquals(rs.state(ns, COMB1).read(), os.state(ns, COMB1).read());
          assertEquals(rs.state(ns, HOLD_EARLIEST).read(), os.state(ns, HOLD_EARLIEST).read());
          assertEquals(rs.state(ns, HOLD_LATEST).read(), os.state(ns, HOLD_LATEST).read());
          assertEquals(
              toMap(rs.state(ns, MAP1).entries().read()),
              toMap(os.state(ns, MAP1).entries().read()));
          assertEquals(toSet(rs.state(ns, SET1).read()), toSet(os.state(ns, SET1).read()));
          assertEquals(
              toSet(rs.state(ns, MM1).keys().read()), toSet(os.state(ns, MM1).keys().read()));
          assertEquals(
              sortedTimestamped(rs.state(ns, OL1).read()),
              sortedTimestamped(os.state(ns, OL1).read()));
        }
      }
    } finally {
      WindmillStateInternals.COMPACT_NOW.remove();
    }
  }

  @Test
  public void testTrackedKeysNeverFetchMoreThanBaseline() {
    Random rng = new Random(42L);
    WindmillStateInternals.COMPACT_NOW.set(() -> false);
    try {
      Harness base =
          new Harness(
              WindmillStateCache.builder()
                  .setSizeMb(16)
                  .setSupportMapViaMultimap(true)
                  .setEnableWriteElision(true)
                  .setEnableCacheHygiene(true)
                  .setEnableTieredCache(true)
                  .setEnableTrackedNewKeys(false)
                  .build());
      Harness tracked =
          new Harness(
              WindmillStateCache.builder()
                  .setSizeMb(16)
                  .setSupportMapViaMultimap(true)
                  .setEnableWriteElision(true)
                  .setEnableCacheHygiene(true)
                  .setEnableTieredCache(true)
                  .setEnableTrackedNewKeys(true)
                  .build());
      long cacheToken = 1L;
      Instant wm = Instant.ofEpochMilli(0);
      for (int wi = 0; wi < 200; wi++) {
        boolean isNewKey = wi == 0;
        long token = ++base.workToken;
        tracked.workToken = token;
        WindmillStateCache.ForKey bk =
            base.cache.forComputation(COMP).forKey(COMP_KEY, cacheToken, token, isNewKey);
        WindmillStateCache.ForKey tk =
            tracked.cache.forComputation(COMP).forKey(COMP_KEY, cacheToken, token, isNewKey);
        WindmillStateInternals<String> bs = base.open("f1", isNewKey, wm, bk);
        WindmillStateInternals<String> ts = tracked.open("f1", isNewKey, wm, tk);
        StateNamespace ns = NAMESPACES[rng.nextInt(NAMESPACES.length)];
        int op = rng.nextInt(4);
        if (op == 0) {
          assertEquals(bs.state(ns, VAL1).read(), ts.state(ns, VAL1).read());
        } else if (op == 1) {
          bs.state(ns, VAL1).write("v" + wi);
          ts.state(ns, VAL1).write("v" + wi);
        } else if (op == 2) {
          assertEquals(toList(bs.state(ns, BAG1).read()), toList(ts.state(ns, BAG1).read()));
        } else {
          bs.state(ns, BAG1).add("b" + wi);
          ts.state(ns, BAG1).add("b" + wi);
        }
        base.persist(bs, cacheToken, true);
        tracked.persist(ts, cacheToken, true);
      }
      assertTrue(
          "tracked=" + tracked.totalFetchRounds + " > base=" + base.totalFetchRounds,
          tracked.totalFetchRounds <= base.totalFetchRounds);
    } finally {
      WindmillStateInternals.COMPACT_NOW.remove();
    }
  }

  @Test
  public void testTrackedKeyOversizedFirstWriteMarksNamespaceNonEmpty() {
    Harness h =
        new Harness(
            WindmillStateCache.builder()
                .setSizeMb(16)
                .setSupportMapViaMultimap(true)
                .setEnableWriteElision(true)
                .setEnableCacheHygiene(true)
                .setEnableTieredCache(true)
                .setEnableTrackedNewKeys(true)
                .setMaxCachedEntryBytes(1_000L)
                .build());
    StateNamespace ns = NAMESPACES[1];
    char[] arr = new char[1_200];
    java.util.Arrays.fill(arr, 'q');
    String big = new String(arr);

    // First work item (is_new_key): writes oversized bag and oversized value (both decline caching
    // on their very first persist, leaving the namespace absent from stateCache).
    long t1 = ++h.workToken;
    WindmillStateCache.ForKey k1 = h.cache.forComputation(COMP).forKey(COMP_KEY, 1L, t1, true);
    WindmillStateInternals<String> s1 = h.open("f1", true, Instant.ofEpochMilli(0), k1);
    s1.state(ns, BAG1).add(big);
    s1.state(ns, VAL1).write(big);
    s1.state(ns, OL1).add(TimestampedValue.of(big, Instant.ofEpochMilli(50)));
    h.persist(s1, 1L, true);

    // Second work item (is_new_key=false): must NOT treat those cells as known-empty!
    long t2 = ++h.workToken;
    WindmillStateCache.ForKey k2 = h.cache.forComputation(COMP).forKey(COMP_KEY, 1L, t2, false);
    WindmillStateInternals<String> s2 = h.open("f1", false, Instant.ofEpochMilli(0), k2);
    assertEquals(Collections.singletonList(big), toList(s2.state(ns, BAG1).read()));
    assertEquals(big, s2.state(ns, VAL1).read());
    assertEquals(
        Collections.singletonList("50:" + big), sortedTimestamped(s2.state(ns, OL1).read()));
    h.persist(s2, 1L, true);
  }

  private static <T> List<T> toList(Iterable<T> it) {
    List<T> out = new ArrayList<>();
    for (T t : it) {
      out.add(t);
    }
    return out;
  }

  private static List<String> sortedList(Iterable<String> it) {
    List<String> out = toList(it);
    Collections.sort(out);
    return out;
  }

  private static <T> Set<T> toSet(Iterable<T> it) {
    Set<T> out = new HashSet<>();
    for (T t : it) {
      out.add(t);
    }
    return out;
  }

  private static Map<String, String> toMap(Iterable<Map.Entry<String, String>> it) {
    Map<String, String> out = new HashMap<>();
    for (Map.Entry<String, String> e : it) {
      out.put(e.getKey(), e.getValue());
    }
    return out;
  }

  private static List<String> sortedTimestamped(Iterable<TimestampedValue<String>> it) {
    List<String> out = new ArrayList<>();
    for (TimestampedValue<String> tv : it) {
      out.add(tv.getTimestamp().getMillis() + ":" + tv.getValue());
    }
    Collections.sort(out);
    return out;
  }
}
