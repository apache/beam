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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.base.Supplier;
import com.google.common.cache.CacheStats;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.Futures;
import java.io.Closeable;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Collections;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.dataflow.options.DataflowWorkerHarnessOptions;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.State;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateCache}. */
@RunWith(JUnit4.class)
public class WindmillStateCacheTest {

  @Rule public transient Timeout globalTimeout = Timeout.seconds(600);
  private static final String COMPUTATION = "computation";
  private static final long SHARDING_KEY = 123;
  private static final WindmillComputationKey COMPUTATION_KEY =
      WindmillComputationKey.create(COMPUTATION, ByteString.copyFromUtf8("key"), SHARDING_KEY);
  private static final String STATE_FAMILY = "family";
  private static final long MEGABYTES = 1024 * 1024;
  DataflowWorkerHarnessOptions options;

  WindmillTagEncoding windmillTagEncoding;

  private static class TestStateTag implements StateTag<TestState> {

    final String id;

    TestStateTag(String id) {
      this.id = id;
    }

    @Override
    public void appendTo(Appendable appendable) throws IOException {
      appendable.append(id);
    }

    @Override
    public String getId() {
      return id;
    }

    @Override
    public TestState bind(StateBinder binder) {
      throw new UnsupportedOperationException();
    }

    @Override
    public StateSpec<TestState> getSpec() {
      return null;
    }

    @Override
    public String toString() {
      return "Tag(" + id + ")";
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return (other instanceof TestStateTag) && Objects.equals(((TestStateTag) other).id, id);
    }

    @Override
    public int hashCode() {
      return Objects.hash(id);
    }
  }

  private static class TestState implements State {

    String value = null;

    TestState(String value) {
      this.value = value;
    }

    @Override
    public void clear() {
      this.value = null;
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return (other instanceof TestState) && Objects.equals(((TestState) other).value, value);
    }

    @Override
    public int hashCode() {
      return Objects.hash(value);
    }

    @Override
    public String toString() {
      return "State(" + value + ")";
    }
  }

  private static StateNamespace windowNamespace(long start) {
    return StateNamespaces.window(
        IntervalWindow.getCoder(), new IntervalWindow(new Instant(start), new Instant(start + 1)));
  }

  private static StateNamespace triggerNamespace(long start, int triggerIdx) {
    return StateNamespaces.windowAndTrigger(
        IntervalWindow.getCoder(),
        new IntervalWindow(new Instant(start), new Instant(start + 1)),
        triggerIdx);
  }

  private static WindmillComputationKey computationKey(
      String computationId, String key, long shardingKey) {
    return WindmillComputationKey.create(computationId, ByteString.copyFromUtf8(key), shardingKey);
  }

  private <T extends State> Optional<T> getFromCache(
      WindmillStateCache.ForKeyAndFamily keyCache, StateNamespace namespace, StateTag<T> address) {
    return (Optional<T>)
        Optional.ofNullable(
            keyCache.get(namespace, windmillTagEncoding.stateTag(namespace, address)));
  }

  private <T extends State> void putInCache(
      WindmillStateCache.ForKeyAndFamily keyCache,
      StateNamespace namespace,
      StateTag<? extends T> tag,
      T value,
      long weight) {
    keyCache.put(namespace, windmillTagEncoding.stateTag(namespace, tag), value, weight);
  }

  WindmillStateCache cache;

  @Before
  public void setUp() {
    options = PipelineOptionsFactory.as(DataflowWorkerHarnessOptions.class);
    windmillTagEncoding = WindmillTagEncodingV1.instance();
    cache = WindmillStateCache.builder().setSizeMb(400).build();
    assertEquals(0, cache.getWeight());
  }

  @Test
  public void conflictingUserAndSystemTags() {
    WindmillStateCache.ForKeyAndFamily keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    StateTag<ValueState<String>> userTag = StateTags.value("tag1", StringUtf8Coder.of());
    StateTag<ValueState<String>> systemTag = StateTags.makeSystemTagInternal(userTag);
    assertEquals(Optional.empty(), getFromCache(keyCache, StateNamespaces.global(), userTag));
    assertEquals(Optional.empty(), getFromCache(keyCache, StateNamespaces.global(), systemTag));
    Supplier<Closeable> closeableSupplier = () -> mock(Closeable.class);
    WindmillValue<String> userValue =
        new WindmillValue<>(
            StateNamespaces.global(),
            windmillTagEncoding.stateTag(StateNamespaces.global(), userTag),
            STATE_FAMILY,
            StringUtf8Coder.of(),
            false);
    WindmillValue<String> systemValue =
        new WindmillValue<>(
            StateNamespaces.global(),
            windmillTagEncoding.stateTag(StateNamespaces.global(), systemTag),
            STATE_FAMILY,
            StringUtf8Coder.of(),
            false);
    userValue.initializeForWorkItem(null, closeableSupplier);
    systemValue.initializeForWorkItem(null, closeableSupplier);

    userValue.write("userValue");
    systemValue.write("systemValue");
    putInCache(keyCache, StateNamespaces.global(), userTag, userValue, 1);
    putInCache(keyCache, StateNamespaces.global(), systemTag, systemValue, 1);

    assertEquals(
        Optional.of("userValue"),
        getFromCache(keyCache, StateNamespaces.global(), userTag).map(ValueState::read));
    assertEquals(
        Optional.of("systemValue"),
        getFromCache(keyCache, StateNamespaces.global(), systemTag).map(ValueState::read));
  }

  @Test
  public void testBasic() throws Exception {
    WindmillStateCache.ForKeyAndFamily keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.empty(),
        getFromCache(keyCache, StateNamespaces.global(), new TestStateTag("tag1")));
    assertEquals(
        Optional.empty(), getFromCache(keyCache, windowNamespace(0), new TestStateTag("tag2")));
    assertEquals(
        Optional.empty(), getFromCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag3")));
    assertEquals(
        Optional.empty(), getFromCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag2")));
    assertEquals(0, cache.getWeight());

    putInCache(
        keyCache, StateNamespaces.global(), new TestStateTag("tag1"), new TestState("g1"), 2);
    putInCache(keyCache, windowNamespace(0), new TestStateTag("tag2"), new TestState("w2"), 2);

    assertEquals(0, cache.getWeight());
    keyCache.persist();
    assertEquals(414, cache.getWeight());

    putInCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag3"), new TestState("t3"), 2);
    putInCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag2"), new TestState("t2"), 2);

    // Observes updated weight in entries, though cache will not know about it.
    assertEquals(482, cache.getWeight());
    keyCache.persist();
    assertEquals(482, cache.getWeight());

    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.of(new TestState("g1")),
        getFromCache(keyCache, StateNamespaces.global(), new TestStateTag("tag1")));
    assertEquals(
        Optional.of(new TestState("w2")),
        getFromCache(keyCache, windowNamespace(0), new TestStateTag("tag2")));
    assertEquals(
        Optional.of(new TestState("t3")),
        getFromCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag3")));
    assertEquals(
        Optional.of(new TestState("t2")),
        getFromCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag2")));
  }

  /** Verifies that max weight is set */
  @Test
  public void testMaxWeight() throws Exception {
    assertEquals(400 * MEGABYTES, cache.getMaxWeight());
  }

  @Test
  public void testMaxCachedEntryBytes() throws Exception {
    cache.setMaxCachedEntryBytesOverride(
        100); // Set limit to 100 bytes, per cache entry overhead is 136.

    WindmillStateCache.ForKeyAndFamily keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);

    TestStateTag tag1 = new TestStateTag("tag1");
    TestStateTag tag2 = new TestStateTag("tag2");

    putInCache(keyCache, StateNamespaces.global(), tag1, new TestState("g1"), 10);
    keyCache.persist();

    // It should not be in global cache because it's too large.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, StateNamespaces.global(), tag1));

    // Now set limit larger.
    cache.setMaxCachedEntryBytesOverride(1000);

    putInCache(keyCache, StateNamespaces.global(), tag2, new TestState("g2"), 10);
    keyCache.persist();

    // It should be in global cache.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 3L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.of(new TestState("g2")), getFromCache(keyCache, StateNamespaces.global(), tag2));

    // Now update it to be larger than limit.
    putInCache(keyCache, StateNamespaces.global(), tag2, new TestState("g2_large"), 2000);
    keyCache.persist();

    // It should be removed from global cache.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 4L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, StateNamespaces.global(), tag2));
  }

  @Test
  public void testDisableHistogram() throws Exception {
    WindmillStateCache noHistogramCache =
        WindmillStateCache.builder().setSizeMb(400).setEnableHistogram(false).build();
    WindmillStateCache.ForKeyAndFamily keyCache =
        noHistogramCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 1L)
            .forFamily(STATE_FAMILY);

    putInCache(
        keyCache, StateNamespaces.global(), new TestStateTag("tag1"), new TestState("g1"), 2);
    keyCache.persist();

    java.io.StringWriter writer = new java.io.StringWriter();
    noHistogramCache.appendSummaryHtml(new java.io.PrintWriter(writer));
    String summary = writer.toString();

    org.junit.Assert.assertFalse(summary.contains("Entry Weight Dist"));
  }

  /** Verifies that values are cached in the appropriate namespaces. */
  @Test
  public void testInvalidation() throws Exception {
    WindmillStateCache.ForKeyAndFamily keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.empty(),
        getFromCache(keyCache, StateNamespaces.global(), new TestStateTag("tag1")));
    putInCache(
        keyCache, StateNamespaces.global(), new TestStateTag("tag1"), new TestState("g1"), 2);
    keyCache.persist();

    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(207, cache.getWeight());
    assertEquals(
        Optional.of(new TestState("g1")),
        getFromCache(keyCache, StateNamespaces.global(), new TestStateTag("tag1")));

    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 3L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.empty(),
        getFromCache(keyCache, StateNamespaces.global(), new TestStateTag("tag1")));
    assertEquals(207, cache.getWeight());
  }

  /** Verifies that the cache is invalidated when the cache token changes. */
  @Test
  public void testEviction() throws Exception {
    WindmillStateCache.ForKeyAndFamily keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    putInCache(keyCache, windowNamespace(0), new TestStateTag("tag2"), new TestState("w2"), 2);
    putInCache(
        keyCache,
        triggerNamespace(0, 0),
        new TestStateTag("tag3"),
        new TestState("t3"),
        2000000000);
    keyCache.persist();
    assertEquals(0, cache.getWeight());

    // Eviction is atomic across the whole window.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.empty(), getFromCache(keyCache, windowNamespace(0), new TestStateTag("tag2")));
    assertEquals(
        Optional.empty(), getFromCache(keyCache, triggerNamespace(0, 0), new TestStateTag("tag3")));
  }

  /** Verifies that the cache does not vend for stale work tokens. */
  @Test
  public void testStaleWorkItem() throws Exception {
    TestStateTag tag = new TestStateTag("tag2");

    WindmillStateCache.ForKeyAndFamily keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    putInCache(keyCache, windowNamespace(0), tag, new TestState("w2"), 2);

    // Same cache.
    assertEquals(Optional.of(new TestState("w2")), getFromCache(keyCache, windowNamespace(0), tag));
    assertEquals(0, cache.getWeight());
    keyCache.persist();
    assertEquals(207, cache.getWeight());
    assertEquals(Optional.of(new TestState("w2")), getFromCache(keyCache, windowNamespace(0), tag));

    // Previous work token.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, windowNamespace(0), tag));

    // Retry of work token that inserted.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, windowNamespace(0), tag));

    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 10L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, windowNamespace(0), tag));
    putInCache(keyCache, windowNamespace(0), tag, new TestState("w3"), 2);

    // Ensure that second put updated work token.
    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 5L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, windowNamespace(0), tag));

    keyCache =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 15L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(keyCache, windowNamespace(0), tag));
  }

  /** Verifies that caches are kept independently per-key. */
  @Test
  public void testMultipleKeys() throws Exception {
    TestStateTag tag = new TestStateTag("tag1");

    WindmillStateCache.ForKeyAndFamily keyCache1 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", SHARDING_KEY), 0L, 0L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily keyCache2 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key2", SHARDING_KEY), 0L, 10L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily keyCache3 =
        cache
            .forComputation("comp2")
            .forKey(computationKey("comp2", "key1", SHARDING_KEY), 0L, 0L)
            .forFamily(STATE_FAMILY);

    TestState state1 = new TestState("g1");
    putInCache(keyCache1, StateNamespaces.global(), tag, state1, 2);
    assertEquals(Optional.of(state1), getFromCache(keyCache1, StateNamespaces.global(), tag));
    keyCache1.persist();

    keyCache1 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", SHARDING_KEY), 0L, 1L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(keyCache1, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(keyCache2, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(keyCache3, StateNamespaces.global(), tag));

    TestState state2 = new TestState("g2");
    putInCache(keyCache2, StateNamespaces.global(), tag, state2, 2);
    keyCache2.persist();
    assertEquals(Optional.of(state2), getFromCache(keyCache2, StateNamespaces.global(), tag));
    keyCache2 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key2", SHARDING_KEY), 0L, 20L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state2), getFromCache(keyCache2, StateNamespaces.global(), tag));
    assertEquals(Optional.of(state1), getFromCache(keyCache1, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(keyCache3, StateNamespaces.global(), tag));
  }

  /** Verifies that caches are kept independently per shard of key. */
  @Test
  public void testMultipleShardsOfKey() throws Exception {
    TestStateTag tag = new TestStateTag("tag1");

    WindmillStateCache.ForKeyAndFamily key1CacheShard1 =
        cache
            .forComputation(COMPUTATION)
            .forKey(computationKey(COMPUTATION, "key1", 1), 0L, 0L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily key1CacheShard2 =
        cache
            .forComputation(COMPUTATION)
            .forKey(computationKey(COMPUTATION, "key1", 2), 0L, 0L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily key2CacheShard1 =
        cache
            .forComputation(COMPUTATION)
            .forKey(computationKey(COMPUTATION, "key2", 1), 0L, 0L)
            .forFamily(STATE_FAMILY);

    TestState state1 = new TestState("g1");
    putInCache(key1CacheShard1, StateNamespaces.global(), tag, state1, 2);
    key1CacheShard1.persist();
    assertEquals(Optional.of(state1), getFromCache(key1CacheShard1, StateNamespaces.global(), tag));
    key1CacheShard1 =
        cache
            .forComputation(COMPUTATION)
            .forKey(computationKey(COMPUTATION, "key1", 1), 0L, 1L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(key1CacheShard1, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(key1CacheShard2, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(key2CacheShard1, StateNamespaces.global(), tag));

    TestState state2 = new TestState("g2");
    putInCache(key1CacheShard2, StateNamespaces.global(), tag, state2, 2);
    assertEquals(Optional.of(state2), getFromCache(key1CacheShard2, StateNamespaces.global(), tag));
    key1CacheShard2.persist();
    key1CacheShard2 =
        cache
            .forComputation(COMPUTATION)
            .forKey(computationKey(COMPUTATION, "key1", 2), 0L, 20L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state2), getFromCache(key1CacheShard2, StateNamespaces.global(), tag));
    assertEquals(Optional.of(state1), getFromCache(key1CacheShard1, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(key2CacheShard1, StateNamespaces.global(), tag));
  }

  /** Verifies that caches are kept independently per-family. */
  @Test
  public void testMultipleFamilies() throws Exception {
    TestStateTag tag = new TestStateTag("tag1");

    WindmillStateCache.ForKey keyCache =
        cache.forComputation("comp1").forKey(computationKey("comp1", "key1", SHARDING_KEY), 0L, 0L);
    WindmillStateCache.ForKeyAndFamily family1 = keyCache.forFamily("family1");
    WindmillStateCache.ForKeyAndFamily family2 = keyCache.forFamily("family2");

    TestState state1 = new TestState("g1");
    putInCache(family1, StateNamespaces.global(), tag, state1, 2);
    assertEquals(Optional.of(state1), getFromCache(family1, StateNamespaces.global(), tag));
    family1.persist();

    TestState state2 = new TestState("g2");
    putInCache(family2, StateNamespaces.global(), tag, state2, 2);
    family2.persist();
    assertEquals(Optional.of(state2), getFromCache(family2, StateNamespaces.global(), tag));

    keyCache =
        cache.forComputation("comp1").forKey(computationKey("comp1", "key1", SHARDING_KEY), 0L, 1L);
    family1 = keyCache.forFamily("family1");
    family2 = keyCache.forFamily("family2");
    WindmillStateCache.ForKeyAndFamily family3 = keyCache.forFamily("family3");
    assertEquals(Optional.of(state1), getFromCache(family1, StateNamespaces.global(), tag));
    assertEquals(Optional.of(state2), getFromCache(family2, StateNamespaces.global(), tag));
    assertEquals(Optional.empty(), getFromCache(family3, StateNamespaces.global(), tag));
  }

  /** Verifies explicit invalidation does indeed invalidate the correct entries. */
  @Test
  public void testExplicitInvalidation() throws Exception {
    WindmillStateCache.ForKeyAndFamily keyCache1 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", 1), 0L, 0L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily keyCache2 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key2", SHARDING_KEY), 0L, 0L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily keyCache3 =
        cache
            .forComputation("comp2")
            .forKey(computationKey("comp2", "key1", SHARDING_KEY), 0L, 0L)
            .forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily keyCache4 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", 2), 0L, 0L)
            .forFamily(STATE_FAMILY);

    putInCache(
        keyCache1, StateNamespaces.global(), new TestStateTag("tag1"), new TestState("g1"), 1);
    keyCache1.persist();
    putInCache(
        keyCache2, StateNamespaces.global(), new TestStateTag("tag2"), new TestState("g2"), 2);
    keyCache2.persist();
    putInCache(
        keyCache3, StateNamespaces.global(), new TestStateTag("tag3"), new TestState("g3"), 3);
    keyCache3.persist();
    putInCache(
        keyCache4, StateNamespaces.global(), new TestStateTag("tag4"), new TestState("g4"), 4);
    keyCache4.persist();
    keyCache1 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", 1), 0L, 1L)
            .forFamily(STATE_FAMILY);
    keyCache2 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key2", SHARDING_KEY), 0L, 1L)
            .forFamily(STATE_FAMILY);
    keyCache3 =
        cache
            .forComputation("comp2")
            .forKey(computationKey("comp2", "key1", SHARDING_KEY), 0L, 1L)
            .forFamily(STATE_FAMILY);
    keyCache4 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", 2), 0L, 1L)
            .forFamily(STATE_FAMILY);
    assertEquals(
        Optional.of(new TestState("g1")),
        getFromCache(keyCache1, StateNamespaces.global(), new TestStateTag("tag1")));
    assertEquals(
        Optional.of(new TestState("g2")),
        getFromCache(keyCache2, StateNamespaces.global(), new TestStateTag("tag2")));
    assertEquals(
        Optional.of(new TestState("g3")),
        getFromCache(keyCache3, StateNamespaces.global(), new TestStateTag("tag3")));
    assertEquals(
        Optional.of(new TestState("g4")),
        getFromCache(keyCache4, StateNamespaces.global(), new TestStateTag("tag4")));

    // Invalidation of key 1 shard 1 does not affect another shard of key 1 or other keys.
    cache.forComputation("comp1").invalidate(ByteString.copyFromUtf8("key1"), 1);
    keyCache1 =
        cache
            .forComputation("comp1")
            .forKey(computationKey("comp1", "key1", 1), 0L, 2L)
            .forFamily(STATE_FAMILY);

    assertEquals(
        Optional.empty(),
        getFromCache(keyCache1, StateNamespaces.global(), new TestStateTag("tag1")));
    assertEquals(
        Optional.of(new TestState("g2")),
        getFromCache(keyCache2, StateNamespaces.global(), new TestStateTag("tag2")));
    assertEquals(
        Optional.of(new TestState("g3")),
        getFromCache(keyCache3, StateNamespaces.global(), new TestStateTag("tag3")));
    assertEquals(
        Optional.of(new TestState("g4")),
        getFromCache(keyCache4, StateNamespaces.global(), new TestStateTag("tag4")));

    // Invalidation of an non-existing key affects nothing.
    cache.forComputation("comp1").invalidate(ByteString.copyFromUtf8("key1"), 3);

    assertEquals(
        Optional.of(new TestState("g2")),
        getFromCache(keyCache2, StateNamespaces.global(), new TestStateTag("tag2")));
    assertEquals(
        Optional.of(new TestState("g3")),
        getFromCache(keyCache3, StateNamespaces.global(), new TestStateTag("tag3")));
    assertEquals(
        Optional.of(new TestState("g4")),
        getFromCache(keyCache4, StateNamespaces.global(), new TestStateTag("tag4")));
  }

  private static class TestStateTagWithBadEquality extends TestStateTag {

    public TestStateTagWithBadEquality(String id) {
      super(id);
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return this == other;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }
  }

  /**
   * Verifies that caching works properly even when the StateTag does not properly implement
   * equals() and hashCode()
   */
  @Test
  public void testBadCoderEquality() throws Exception {
    WindmillStateCache.ForKeyAndFamily keyCache1 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 0L).forFamily(STATE_FAMILY);

    StateTag<TestState> tag = new TestStateTagWithBadEquality("tag1");
    putInCache(keyCache1, StateNamespaces.global(), tag, new TestState("g1"), 1);
    keyCache1.persist();

    keyCache1 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.of(new TestState("g1")), getFromCache(keyCache1, StateNamespaces.global(), tag));
    assertEquals(
        Optional.of(new TestState("g1")),
        getFromCache(keyCache1, StateNamespaces.global(), new TestStateTagWithBadEquality("tag1")));
  }

  @Test
  public void testTieredCacheDisabledByDefault() {
    WindmillStateCache defaultCache = WindmillStateCache.builder().setSizeMb(1).build();
    assertNull(defaultCache.getTieredStoreForTesting());
    StringWriter html = new StringWriter();
    defaultCache.appendSummaryHtml(new PrintWriter(html));
    assertTrue(html.toString().contains("<td>Guava</td>"));
  }

  private static String summaryHtml(WindmillStateCache cache) {
    StringWriter html = new StringWriter();
    cache.appendSummaryHtml(new PrintWriter(html));
    return html.toString();
  }

  @Test
  public void testTieredCacheBuilderDefaultsAndOverrides() {
    assertEquals(5, WindmillStateCache.DEFAULT_SMALL_PROTECT_PERCENT);
    assertEquals(-1L, WindmillStateCache.ADAPTIVE_BONUS);

    // By default a little small state is protected and the bonus is chosen online, starting at 0.
    WindmillStateCache defaults =
        WindmillStateCache.builder().setSizeMb(1).setEnableTieredCache(true).build();
    String defaultsHtml = summaryHtml(defaults);
    assertTrue(
        defaultsHtml,
        defaultsHtml.contains(
            "largeCellThreshold="
                + WindmillStateCache.DEFAULT_LARGE_CELL_THRESHOLD_BYTES
                + "B, smallProtect=5%</td>"));
    assertTrue(
        defaultsHtml, defaultsHtml.contains("Small-State Bonus</th><td>adaptive bonusBytes=0 "));
    TieredWindmillStateCache defaultStore = defaults.getTieredStoreForTesting();
    assertNotNull(defaultStore);
    assertEquals(0L, defaultStore.currentBonusBytes());

    // Both can be set, including to zero, which switches the protection or the bonus off.
    WindmillStateCache custom =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setSmallProtectPercent(20)
            .setFixedBonusBytes(2048L)
            .build();
    String customHtml = summaryHtml(custom);
    assertTrue(customHtml, customHtml.contains("smallProtect=20%</td>"));
    assertTrue(
        customHtml, customHtml.contains("Small-State Bonus</th><td>fixed bonusBytes=2048</td>"));
    TieredWindmillStateCache customStore = custom.getTieredStoreForTesting();
    assertNotNull(customStore);
    assertEquals(2048L, customStore.currentBonusBytes());
    WindmillStateCache off =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setSmallProtectPercent(0)
            .setFixedBonusBytes(0L)
            .build();
    String offHtml = summaryHtml(off);
    assertTrue(offHtml, offHtml.contains("smallProtect=0%</td>"));
    assertTrue(offHtml, offHtml.contains("Small-State Bonus</th><td>fixed bonusBytes=0</td>"));

    // Neither setting has any effect on the Guava backend.
    WindmillStateCache guava =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setSmallProtectPercent(20)
            .setFixedBonusBytes(2048L)
            .build();
    assertNull(guava.getTieredStoreForTesting());
    assertTrue(summaryHtml(guava).contains("<td>Guava</td>"));
  }

  /**
   * Caches the same mix of keys, state families, windows and cells in {@code cache}, over two work
   * items per key, and returns the summed length of the state family names of all (key, state
   * family, window) entries it cached.
   */
  private long cacheSampleContent(WindmillStateCache cache) {
    String[] families = {"f", "family-two"};
    // The interval window's own state and its trigger state share one cache entry.
    StateNamespace[] namespaces = {
      StateNamespaces.global(), windowNamespace(0), triggerNamespace(0, 0)
    };
    assertEquals(namespaces[1].getCacheKey(), namespaces[2].getCacheKey());
    WindmillComputationKey[] keys = {
      computationKey(COMPUTATION, "k", 1L), computationKey(COMPUTATION, "a-longer-key", 2L)
    };
    long familyNameBytes = 0L;
    for (WindmillComputationKey key : keys) {
      // Work item 1: every family and namespace gets cells below, at and above the tiered
      // backend's large-cell threshold (256 B here), one of them weightless.
      WindmillStateCache.ForKey forKey = cache.forComputation(COMPUTATION).forKey(key, 0L, 1L);
      for (String family : families) {
        WindmillStateCache.ForKeyAndFamily workItem = forKey.forFamily(family);
        for (StateNamespace namespace : namespaces) {
          putInCache(workItem, namespace, new TestStateTag("none"), new TestState("n"), 0);
          putInCache(workItem, namespace, new TestStateTag("small"), new TestState("s"), 100);
          putInCache(workItem, namespace, new TestStateTag("edge"), new TestState("e"), 256);
          putInCache(workItem, namespace, new TestStateTag("large"), new TestState("l"), 1_000);
        }
        // One window with more small cells than fit the tiered backend's unindexed cell arrays.
        for (int i = 0; i < 40; i++) {
          putInCache(
              workItem, namespaces[0], new TestStateTag("many" + i), new TestState("m"), 1 + i);
        }
        workItem.persist();
        // The global window and the interval window.
        familyNameBytes += 2L * family.length();
      }
      // Work item 2: cells grow and shrink across the threshold, a cell is added to an existing
      // window, a cell is overwritten in place, and a window is added.
      forKey = cache.forComputation(COMPUTATION).forKey(key, 0L, 2L);
      for (String family : families) {
        WindmillStateCache.ForKeyAndFamily workItem = forKey.forFamily(family);
        putInCache(workItem, namespaces[0], new TestStateTag("small"), new TestState("s2"), 5_000);
        putInCache(workItem, namespaces[1], new TestStateTag("large"), new TestState("l2"), 10);
        putInCache(workItem, namespaces[2], new TestStateTag("extra"), new TestState("x"), 300);
        putInCache(workItem, namespaces[2], new TestStateTag("small"), new TestState("s3"), 150);
        putInCache(workItem, windowNamespace(5), new TestStateTag("none"), new TestState("n"), 0);
        workItem.persist();
        familyNameBytes += family.length();
      }
    }
    return familyNameBytes;
  }

  @Test
  public void testTieredCacheWeightMatchesGuavaBackendUpToStateFamilyNames() {
    WindmillStateCache guava = WindmillStateCache.builder().setSizeMb(400).build();
    WindmillStateCache tiered =
        WindmillStateCache.builder()
            .setSizeMb(400)
            .setEnableTieredCache(true)
            .setLargeCellThresholdBytes(256L)
            .build();

    // A single cell in a single window: the tiered backend charges exactly what the Guava backend
    // does, less the name of the state family.
    for (WindmillStateCache cache : new WindmillStateCache[] {guava, tiered}) {
      WindmillStateCache.ForKeyAndFamily workItem =
          cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
      putInCache(workItem, StateNamespaces.global(), new TestStateTag("t"), new TestState("v"), 2);
      workItem.persist();
    }
    // The 207 B that testInvalidation expects of the Guava backend for the same content.
    assertEquals(207L, guava.getWeight());
    assertEquals(207L - STATE_FAMILY.length(), tiered.getWeight());

    // The same holds for any mix of keys, families, windows, and small and large cells: the two
    // backends differ by the state family name of each cached (key, state family, window).
    long guavaFamilyNameBytes = cacheSampleContent(guava);
    long tieredFamilyNameBytes = cacheSampleContent(tiered);
    assertEquals(guavaFamilyNameBytes, tieredFamilyNameBytes);
    // Two keys, each with three windows in each of a 1-character and a 10-character family.
    assertEquals(2L * 3L * (1L + 10L), tieredFamilyNameBytes);
    long expectedDifference = STATE_FAMILY.length() + tieredFamilyNameBytes;
    assertTrue(guava.getWeight() > 40_000L);
    assertEquals(guava.getWeight() - expectedDifference, tiered.getWeight());
    assertEquals(0L, guava.getCacheStats().evictionCount());
    assertEquals(0L, tiered.getCacheStats().evictionCount());
  }

  @Test
  public void testSizeMbValidation() {
    assertThrows(
        IllegalArgumentException.class, () -> WindmillStateCache.builder().setSizeMb(-1).build());
    assertThrows(
        IllegalArgumentException.class,
        () -> WindmillStateCache.builder().setSizeMb(Long.MAX_VALUE / MEGABYTES + 1).build());
  }

  @Test
  public void testTieredCacheIsolatesSmallFromLargeWithoutEntryLimit() {
    // Each key's small cell is as old as its 150 KB cell, but small state adds up to well under the
    // protected share of the budget, so only large cells are evicted.
    WindmillStateCache tiered =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setLargeCellThresholdBytes(1024L)
            .setSmallProtectPercent(5)
            .setFixedBonusBytes(0L)
            .setMaxCachedEntryBytes(Long.MAX_VALUE)
            .build();
    StateNamespace ns = StateNamespaces.global();
    TestStateTag smallTag = new TestStateTag("small");
    TestStateTag bigTag = new TestStateTag("big");

    int numKeys = 12;
    for (int i = 0; i < numKeys; i++) {
      ByteString k = ByteString.copyFromUtf8("k" + i);
      WindmillComputationKey ck = WindmillComputationKey.create(COMPUTATION, k, i);
      WindmillStateCache.ForKeyAndFamily wi =
          tiered.forComputation(COMPUTATION).forKey(ck, 1L, 1L).forFamily(STATE_FAMILY);
      putInCache(wi, ns, smallTag, new TestState("s" + i), 100L);
      putInCache(wi, ns, bigTag, new TestState("b" + i), 150_000L);
      wi.persist();
    }
    int smallHits = 0;
    int bigHits = 0;
    for (int i = 0; i < numKeys; i++) {
      ByteString k = ByteString.copyFromUtf8("k" + i);
      WindmillComputationKey ck = WindmillComputationKey.create(COMPUTATION, k, i);
      WindmillStateCache.ForKeyAndFamily wi =
          tiered.forComputation(COMPUTATION).forKey(ck, 1L, 2L).forFamily(STATE_FAMILY);
      if (getFromCache(wi, ns, smallTag).isPresent()) {
        smallHits++;
      }
      if (getFromCache(wi, ns, bigTag).isPresent()) {
        bigHits++;
      }
      wi.persist();
    }
    assertEquals(numKeys, smallHits);
    assertEquals("Expected global pool to retain 6 of 12 150 KB entries", 6, bigHits);
    assertTrue(tiered.getWeight() <= tiered.getMaxWeight());
    CacheStats stats = tiered.getCacheStats();
    assertEquals(numKeys + bigHits, stats.hitCount());
    assertEquals(numKeys - bigHits, stats.missCount());
    assertTrue(stats.evictionCount() > 0L);
  }

  @Test
  public void testTieredCacheEagerInvalidationAndSummaryHtml() {
    WindmillStateCache tiered =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setLargeCellThresholdBytes(512L)
            .build();
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag = new TestStateTag("v");
    WindmillStateCache.ForKeyAndFamily wi1 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(wi1, ns, tag, new TestState("small"), 100L);
    wi1.persist();
    assertTrue(tiered.getWeight() > 100L);

    StringWriter html = new StringWriter();
    tiered.appendSummaryHtml(new PrintWriter(html));
    String out = html.toString();
    assertTrue(out.contains("<td>Tiered</td>"));
    assertTrue(out.contains("smallCells=1"));
    assertTrue(out.contains("Keys</th><td>1</td>"));

    // Eager invalidation drops weight immediately to 0.
    tiered.forComputation(COMPUTATION).invalidate(COMPUTATION_KEY.key(), SHARDING_KEY);
    assertEquals(0L, tiered.getWeight());
    TieredWindmillStateCache store = tiered.getTieredStoreForTesting();
    assertNotNull(store);
    assertEquals(1L, store.getEagerInvalidations());
  }

  @Test
  public void testTieredCacheShrinksMultimapBeforeEvicting() throws Exception {
    WindmillStateCache tiered =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setLargeCellThresholdBytes(512L)
            .setSmallProtectPercent(10)
            .setFixedBonusBytes(0L)
            .build();
    StateNamespace ns = StateNamespaces.global();
    TestStateTag mmTag = new TestStateTag("mm");
    InternedByteString encodedMm = windmillTagEncoding.stateTag(ns, mmTag);
    WindmillMultimap<String, String> mm =
        new WindmillMultimap<>(
            ns, encodedMm, STATE_FAMILY, StringUtf8Coder.of(), StringUtf8Coder.of(), true);
    StringBuilder payload = new StringBuilder();
    for (int i = 0; i < 2000; i++) {
      payload.append('x');
    }
    String val = payload.toString();
    WindmillStateCache.ForKeyAndFamily wi1 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 1L).forFamily(STATE_FAMILY);
    mm.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    for (int i = 0; i < 200; i++) {
      mm.put("mk" + i, val);
    }
    mm.persist(wi1).get();
    mm.cleanupAfterWorkItem();
    wi1.persist();

    WindmillComputationKey ck2 =
        WindmillComputationKey.create(COMPUTATION, ByteString.copyFromUtf8("other"), 999L);
    WindmillStateCache.ForKeyAndFamily wi2 =
        tiered.forComputation(COMPUTATION).forKey(ck2, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(wi2, ns, new TestStateTag("big"), new TestState("big"), 850_000L);
    wi2.persist();

    TieredWindmillStateCache store = tiered.getTieredStoreForTesting();
    assertNotNull(store);
    assertTrue("Expected shrink calls > 0", store.getShrinkCalls() > 0L);
    assertTrue("Expected shrink bytes > 0", store.getShrinkBytes() > 0L);
    assertEquals(0L, store.getStats().evictionCount());
    assertTrue(tiered.getWeight() <= tiered.getMaxWeight());
    WindmillStateCache.ForKeyAndFamily wi3 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 2L).forFamily(STATE_FAMILY);
    assertSame("Expected multimap retained after shrinking", mm, wi3.get(ns, encodedMm));
    // Retained keys still hit cache with 0 reader calls; evicted keys re-fetch from reader.
    WindmillStateReader reader = mock(WindmillStateReader.class);
    AtomicInteger singleKeyFetches = new AtomicInteger();
    when(reader.multimapFetchSingleEntryFuture(any(), any(), any(), eq(StringUtf8Coder.of())))
        .thenAnswer(
            inv -> {
              singleKeyFetches.incrementAndGet();
              return Futures.immediateFuture(Collections.emptyList());
            });
    mm.initializeForWorkItem(reader, () -> null);
    int cachedHits = 0;
    int refetches = 0;
    for (int i = 0; i < 200; i++) {
      int before = singleKeyFetches.get();
      Iterable<String> values = mm.get("mk" + i).read();
      if (singleKeyFetches.get() == before) {
        assertEquals(val, Iterables.getOnlyElement(values));
        cachedHits++;
      } else {
        refetches++;
      }
    }
    assertTrue("Expected retained keys served from cache, got " + cachedHits, cachedHits > 0);
    assertTrue("Expected evicted keys re-fetched from reader, got " + refetches, refetches > 0);
    mm.keys().readLater();
    mm.entries().readLater();
    verify(reader).multimapFetchAllFuture(eq(true), any(), any(), any());
    verify(reader).multimapFetchAllFuture(eq(false), any(), any(), any());
    mm.cleanupAfterWorkItem();
    wi3.persist();
  }

  @Test
  public void testTieredCacheDynamicMaxCachedEntryBytesOverride() {
    WindmillStateCache tiered =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setLargeCellThresholdBytes(256L)
            .build();
    StateNamespace ns = StateNamespaces.global();
    TestStateTag bigTag = new TestStateTag("big");
    WindmillStateCache.ForKeyAndFamily wi1 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(wi1, ns, bigTag, new TestState("v"), 10_000L);
    wi1.persist();
    assertTrue(tiered.getWeight() >= 10_000L);

    tiered.setMaxCachedEntryBytesOverride(1_000L);
    WindmillStateCache.ForKeyAndFamily wi2 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 2L).forFamily(STATE_FAMILY);
    assertTrue(getFromCache(wi2, ns, bigTag).isPresent());
    wi2.persist();
    assertEquals(0L, tiered.getWeight());
  }

  @Test
  public void testTieredCacheSiblingForFamilySharesReplacementAfterLruEviction() {
    WindmillStateCache tiered =
        WindmillStateCache.builder()
            .setSizeMb(1)
            .setEnableTieredCache(true)
            .setLargeCellThresholdBytes(256L)
            .setSmallProtectPercent(10)
            .setFixedBonusBytes(0L)
            .build();
    StateNamespace ns = StateNamespaces.global();
    TestStateTag t1 = new TestStateTag("t1");
    TestStateTag t2 = new TestStateTag("t2");
    WindmillStateCache.ForKeyAndFamily seed =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 1L).forFamily("fam1");
    putInCache(seed, ns, t1, new TestState("old"), 600_000L);
    seed.persist();

    // Acquire ForKey before LRU eviction.
    WindmillStateCache.ForKey fk =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 2L);
    WindmillComputationKey pusher =
        WindmillComputationKey.create(COMPUTATION, ByteString.copyFromUtf8("pusher"), 999L);
    WindmillStateCache.ForKeyAndFamily push =
        tiered.forComputation(COMPUTATION).forKey(pusher, 1L, 1L).forFamily("fam1");
    putInCache(push, ns, t1, new TestState("p"), 600_000L);
    push.persist();

    // Sibling forFamily() calls share the fresh replacement KeyEntry and both persist cleanly.
    WindmillStateCache.ForKeyAndFamily f1 = fk.forFamily("fam1");
    WindmillStateCache.ForKeyAndFamily f2 = fk.forFamily("fam2");
    TestState v1 = new TestState("new1");
    TestState v2 = new TestState("new2");
    putInCache(f1, ns, t1, v1, 100L);
    putInCache(f2, ns, t2, v2, 100L);
    f1.persist();
    f2.persist();

    WindmillStateCache.ForKey check =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 3L);
    WindmillStateCache.ForKeyAndFamily cf1 = check.forFamily("fam1");
    WindmillStateCache.ForKeyAndFamily cf2 = check.forFamily("fam2");
    assertSame(v1, getFromCache(cf1, ns, t1).get());
    assertSame(v2, getFromCache(cf2, ns, t2).get());
    cf1.persist();
    cf2.persist();
  }

  @Test
  public void testTieredCacheSingleUseZeroSizeAndMultiComputationIsolation() {
    WindmillStateCache zero =
        WindmillStateCache.builder().setSizeMb(0).setEnableTieredCache(true).build();
    WindmillStateCache.ForKeyAndFamily zs =
        zero.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 1L).forFamily(STATE_FAMILY);
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag = new TestStateTag("t");
    putInCache(zs, ns, tag, new TestState("v"), 50L);
    zs.persist();
    assertEquals(0L, zero.getWeight());
    assertThrows(IllegalStateException.class, () -> getFromCache(zs, ns, tag));
    assertThrows(IllegalStateException.class, () -> putInCache(zs, ns, tag, new TestState("x"), 1));

    WindmillStateCache tiered =
        WindmillStateCache.builder().setSizeMb(1).setEnableTieredCache(true).build();
    ByteString rawKey = ByteString.copyFromUtf8("same");
    WindmillComputationKey c1s1 = WindmillComputationKey.create("comp1", rawKey, 1L);
    WindmillComputationKey c2s1 = WindmillComputationKey.create("comp2", rawKey, 1L);
    WindmillComputationKey c1s2 = WindmillComputationKey.create("comp1", rawKey, 2L);
    TestState v1 = new TestState("c1s1");
    TestState v2 = new TestState("c2s1");
    TestState v3 = new TestState("c1s2");

    WindmillStateCache.ForKeyAndFamily w1 =
        tiered.forComputation("comp1").forKey(c1s1, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(w1, ns, tag, v1, 100L);
    w1.persist();
    WindmillStateCache.ForKeyAndFamily w2 =
        tiered.forComputation("comp2").forKey(c2s1, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(w2, ns, tag, v2, 100L);
    w2.persist();
    WindmillStateCache.ForKeyAndFamily w3 =
        tiered.forComputation("comp1").forKey(c1s2, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(w3, ns, tag, v3, 100L);
    w3.persist();

    tiered.forComputation("comp1").invalidate(rawKey, 1L);
    WindmillStateCache.ForKeyAndFamily r1 =
        tiered.forComputation("comp1").forKey(c1s1, 1L, 2L).forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily r2 =
        tiered.forComputation("comp2").forKey(c2s1, 1L, 2L).forFamily(STATE_FAMILY);
    WindmillStateCache.ForKeyAndFamily r3 =
        tiered.forComputation("comp1").forKey(c1s2, 1L, 2L).forFamily(STATE_FAMILY);
    assertFalse(getFromCache(r1, ns, tag).isPresent());
    assertSame(v2, getFromCache(r2, ns, tag).get());
    assertSame(v3, getFromCache(r3, ns, tag).get());
    r1.persist();
    r2.persist();
    r3.persist();
  }

  @Test
  public void testTieredCacheFacadeContractParity() {
    WindmillStateCache tiered =
        WindmillStateCache.builder().setSizeMb(400).setEnableTieredCache(true).build();
    TestStateTag tag1 = new TestStateTag("tag1");
    TestStateTag tag2 = new TestStateTag("tag2");
    TestStateTag tag3 = new TestStateTag("tag3");

    // Basic: global, window, and trigger namespaces stay at weight 0 until persist().
    WindmillStateCache.ForKeyAndFamily s1 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    putInCache(s1, StateNamespaces.global(), tag1, new TestState("g1"), 2);
    putInCache(s1, windowNamespace(0), tag2, new TestState("w2"), 2);
    putInCache(s1, triggerNamespace(0, 0), tag3, new TestState("t3"), 2);
    assertEquals(0L, tiered.getWeight());
    s1.persist();
    assertTrue(tiered.getWeight() > 0L);

    WindmillStateCache.ForKeyAndFamily s2 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.of(new TestState("g1")), getFromCache(s2, StateNamespaces.global(), tag1));
    assertEquals(Optional.of(new TestState("w2")), getFromCache(s2, windowNamespace(0), tag2));
    assertEquals(Optional.of(new TestState("t3")), getFromCache(s2, triggerNamespace(0, 0), tag3));
    s2.persist();

    // Multiple families under the same ForKey are isolated.
    WindmillStateCache.ForKey fk =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 3L);
    WindmillStateCache.ForKeyAndFamily famA = fk.forFamily("famA");
    WindmillStateCache.ForKeyAndFamily famB = fk.forFamily("famB");
    putInCache(famA, StateNamespaces.global(), tag1, new TestState("a"), 2);
    putInCache(famB, StateNamespaces.global(), tag1, new TestState("b"), 2);
    famA.persist();
    famB.persist();
    WindmillStateCache.ForKey fkCheck =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 4L);
    WindmillStateCache.ForKeyAndFamily famAC = fkCheck.forFamily("famA");
    WindmillStateCache.ForKeyAndFamily famBC = fkCheck.forFamily("famB");
    assertEquals(
        Optional.of(new TestState("a")), getFromCache(famAC, StateNamespaces.global(), tag1));
    assertEquals(
        Optional.of(new TestState("b")), getFromCache(famBC, StateNamespaces.global(), tag1));
    famAC.persist();
    famBC.persist();

    // Stale work tokens (older and equal) and cache token flips invalidate eagerly.
    WindmillStateCache.ForKeyAndFamily older =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 3L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(older, StateNamespaces.global(), tag1));
    assertEquals(0L, tiered.getWeight());
    putInCache(older, StateNamespaces.global(), tag1, new TestState("v"), 2);
    older.persist();
    WindmillStateCache.ForKeyAndFamily retry =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 3L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(retry, StateNamespaces.global(), tag1));
    putInCache(retry, StateNamespaces.global(), tag1, new TestState("v2"), 2);
    retry.persist();
    WindmillStateCache.ForKeyAndFamily flipped =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 4L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(flipped, StateNamespaces.global(), tag1));
    assertEquals(0L, tiered.getWeight());
    flipped.persist();

    // Eviction of an oversized cell (> maxWeight) drops the 2 GB cell without retaining above
    // maxWeight or wiping the small sibling cell (per-node isolation vs Guava's whole-cache wipe).
    WindmillStateCache.ForKeyAndFamily ev =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 5L).forFamily(STATE_FAMILY);
    putInCache(ev, windowNamespace(0), tag2, new TestState("w2"), 2);
    putInCache(ev, triggerNamespace(0, 0), tag3, new TestState("t3"), 2_000_000_000L);
    ev.persist();
    assertTrue(tiered.getWeight() <= tiered.getMaxWeight());
    WindmillStateCache.ForKeyAndFamily evCheck =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 6L).forFamily(STATE_FAMILY);
    assertEquals(Optional.of(new TestState("w2")), getFromCache(evCheck, windowNamespace(0), tag2));
    assertEquals(Optional.empty(), getFromCache(evCheck, triggerNamespace(0, 0), tag3));
    evCheck.persist();

    // maxCachedEntryBytes override: reject under limit, accept above limit, drop on growth. The
    // limit applies to what a node holds, i.e. its cells and their 32 B entries: 80 + 32 > 100.
    tiered.setMaxCachedEntryBytesOverride(100L);
    WindmillStateCache.ForKeyAndFamily m1 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 2L, 1L).forFamily(STATE_FAMILY);
    putInCache(m1, StateNamespaces.global(), tag1, new TestState("small"), 80L);
    m1.persist();
    assertEquals(0L, tiered.getWeight());
    tiered.setMaxCachedEntryBytesOverride(1_000L);
    WindmillStateCache.ForKeyAndFamily m2 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 2L, 2L).forFamily(STATE_FAMILY);
    putInCache(m2, StateNamespaces.global(), tag2, new TestState("ok"), 10L);
    m2.persist();
    WindmillStateCache.ForKeyAndFamily m3 =
        tiered.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 2L, 3L).forFamily(STATE_FAMILY);
    assertEquals(
        Optional.of(new TestState("ok")), getFromCache(m3, StateNamespaces.global(), tag2));
    putInCache(m3, StateNamespaces.global(), tag2, new TestState("grown"), 2_000L);
    m3.persist();
    assertEquals(0L, tiered.getWeight());
  }
}
