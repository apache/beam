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
import static org.mockito.Mockito.mock;

import com.google.common.base.Supplier;
import java.io.Closeable;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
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
  public void testGetMaxOrderedListCacheBytesRespectsSegmentCapAndSiblingWeight() {
    // 16 MB cache with default concurrency level -> positive segmentCap = maxSegmentWeight / 4.
    WindmillStateCache sizedCache = WindmillStateCache.builder().setSizeMb(16).build();
    WindmillStateCache.ForKeyAndFamily keyCache =
        sizedCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 1L)
            .forFamily(STATE_FAMILY);
    StateNamespace ns = StateNamespaces.global();
    InternedByteString listKey = windmillTagEncoding.stateTag(ns, new TestStateTag("list"));
    InternedByteString siblingKey = windmillTagEncoding.stateTag(ns, new TestStateTag("sibling"));

    // With default Long.MAX_VALUE entry cap, bounded by segmentCap (> 0 and <= 4 MB), and a large
    // sibling still reduces remaining headroom against maxSegmentWeight.
    long unboundedCap = keyCache.getMaxOrderedListCacheBytes(ns, listKey);
    assertTrue(unboundedCap > 0);
    assertTrue(unboundedCap <= 4 * MEGABYTES);
    TestState largeSibling = new TestState("large");
    keyCache.put(ns, siblingKey, largeSibling, unboundedCap * 3L);
    long unboundedCapWithLargeSibling = keyCache.getMaxOrderedListCacheBytes(ns, listKey);
    assertTrue(unboundedCapWithLargeSibling > 0 && unboundedCapWithLargeSibling < unboundedCap);
    keyCache.remove(ns, siblingKey);

    // Finite entry cap subtracts sibling weight via getWeightWithout() and leaves half headroom.
    sizedCache.setMaxCachedEntryBytesOverride(10_000L);
    long capEmpty = keyCache.getMaxOrderedListCacheBytes(ns, listKey);
    assertTrue(capEmpty > 4_000L && capEmpty < 5_000L);

    TestState siblingState = new TestState("s");
    keyCache.put(ns, siblingKey, siblingState, 4_000L);
    long capWithSibling = keyCache.getMaxOrderedListCacheBytes(ns, listKey);
    assertTrue(capWithSibling > 2_000L && capWithSibling < capEmpty - 1_500L);

    // Own existing weight is excluded by getWeightWithout(), so updating self does not shrink cap.
    keyCache.put(ns, listKey, new TestState("l"), 2_000L);
    assertEquals(capWithSibling, keyCache.getMaxOrderedListCacheBytes(ns, listKey));

    // Exhausted budget or <= 0 cap returns 0.
    keyCache.put(ns, siblingKey, siblingState, 9_900L);
    assertEquals(0L, keyCache.getMaxOrderedListCacheBytes(ns, listKey));

    sizedCache.setMaxCachedEntryBytesOverride(0L);
    assertEquals(0L, keyCache.getMaxOrderedListCacheBytes(ns, listKey));
  }

  @Test
  public void testRemoveReclaimsWeightAndInvalidatesEmptyEntry() {
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag1 = new TestStateTag("tag1");
    TestStateTag tag2 = new TestStateTag("tag2");
    InternedByteString key1 = windmillTagEncoding.stateTag(ns, tag1);
    InternedByteString key2 = windmillTagEncoding.stateTag(ns, tag2);

    WindmillStateCache.ForKeyAndFamily wi1 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    putInCache(wi1, ns, tag1, new TestState("v1"), 1_000L);
    putInCache(wi1, ns, tag2, new TestState("v2"), 2_000L);
    wi1.persist();
    long twoEntryWeight = cache.getWeight();
    assertTrue(twoEntryWeight > 3_000L);

    // Removing tag2 reclaims its weight while keeping tag1 cached.
    WindmillStateCache.ForKeyAndFamily wi2 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    wi2.remove(ns, key2);
    wi2.persist();
    long oneEntryWeight = cache.getWeight();
    assertTrue(oneEntryWeight > 1_000L && oneEntryWeight < twoEntryWeight - 2_000L);

    WindmillStateCache.ForKeyAndFamily wi3 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 3L).forFamily(STATE_FAMILY);
    assertEquals(Optional.of(new TestState("v1")), getFromCache(wi3, ns, tag1));
    assertEquals(Optional.empty(), getFromCache(wi3, ns, tag2));

    // Removing the last cell empties StateCacheEntry and invalidates it (reclaiming all weight).
    wi3.remove(ns, key1);
    wi3.persist();
    assertEquals(0L, cache.getWeight());

    // Removing an absent key is a no-op and does not allocate an entry.
    WindmillStateCache.ForKeyAndFamily wi4 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 4L).forFamily(STATE_FAMILY);
    wi4.remove(ns, key1);
    wi4.persist();
    assertEquals(0L, cache.getWeight());
  }

  @Test
  public void testDirtyTrackingSkipsUnchangedPutButHonorsUpdatesAndLoweredCap() {
    int segments =
        Integer.highestOneBit(Math.max(4, Runtime.getRuntime().availableProcessors()) - 1) << 1;
    // Ensure maxSegmentWeight >= 64 KB regardless of host vCPU count so 16 KB filler entries
    // trigger LRU eviction instead of self-evicting.
    int cacheSizeMb = Math.max(1, (segments + 15) / 16);
    int fillerCount = cacheSizeMb * 400;
    WindmillStateCache smallCache = WindmillStateCache.builder().setSizeMb(cacheSizeMb).build();
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag1 = new TestStateTag("tag1");
    TestState state1 = new TestState("v1");

    WindmillStateCache.ForKeyAndFamily wi1 =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 1L)
            .forFamily(STATE_FAMILY);
    putInCache(wi1, ns, tag1, state1, 500L);
    wi1.persist();
    long initialWeight = smallCache.getWeight();
    assertTrue(initialWeight > 500L);

    // Unchanged read-only hit skips stateCache.put() in persist(): load into wi2's localCache,
    // evict the backing entry from Guava via normal LRU pressure (16 KB entries < segment weight),
    // then persist unchanged wi2 and verify the evicted entry is NOT re-inserted.
    WindmillStateCache.ForKeyAndFamily wi2 =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 2L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(wi2, ns, tag1));
    for (int i = 0; i < fillerCount; i++) {
      WindmillStateCache.ForKeyAndFamily filler =
          smallCache
              .forComputation(COMPUTATION)
              .forKey(computationKey(COMPUTATION, "filler_" + i, SHARDING_KEY), 0L, 1L)
              .forFamily(STATE_FAMILY);
      putInCache(filler, ns, tag1, new TestState("f"), 16_384L);
      filler.persist();
    }
    WindmillStateCache.ForKeyAndFamily wiCheckBefore =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 3L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(wiCheckBefore, ns, tag1));

    putInCache(wi2, ns, tag1, state1, 500L);
    wi2.persist();
    WindmillStateCache.ForKeyAndFamily wiCheckAfter =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 4L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(wiCheckAfter, ns, tag1));

    // Weight change marks the entry dirty and actually invokes stateCache.put() in persist():
    // re-populate in smallCache, load into wi4, evict via LRU fillers, update weight in wi4,
    // persist, and confirm a fresh ForKeyAndFamily observes state1 back in smallCache.
    WindmillStateCache.ForKeyAndFamily wi3 =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 5L)
            .forFamily(STATE_FAMILY);
    putInCache(wi3, ns, tag1, state1, 500L);
    wi3.persist();

    WindmillStateCache.ForKeyAndFamily wi4 =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 6L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(wi4, ns, tag1));
    for (int i = 0; i < fillerCount; i++) {
      WindmillStateCache.ForKeyAndFamily filler =
          smallCache
              .forComputation(COMPUTATION)
              .forKey(computationKey(COMPUTATION, "filler_b_" + i, SHARDING_KEY), 0L, 1L)
              .forFamily(STATE_FAMILY);
      putInCache(filler, ns, tag1, new TestState("f"), 16_384L);
      filler.persist();
    }
    WindmillStateCache.ForKeyAndFamily wiEvictedBeforeUpdate =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 7L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(wiEvictedBeforeUpdate, ns, tag1));

    putInCache(wi4, ns, tag1, state1, 1_500L);
    wi4.persist();
    WindmillStateCache.ForKeyAndFamily wiAfterUpdate =
        smallCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 0L, 8L)
            .forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(wiAfterUpdate, ns, tag1));

    // Lowering maxCachedEntryBytesOverride still invalidates an unchanged hit in persist().
    WindmillStateCache.ForKeyAndFamily wi5Init =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 3L).forFamily(STATE_FAMILY);
    putInCache(wi5Init, ns, tag1, state1, 1_500L);
    wi5Init.persist();
    cache.setMaxCachedEntryBytesOverride(1_000L);
    WindmillStateCache.ForKeyAndFamily wi5 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 5L).forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(wi5, ns, tag1));
    putInCache(wi5, ns, tag1, state1, 1_500L);
    wi5.persist();
    assertEquals(0L, cache.getWeight());
  }

  @Test
  public void testMissMemoizationAndCellHitRatio() {
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag1 = new TestStateTag("m1");
    TestStateTag tag2 = new TestStateTag("m2");
    TestStateTag tag3 = new TestStateTag("m3");
    InternedByteString key2 = windmillTagEncoding.stateTag(ns, tag2);

    WindmillStateCache.ForKeyAndFamily wi1 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    assertEquals(Optional.empty(), getFromCache(wi1, ns, tag1));
    assertEquals(Optional.empty(), getFromCache(wi1, ns, tag2));
    assertEquals(Optional.empty(), getFromCache(wi1, ns, tag3));
    wi1.remove(ns, key2);
    assertEquals(1L, cache.getCacheStats().missCount());
    assertEquals(0L, cache.getCellHits());
    assertEquals(3L, cache.getCellMisses());
    assertEquals(0.0, cache.getCellHitRatio(), 1e-9);

    TestState state1 = new TestState("v1");
    putInCache(wi1, ns, tag1, state1, 100L);
    wi1.persist();

    WindmillStateCache.ForKeyAndFamily wi2 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 2L).forFamily(STATE_FAMILY);
    assertEquals(Optional.of(state1), getFromCache(wi2, ns, tag1));
    assertEquals(Optional.empty(), getFromCache(wi2, ns, tag2));
    assertEquals(1L, cache.getCellHits());
    assertEquals(4L, cache.getCellMisses());
    assertEquals(0.2, cache.getCellHitRatio(), 1e-9);
  }

  @Test
  public void testSizedSegments() {
    WindmillStateCache sized =
        WindmillStateCache.builder()
            .setSizeMb(16)
            .setEnableSizedSegments(true)
            .setMbPerSegment(16)
            .build();
    // 16 MB cache with 16 MB/segment -> 1 segment regardless of host vCPU count.
    assertEquals(16L * 1024L * 1024L, sized.getMaxSegmentWeight());
  }

  @Test
  public void testHeapSampler() {
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag = new TestStateTag("h");
    WindmillStateCache.ForKeyAndFamily wi =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 0L, 1L).forFamily(STATE_FAMILY);
    putInCache(wi, ns, tag, new TestState("hello"), 500L);
    wi.persist();

    CacheHeapSampler.Sample sample = cache.sampleHeapToWeight(16);
    assertEquals("structural", sample.method);
    assertEquals(1, sample.sampledEntries);
    assertTrue(sample.totalWeightBytes > 500L);
    assertTrue(sample.totalHeapBytes >= sample.totalWeightBytes);
    assertTrue(sample.ratio() >= 1.0);
  }

  @Test
  public void testHeapSamplerStaysBoundedAcrossManyEntries() {
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag = new TestStateTag("v");
    InternedByteString encoded = windmillTagEncoding.stateTag(ns, tag);
    for (int i = 0; i < 200; i++) {
      WindmillComputationKey ck =
          WindmillComputationKey.create(COMPUTATION, ByteString.copyFromUtf8("k" + i), i);
      WindmillStateCache.ForKeyAndFamily wi =
          cache.forComputation(COMPUTATION).forKey(ck, 1L, 1L).forFamily(STATE_FAMILY);
      WindmillValue<String> val =
          new WindmillValue<>(ns, encoded, STATE_FAMILY, StringUtf8Coder.of(), true);
      val.write("hello");
      putInCache(wi, ns, tag, val, 5L + encoded.byteString().size());
      wi.persist();
    }

    CacheHeapSampler.Sample sample = cache.sampleHeapToWeight(64);
    assertEquals("structural", sample.method);
    assertEquals(64, sample.sampledEntries);
    assertTrue("Expected ratio >= 1.0, got " + sample.ratio(), sample.ratio() >= 1.0);
    // Guard against walking ForKey.this$0 into the enclosing cache (which produced ~N* ratio).
    assertTrue("Expected ratio < 10.0, got " + sample.ratio(), sample.ratio() < 10.0);
  }

  @Test
  public void testHeapSamplerSkipsInFlightInspectsPayloadAndAvoidsLazyIterables() {
    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag = new TestStateTag("p");
    InternedByteString encoded = windmillTagEncoding.stateTag(ns, tag);

    // 1. In-flight WindmillState (reader != null) is skipped until cleanupAfterWorkItem().
    WindmillValue<String> inFlight =
        new WindmillValue<>(ns, encoded, STATE_FAMILY, StringUtf8Coder.of(), true);
    inFlight.write("x");
    inFlight.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    WindmillStateCache.ForKeyAndFamily wi1 =
        cache.forComputation(COMPUTATION).forKey(COMPUTATION_KEY, 1L, 1L).forFamily(STATE_FAMILY);
    putInCache(wi1, ns, tag, inFlight, 10L);
    wi1.persist();
    assertEquals(0, cache.sampleHeapToWeight(16).sampledEntries);

    inFlight.cleanupAfterWorkItem();
    assertEquals(1, cache.sampleHeapToWeight(16).sampledEntries);

    // 2. Non-Collection Iterable inside WindmillBag is never iterated (e.g. PagingIterable).
    WindmillStateCache bagCache = WindmillStateCache.builder().setSizeMb(4).build();
    WindmillBag<String> bag =
        new WindmillBag<>(ns, encoded, STATE_FAMILY, StringUtf8Coder.of(), true);
    java.util.List<String> inflated = new java.util.ArrayList<>();
    for (int i = 0; i < 60; i++) {
      inflated.add("s" + i);
    }
    ConcatIterables<String> cached = bag.getCachedValuesForSizing();
    org.junit.Assert.assertNotNull(cached);
    cached.extendWith(inflated);
    cached.extendWith(
        () -> {
          throw new AssertionError("CacheHeapSampler must not iterate non-Collection Iterable");
        });
    WindmillStateCache.ForKeyAndFamily wi2 =
        bagCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 1L, 1L)
            .forFamily(STATE_FAMILY);
    putInCache(wi2, ns, tag, bag, 120L);
    wi2.persist();

    CacheHeapSampler.Sample bagSample = bagCache.sampleHeapToWeight(16);
    assertEquals("structural", bagSample.method);
    assertEquals(1, bagSample.sampledEntries);
    // 60 short Java Strings occupy ~60 * 48 B = 2880 B plus list overhead, far above 120 B encoded.
    assertTrue(
        "Expected heap estimate to reflect String payload bloat: " + bagSample.formatSummary(),
        bagSample.totalHeapBytes > bagSample.totalWeightBytes + 2_000L);
  }

  @Test
  public void testTrackedNewKeysIsNoOpOnGuavaAndIsNewKeyResetsEntry() {
    WindmillStateCache defaultCache = WindmillStateCache.builder().setSizeMb(16).build();
    org.junit.Assert.assertFalse(defaultCache.isTrackedNewKeysEnabled());

    WindmillStateCache trackedCache =
        WindmillStateCache.builder().setSizeMb(16).setEnableTrackedNewKeys(true).build();
    assertTrue(trackedCache.isTrackedNewKeysEnabled());

    StateNamespace ns = StateNamespaces.global();
    TestStateTag tag = new TestStateTag("t");
    WindmillStateCache.ForKeyAndFamily wi1 =
        trackedCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 1L, 1L, true)
            .forFamily(STATE_FAMILY);
    org.junit.Assert.assertFalse(wi1.isTrackedKey());
    org.junit.Assert.assertFalse(wi1.isMissingCellKnownEmpty(ns));
    wi1.persist();
    // Default Guava backend does not register sentinel entries.
    assertEquals(0L, trackedCache.getWeight());

    WindmillStateCache.ForKeyAndFamily wi2 =
        trackedCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 1L, 2L, false)
            .forFamily(STATE_FAMILY);
    putInCache(wi2, ns, tag, new TestState("v1"), 32L);
    wi2.persist();
    assertTrue(trackedCache.getWeight() > 0L);

    // Passing isNewKey=true replaces the ForKey entry and discards prior cached state.
    WindmillStateCache.ForKeyAndFamily wi3 =
        trackedCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 1L, 3L, true)
            .forFamily(STATE_FAMILY);
    org.junit.Assert.assertFalse(getFromCache(wi3, ns, tag).isPresent());
    putInCache(wi3, ns, tag, new TestState("v2"), 32L);
    wi3.persist();

    // 3-arg remove drops the cached cell on Guava.
    WindmillStateCache.ForKeyAndFamily wi4 =
        trackedCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 1L, 4L, false)
            .forFamily(STATE_FAMILY);
    wi4.remove(ns, windmillTagEncoding.stateTag(ns, tag), false);
    wi4.persist();
    WindmillStateCache.ForKeyAndFamily wi5 =
        trackedCache
            .forComputation(COMPUTATION)
            .forKey(COMPUTATION_KEY, 1L, 5L, false)
            .forFamily(STATE_FAMILY);
    org.junit.Assert.assertFalse(getFromCache(wi5, ns, tag).isPresent());
  }

  @Test
  public void testKnownEmptyInBackendAndPlumbingForTrackedKeys() throws Exception {
    StateNamespace ns = StateNamespaces.global();
    WindmillStateCache.ForKeyAndFamily mockCache = mock(WindmillStateCache.ForKeyAndFamily.class);
    org.mockito.Mockito.when(mockCache.getStateFamily()).thenReturn(STATE_FAMILY);
    org.mockito.Mockito.when(mockCache.isMissingCellKnownEmpty(ns)).thenReturn(true);
    org.mockito.Mockito.when(mockCache.isCacheHygieneEnabled()).thenReturn(true);
    org.mockito.Mockito.when(
            mockCache.getMaxCellCacheBytes(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()))
        .thenReturn(0L);
    WindmillStateReader reader = mock(WindmillStateReader.class);

    // CachingStateTable and WindmillCombiningState consult cache.isMissingCellKnownEmpty(ns) when
    // isNewKey is false.
    WindmillStateInternals<String> internals =
        new WindmillStateInternals<>(
            "k", STATE_FAMILY, reader, false, mockCache, windmillTagEncoding, () -> null);
    StateTag<ValueState<String>> valTag = StateTags.value("v", StringUtf8Coder.of());
    org.junit.Assert.assertNull(internals.state(ns, valTag).read());
    StateTag<org.apache.beam.sdk.state.CombiningState<Integer, int[], Integer>> combTag =
        StateTags.combiningValueFromInputInternal(
            "c",
            org.apache.beam.sdk.coders.VarIntCoder.of(),
            org.apache.beam.sdk.transforms.Sum.ofIntegers());
    assertEquals(Integer.valueOf(0), internals.state(ns, combTag).read());
    org.mockito.Mockito.verifyNoInteractions(reader);

    // WindmillMultimap reports isKnownEmptyInBackend=true when new/empty, and stays false after
    // budget trimming empties keyStateMap.
    InternedByteString mmKey = windmillTagEncoding.stateTag(ns, new TestStateTag("mm"));
    WindmillMultimap<String, String> mm =
        new WindmillMultimap<>(
            ns, mmKey, STATE_FAMILY, StringUtf8Coder.of(), StringUtf8Coder.of(), true);
    assertTrue(mm.isKnownEmptyInBackend());
    mm.initializeForWorkItem(reader, () -> null);
    mm.put("k", "val");
    mm.persist(mockCache).get();
    org.junit.Assert.assertFalse(mm.isKnownEmptyInBackend());
    org.mockito.Mockito.verify(mockCache)
        .put(
            org.mockito.ArgumentMatchers.eq(ns),
            org.mockito.ArgumentMatchers.eq(mmKey),
            org.mockito.ArgumentMatchers.eq(mm),
            org.mockito.ArgumentMatchers.anyLong());

    // WindmillMap, WindmillMapViaMultimap, and WindmillSet reflect persisted emptiness.
    InternedByteString mapKey = windmillTagEncoding.stateTag(ns, new TestStateTag("m"));
    WindmillMap<String, Boolean> map =
        new WindmillMap<>(
            ns,
            mapKey,
            STATE_FAMILY,
            StringUtf8Coder.of(),
            org.apache.beam.sdk.coders.BooleanCoder.of(),
            true);
    assertTrue(map.isKnownEmptyInBackend());
    WindmillMapViaMultimap<String, String> mvmm = new WindmillMapViaMultimap<>(mm);
    org.junit.Assert.assertFalse(mvmm.isKnownEmptyInBackend());
    WindmillSet<String> set = new WindmillSet<>(map);
    assertTrue(set.isKnownEmptyInBackend());
    map.initializeForWorkItem(reader, () -> null);
    map.put("k", Boolean.TRUE);
    map.persist(mockCache).get();
    org.junit.Assert.assertFalse(map.isKnownEmptyInBackend());
    org.junit.Assert.assertFalse(set.isKnownEmptyInBackend());

    // WindmillOrderedList reports isKnownEmptyInBackend=true when new, false after a write, and
    // passes knownEmptyInBackend=false to cache.remove when trimmed under a zero budget.
    StateTag<org.apache.beam.sdk.state.OrderedListState<String>> olTag =
        StateTags.orderedList("ol", StringUtf8Coder.of());
    org.apache.beam.sdk.state.OrderedListState<String> ol = internals.state(ns, olTag);
    WindmillOrderedList<String> wol = (WindmillOrderedList<String>) ol;
    assertTrue(wol.isKnownEmptyInBackend());
    wol.add(org.apache.beam.sdk.values.TimestampedValue.of("e", Instant.ofEpochMilli(10)));
    wol.persist(mockCache).get();
    org.junit.Assert.assertFalse(wol.isKnownEmptyInBackend());
    org.mockito.Mockito.verify(mockCache)
        .remove(ns, windmillTagEncoding.stateTag(ns, olTag), false);
  }
}
