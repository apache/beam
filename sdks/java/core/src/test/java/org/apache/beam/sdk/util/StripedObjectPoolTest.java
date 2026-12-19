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
package org.apache.beam.sdk.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link StripedObjectPool}. */
@RunWith(JUnit4.class)
public class StripedObjectPoolTest {

  @Test
  public void testComputePoolSlotsBounds() {
    assertEquals(8, StripedObjectPool.computePoolSlots(Integer.MIN_VALUE));
    assertEquals(8, StripedObjectPool.computePoolSlots(0));
    assertEquals(8, StripedObjectPool.computePoolSlots(1));
    assertEquals(8, StripedObjectPool.computePoolSlots(2));
    assertEquals(8, StripedObjectPool.computePoolSlots(4));
    assertEquals(16, StripedObjectPool.computePoolSlots(5));
    assertEquals(16, StripedObjectPool.computePoolSlots(8));
    assertEquals(32, StripedObjectPool.computePoolSlots(9));
    assertEquals(32, StripedObjectPool.computePoolSlots(16));
    assertEquals(64, StripedObjectPool.computePoolSlots(17));
    assertEquals(64, StripedObjectPool.computePoolSlots(32));
    assertEquals(64, StripedObjectPool.computePoolSlots(128));
    assertEquals(64, StripedObjectPool.computePoolSlots(Integer.MAX_VALUE));

    assertThrows(
        IllegalArgumentException.class, () -> StripedObjectPool.withSlots(0, () -> new byte[16]));
    assertThrows(
        IllegalArgumentException.class, () -> StripedObjectPool.withSlots(-4, () -> new byte[16]));
    assertThrows(
        IllegalArgumentException.class, () -> StripedObjectPool.withSlots(3, () -> new byte[16]));
    assertThrows(
        IllegalArgumentException.class,
        () -> StripedObjectPool.withSlots(1 << 28, () -> new byte[16]));
  }

  @Test
  public void testStripeStartCoversFullRangeForWideAndSingleSlotPools() {
    StripedObjectPool<Object> single = StripedObjectPool.withSlots(1, Object::new);
    for (long tid = 0; tid < 16; tid++) {
      assertEquals(0, single.stripeStart(tid));
    }

    // 512 slots require 9 index bits; sequential thread IDs must span all [0, 511] slots.
    StripedObjectPool<Object> wide = StripedObjectPool.withSlots(512, Object::new);
    boolean[] seen = new boolean[512];
    int distinct = 0;
    for (long tid = 0; tid < 2048; tid++) {
      int stripe = wide.stripeStart(tid);
      assertTrue("stripe out of range: " + stripe, stripe >= 0 && stripe < 512);
      if (!seen[stripe]) {
        seen[stripe] = true;
        distinct++;
      }
    }
    assertEquals(512, distinct);
  }

  @Test
  public void testReuseNullReleaseNestingAndResetPredicate() {
    StripedObjectPool<byte[]> noResetPool = StripedObjectPool.coreSized(() -> new byte[32]);
    assertTrue(noResetPool.slotCount() >= 8 && noResetPool.slotCount() <= 64);
    noResetPool.release(null);
    assertEquals(0, noResetPool.pooledCount());
    byte[] first = noResetPool.acquire();
    noResetPool.release(first);
    assertEquals(1, noResetPool.pooledCount());
    assertSame(first, noResetPool.acquire());
    assertEquals(0, noResetPool.pooledCount());

    // Reset predicate resets kept entries and rejects oversized ones.
    StripedObjectPool<StringBuilder> resetPool =
        StripedObjectPool.withSlots(
            8,
            StringBuilder::new,
            sb -> {
              if (sb.capacity() > 64) {
                return false;
              }
              sb.setLength(0);
              return true;
            });
    StringBuilder sb = resetPool.acquire();
    sb.append("dirty");
    resetPool.release(sb);
    StringBuilder reused = resetPool.acquire();
    assertSame(sb, reused);
    assertEquals(0, reused.length());

    reused.ensureCapacity(128);
    resetPool.release(reused);
    assertEquals(0, resetPool.pooledCount());
    assertNotSame(reused, resetPool.acquire());

    // Nested re-entrant acquires return distinct instances and cap retained items per thread.
    StripedObjectPool<Object> smallPool = StripedObjectPool.withSlots(8, Object::new);
    List<Object> held = new ArrayList<>();
    Set<Object> unique = Collections.newSetFromMap(new IdentityHashMap<>());
    for (int i = 0; i < 6; i++) {
      Object item = smallPool.acquire();
      assertTrue(unique.add(item));
      held.add(item);
    }
    for (Object item : held) {
      smallPool.release(item);
    }
    assertEquals(4, smallPool.pooledCount());

    // Pool smaller than default probe depth (slotCount == 2).
    StripedObjectPool<Object> tinyPool = StripedObjectPool.withSlots(2, Object::new);
    Object a = tinyPool.acquire();
    Object b = tinyPool.acquire();
    Object c = tinyPool.acquire();
    tinyPool.release(a);
    tinyPool.release(b);
    tinyPool.release(c);
    assertEquals(2, tinyPool.pooledCount());
  }

  @Test
  public void testConcurrentAcquireReleaseExclusivityAndBound() throws Exception {
    final int numThreads = 64;
    final int iterations = 500;
    StripedObjectPool<int[]> pool =
        StripedObjectPool.withSlots(
            8,
            () -> new int[1],
            arr -> {
              arr[0] = 0;
              return true;
            });

    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    CountDownLatch ready = new CountDownLatch(numThreads);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<Void>> futures = new ArrayList<>(numThreads);
      for (int t = 0; t < numThreads; t++) {
        final int marker = t + 1;
        futures.add(
            executor.submit(
                (Callable<Void>)
                    () -> {
                      ready.countDown();
                      start.await();
                      for (int i = 0; i < iterations; i++) {
                        int[] buf = pool.acquire();
                        try {
                          // Exclusive ownership: must start zeroed and keep our marker untouched.
                          assertEquals(0, buf[0]);
                          buf[0] = marker;
                          assertEquals(marker, buf[0]);
                        } finally {
                          pool.release(buf);
                        }
                      }
                      return null;
                    }));
      }
      ready.await();
      start.countDown();
      for (Future<Void> f : futures) {
        f.get();
      }
    } finally {
      executor.shutdownNow();
    }

    assertTrue(pool.pooledCount() <= pool.slotCount());
  }
}
