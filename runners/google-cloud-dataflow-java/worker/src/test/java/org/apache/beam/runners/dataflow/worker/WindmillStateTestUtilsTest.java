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
package org.apache.beam.runners.dataflow.worker;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link WindmillStateTestUtils}. */
@RunWith(JUnit4.class)
public class WindmillStateTestUtilsTest {
  private static final class Forbidden {}

  private static final class Holder {
    @SuppressWarnings("unused")
    private final Object value;

    Holder(Object value) {
      this.value = value;
    }
  }

  private static final class CallerSensitiveTarget {
    @SuppressWarnings("unused")
    volatile Object field = new Object();

    static void populateClassValue() throws Throwable {
      // AtomicReferenceFieldUpdater.newUpdater is @CallerSensitive; invoking it via MethodHandle
      // populates MethodHandleImpl$BindCaller$InjectedInvokerHolder on this Class's classValueMap.
      MethodHandle mh =
          MethodHandles.lookup()
              .findStatic(
                  AtomicReferenceFieldUpdater.class,
                  "newUpdater",
                  MethodType.methodType(
                      AtomicReferenceFieldUpdater.class, Class.class, Class.class, String.class));
      assertNotNull(mh.invoke(CallerSensitiveTarget.class, Object.class, "field"));
    }
  }

  @Test
  public void testDetectsNestedAndLambdaReferences() {
    Forbidden forbidden = new Forbidden();
    Holder nested = new Holder(new Object[] {new Holder(forbidden)});
    assertThrows(
        AssertionError.class,
        () -> WindmillStateTestUtils.assertNoReference(nested, Forbidden.class));

    Runnable capturingLambda = () -> assertNotNull(forbidden);
    assertThrows(
        AssertionError.class,
        () -> WindmillStateTestUtils.assertNoReference(capturingLambda, Forbidden.class));
  }

  @Test
  public void testSkipsClassAndClassLoaderMetadataInternals() throws Throwable {
    CallerSensitiveTarget.populateClassValue();

    Holder holder =
        new Holder(
            new Object[] {
              CallerSensitiveTarget.class,
              WindmillStateTestUtilsTest.class,
              WindmillStateTestUtilsTest.class.getClassLoader()
            });
    WindmillStateTestUtils.assertNoReference(holder, Forbidden.class);
  }

  @Test
  public void testStillDetectsDirectClassMatch() {
    assertThrows(
        AssertionError.class,
        () -> WindmillStateTestUtils.assertNoReference(String.class, Class.class));
  }

  @Test
  public void testSkipsReferenceDiscoveredButStillChecksReferent() throws Exception {
    Object benign = new Object();
    Forbidden forbidden = new Forbidden();
    WeakReference<Object> ref = new WeakReference<>(benign);
    WeakReference<Forbidden> unrelatedRef = new WeakReference<>(forbidden);

    // Direct referent leaks through WeakReference must still be caught.
    assertThrows(
        AssertionError.class,
        () -> WindmillStateTestUtils.assertNoReference(unrelatedRef, Forbidden.class));

    // Reference.discovered links unrelated references across the JVM heap during GC and must not
    // be traversed.
    Field discovered = Reference.class.getDeclaredField("discovered");
    discovered.setAccessible(true);
    try {
      discovered.set(ref, unrelatedRef);
      WindmillStateTestUtils.assertNoReference(ref, Forbidden.class);
    } finally {
      discovered.set(ref, null);
      Reference.reachabilityFence(benign);
      Reference.reachabilityFence(forbidden);
    }
  }
}
