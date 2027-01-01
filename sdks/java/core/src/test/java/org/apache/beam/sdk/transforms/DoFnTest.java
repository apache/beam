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
package org.apache.beam.sdk.transforms;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.junit.Assert.assertThrows;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.WindowedValues;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link DoFn}. */
@RunWith(JUnit4.class)
public class DoFnTest implements Serializable {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Rule public transient ExpectedException thrown = ExpectedException.none();

  @Test
  @SuppressWarnings("nullness")
  public void testDefaultOutputReceiverBuilderRejectsNullMetadata() {
    DoFn.OutputReceiver<String> receiver =
        value -> WindowedValues.<String>builder().setValue(value);
    List<GlobalWindow> windows = Collections.singletonList(GlobalWindow.INSTANCE);
    Instant timestamp = new Instant(42);

    assertThrows(
        NullPointerException.class, () -> receiver.builder("v", null, windows, PaneInfo.NO_FIRING));
    assertThrows(
        NullPointerException.class,
        () -> receiver.builder("v", timestamp, null, PaneInfo.NO_FIRING));
    assertThrows(NullPointerException.class, () -> receiver.builder("v", timestamp, windows, null));
  }

  @Test
  public void testDefaultPopulateDisplayDataImplementation() {
    DoFn<String, String> fn = new DoFn<String, String>() {};
    DisplayData displayData = DisplayData.from(fn);
    assertThat(displayData.items(), empty());
  }
}
