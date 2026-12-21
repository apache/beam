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
package org.apache.beam.sdk.util.construction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Collections;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.util.construction.SplittableParDoNaiveBounded.NaiveProcessFn;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link SplittableParDoNaiveBounded}. */
@RunWith(JUnit4.class)
public class SplittableParDoNaiveBoundedTest {
  private static class FinishBundleFn extends DoFn<Integer, String> {
    boolean finished;

    @GetInitialRestriction
    public OffsetRange initialRestriction() {
      return new OffsetRange(0, 1);
    }

    @ProcessElement
    public void process(
        @SuppressWarnings("unused") RestrictionTracker<OffsetRange, Long> tracker) {}

    @FinishBundle
    public void finishBundle(WindowedOutputReceiver<Row> rows, WindowedMultiOutputReceiver tagged) {
      Row row = Row.withSchema(Schema.builder().build()).build();
      TupleTag<String> tag = new TupleTag<>();
      assertOutputUnsupported(rows, row);
      assertOutputUnsupported(tagged.get(tag), "value");
      assertOutputUnsupported(tagged.getRowReceiver(tag), row);
      finished = true;
    }

    private static <T> void assertOutputUnsupported(WindowedOutputReceiver<T> receiver, T value) {
      UnsupportedOperationException error =
          assertThrows(
              UnsupportedOperationException.class,
              () ->
                  receiver.builder(
                      value,
                      Instant.EPOCH,
                      Collections.singletonList(GlobalWindow.INSTANCE),
                      PaneInfo.NO_FIRING));
      assertEquals(
          "Output from FinishBundle for SDF is not supported in naive implementation",
          error.getMessage());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void finishBundleBindsReceiversButRejectsOutput() {
    FinishBundleFn fn = new FinishBundleFn();
    NaiveProcessFn<Integer, String, OffsetRange, Long, Void> wrapper =
        new NaiveProcessFn<>(fn, Collections.emptyMap());
    wrapper.setup(PipelineOptionsFactory.create());
    wrapper.finishBundle(mock(DoFn.FinishBundleContext.class));
    assertTrue(fn.finished);
  }
}
