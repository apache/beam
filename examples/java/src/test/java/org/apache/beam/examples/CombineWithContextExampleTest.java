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
package org.apache.beam.examples;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import org.apache.beam.examples.CombineWithContextExample.SumAboveThresholdFn;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.CombineWithContext.Context;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class CombineWithContextExampleTest {
  @Rule public TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testExample() {
    PCollection<Integer> numbers = pipeline.apply("Numbers", Create.of(100, 500, 800, 200));
    PCollectionView<Integer> threshold =
        pipeline.apply("Threshold", Create.of(300)).apply(View.asSingleton());

    PAssert.thatSingleton(CombineWithContextExample.sumAboveThreshold(numbers, threshold))
        .isEqualTo(1300);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testThresholdAndMerge() {
    PCollectionView<Integer> threshold =
        pipeline.apply("Threshold", Create.of(500)).apply(View.asSingleton());
    Context context = mock(Context.class);
    when(context.sideInput(threshold)).thenReturn(500);
    SumAboveThresholdFn fn = new SumAboveThresholdFn(threshold);

    Integer first = fn.addInput(fn.createAccumulator(context), 499, context);
    first = fn.addInput(first, 500, context);
    Integer second = fn.addInput(fn.createAccumulator(context), 700, context);

    assertEquals(Integer.valueOf(500), first);
    assertEquals(
        Integer.valueOf(1200),
        fn.extractOutput(fn.mergeAccumulators(Arrays.asList(first, second), context), context));
    PAssert.thatSingleton(
            CombineWithContextExample.sumAboveThreshold(
                pipeline.apply("Numbers", Create.of(499, 500, 700)), threshold))
        .isEqualTo(1200);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testEmptyInput() {
    PCollection<Integer> numbers = pipeline.apply("Numbers", Create.empty(VarIntCoder.of()));
    PCollectionView<Integer> threshold =
        pipeline.apply("Threshold", Create.of(300)).apply(View.asSingleton());

    PAssert.that(CombineWithContextExample.sumAboveThreshold(numbers, threshold)).empty();
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testAllBelowThreshold() {
    PCollection<Integer> numbers = pipeline.apply("Numbers", Create.of(100, 200, 299));
    PCollectionView<Integer> threshold =
        pipeline.apply("Threshold", Create.of(300)).apply(View.asSingleton());

    PAssert.thatSingleton(CombineWithContextExample.sumAboveThreshold(numbers, threshold))
        .isEqualTo(0);
    pipeline.run().waitUntilFinish();
  }
}
