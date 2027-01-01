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

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.CombineWithContext.CombineFnWithContext;
import org.apache.beam.sdk.transforms.CombineWithContext.Context;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: CombineWithContext
//   description: Sum numbers meeting a minimum threshold supplied as a side input.
//   multifile: false
//   default_example: false
//   context_line: 53
//   categories:
//     - Core Transforms
//     - Combiners
//   complexity: MEDIUM
//   tags:
//     - transforms
//     - numbers

public class CombineWithContextExample {
  // [START main_section]
  private static final Logger LOG = LoggerFactory.getLogger(CombineWithContextExample.class);

  public static void main(String[] args) {
    PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
    Pipeline pipeline = Pipeline.create(options);
    PCollection<Integer> numbers = pipeline.apply("Numbers", Create.of(100, 500, 800, 200));
    PCollectionView<Integer> threshold =
        pipeline.apply("Minimum threshold", Create.of(300)).apply(View.asSingleton());

    PCollection<Integer> sum = sumAboveThreshold(numbers, threshold);
    sum.apply(
        ParDo.of(
            new DoFn<Integer, Void>() {
              @ProcessElement
              public void processElement(@Element Integer value) {
                LOG.info("Sum: {}", value);
              }
            }));
    pipeline.run().waitUntilFinish();
  }

  static PCollection<Integer> sumAboveThreshold(
      PCollection<Integer> numbers, PCollectionView<Integer> threshold) {
    // Register the side input so the combine function can access it through its context.
    return numbers.apply(
        Combine.globally(new SumAboveThresholdFn(threshold))
            .withSideInputs(threshold)
            .withoutDefaults());
  }

  static class SumAboveThresholdFn extends CombineFnWithContext<Integer, Integer, Integer> {
    private final PCollectionView<Integer> threshold;

    SumAboveThresholdFn(PCollectionView<Integer> threshold) {
      this.threshold = threshold;
    }

    @Override
    public Integer createAccumulator(Context context) {
      return 0;
    }

    @Override
    public Integer addInput(Integer accumulator, Integer input, Context context) {
      return input >= context.sideInput(threshold) ? accumulator + input : accumulator;
    }

    @Override
    public Integer mergeAccumulators(Iterable<Integer> accumulators, Context context) {
      int sum = 0;
      for (Integer accumulator : accumulators) {
        sum += accumulator;
      }
      return sum;
    }

    @Override
    public Integer extractOutput(Integer accumulator, Context context) {
      return accumulator;
    }
  }
  // [END main_section]
}
