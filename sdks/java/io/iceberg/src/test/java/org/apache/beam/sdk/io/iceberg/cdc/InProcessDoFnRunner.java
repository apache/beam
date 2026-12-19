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
package org.apache.beam.sdk.io.iceberg.cdc;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.runners.core.DoFnRunner;
import org.apache.beam.runners.core.DoFnRunners;
import org.apache.beam.runners.core.NullSideInputReader;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFnSchemaInformation;
import org.apache.beam.sdk.transforms.reflect.DoFnInvoker;
import org.apache.beam.sdk.transforms.reflect.DoFnInvokers;
import org.apache.beam.sdk.util.WindowedValueMultiReceiver;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowingStrategy;

/**
 * Runs a {@link DoFn} over one element in-process and returns its main outputs as {@link
 * WindowedValue}s, so tests can check each output's timestamp and {@link
 * org.apache.beam.sdk.values.ValueKind}, and the order the fn emitted them in. A {@code
 * TestPipeline} would expose neither the kind nor the order.
 */
class InProcessDoFnRunner {
  private InProcessDoFnRunner() {}

  static <InputT, OutputT> List<WindowedValue<OutputT>> process(
      DoFn<InputT, OutputT> fn, TimestampedValue<InputT> element) {
    PipelineOptions options = PipelineOptionsFactory.create();
    TupleTag<OutputT> mainOutputTag = new TupleTag<>();
    List<WindowedValue<OutputT>> outputs = new ArrayList<>();
    DoFnInvoker<InputT, OutputT> invoker = DoFnInvokers.tryInvokeSetupFor(fn, options);
    try {
      DoFnRunner<InputT, OutputT> runner =
          DoFnRunners.simpleRunner(
              options,
              fn,
              NullSideInputReader.empty(),
              new WindowedValueMultiReceiver() {
                @Override
                @SuppressWarnings("unchecked")
                public <T> void output(TupleTag<T> tag, WindowedValue<T> output) {
                  outputs.add((WindowedValue<OutputT>) output);
                }
              },
              mainOutputTag,
              Collections.emptyList(),
              null,
              null,
              Collections.emptyMap(),
              WindowingStrategy.globalDefault(),
              DoFnSchemaInformation.create(),
              Collections.emptyMap());
      runner.startBundle();
      runner.processElement(
          WindowedValues.timestampedValueInGlobalWindow(
              element.getValue(), element.getTimestamp()));
      runner.finishBundle();
    } finally {
      invoker.invokeTeardown();
    }
    return outputs;
  }
}
