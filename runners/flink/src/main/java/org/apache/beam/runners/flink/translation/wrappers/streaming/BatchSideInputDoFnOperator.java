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
package org.apache.beam.runners.flink.translation.wrappers.streaming;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFnSchemaInformation;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.operators.BoundedMultiInput;
import org.apache.flink.streaming.api.operators.InputSelectable;
import org.apache.flink.streaming.api.operators.InputSelection;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A non-keyed batch {@link DoFnOperator} for {@link DoFn DoFns} with side inputs that implements
 * {@link InputSelectable} and {@link BoundedMultiInput} to drain all side inputs (input 2) before
 * reading the main input (input 1).
 *
 * <p>This avoids buffering the entire main input in {@link NonKeyedPushedBackElementsHandler}'s
 * on-heap list state while waiting for side inputs to arrive in Flink BATCH execution mode.
 *
 * <p>Must only be used for non-keyed two-input operators in batch mode, because Flink's batch input
 * sorter does not allow {@link InputSelectable} operators on keyed/sorted inputs.
 */
public class BatchSideInputDoFnOperator<PreInputT, InputT, OutputT>
    extends DoFnOperator<PreInputT, InputT, OutputT> implements BoundedMultiInput, InputSelectable {

  private transient volatile boolean sideInputsFinished;

  public BatchSideInputDoFnOperator(
      @Nullable DoFn<InputT, OutputT> doFn,
      String stepName,
      Coder<WindowedValue<InputT>> inputWindowedCoder,
      Map<TupleTag<?>, Coder<?>> outputCoders,
      TupleTag<OutputT> mainOutputTag,
      List<TupleTag<?>> additionalOutputTags,
      OutputManagerFactory<OutputT> outputManagerFactory,
      WindowingStrategy<?, ?> windowingStrategy,
      Map<Integer, PCollectionView<?>> sideInputTagMapping,
      Collection<PCollectionView<?>> sideInputs,
      PipelineOptions options,
      @Nullable Coder<?> keyCoder,
      @Nullable KeySelector<WindowedValue<InputT>, ?> keySelector,
      DoFnSchemaInformation doFnSchemaInformation,
      Map<String, PCollectionView<?>> sideInputMapping) {
    super(
        doFn,
        stepName,
        inputWindowedCoder,
        outputCoders,
        mainOutputTag,
        additionalOutputTags,
        outputManagerFactory,
        windowingStrategy,
        sideInputTagMapping,
        sideInputs,
        options,
        keyCoder,
        keySelector,
        doFnSchemaInformation,
        sideInputMapping);
  }

  @Override
  public void open() throws Exception {
    super.open();
    this.sideInputsFinished = false;
  }

  @Override
  public void endInput(int inputId) throws Exception {
    if (inputId == 2) {
      sideInputsFinished = true;
      // In Flink BATCH mode, EndOfData (endInput(2)) can arrive before Watermark.MAX_WATERMARK on
      // input 2. Advance the side-input watermark so processElement1 never pushes back elements
      // when a side input is empty.
      if (currentSideInputWatermark < BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis()) {
        processWatermark2(Watermark.MAX_WATERMARK);
      }
    }
  }

  @Override
  public InputSelection nextSelection() {
    return sideInputsFinished ? InputSelection.FIRST : InputSelection.SECOND;
  }
}
