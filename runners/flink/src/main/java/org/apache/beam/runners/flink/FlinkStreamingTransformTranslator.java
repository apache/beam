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
package org.apache.beam.runners.flink;

import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Translates a {@link PTransform} into Flink {@link DataStream} operations when the classic Flink
 * runner translates a streaming pipeline. Registered for a transform URN through a {@link
 * FlinkStreamingTransformTranslatorRegistrar}.
 *
 * <p>The transform must have a URN registered via {@link
 * org.apache.beam.sdk.util.construction.TransformPayloadTranslatorRegistrar}. A composite transform
 * with a matching translator is translated without entering its expansion, leaving its expansion
 * available for other runners.
 *
 * <p>Output {@link DataStream} elements must be {@link WindowedValue WindowedValues} using the
 * {@link TypeInformation} returned by {@link Context#getTypeInfo}.
 *
 * <p>This is an advanced extension point and may change between releases.
 *
 * @param <TransformT> the transform type handled by this translator
 */
public interface FlinkStreamingTransformTranslator<TransformT extends PTransform<?, ?>> {

  /** Translates {@code transform}, setting the {@link DataStream} of each output. */
  void translate(TransformT transform, Context context);

  /**
   * Returns whether this translator handles {@code transform}. When {@code false}, a composite
   * transform falls back to expanding its subtransforms; a primitive transform fails translation.
   */
  default boolean canTranslate(TransformT transform, Context context) {
    return true;
  }

  /** Translation context exposed to a {@link FlinkStreamingTransformTranslator}. */
  interface Context {
    StreamExecutionEnvironment getExecutionEnvironment();

    PipelineOptions getPipelineOptions();

    AppliedPTransform<?, ?, ?> getCurrentTransform();

    <T extends PValue> T getInput(PTransform<T, ?> transform);

    <T extends PValue> T getOutput(PTransform<?, T> transform);

    <T> DataStream<T> getInputDataStream(PValue value);

    void setOutputDataStream(PValue value, DataStream<?> dataStream);

    <T> TypeInformation<WindowedValue<T>> getTypeInfo(PCollection<T> collection);
  }
}
