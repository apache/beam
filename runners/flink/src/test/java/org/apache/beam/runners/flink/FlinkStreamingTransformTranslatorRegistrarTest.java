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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.google.auto.service.AutoService;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.PTransformTranslation.TransformPayloadTranslator;
import org.apache.beam.sdk.util.construction.TransformPayloadTranslatorRegistrar;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.junit.Test;

/** Tests for {@link FlinkStreamingTransformTranslatorRegistrar}. */
@SuppressWarnings("rawtypes")
public class FlinkStreamingTransformTranslatorRegistrarTest implements Serializable {

  private static final String NATIVE_CREATE_URN = "beam:test:flink_native_create:v1";

  static class NativeCreate extends PTransform<PBegin, PCollection<String>> {
    final boolean useNative;

    NativeCreate(boolean useNative) {
      this.useNative = useNative;
    }

    @Override
    public PCollection<String> expand(PBegin input) {
      return input.apply(Create.of("expanded"));
    }
  }

  @AutoService(TransformPayloadTranslatorRegistrar.class)
  public static class NativeCreatePayloadRegistrar implements TransformPayloadTranslatorRegistrar {
    @Override
    public Map<? extends Class<? extends PTransform>, ? extends TransformPayloadTranslator>
        getTransformPayloadTranslators() {
      return Collections.singletonMap(
          NativeCreate.class,
          PTransformTranslation.TransformPayloadTranslator.NotSerializable.forUrn(
              NATIVE_CREATE_URN));
    }
  }

  @AutoService(FlinkStreamingTransformTranslatorRegistrar.class)
  public static class NativeCreateTranslatorRegistrar
      implements FlinkStreamingTransformTranslatorRegistrar {
    @Override
    public Map<String, FlinkStreamingTransformTranslator<?>> getTransformTranslators() {
      return Collections.singletonMap(NATIVE_CREATE_URN, new NativeCreateTranslator());
    }
  }

  private static final class NativeCreateTranslator
      implements FlinkStreamingTransformTranslator<NativeCreate> {
    @Override
    public boolean canTranslate(NativeCreate transform, Context context) {
      return transform.useNative;
    }

    @Override
    public void translate(NativeCreate transform, Context context) {
      PCollection<String> output = context.getOutput(transform);
      TypeInformation<WindowedValue<String>> typeInfo = context.getTypeInfo(output);
      DataStream<WindowedValue<String>> stream =
          context
              .getExecutionEnvironment()
              .fromSource(
                  new NumberSequenceSource(1, 2), WatermarkStrategy.noWatermarks(), "NativeCreate")
              .map(n -> WindowedValues.valueInGlobalWindow("native-" + n))
              .returns(typeInfo);
      context.setOutputDataStream(output, stream);
    }
  }

  private static Pipeline createStreamingPipeline() {
    FlinkPipelineOptions options =
        FlinkTestPipeline.createForStreaming().getOptions().as(FlinkPipelineOptions.class);
    return Pipeline.create(options);
  }

  @Test
  public void registeredTranslatorTranslatesCompositeTransform() {
    Pipeline pipeline = createStreamingPipeline();
    PCollection<String> result = pipeline.apply(new NativeCreate(true));
    PAssert.that(result).containsInAnyOrder("native-1", "native-2");
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void canTranslateFalseFallsBackToCompositeExpansion() {
    Pipeline pipeline = createStreamingPipeline();
    PCollection<String> result = pipeline.apply(new NativeCreate(false));
    PAssert.that(result).containsInAnyOrder("expanded");
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void registeringBuiltInUrnFails() {
    Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table = new HashMap<>();
    FlinkStreamingPipelineTranslator.StreamTransformTranslator builtIn =
        FlinkStreamingTransformTranslators.getTranslator(
            org.apache.beam.sdk.transforms.Impulse.create());
    table.put(PTransformTranslation.IMPULSE_TRANSFORM_URN, builtIn);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                RegisteredStreamingTransformTranslators.register(
                    table,
                    Collections.singletonList(
                        () ->
                            Collections.singletonMap(
                                PTransformTranslation.IMPULSE_TRANSFORM_URN,
                                new NativeCreateTranslator()))));
    assertThat(e.getMessage(), containsString(PTransformTranslation.IMPULSE_TRANSFORM_URN));
    assertSame(builtIn, table.get(PTransformTranslation.IMPULSE_TRANSFORM_URN));
  }

  @Test
  public void registeringDuplicateUrnFails() {
    Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table = new HashMap<>();
    FlinkStreamingTransformTranslatorRegistrar registrar =
        () -> Collections.singletonMap("beam:test:duplicate:v1", new NativeCreateTranslator());
    assertThrows(
        IllegalStateException.class,
        () ->
            RegisteredStreamingTransformTranslators.register(
                table, Arrays.asList(registrar, registrar)));
  }
}
