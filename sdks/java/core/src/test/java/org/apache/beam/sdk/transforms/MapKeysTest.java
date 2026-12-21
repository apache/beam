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
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.BigEndianIntegerCoder;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link MapKeys} transform. */
@RunWith(JUnit4.class)
public class MapKeysTest {

  private static final List<KV<Integer, String>> TABLE =
      ImmutableList.of(KV.of(1, "one"), KV.of(2, "two"), KV.of(3, "none"));
  private static final List<KV<String, String>> WORDS_TABLE =
      ImmutableList.of(
          KV.of("one", "Length = 3"), KV.of("three", "Length = 4"), KV.of("", "Length = 0"));

  private static final List<KV<Integer, String>> EMPTY_TABLE = new ArrayList<>();
  public static final String EXPECTED_FAILURE_MESSAGE = "/ by zero";

  @Rule public final TestPipeline p = TestPipeline.create();

  @Test
  @Category(NeedsRunner.class)
  public void testMapKeysInto() {

    PCollection<KV<Integer, String>> input =
        p.apply(
            Create.of(TABLE)
                .withCoder(KvCoder.of(BigEndianIntegerCoder.of(), StringUtf8Coder.of())));

    PCollection<KV<Double, String>> output =
        input
            .apply(
                MapKeys.into(TypeDescriptors.doubles())
                    .via((SerializableFunction<Integer, Double>) input1 -> input1 * 2d))
            .setCoder(KvCoder.of(DoubleCoder.of(), StringUtf8Coder.of()));

    PAssert.that(output)
        .containsInAnyOrder(
            ImmutableList.of(KV.of(2.0d, "one"), KV.of(4.0d, "two"), KV.of(6.0d, "none")));

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMapKeysWithFailures() {

    PCollection<KV<String, String>> input =
        p.apply(
            Create.of(WORDS_TABLE)
                .withCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of())));

    WithFailures.Result<PCollection<KV<Integer, String>>, String> result =
        input.apply(
            MapKeys.into(TypeDescriptors.integers())
                .<String, String>via(word -> 1 / word.length())
                .exceptionsInto(TypeDescriptors.strings())
                .exceptionsVia(ee -> ee.exception().getMessage()));
    result.output().setCoder(KvCoder.of(BigEndianIntegerCoder.of(), StringUtf8Coder.of()));

    PAssert.that(result.output())
        .containsInAnyOrder(ImmutableList.of(KV.of(0, "Length = 3"), KV.of(0, "Length = 4")));
    PAssert.that(result.failures()).containsInAnyOrder(EXPECTED_FAILURE_MESSAGE);

    p.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMapKeysEmpty() {

    PCollection<KV<Integer, String>> input =
        p.apply(
            Create.of(EMPTY_TABLE)
                .withCoder(KvCoder.of(BigEndianIntegerCoder.of(), StringUtf8Coder.of())));

    PCollection<KV<Double, String>> output =
        input
            .apply(MapKeys.into(TypeDescriptors.doubles()).via(Integer::doubleValue))
            .setCoder(KvCoder.of(DoubleCoder.of(), StringUtf8Coder.of()));

    PAssert.that(output).empty();

    p.run();
  }

  @Test
  public void testMapKeysDirectWindowedElementFnAndNames() throws Exception {
    Pipeline pipeline = Pipeline.create();
    pipeline
        .apply(
            Create.of(TABLE)
                .withCoder(KvCoder.of(BigEndianIntegerCoder.of(), StringUtf8Coder.of())))
        .apply(
            "MyMapKeys",
            MapKeys.into(TypeDescriptors.doubles())
                .via((SerializableFunction<Integer, Double>) i -> i * 2d))
        .setCoder(KvCoder.of(DoubleCoder.of(), StringUtf8Coder.of()));

    AtomicReference<String> primitiveName = new AtomicReference<>();
    AtomicReference<DoFn<?, ?>> capturedDoFn = new AtomicReference<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName().startsWith("MyMapKeys/")
                && node.getTransform() instanceof ParDo.MultiOutput) {
              primitiveName.set(node.getFullName());
              capturedDoFn.set(((ParDo.MultiOutput<?, ?>) node.getTransform()).getFn());
            }
          }
        });

    assertEquals("MyMapKeys/MapKeys/Map/ParMultiDo(Anonymous)", primitiveName.get());
    assertThat(capturedDoFn.get(), instanceOf(DirectWindowedElementFn.class));

    @SuppressWarnings("unchecked")
    DirectWindowedElementFn<KV<Integer, String>, KV<Double, String>> directFn =
        (DirectWindowedElementFn<KV<Integer, String>, KV<Double, String>>)
            SerializableUtils.clone(capturedDoFn.get());
    WindowedValue<KV<Double, String>> out =
        directFn.processElementDirect(WindowedValues.valueInGlobalWindow(KV.of(3, "three")));
    assertNotNull(out);
    assertEquals(KV.of(6.0d, "three"), out.getValue());
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes", "nullness"})
  public void testMapKeysExceptionsWithoutViaFailsFast() {
    MapKeys<Object, Double, Object> withoutVia = (MapKeys) MapKeys.into(TypeDescriptors.doubles());
    assertThrows(
        NullPointerException.class, () -> withoutVia.exceptionsInto(TypeDescriptors.strings()));
    assertThrows(
        NullPointerException.class,
        () ->
            withoutVia.exceptionsVia(
                new InferableFunction<WithFailures.ExceptionElement<KV<Object, Object>>, String>() {
                  @Override
                  public String apply(WithFailures.ExceptionElement<KV<Object, Object>> input) {
                    return input.exception().getMessage();
                  }
                }));
  }
}
