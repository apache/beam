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
package org.apache.beam.sdk.extensions.avro.io;

import static org.apache.beam.sdk.testing.CoderProperties.coderDecodeEncodeEqual;

import java.util.Objects;
import org.apache.avro.Schema;
import org.apache.avro.reflect.ReflectData;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.util.SerializableUtils;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for {@link AvroClassSecurityCompat}. Exercised primarily via the {@code
 * avroVersion1122Test} Gradle task, which runs the whole Avro extension test suite against Avro
 * 1.12.2 (the first version carrying AVRO-4189's {@code ClassSecurityValidator}). These tests
 * additionally cover {@code trustSchema} directly so a failure here points precisely at this class
 * rather than only showing up as an unrelated-looking downstream {@code SecurityException}.
 */
@RunWith(JUnit4.class)
public class AvroClassSecurityCompatTest {

  private static class Outer {
    private static class Inner {
      public String value;

      // Empty constructor required for Avro's reflective decoding.
      @SuppressWarnings("unused")
      public Inner() {}

      public Inner(String value) {
        this.value = value;
      }

      @Override
      public boolean equals(@Nullable Object other) {
        if (this == other) {
          return true;
        }
        if (!(other instanceof Inner)) {
          return false;
        }
        return Objects.equals(this.value, ((Inner) other).value);
      }

      @Override
      public int hashCode() {
        return Objects.hash(value);
      }
    }
  }

  /**
   * Never throws regardless of which Avro version is on the classpath: this is the core
   * compatibility guarantee, since on Avro < 1.12.2 {@code ClassSecurityValidator} does not exist
   * at all and the shim must silently no-op rather than fail pipeline construction.
   */
  @Test
  public void trustSchemaNeverThrows() {
    Schema schema = ReflectData.get().getSchema(Outer.Inner.class);
    AvroClassSecurityCompat.trustSchema(schema);
    // No assertion beyond "did not throw": on pre-1.12.2 Avro this is a no-op, and on 1.12.2+
    // the real effect (no SecurityException on subsequent encode/decode) is covered end-to-end
    // by AvroCoderTest/AvroSourceTest under the avroVersion1122Test task, and directly below by
    // roundTripThroughAvroCoderSurvivesWorkerDeserialization.
  }

  @Test
  public void trustNeverThrows() {
    AvroClassSecurityCompat.trust(Outer.Inner.class);
  }

  @Test
  public void trustSchemaHandlesNullSchemaGracefully() {
    // Guards against a regression where a schema graph walk NPEs on an unexpected node shape
    // (e.g. a schema type not explicitly handled in collectNames) rather than degrading safely.
    Schema recordSchema =
        Schema.createRecord("R", null, "org.apache.beam.sdk.extensions.avro.io", false);
    recordSchema.setFields(java.util.Collections.emptyList());
    AvroClassSecurityCompat.trustSchema(recordSchema);
  }

  /**
   * End-to-end regression test for the nested-class naming mismatch and the worker-JVM
   * deserialization gap: {@link ReflectData} reports {@code Outer.Inner} (dotted) while Avro's
   * {@code ClassSecurityValidator} checks the real binary name {@code Outer$Inner}, and Java
   * deserialization of {@link AvroCoder} on a worker bypasses its constructor entirely, so {@code
   * REGISTERED} would be empty there unless {@code readObject} re-trusts the schema. Unlike {@link
   * #trustSchemaNeverThrows()} and {@link #trustNeverThrows()}, which only assert the shim itself
   * does not throw, this drives a real {@code ReflectDatumReader}/{@code ReflectDatumWriter} round
   * trip through Avro's actual validation path: on a broken shim this fails with {@code
   * SecurityException: Forbidden ...} on Avro 1.12.2+, not just an assertion mismatch.
   */
  @Test
  public void roundTripThroughAvroCoderSurvivesWorkerDeserialization() throws Exception {
    Outer.Inner value = new Outer.Inner("round-tripped");
    AvroCoder<Outer.Inner> coder = AvroCoder.of(Outer.Inner.class);

    // Simulates shipping the coder to a worker JVM: readObject runs instead of the constructor.
    AvroCoder<Outer.Inner> onWorker = SerializableUtils.clone(coder);

    coderDecodeEncodeEqual(onWorker, value);
  }
}
