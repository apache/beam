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

import org.apache.avro.Schema;
import org.apache.avro.reflect.ReflectData;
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
    private static class Inner {}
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
    // by AvroCoderTest/AvroSourceTest under the avroVersion1122Test task.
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
}
