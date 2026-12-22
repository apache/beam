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
package org.apache.beam.sdk.schemas.variant;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import java.io.IOException;
import org.apache.beam.sdk.annotations.Internal;

/** Jackson integration for {@link Variant}, used by {@link org.apache.beam.sdk.util.RowJson}. */
@Internal
public final class VariantJson {
  private VariantJson() {}

  /**
   * Reads the current JSON value from {@code parser} as a {@link Variant}, following the rules of
   * {@link Variant#parseJson}.
   */
  public static Variant fromJsonParser(JsonParser parser) throws IOException {
    return VariantBuilder.parseCurrentValue(parser);
  }

  /**
   * Writes {@code variant} directly to {@code gen} as nested JSON, matching {@link Variant#toJson}.
   */
  public static void writeTo(Variant variant, JsonGenerator gen) throws IOException {
    variant.writeJson(gen);
  }
}
