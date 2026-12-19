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
package org.apache.beam.sdk.schemas.logicaltypes;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Base class for types representing timestamps or durations as nanoseconds. */
abstract class NanosType<T> implements Schema.LogicalType<T, Row> {
  // Preserves Java serialization compatibility with instances serialized before this class had a
  // static initializer.
  private static final long serialVersionUID = 5761878861761977356L;

  private static final Schema SCHEMA =
      Schema.builder().addInt64Field("seconds").addInt32Field("nanos").build();
  private static final Schema.FieldType BASE_TYPE = Schema.FieldType.row(SCHEMA);

  private final String identifier;
  // Kept as an instance field for Java serialization compatibility with pre-existing streams.
  protected final Schema schema;

  @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
  private transient volatile Schema.@Nullable FieldType cachedBaseType;

  NanosType(String identifier) {
    this.identifier = identifier;
    this.schema = SCHEMA;
    this.cachedBaseType = BASE_TYPE;
  }

  @Override
  public String getIdentifier() {
    return identifier;
  }

  @Override
  public Schema.FieldType getArgumentType() {
    return Schema.FieldType.STRING;
  }

  @Override
  public String getArgument() {
    return "";
  }

  @Override
  public Schema.FieldType getBaseType() {
    Schema.FieldType baseType = cachedBaseType;
    if (baseType == null) {
      baseType = Schema.FieldType.row(schema);
      cachedBaseType = baseType;
    }
    return baseType;
  }
}
