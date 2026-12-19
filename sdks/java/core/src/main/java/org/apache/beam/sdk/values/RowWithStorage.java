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
package org.apache.beam.sdk.values;

import java.util.Arrays;
import java.util.List;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.Schema;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Concrete subclass of {@link Row} that explicitly stores all fields of the row. */
public class RowWithStorage extends Row {
  private static final @Nullable Object[] EMPTY_VALUES = new Object[0];

  private final @Nullable Object[] values;
  // Lazily created List view for getValues(); transient so Java serialization only writes values.
  private transient volatile @Nullable List<@Nullable Object> valuesList;

  RowWithStorage(Schema schema, List<@Nullable Object> values) {
    this(schema, values.isEmpty() ? EMPTY_VALUES : values.toArray());
  }

  RowWithStorage(Schema schema, @Nullable Object[] values) {
    super(schema);
    this.values = values;
  }

  @Override
  @SuppressWarnings({"TypeParameterUnusedInFormals", "unchecked"})
  public <T extends @Nullable Object> T getValue(int fieldIdx) {
    if (fieldIdx >= 0 && fieldIdx < values.length) {
      return (T) values[fieldIdx];
    }
    throw new IllegalArgumentException("No field at index " + fieldIdx);
  }

  /** Returns the backing array directly. Callers MUST NOT mutate the returned array. */
  @Internal
  public @Nullable Object[] getRawArray() {
    return values;
  }

  @Override
  public List<@Nullable Object> getValues() {
    List<@Nullable Object> list = valuesList;
    if (list == null) {
      list = Arrays.asList(values);
      valuesList = list;
    }
    return list;
  }

  @Override
  public int getFieldCount() {
    return values.length;
  }
}
