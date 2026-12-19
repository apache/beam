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
package org.apache.beam.sdk.schemas.transforms;

import static com.google.common.base.Preconditions.checkNotNull;

import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * An abstraction representing schema capable and aware transforms. The interface is intended to be
 * used in conjunction with the interface {@link SchemaTransformProvider}.
 *
 * <p>The interfaces can be implemented to make transforms available in other SDKs in addition to
 * Beam SQL.
 *
 * <p><b>Internal only:</b> This interface is actively being worked on and it will likely change as
 * we provide implementations for more standard Beam transforms. We provide no backwards
 * compatibility guarantees and it should not be implemented outside of the Beam repository.
 */
@Internal
public abstract class SchemaTransform extends PTransform<PCollectionRowTuple, PCollectionRowTuple> {

  // Transient to match PTransform's non-serializable construction-time state (annotations,
  // resourceHints, displayData).
  private transient @Nullable String schemaTransformIdentifier;
  private transient @Nullable Row schemaTransformConfigurationRow;

  /**
   * Returns the unique {@link SchemaTransformProvider#identifier()} associated with this transform,
   * or {@code null} if none has been attached.
   */
  public @Nullable String getSchemaTransformIdentifier() {
    return schemaTransformIdentifier;
  }

  /**
   * Returns the configuration {@link Row} associated with this transform, or {@code null} if none
   * has been attached.
   */
  public @Nullable Row getSchemaTransformConfigurationRow() {
    return schemaTransformConfigurationRow;
  }

  /**
   * Associates the originating {@link SchemaTransformProvider#identifier()} and configuration
   * {@link Row} with this transform so pipeline translation can automatically preserve its {@code
   * SchemaTransformPayload} without requiring a dedicated {@link
   * SchemaTransformTranslation.SchemaTransformPayloadTranslator}.
   *
   * <p>If a dedicated {@link SchemaTransformTranslation.SchemaTransformPayloadTranslator} (or any
   * other {@code TransformPayloadTranslator}) is registered for this transform class, that
   * translator takes precedence.
   */
  public SchemaTransform withSchemaTransformMetadata(String identifier, Row configurationRow) {
    this.schemaTransformIdentifier = checkNotNull(identifier, "identifier");
    this.schemaTransformConfigurationRow = checkNotNull(configurationRow, "configurationRow");
    return this;
  }
}
