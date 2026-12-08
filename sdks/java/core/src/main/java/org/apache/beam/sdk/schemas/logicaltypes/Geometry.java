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

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Strings;

/**
 * A geometry, like a point or a polygon, stored as ISO well-known binary (WKB).
 *
 * <p>Its argument is the coordinate reference system (CRS), and {@link #of()} uses {@code
 * OGC:CRS84}. Edges are straight lines in the CRS's coordinates. Beam keeps the CRS exactly as you
 * give it, so {@code ogc:crs84} and {@code OGC:CRS84} are different types. Beam doesn't check that
 * values are valid WKB.
 */
public class Geometry implements Schema.LogicalType<byte[], byte[]> {
  public static final String IDENTIFIER =
      SchemaApi.LogicalTypes.Enum.GEOMETRY
          .getValueDescriptor()
          .getOptions()
          .getExtension(RunnerApi.beamUrn);
  public static final String DEFAULT_CRS = "OGC:CRS84";

  private final String crs;

  private Geometry(String crs) {
    checkArgument(!Strings.isNullOrEmpty(crs), "A geometry's CRS can't be null or empty.");
    this.crs = crs;
  }

  /** A geometry in the {@link #DEFAULT_CRS}. */
  public static Geometry of() {
    return of(DEFAULT_CRS);
  }

  public static Geometry of(String crs) {
    return new Geometry(crs);
  }

  public String getCrs() {
    return crs;
  }

  @Override
  public String getIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Schema.FieldType getArgumentType() {
    return Schema.FieldType.STRING;
  }

  @Override
  public String getArgument() {
    return crs;
  }

  @Override
  public Schema.FieldType getBaseType() {
    return Schema.FieldType.BYTES;
  }

  @Override
  public byte[] toBaseType(byte[] input) {
    return input;
  }

  @Override
  public byte[] toInputType(byte[] base) {
    return base;
  }
}
