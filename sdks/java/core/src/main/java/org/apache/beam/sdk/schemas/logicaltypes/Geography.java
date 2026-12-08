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
 * A geography, like a point or a polygon on the Earth, stored as ISO well-known binary (WKB).
 *
 * <p>Its argument is the coordinate reference system (CRS), and {@link #of()} uses {@code
 * OGC:CRS84}. Edges are great-circle arcs on a sphere. Beam keeps the CRS exactly as you give it.
 * The CRS can't contain a comma, though, since Iceberg couldn't parse the column type back. Beam
 * doesn't check that values are valid WKB.
 */
public class Geography implements Schema.LogicalType<byte[], byte[]> {
  public static final String IDENTIFIER =
      SchemaApi.LogicalTypes.Enum.GEOGRAPHY
          .getValueDescriptor()
          .getOptions()
          .getExtension(RunnerApi.beamUrn);
  public static final String DEFAULT_CRS = "OGC:CRS84";

  private final String crs;

  private Geography(String crs) {
    checkArgument(!Strings.isNullOrEmpty(crs), "A geography's CRS can't be null or empty.");
    checkArgument(!crs.contains(","), "A geography's CRS can't contain a comma: %s", crs);
    this.crs = crs;
  }

  /** A geography in the {@link #DEFAULT_CRS}. */
  public static Geography of() {
    return of(DEFAULT_CRS);
  }

  public static Geography of(String crs) {
    return new Geography(crs);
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
