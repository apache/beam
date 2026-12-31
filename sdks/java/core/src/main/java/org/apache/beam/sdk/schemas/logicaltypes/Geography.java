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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.google.common.base.Strings;
import java.util.Locale;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * A geography, like a point or a polygon on the Earth, stored as ISO well-known binary (WKB).
 *
 * <p>Its argument holds the coordinate reference system (CRS) and the {@link EdgeAlgorithm}, which
 * says how to draw the edge between two points. {@link #of()} uses {@code OGC:CRS84} with spherical
 * edges. Beam keeps the CRS exactly as you give it. Beam doesn't check that values are valid WKB.
 */
public class Geography implements Schema.LogicalType<byte[], byte[]> {
  public static final String IDENTIFIER =
      SchemaApi.LogicalTypes.Enum.GEOGRAPHY
          .getValueDescriptor()
          .getOptions()
          .getExtension(RunnerApi.beamUrn);

  /**
   * How to draw the edge between two points. These are the <a
   * href="https://github.com/apache/parquet-format/blob/master/Geospatial.md#edge-interpolation-algorithm">edge
   * interpolation algorithms</a> from the Parquet spec.
   */
  public enum EdgeAlgorithm {
    SPHERICAL,
    VINCENTY,
    THOMAS,
    ANDOYER,
    KARNEY
  }

  private static final Schema ARGUMENT_SCHEMA =
      Schema.builder().addStringField("crs").addStringField("algorithm").build();

  private final String crs;
  private final EdgeAlgorithm algorithm;
  private final Row argument;

  private Geography(String crs, EdgeAlgorithm algorithm) {
    checkArgument(!Strings.isNullOrEmpty(crs), "A geography's CRS can't be null or empty.");
    this.crs = crs;
    this.algorithm = checkArgumentNotNull(algorithm, "A geography's edge algorithm can't be null.");
    this.argument =
        Row.withSchema(ARGUMENT_SCHEMA)
            .addValues(crs, algorithm.name().toLowerCase(Locale.ROOT))
            .build();
  }

  /** A geography in the {@link Geometry#DEFAULT_CRS} with spherical edges. */
  public static Geography of() {
    return of(Geometry.DEFAULT_CRS);
  }

  /** A geography with spherical edges. */
  public static Geography of(String crs) {
    return of(crs, EdgeAlgorithm.SPHERICAL);
  }

  public static Geography of(String crs, EdgeAlgorithm algorithm) {
    return new Geography(crs, algorithm);
  }

  /** A geography from its argument row, as {@link #getArgument()} returns it. */
  public static Geography of(Row argument) {
    String algorithm = checkArgumentNotNull(argument.getString("algorithm"));
    return of(
        checkArgumentNotNull(argument.getString("crs")),
        EdgeAlgorithm.valueOf(algorithm.toUpperCase(Locale.ROOT)));
  }

  public String getCrs() {
    return crs;
  }

  public EdgeAlgorithm getAlgorithm() {
    return algorithm;
  }

  @Override
  public String getIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Schema.FieldType getArgumentType() {
    return Schema.FieldType.row(ARGUMENT_SCHEMA);
  }

  @Override
  public Row getArgument() {
    return argument;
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
