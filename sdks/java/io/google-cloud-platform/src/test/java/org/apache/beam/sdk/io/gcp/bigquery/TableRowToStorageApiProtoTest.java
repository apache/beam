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
package org.apache.beam.sdk.io.gcp.bigquery;

import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TIMESTAMP_FORMATTER;
import static org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.TYPE_MAP_PROTO_CONVERTERS;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.cloud.bigquery.storage.v1.AnnotationsProto;
import com.google.cloud.bigquery.storage.v1.BigDecimalByteStringEncoder;
import com.google.cloud.bigquery.storage.v1.BigQuerySchemaUtil;
import com.google.common.base.Functions;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.io.BaseEncoding;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Int64Value;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.AbstractSequentialList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaConversionException;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.SchemaInformation;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
/** Unit tests for {@link org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto}. */
public class TableRowToStorageApiProtoTest {
  // Schemas we test.
  // The TableRow class has special semantics for fields named "f". To ensure we handle them
  // properly, we test schemas
  // both with and without a field named "f".
  private static final TableSchema BASE_TABLE_SCHEMA =
      new TableSchema()
          .setFields(
              ImmutableList.<TableFieldSchema>builder()
                  .add(new TableFieldSchema().setType("STRING").setName("stringvalue"))
                  .add(new TableFieldSchema().setType("STRING").setName("f"))
                  .add(new TableFieldSchema().setType("BYTES").setName("bytesvalue"))
                  .add(new TableFieldSchema().setType("INT64").setName("int64value"))
                  .add(new TableFieldSchema().setType("INTEGER").setName("intvalue"))
                  .add(new TableFieldSchema().setType("FLOAT64").setName("float64value"))
                  .add(new TableFieldSchema().setType("FLOAT").setName("floatvalue"))
                  .add(new TableFieldSchema().setType("BOOL").setName("boolvalue"))
                  .add(new TableFieldSchema().setType("BOOLEAN").setName("booleanvalue"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvalue"))
                  .add(new TableFieldSchema().setType("TIME").setName("timevalue"))
                  .add(new TableFieldSchema().setType("DATETIME").setName("datetimevalue"))
                  .add(new TableFieldSchema().setType("DATE").setName("datevalue"))
                  .add(new TableFieldSchema().setType("NUMERIC").setName("numericvalue"))
                  .add(new TableFieldSchema().setType("BIGNUMERIC").setName("bignumericvalue"))
                  .add(new TableFieldSchema().setType("NUMERIC").setName("numericvalue2"))
                  .add(new TableFieldSchema().setType("BIGNUMERIC").setName("bignumericvalue2"))
                  .add(
                      new TableFieldSchema()
                          .setType("BYTES")
                          .setMode("REPEATED")
                          .setName("arrayValue"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampisovalue"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampisovalueOffsethh"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluelong"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluespace"))
                  .add(
                      new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluespaceutc"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampvaluezoneregion"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampvaluespacemilli"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampvaluespacetrailingzero"))
                  .add(new TableFieldSchema().setType("DATETIME").setName("datetimevaluespace"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluemaximum"))
                  .add(
                      new TableFieldSchema().setType("STRING").setName("123_illegalprotofieldname"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestamppicosvalue")
                          .setTimestampPrecision(12L))
                  .build());

  private static final TableSchema BASE_TABLE_SCHEMA_NO_F =
      new TableSchema()
          .setFields(
              ImmutableList.<TableFieldSchema>builder()
                  .add(new TableFieldSchema().setType("STRING").setName("stringvalue"))
                  .add(new TableFieldSchema().setType("BYTES").setName("bytesvalue"))
                  .add(new TableFieldSchema().setType("INT64").setName("int64value"))
                  .add(new TableFieldSchema().setType("INTEGER").setName("intvalue"))
                  .add(new TableFieldSchema().setType("FLOAT64").setName("float64value"))
                  .add(new TableFieldSchema().setType("FLOAT").setName("floatvalue"))
                  .add(new TableFieldSchema().setType("BOOL").setName("boolvalue"))
                  .add(new TableFieldSchema().setType("BOOLEAN").setName("booleanvalue"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvalue"))
                  .add(new TableFieldSchema().setType("TIME").setName("timevalue"))
                  .add(new TableFieldSchema().setType("DATETIME").setName("datetimevalue"))
                  .add(new TableFieldSchema().setType("DATE").setName("datevalue"))
                  .add(new TableFieldSchema().setType("NUMERIC").setName("numericvalue"))
                  .add(new TableFieldSchema().setType("BIGNUMERIC").setName("bignumericvalue"))
                  .add(new TableFieldSchema().setType("NUMERIC").setName("numericvalue2"))
                  .add(new TableFieldSchema().setType("BIGNUMERIC").setName("bignumericvalue2"))
                  .add(
                      new TableFieldSchema()
                          .setType("BYTES")
                          .setMode("REPEATED")
                          .setName("arrayValue"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampisovalue"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampisovalueOffsethh"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluelong"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluespace"))
                  .add(
                      new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluespaceutc"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampvaluezoneregion"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampvaluespacemilli"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestampvaluespacetrailingzero"))
                  .add(new TableFieldSchema().setType("DATETIME").setName("datetimevaluespace"))
                  .add(new TableFieldSchema().setType("TIMESTAMP").setName("timestampvaluemaximum"))
                  .add(
                      new TableFieldSchema().setType("STRING").setName("123_illegalprotofieldname"))
                  .add(
                      new TableFieldSchema()
                          .setType("TIMESTAMP")
                          .setName("timestamppicosvalue")
                          .setTimestampPrecision(12L))
                  .build());

  private static final DescriptorProto BASE_TABLE_SCHEMA_PROTO_DESCRIPTOR =
      DescriptorProto.newBuilder()
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("stringvalue")
                  .setNumber(1)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("f")
                  .setNumber(2)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bytesvalue")
                  .setNumber(3)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("int64value")
                  .setNumber(4)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("intvalue")
                  .setNumber(5)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("float64value")
                  .setNumber(6)
                  .setType(FieldDescriptorProto.Type.TYPE_DOUBLE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("floatvalue")
                  .setNumber(7)
                  .setType(FieldDescriptorProto.Type.TYPE_DOUBLE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("boolvalue")
                  .setNumber(8)
                  .setType(FieldDescriptorProto.Type.TYPE_BOOL)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("booleanvalue")
                  .setNumber(9)
                  .setType(FieldDescriptorProto.Type.TYPE_BOOL)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvalue")
                  .setNumber(10)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timevalue")
                  .setNumber(11)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datetimevalue")
                  .setNumber(12)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datevalue")
                  .setNumber(13)
                  .setType(FieldDescriptorProto.Type.TYPE_INT32)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("numericvalue")
                  .setNumber(14)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bignumericvalue")
                  .setNumber(15)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("numericvalue2")
                  .setNumber(16)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bignumericvalue2")
                  .setNumber(17)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("arrayvalue")
                  .setNumber(18)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_REPEATED)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampisovalue")
                  .setNumber(19)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampisovalueoffsethh")
                  .setNumber(20)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluelong")
                  .setNumber(21)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespace")
                  .setNumber(22)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespaceutc")
                  .setNumber(23)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluezoneregion")
                  .setNumber(24)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespacemilli")
                  .setNumber(25)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespacetrailingzero")
                  .setNumber(26)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datetimevaluespace")
                  .setNumber(27)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluemaximum")
                  .setNumber(28)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName(
                      BigQuerySchemaUtil.generatePlaceholderFieldName("123_illegalprotofieldname"))
                  .setNumber(29)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .setOptions(
                      DescriptorProtos.FieldOptions.newBuilder()
                          .setField(
                              AnnotationsProto.columnName.getDescriptor(),
                              "123_illegalprotofieldname"))
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestamppicosvalue")
                  .setNumber(30)
                  .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .setTypeName("TimestampPicos")
                  .build())
          .build();

  private static final com.google.cloud.bigquery.storage.v1.TableSchema BASE_TABLE_PROTO_SCHEMA =
      com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("stringvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("f")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("bytesvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("int64value")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("intvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("float64value")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.DOUBLE)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("floatvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.DOUBLE)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("boolvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BOOL)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("booleanvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BOOL)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timevalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("datetimevalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("datevalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("numericvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("bignumericvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("numericvalue2")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("bignumericvalue2")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("arrayvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampisovalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampisovalueoffsethh")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluelong")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluespace")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluespaceutc")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluezoneregion")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluespacemilli")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluespacetrailingzero")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("datetimevaluespace")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestampvaluemaximum")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("123_illegalprotofieldname")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                  .build())
          .addFields(
              com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                  .setName("timestamppicosvalue")
                  .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.TIMESTAMP)
                  .setTimestampPrecision(Int64Value.newBuilder().setValue(12L))
                  .build())
          .build();

  private static final DescriptorProto BASE_TABLE_SCHEMA_NO_F_PROTO =
      DescriptorProto.newBuilder()
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("stringvalue")
                  .setNumber(1)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bytesvalue")
                  .setNumber(2)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("int64value")
                  .setNumber(3)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("intvalue")
                  .setNumber(4)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("float64value")
                  .setNumber(5)
                  .setType(FieldDescriptorProto.Type.TYPE_DOUBLE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("floatvalue")
                  .setNumber(6)
                  .setType(FieldDescriptorProto.Type.TYPE_DOUBLE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("boolvalue")
                  .setNumber(7)
                  .setType(FieldDescriptorProto.Type.TYPE_BOOL)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("booleanvalue")
                  .setNumber(8)
                  .setType(FieldDescriptorProto.Type.TYPE_BOOL)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvalue")
                  .setNumber(9)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timevalue")
                  .setNumber(10)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datetimevalue")
                  .setNumber(11)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datevalue")
                  .setNumber(2)
                  .setType(FieldDescriptorProto.Type.TYPE_INT32)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("numericvalue")
                  .setNumber(13)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bignumericvalue")
                  .setNumber(14)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("numericvalue2")
                  .setNumber(15)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("bignumericvalue2")
                  .setNumber(16)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("arrayvalue")
                  .setNumber(17)
                  .setType(FieldDescriptorProto.Type.TYPE_BYTES)
                  .setLabel(Label.LABEL_REPEATED)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampisovalue")
                  .setNumber(18)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampisovalueoffsethh")
                  .setNumber(19)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluelong")
                  .setNumber(20)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespace")
                  .setNumber(21)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespaceutc")
                  .setNumber(22)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluezoneregion")
                  .setNumber(23)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespacemilli")
                  .setNumber(24)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluespacetrailingzero")
                  .setNumber(25)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("datetimevaluespace")
                  .setNumber(26)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestampvaluemaximum")
                  .setNumber(27)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName(
                      BigQuerySchemaUtil.generatePlaceholderFieldName("123_illegalprotofieldname"))
                  .setNumber(28)
                  .setType(FieldDescriptorProto.Type.TYPE_STRING)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .setOptions(
                      DescriptorProtos.FieldOptions.newBuilder()
                          .setField(
                              AnnotationsProto.columnName.getDescriptor(),
                              "123_illegalprotofieldname"))
                  .build())
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("timestamppicosvalue")
                  .setNumber(29)
                  .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                  .setLabel(Label.LABEL_OPTIONAL)
                  .setTypeName("TimestampPicos")
                  .build())
          .build();

  private static final com.google.cloud.bigquery.storage.v1.TableSchema
      BASE_TABLE_NO_F_PROTO_SCHEMA =
          com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("stringvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("bytesvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("int64value")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("intvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("float64value")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.DOUBLE)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("floatvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.DOUBLE)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("boolvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BOOL)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("booleanvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BOOL)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timevalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("datetimevalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("datevalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("numericvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("bignumericvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("numericvalue2")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("bignumericvalue2")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("arrayvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.BYTES)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampisovalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampisovalueoffsethh")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluelong")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluespace")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluespaceutc")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluezoneregion")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluespacemilli")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluespacetrailingzero")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("datetimevaluespace")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestampvaluemaximum")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("123_illegalprotofieldname")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                      .build())
              .addFields(
                  com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                      .setName("timestamppicosvalue")
                      .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.TIMESTAMP)
                      .setTimestampPrecision(Int64Value.newBuilder().setValue(12L))
                      .build())
              .build();
  private static final TableSchema NESTED_TABLE_SCHEMA =
      new TableSchema()
          .setFields(
              ImmutableList.<TableFieldSchema>builder()
                  .add(
                      new TableFieldSchema()
                          .setType("STRUCT")
                          .setName("nestedvalue1")
                          .setMode("NULLABLE")
                          .setFields(BASE_TABLE_SCHEMA.getFields()))
                  .add(
                      new TableFieldSchema()
                          .setType("RECORD")
                          .setName("nestedvalue2")
                          .setMode("NULLABLE")
                          .setFields(BASE_TABLE_SCHEMA.getFields()))
                  .add(
                      new TableFieldSchema()
                          .setType("STRUCT")
                          .setName("nestedvaluenof1")
                          .setMode("NULLABLE")
                          .setFields(BASE_TABLE_SCHEMA_NO_F.getFields()))
                  .add(
                      new TableFieldSchema()
                          .setType("RECORD")
                          .setName("nestedvaluenof2")
                          .setMode("NULLABLE")
                          .setFields(BASE_TABLE_SCHEMA_NO_F.getFields()))
                  .build());

  private static final TableSchema NESTED_TABLE_SCHEMA_NO_F =
      new TableSchema()
          .setFields(
              ImmutableList.<TableFieldSchema>builder()
                  .add(
                      new TableFieldSchema()
                          .setType("STRUCT")
                          .setName("nestedvalue1")
                          .setMode("NULLABLE")
                          .setFields(BASE_TABLE_SCHEMA_NO_F.getFields()))
                  .add(
                      new TableFieldSchema()
                          .setType("RECORD")
                          .setName("nestedvalue2")
                          .setMode("NULLABLE")
                          .setFields(BASE_TABLE_SCHEMA_NO_F.getFields()))
                  .add(
                      new TableFieldSchema()
                          .setType("RECORD")
                          .setName("repeatedvalue")
                          .setMode("REPEATED")
                          .setFields(BASE_TABLE_SCHEMA_NO_F.getFields()))
                  .build());

  @Rule public transient ExpectedException thrown = ExpectedException.none();

  @Test
  public void testDescriptorFromTableSchema() throws Exception {
    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(BASE_TABLE_SCHEMA, true, false);
    Map<String, FieldDescriptorProto.Type> types =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    Map<String, FieldDescriptorProto.Type> expectedTypes =
        BASE_TABLE_SCHEMA_PROTO_DESCRIPTOR.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedTypes, types);

    com.google.cloud.bigquery.storage.v1.TableSchema roundtripSchema =
        TableRowToStorageApiProto.tableSchemaFromDescriptor(
            TableRowToStorageApiProto.wrapDescriptorProto(descriptor));
    Map<String, com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type> roundTripTypes =
        roundtripSchema.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));

    Map<String, com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type> roundTripExpectedTypes =
        BASE_TABLE_PROTO_SCHEMA.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));

    assertEquals(roundTripExpectedTypes, roundTripTypes);
  }

  @Test
  public void testNestedFromTableSchema() throws Exception {
    DescriptorProto descriptor =
        TableRowToStorageApiProto.descriptorSchemaFromTableSchema(NESTED_TABLE_SCHEMA, true, false);
    Map<String, FieldDescriptorProto.Type> expectedBaseTypes =
        BASE_TABLE_SCHEMA_PROTO_DESCRIPTOR.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    Map<String, FieldDescriptorProto.Type> expectedBaseTypesNoF =
        BASE_TABLE_SCHEMA_NO_F_PROTO.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));

    Map<String, FieldDescriptorProto.Type> types =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    Map<String, String> typeNames =
        descriptor.getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getTypeName));
    assertEquals(4, types.size());

    Map<String, DescriptorProto> nestedTypes =
        descriptor.getNestedTypeList().stream()
            .collect(Collectors.toMap(DescriptorProto::getName, Functions.identity()));
    assertEquals(4, nestedTypes.size());
    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedvalue1"));
    String nestedTypeName1 = typeNames.get("nestedvalue1");
    Map<String, FieldDescriptorProto.Type> nestedTypes1 =
        nestedTypes.get(nestedTypeName1).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypes, nestedTypes1);

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedvalue2"));
    String nestedTypeName2 = typeNames.get("nestedvalue2");
    Map<String, FieldDescriptorProto.Type> nestedTypes2 =
        nestedTypes.get(nestedTypeName2).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypes, nestedTypes2);

    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedvaluenof1"));
    String nestedTypeNameNoF1 = typeNames.get("nestedvaluenof1");
    Map<String, FieldDescriptorProto.Type> nestedTypesNoF1 =
        nestedTypes.get(nestedTypeNameNoF1).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypesNoF, nestedTypesNoF1);
    assertEquals(FieldDescriptorProto.Type.TYPE_MESSAGE, types.get("nestedvaluenof2"));
    String nestedTypeNameNoF2 = typeNames.get("nestedvaluenof2");
    Map<String, FieldDescriptorProto.Type> nestedTypesNoF2 =
        nestedTypes.get(nestedTypeNameNoF2).getFieldList().stream()
            .collect(
                Collectors.toMap(FieldDescriptorProto::getName, FieldDescriptorProto::getType));
    assertEquals(expectedBaseTypesNoF, nestedTypesNoF2);

    Map<String, com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type>
        roundTripExpectedBaseTypes =
            BASE_TABLE_PROTO_SCHEMA.getFieldsList().stream()
                .collect(
                    Collectors.toMap(
                        com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                        com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));
    Map<String, com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type>
        roundTripExpectedBaseTypesNoF =
            BASE_TABLE_NO_F_PROTO_SCHEMA.getFieldsList().stream()
                .collect(
                    Collectors.toMap(
                        com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                        com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));

    com.google.cloud.bigquery.storage.v1.TableSchema roundtripSchema =
        TableRowToStorageApiProto.tableSchemaFromDescriptor(
            TableRowToStorageApiProto.wrapDescriptorProto(descriptor));

    Map<String, com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type> roundTripTypes =
        roundtripSchema.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));
    assertEquals(4, roundTripTypes.size());

    assertEquals(
        com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT,
        roundTripTypes.get("nestedvalue1"));
    com.google.cloud.bigquery.storage.v1.TableFieldSchema nestedType =
        roundtripSchema.getFieldsList().stream()
            .filter(f -> f.getName().equals("nestedvalue1"))
            .findFirst()
            .get();
    Map<String, com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type> nestedRoundTripTypes =
        nestedType.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));
    assertEquals(roundTripExpectedBaseTypes, nestedRoundTripTypes);

    assertEquals(
        com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT,
        roundTripTypes.get("nestedvalue2"));
    nestedType =
        roundtripSchema.getFieldsList().stream()
            .filter(f -> f.getName().equals("nestedvalue2"))
            .findFirst()
            .get();
    nestedRoundTripTypes =
        nestedType.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));
    assertEquals(roundTripExpectedBaseTypes, nestedRoundTripTypes);

    assertEquals(
        com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT,
        roundTripTypes.get("nestedvaluenof1"));
    nestedType =
        roundtripSchema.getFieldsList().stream()
            .filter(f -> f.getName().equals("nestedvaluenof1"))
            .findFirst()
            .get();
    nestedRoundTripTypes =
        nestedType.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));
    assertEquals(roundTripExpectedBaseTypesNoF, nestedRoundTripTypes);

    assertEquals(
        com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT,
        roundTripTypes.get("nestedvaluenof2"));
    nestedType =
        roundtripSchema.getFieldsList().stream()
            .filter(f -> f.getName().equals("nestedvaluenof2"))
            .findFirst()
            .get();
    nestedRoundTripTypes =
        nestedType.getFieldsList().stream()
            .collect(
                Collectors.toMap(
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getName,
                    com.google.cloud.bigquery.storage.v1.TableFieldSchema::getType));
    assertEquals(roundTripExpectedBaseTypesNoF, nestedRoundTripTypes);
  }

  private static final DescriptorProto TIMESTAMP_PICOS_PROTO =
      DescriptorProto.newBuilder()
          .setName("TimestampPicos")
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("seconds")
                  .setNumber(1)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL))
          .addField(
              FieldDescriptorProto.newBuilder()
                  .setName("picoseconds")
                  .setNumber(2)
                  .setType(FieldDescriptorProto.Type.TYPE_INT64)
                  .setLabel(Label.LABEL_OPTIONAL))
          .build();

  private static final Descriptor TIMESTAMP_PICOS_DESCRIPTOR;

  static {
    try {
      TIMESTAMP_PICOS_DESCRIPTOR =
          TableRowToStorageApiProto.wrapDescriptorProto(TIMESTAMP_PICOS_PROTO);
    } catch (DescriptorValidationException e) {
      throw new RuntimeException(e);
    }
  }

  private static final List<Object> REPEATED_BYTES =
      ImmutableList.of(
          BaseEncoding.base64().encode("hello".getBytes(StandardCharsets.UTF_8)),
          "goodbye".getBytes(StandardCharsets.UTF_8),
          ByteString.copyFrom("solong".getBytes(StandardCharsets.UTF_8)));

  private static final List<Object> EXPECTED_PROTO_REPEATED_BYTES =
      ImmutableList.of(
          ByteString.copyFrom("hello".getBytes(StandardCharsets.UTF_8)),
          ByteString.copyFrom("goodbye".getBytes(StandardCharsets.UTF_8)),
          ByteString.copyFrom("solong".getBytes(StandardCharsets.UTF_8)));

  private static final TableRow BASE_TABLE_ROW =
      new TableRow()
          .setF(
              Lists.newArrayList(
                  new TableCell().setV("string"),
                  new TableCell().setV("fff"),
                  new TableCell()
                      .setV(
                          BaseEncoding.base64().encode("string".getBytes(StandardCharsets.UTF_8))),
                  new TableCell().setV("42"),
                  new TableCell().setV("43"),
                  new TableCell().setV("2.8168"),
                  new TableCell().setV("2"),
                  new TableCell().setV("true"),
                  new TableCell().setV("true"),
                  new TableCell().setV("1970-01-01T00:00:00.000043Z"),
                  new TableCell().setV("00:52:07.123456"),
                  new TableCell().setV("2019-08-16T00:52:07.123456"),
                  new TableCell().setV("2019-08-16"),
                  new TableCell().setV("23.4"),
                  new TableCell().setV("2312345.4"),
                  new TableCell().setV(23),
                  new TableCell().setV(123456789012345678L),
                  new TableCell().setV(REPEATED_BYTES),
                  new TableCell().setV("1970-01-01T00:00:00.000+01:00"),
                  new TableCell().setV("1970-01-01T00:00:00.000+01"),
                  new TableCell().setV("1234567"),
                  new TableCell().setV("1970-01-01 00:00:00.000343"),
                  new TableCell().setV("1970-01-01 00:00:00.000343 UTC"),
                  new TableCell().setV("1970-01-01 00:00:00.123456 America/New_York"),
                  new TableCell().setV("1970-01-01 00:00:00.123"),
                  new TableCell().setV("1970-01-01 00:00:00.1230"),
                  new TableCell().setV("2019-08-16 00:52:07.123456"),
                  new TableCell().setV("9999-12-31 23:59:59.999999Z"),
                  new TableCell().setV("madeit"),
                  new TableCell().setV("2024-01-15T10:30:45.123456789012Z")));

  private static final TableRow BASE_TABLE_ROW_NO_F =
      new TableRow()
          .set("stringvalue", "string")
          .set(
              "bytesvalue", BaseEncoding.base64().encode("string".getBytes(StandardCharsets.UTF_8)))
          .set("int64value", "42")
          .set("intvalue", "43")
          .set("float64value", "2.8168")
          .set("floatvalue", "2")
          .set("boolvalue", "true")
          .set("booleanvalue", "true")
          // UTC time
          .set("timestampvalue", "1970-01-01T00:00:00.000043Z")
          .set("timevalue", "00:52:07.123456")
          .set("datetimevalue", "2019-08-16T00:52:07.123456")
          .set("datevalue", "2019-08-16")
          .set("numericvalue", "23.4")
          .set("bignumericvalue", "2312345.4")
          .set("numericvalue2", 23)
          .set("bignumericvalue2", 123456789012345678L)
          .set("arrayValue", REPEATED_BYTES)
          .set("timestampisovalue", "1970-01-01T00:00:00.000+01:00")
          .set("timestampisovalueOffsethh", "1970-01-01T00:00:00.000+01")
          .set("timestampvaluelong", "1234567")
          // UTC time for backwards compatibility
          .set("timestampvaluespace", "1970-01-01 00:00:00.000343")
          .set("timestampvaluespaceutc", "1970-01-01 00:00:00.000343 UTC")
          .set("timestampvaluezoneregion", "1970-01-01 00:00:00.123456 America/New_York")
          .set("timestampvaluespacemilli", "1970-01-01 00:00:00.123")
          .set("timestampvaluespacetrailingzero", "1970-01-01 00:00:00.1230")
          .set("datetimevaluespace", "2019-08-16 00:52:07.123456")
          .set("timestampvaluemaximum", "9999-12-31 23:59:59.999999Z")
          .set("123_illegalprotofieldname", "madeit")
          .set("timestamppicosvalue", "2024-01-15T10:30:45.123456789012Z");

  private static final Map<String, Object> BASE_ROW_EXPECTED_PROTO_VALUES =
      ImmutableMap.<String, Object>builder()
          .put("stringvalue", "string")
          .put("f", "fff")
          .put("bytesvalue", ByteString.copyFrom("string".getBytes(StandardCharsets.UTF_8)))
          .put("int64value", (long) 42)
          .put("intvalue", (long) 43)
          .put("float64value", (double) 2.8168)
          .put("floatvalue", (double) 2)
          .put("boolvalue", true)
          .put("booleanvalue", true)
          .put("timestampvalue", 43L)
          .put("timevalue", 3497124416L)
          .put("datetimevalue", 142111881387172416L)
          .put("datevalue", (int) LocalDate.of(2019, 8, 16).toEpochDay())
          .put(
              "numericvalue",
              BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal("23.4")))
          .put(
              "bignumericvalue",
              BigDecimalByteStringEncoder.encodeToBigNumericByteString(new BigDecimal("2312345.4")))
          .put(
              "numericvalue2",
              BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal("23")))
          .put(
              "bignumericvalue2",
              BigDecimalByteStringEncoder.encodeToBigNumericByteString(
                  new BigDecimal("123456789012345678")))
          .put("arrayvalue", EXPECTED_PROTO_REPEATED_BYTES)
          .put("timestampisovalue", -3600000000L)
          .put("timestampisovalueoffsethh", -3600000000L)
          .put("timestampvaluelong", 1234567000L)
          .put("timestampvaluespace", 343L)
          .put("timestampvaluespaceutc", 343L)
          .put("timestampvaluezoneregion", 18000123456L)
          .put("timestampvaluespacemilli", 123000L)
          .put("timestampvaluespacetrailingzero", 123000L)
          .put("datetimevaluespace", 142111881387172416L)
          .put("timestampvaluemaximum", 253402300799999999L)
          .put(
              BigQuerySchemaUtil.generatePlaceholderFieldName("123_illegalprotofieldname"),
              "madeit")
          .put(
              "timestamppicosvalue",
              DynamicMessage.newBuilder(TIMESTAMP_PICOS_DESCRIPTOR)
                  .setField(
                      TIMESTAMP_PICOS_DESCRIPTOR.findFieldByName("seconds"),
                      Instant.parse("2024-01-15T10:30:45Z").getEpochSecond())
                  .setField(
                      TIMESTAMP_PICOS_DESCRIPTOR.findFieldByName("picoseconds"), 123456789012L)
                  .build())
          .build();

  private static final Map<String, String> BASE_ROW_EXPECTED_NAME_OVERRIDES =
      ImmutableMap.of(
          BigQuerySchemaUtil.generatePlaceholderFieldName("123_illegalprotofieldname"),
          "123_illegalprotofieldname");

  private static final Map<String, Object> BASE_ROW_NO_F_EXPECTED_PROTO_VALUES =
      ImmutableMap.<String, Object>builder()
          .put("stringvalue", "string")
          .put("bytesvalue", ByteString.copyFrom("string".getBytes(StandardCharsets.UTF_8)))
          .put("int64value", (long) 42)
          .put("intvalue", (long) 43)
          .put("float64value", (double) 2.8168)
          .put("floatvalue", (double) 2)
          .put("boolvalue", true)
          .put("booleanvalue", true)
          .put("timestampvalue", 43L)
          .put("timevalue", 3497124416L)
          .put("datetimevalue", 142111881387172416L)
          .put("datevalue", (int) LocalDate.parse("2019-08-16").toEpochDay())
          .put(
              "numericvalue",
              BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal("23.4")))
          .put(
              "bignumericvalue",
              BigDecimalByteStringEncoder.encodeToBigNumericByteString(new BigDecimal("2312345.4")))
          .put(
              "numericvalue2",
              BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal("23")))
          .put(
              "bignumericvalue2",
              BigDecimalByteStringEncoder.encodeToBigNumericByteString(
                  new BigDecimal("123456789012345678")))
          .put("arrayvalue", EXPECTED_PROTO_REPEATED_BYTES)
          .put("timestampisovalue", -3600000000L)
          .put("timestampisovalueoffsethh", -3600000000L)
          .put("timestampvaluelong", 1234567000L)
          .put("timestampvaluespace", 343L)
          .put("timestampvaluespaceutc", 343L)
          .put("timestampvaluezoneregion", 18000123456L)
          .put("timestampvaluespacemilli", 123000L)
          .put("timestampvaluespacetrailingzero", 123000L)
          .put("datetimevaluespace", 142111881387172416L)
          .put("timestampvaluemaximum", 253402300799999999L)
          .put(
              BigQuerySchemaUtil.generatePlaceholderFieldName("123_illegalprotofieldname"),
              "madeit")
          .put(
              "timestamppicosvalue",
              DynamicMessage.newBuilder(TIMESTAMP_PICOS_DESCRIPTOR)
                  .setField(
                      TIMESTAMP_PICOS_DESCRIPTOR.findFieldByName("seconds"),
                      Instant.parse("2024-01-15T10:30:45Z").getEpochSecond())
                  .setField(
                      TIMESTAMP_PICOS_DESCRIPTOR.findFieldByName("picoseconds"), 123456789012L)
                  .build())
          .build();

  private static final Map<String, String> BASE_ROW_NO_F_EXPECTED_NAME_OVERRIDES =
      ImmutableMap.of(
          BigQuerySchemaUtil.generatePlaceholderFieldName("123_illegalprotofieldname"),
          "123_illegalprotofieldname");

  private TableRow normalizeTableRow(
      TableRow row, SchemaInformation schemaInformation, boolean outputUsingF) throws Exception {
    @Nullable Object fValue = row.get("f");
    if (fValue instanceof List) {
      return normalizeTableRowF((List<TableCell>) fValue, schemaInformation, outputUsingF);
    } else {
      return normalizeTableRowNoF(row, schemaInformation, outputUsingF);
    }
  }

  private TableRow normalizeTableRowNoF(
      TableRow row, SchemaInformation schemaInformation, boolean outputUsingF) throws Exception {
    TableRow normalizedRow = new TableRow();
    if (outputUsingF) {
      normalizedRow.setF(Lists.newArrayList());
    }
    for (final Map.Entry<String, Object> entry : row.entrySet()) {
      String key = entry.getKey().toLowerCase();
      SchemaInformation fieldSchemaInformation =
          schemaInformation.getSchemaForField(entry.getKey());
      Object normalizedValue =
          normalizeFieldValue(entry.getValue(), fieldSchemaInformation, outputUsingF);
      if (outputUsingF) {
        normalizedRow.getF().add(new TableCell().setV(normalizedValue));
      } else {
        normalizedRow.set(key, normalizedValue);
      }
    }
    return normalizedRow;
  }

  private TableRow normalizeTableRowF(
      List<TableCell> cells, SchemaInformation schemaInformation, boolean outputUsingF)
      throws Exception {
    TableRow normalizedRow = new TableRow();
    if (outputUsingF) {
      normalizedRow.setF(Lists.newArrayList());
    }
    for (int i = 0; i < cells.size(); i++) {
      SchemaInformation fieldSchemaInformation = schemaInformation.getSchemaForField(i);
      Object normalizedValue =
          normalizeFieldValue(cells.get(i).getV(), fieldSchemaInformation, outputUsingF);
      if (outputUsingF) {
        normalizedRow.getF().add(new TableCell().setV(normalizedValue));
      } else {
        normalizedRow.set(fieldSchemaInformation.getName(), normalizedValue);
      }
    }
    return normalizedRow;
  }

  private @Nullable Object normalizeFieldValue(
      @Nullable Object value, SchemaInformation schemaInformation, boolean outputUsingF)
      throws Exception {
    if (value == null) {
      return schemaInformation.isRepeated() ? Collections.emptyList() : null;
    }
    if (schemaInformation.isRepeated()) {
      List<Object> list = (List<Object>) value;
      List<Object> normalizedList = Lists.newArrayListWithCapacity(list.size());
      for (@Nullable Object item : list) {
        if (item != null) {
          normalizedList.add(normalizeSingularField(schemaInformation, item, outputUsingF));
        }
      }
      return normalizedList;
    }

    return normalizeSingularField(schemaInformation, value, outputUsingF);
  }

  private @Nullable Object normalizeSingularField(
      SchemaInformation schemaInformation, Object value, boolean outputUsingF) throws Exception {
    Object convertedValue;
    if (schemaInformation.getType()
        == com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT) {
      return normalizeTableRow((TableRow) value, schemaInformation, outputUsingF);
    } else {
      if (schemaInformation.getType()
          == com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.TIMESTAMP) {
        // Handle picosecond timestamp (12-digit precision)
        if (schemaInformation.getTimestampPrecision() == 12) {
          // Already a string, return as-is.
          if (value instanceof String) {
            return value;
          }
        }
      }
      convertedValue = TYPE_MAP_PROTO_CONVERTERS.get(schemaInformation.getType()).apply("", value);
      switch (schemaInformation.getType()) {
        case BOOL:
        case JSON:
        case GEOGRAPHY:
        case STRING:
        case INT64:
          return convertedValue.toString();
        case DOUBLE:
          return TableRowToStorageApiProto.DECIMAL_FORMAT.format((double) convertedValue);
        case BYTES:
          ByteString byteString =
              (ByteString)
                  TYPE_MAP_PROTO_CONVERTERS.get(schemaInformation.getType()).apply("", value);
          return BaseEncoding.base64().encode(byteString.toByteArray());
        case TIMESTAMP:
          long timestampLongValue = (long) convertedValue;
          long epochSeconds = timestampLongValue / 1_000_000L;
          long nanoAdjustment = (timestampLongValue % 1_000_000L) * 1_000L;
          Instant instant = Instant.ofEpochSecond(epochSeconds, nanoAdjustment);
          return LocalDateTime.ofInstant(instant, ZoneOffset.UTC).format(TIMESTAMP_FORMATTER);
        case DATE:
          int daysInt = (int) convertedValue;
          return LocalDate.ofEpochDay(daysInt).toString();
        case NUMERIC:
          ByteString numericByteString = (ByteString) convertedValue;
          return BigDecimalByteStringEncoder.decodeNumericByteString(numericByteString)
              .stripTrailingZeros()
              .toString();
        case BIGNUMERIC:
          ByteString bigNumericByteString = (ByteString) convertedValue;
          return BigDecimalByteStringEncoder.decodeBigNumericByteString(bigNumericByteString)
              .stripTrailingZeros()
              .toString();
        case DATETIME:
          long packedDateTime = (long) convertedValue;
          return CivilTimeEncoder.decodePacked64DatetimeMicrosAsJavaTime(packedDateTime)
              .format(BigQueryUtils.BIGQUERY_DATETIME_FORMATTER);
        case TIME:
          long packedTime = (long) convertedValue;
          return CivilTimeEncoder.decodePacked64TimeMicrosAsJavaTime(packedTime).toString();
        default:
          return value.toString();
      }
    }
  }

  private static long toEpochMicros(Instant timestamp) {
    // i.e 1970-01-01T00:01:01.000040Z: 61 * 1000_000L + 40000/1000 = 61000040
    return timestamp.getEpochSecond() * 1000_000L + timestamp.getNano() / 1000;
  }

  private void assertBaseRecord(DynamicMessage msg, boolean withF) {
    Map<String, Object> recordFields =
        msg.getAllFields().entrySet().stream()
            .collect(
                Collectors.toMap(entry -> entry.getKey().getName(), entry -> entry.getValue()));

    Map<String, String> overriddenNames =
        msg.getAllFields().entrySet().stream()
            .filter(entry -> entry.getKey().getOptions().hasExtension(AnnotationsProto.columnName))
            .collect(
                Collectors.toMap(
                    entry -> entry.getKey().getName(),
                    entry ->
                        entry.getKey().getOptions().getExtension(AnnotationsProto.columnName)));

    // Get expected values
    Map<String, Object> expectedValues =
        withF ? BASE_ROW_EXPECTED_PROTO_VALUES : BASE_ROW_NO_F_EXPECTED_PROTO_VALUES;

    // Handle timestamppicosvalue separately since DynamicMessage doesn't have proper equals()
    Object actualPicos = recordFields.get("timestamppicosvalue");
    Object expectedPicos = expectedValues.get("timestamppicosvalue");

    if (actualPicos != null && expectedPicos != null) {
      // Compare DynamicMessages by their field values
      DynamicMessage actualPicosMsg = (DynamicMessage) actualPicos;
      DynamicMessage expectedPicosMsg = (DynamicMessage) expectedPicos;

      Descriptor actualDescriptor = actualPicosMsg.getDescriptorForType();

      assertEquals(
          "TimestampPicos seconds mismatch",
          expectedPicosMsg.getField(
              expectedPicosMsg.getDescriptorForType().findFieldByName("seconds")),
          actualPicosMsg.getField(actualDescriptor.findFieldByName("seconds")));
      assertEquals(
          "TimestampPicos picoseconds mismatch",
          expectedPicosMsg.getField(
              expectedPicosMsg.getDescriptorForType().findFieldByName("picoseconds")),
          actualPicosMsg.getField(actualDescriptor.findFieldByName("picoseconds")));
    }

    // Remove timestamppicosvalue from both maps for remaining comparison
    Map<String, Object> recordFieldsWithoutPicos = new HashMap<>(recordFields);
    Map<String, Object> expectedValuesWithoutPicos = new HashMap<>(expectedValues);
    recordFieldsWithoutPicos.remove("timestamppicosvalue");
    expectedValuesWithoutPicos.remove("timestamppicosvalue");

    // Compare remaining fields
    assertEquals(expectedValuesWithoutPicos, recordFieldsWithoutPicos);

    assertEquals(
        withF ? BASE_ROW_EXPECTED_NAME_OVERRIDES : BASE_ROW_NO_F_EXPECTED_NAME_OVERRIDES,
        overriddenNames);
  }

  @Test
  public void testMessageFromTableRow() throws Exception {
    TableRow tableRow =
        new TableRow()
            .set("nestedValue1", BASE_TABLE_ROW)
            .set("nestedValue2", BASE_TABLE_ROW)
            .set("nestedValueNoF1", BASE_TABLE_ROW_NO_F)
            .set("nestedValueNoF2", BASE_TABLE_ROW_NO_F);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(NESTED_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(NESTED_TABLE_SCHEMA);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertEquals(4, msg.getAllFields().size());

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvalue1")), true);
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvalue2")), true);
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvaluenof1")), false);
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvaluenof2")), false);
  }

  @Test
  public void testTableRowFromMessageNoF() throws Exception {
    TableRow tableRow =
        new TableRow()
            .set("nestedvalue1", BASE_TABLE_ROW_NO_F)
            .set("nestedvalue2", BASE_TABLE_ROW_NO_F)
            .set("repeatedvalue", ImmutableList.of(BASE_TABLE_ROW_NO_F, BASE_TABLE_ROW_NO_F));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            NESTED_TABLE_SCHEMA_NO_F, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(NESTED_TABLE_SCHEMA_NO_F);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    TableRow recovered =
        TableRowToStorageApiProto.tableRowFromMessage(
            schemaInformation, msg, true, Predicates.alwaysTrue());
    TableRow expected = normalizeTableRow(tableRow, schemaInformation, false);
    assertEquals(expected, recovered);
  }

  @Test
  public void testTableRowFromMessageWithF() throws Exception {
    final TableSchema nestedSchema =
        new TableSchema()
            .setFields(
                ImmutableList.<TableFieldSchema>builder()
                    .add(
                        new TableFieldSchema()
                            .setType("STRUCT")
                            .setName("nestedvalue1")
                            .setMode("NULLABLE")
                            .setFields(BASE_TABLE_SCHEMA.getFields()))
                    .add(
                        new TableFieldSchema()
                            .setType("RECORD")
                            .setName("nestedvalue2")
                            .setMode("NULLABLE")
                            .setFields(BASE_TABLE_SCHEMA.getFields()))
                    .add(
                        new TableFieldSchema()
                            .setType("RECORD")
                            .setName("repeatedvalue")
                            .setMode("REPEATED")
                            .setFields(BASE_TABLE_SCHEMA.getFields()))
                    .build());

    TableRow tableRow = new TableRow();
    tableRow.setF(
        Lists.newArrayList(
            new TableCell().setV(BASE_TABLE_ROW),
            new TableCell().setV(BASE_TABLE_ROW),
            new TableCell().setV(ImmutableList.of(BASE_TABLE_ROW, BASE_TABLE_ROW))));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(nestedSchema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(nestedSchema);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRow recovered =
        TableRowToStorageApiProto.tableRowFromMessage(
            schemaInformation, msg, true, Predicates.alwaysTrue());
    TableRow expected = normalizeTableRow(tableRow, schemaInformation, true);
    assertEquals(expected, recovered);
  }

  @Test
  public void testTableRowFromMessageWithNestedArrayF() throws Exception {
    final TableSchema nestedSchema =
        new TableSchema()
            .setFields(
                ImmutableList.<TableFieldSchema>builder()
                    .add(
                        new TableFieldSchema()
                            .setType("RECORD")
                            .setName("repeatedvalue")
                            .setMode("REPEATED")
                            .setFields(BASE_TABLE_SCHEMA.getFields()))
                    .build());

    TableRow tableRow = new TableRow();
    tableRow.setF(
        Lists.newArrayList(new TableCell().setV(ImmutableList.of(BASE_TABLE_ROW, BASE_TABLE_ROW))));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(nestedSchema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(nestedSchema);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRow recovered =
        TableRowToStorageApiProto.tableRowFromMessage(
            schemaInformation, msg, true, Predicates.alwaysTrue());
    TableRow expected = normalizeTableRow(tableRow, schemaInformation, true);
    assertEquals(expected, recovered);
  }

  @Test
  public void testMessageWithFFromTableRow() throws Exception {
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(BASE_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(BASE_TABLE_SCHEMA);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            BASE_TABLE_ROW,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertBaseRecord(msg, true);
  }

  private static final TableSchema REPEATED_MESSAGE_SCHEMA =
      new TableSchema()
          .setFields(
              ImmutableList.of(
                  new TableFieldSchema()
                      .setType("STRUCT")
                      .setName("repeated1")
                      .setFields(BASE_TABLE_SCHEMA.getFields())
                      .setMode("REPEATED"),
                  new TableFieldSchema()
                      .setType("RECORD")
                      .setName("repeated2")
                      .setFields(BASE_TABLE_SCHEMA.getFields())
                      .setMode("REPEATED"),
                  new TableFieldSchema()
                      .setType("STRUCT")
                      .setName("repeatednof1")
                      .setFields(BASE_TABLE_SCHEMA_NO_F.getFields())
                      .setMode("REPEATED"),
                  new TableFieldSchema()
                      .setType("RECORD")
                      .setName("repeatednof2")
                      .setFields(BASE_TABLE_SCHEMA_NO_F.getFields())
                      .setMode("REPEATED")));

  @Test
  public void testRepeatedDescriptorFromTableSchema() throws Exception {
    TableRow repeatedRow =
        new TableRow()
            .set("repeated1", ImmutableList.of(BASE_TABLE_ROW, BASE_TABLE_ROW))
            .set("repeated2", ImmutableList.of(BASE_TABLE_ROW, BASE_TABLE_ROW))
            .set("repeatednof1", ImmutableList.of(BASE_TABLE_ROW_NO_F, BASE_TABLE_ROW_NO_F))
            .set("repeatednof2", ImmutableList.of(BASE_TABLE_ROW_NO_F, BASE_TABLE_ROW_NO_F));
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            REPEATED_MESSAGE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(REPEATED_MESSAGE_SCHEMA);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            repeatedRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(4, msg.getAllFields().size());

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));
    List<DynamicMessage> repeated1 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeated1"));
    assertEquals(2, repeated1.size());
    assertBaseRecord(repeated1.get(0), true);
    assertBaseRecord(repeated1.get(1), true);

    List<DynamicMessage> repeated2 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeated2"));
    assertEquals(2, repeated2.size());
    assertBaseRecord(repeated2.get(0), true);
    assertBaseRecord(repeated2.get(1), true);

    List<DynamicMessage> repeatednof1 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeatednof1"));
    assertEquals(2, repeatednof1.size());
    assertBaseRecord(repeatednof1.get(0), false);
    assertBaseRecord(repeatednof1.get(1), false);

    List<DynamicMessage> repeatednof2 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeatednof2"));
    assertEquals(2, repeatednof2.size());
    assertBaseRecord(repeatednof2.get(0), false);
    assertBaseRecord(repeatednof2.get(1), false);
  }

  @Test
  public void testNullRepeatedDescriptorFromTableSchema() throws Exception {
    TableRow repeatedRow =
        new TableRow()
            .set("repeated1", null)
            .set("repeated2", null)
            .set("repeatednof1", null)
            .set("repeatednof2", null);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(
            REPEATED_MESSAGE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(REPEATED_MESSAGE_SCHEMA);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            repeatedRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));
    List<DynamicMessage> repeated1 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeated1"));
    assertTrue(repeated1.isEmpty());
    List<DynamicMessage> repeated2 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeated2"));
    assertTrue(repeated2.isEmpty());
    List<DynamicMessage> repeatednof1 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeatednof1"));
    assertTrue(repeatednof1.isEmpty());
    List<DynamicMessage> repeatednof2 =
        (List<DynamicMessage>) msg.getField(fieldDescriptors.get("repeatednof2"));
    assertTrue(repeatednof2.isEmpty());
  }

  @Test
  public void testAllowMissingRequiredFieldsMatchesStrictBuildForInitializedMessage()
      throws Exception {
    TableSchema tableSchema = requiredStringTableSchema();
    SchemaInformation schemaInformation = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor optionalDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, false, false);
    TableRow tableRow =
        new TableRow().set("requiredvalue", "present").set("unknownvalue", "preserved");
    TableRow strictUnknownFields = new TableRow();
    TableRow allowMissingUnknownFields = new TableRow();

    DynamicMessage strictMessage =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            optionalDescriptor,
            tableRow,
            true,
            false,
            strictUnknownFields,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    DynamicMessage allowMissingMessage =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            optionalDescriptor,
            tableRow,
            true,
            true,
            allowMissingUnknownFields,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertArrayEquals(strictMessage.toByteArray(), allowMissingMessage.toByteArray());
    assertEquals(strictUnknownFields, allowMissingUnknownFields);
    assertEquals(new TableRow().set("unknownvalue", "preserved"), strictUnknownFields);
    assertTrue(strictMessage.isInitialized());
    assertTrue(allowMissingMessage.isInitialized());
  }

  @Test
  public void testStrictDescriptorRejectsMissingRequiredFieldWhenNotAllowed() throws Exception {
    TableSchema tableSchema = requiredStringTableSchema();
    SchemaInformation schemaInformation = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor strictDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);

    try {
      TableRowToStorageApiProto.messageFromTableRow(
          schemaInformation,
          strictDescriptor,
          new TableRow().setF(Collections.emptyList()),
          false,
          false,
          null,
          null,
          -1,
          TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      fail("Expected strict descriptor validation to reject the missing field");
    } catch (TableRowToStorageApiProto.SchemaDoesntMatchException e) {
      assertEquals(
          "Could convert schema for . Exception: "
              + "com.google.protobuf.UninitializedMessageException: Message missing required "
              + "fields: requiredvalue",
          e.getMessage());
    }
  }

  @Test
  public void testNestedStrictDescriptorPreservesExactFailureChain() throws Exception {
    TableSchema tableSchema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("STRUCT")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema()
                                    .setName("requiredvalue")
                                    .setType("STRING")
                                    .setMode("REQUIRED")))));
    SchemaInformation schemaInformation = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor strictDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);

    try {
      TableRowToStorageApiProto.messageFromTableRow(
          schemaInformation,
          strictDescriptor,
          new TableRow().set("nested", new TableRow()),
          false,
          false,
          null,
          null,
          -1,
          TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      fail("Expected nested strict descriptor validation to reject the missing field");
    } catch (TableRowToStorageApiProto.SchemaDoesntMatchException e) {
      assertEquals(
          "Problem converting field nested expected type: STRUCT. Exception: "
              + "org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto$"
              + "SchemaMissingRequiredFieldException: Missing required fields: "
              + "[nested.requiredvalue]",
          e.getMessage());
      Throwable cause = e;
      while (cause != null
          && !(cause instanceof TableRowToStorageApiProto.SchemaMissingRequiredFieldException)) {
        cause = cause.getCause();
      }
      assertNotNull(cause);
      assertEquals(
          Collections.singleton("nested.requiredvalue"),
          ((TableRowToStorageApiProto.SchemaMissingRequiredFieldException) cause)
              .getMissingFields());
    }
  }

  @Test
  public void testAllowMissingRequiredFieldsReturnsPartialMessageFromMap() throws Exception {
    TableSchema tableSchema = requiredStringTableSchema();
    SchemaInformation schemaInformation = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor strictDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);

    DynamicMessage message =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            strictDescriptor,
            new TableRow(),
            false,
            true,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertFalse(message.isInitialized());
    assertTrue(message.findInitializationErrors().contains("requiredvalue"));
  }

  @Test
  public void testAllowMissingRequiredFieldsReturnsPartialMessageFromPositionalRow()
      throws Exception {
    TableSchema tableSchema = requiredStringTableSchema();
    SchemaInformation schemaInformation = SchemaInformation.fromTableSchema(tableSchema);
    Descriptor strictDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);

    DynamicMessage message =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            strictDescriptor,
            new TableRow().setF(Collections.emptyList()),
            false,
            true,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertFalse(message.isInitialized());
    assertTrue(message.findInitializationErrors().contains("requiredvalue"));
  }

  private static TableSchema requiredStringTableSchema() {
    return new TableSchema()
        .setFields(
            ImmutableList.of(
                new TableFieldSchema()
                    .setName("requiredvalue")
                    .setType("STRING")
                    .setMode("REQUIRED")));
  }

  @Test
  public void testIntegerTypeConversion() throws DescriptorValidationException {
    String intFieldName = "int_field";
    TableSchema tableSchema =
        new TableSchema()
            .setFields(
                ImmutableList.<TableFieldSchema>builder()
                    .add(
                        new TableFieldSchema()
                            .setType("INTEGER")
                            .setName(intFieldName)
                            .setMode("REQUIRED"))
                    .build());
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(tableSchema);
    SchemaInformation fieldSchema = schemaInformation.getSchemaForField(intFieldName);
    Descriptor schemaDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(tableSchema, true, false);
    FieldDescriptor fieldDescriptor = schemaDescriptor.findFieldByName(intFieldName);

    Object[][] validIntValues =
        new Object[][] {
          // Source and expected converted values.
          {"123", 123L},
          {123L, 123L},
          {123, 123L},
          {new BigDecimal("123"), 123L},
          {new BigInteger("123"), 123L}
        };
    for (Object[] validValue : validIntValues) {
      Object sourceValue = validValue[0];
      Long expectedConvertedValue = (Long) validValue[1];
      try {
        Object converted =
            TableRowToStorageApiProto.singularFieldToProtoValue(
                fieldSchema, fieldDescriptor, sourceValue, false, false, () -> null, null);
        assertEquals(expectedConvertedValue, converted);
      } catch (SchemaConversionException e) {
        fail(
            "Failed to convert value "
                + sourceValue
                + " of type "
                + validValue.getClass()
                + " to INTEGER: "
                + e);
      }
    }

    Object[][] invalidIntValues =
        new Object[][] {
          // Value and expected error message
          {
            "12.123",
            "Column: "
                + intFieldName
                + " (INT64). Value: 12.123 (java.lang.String). Reason: java.lang.NumberFormatException: For input string: \"12.123\""
          },
          {
            Long.toString(Long.MAX_VALUE) + '0',
            "Column: "
                + intFieldName
                + " (INT64). Value: 92233720368547758070 (java.lang.String). Reason: java.lang.NumberFormatException: For input string: \"92233720368547758070\""
          },
          {
            new BigDecimal("12.123"),
            "Column: "
                + intFieldName
                + " (INT64). Value: 12.123 (java.math.BigDecimal). Reason: java.lang.ArithmeticException: Rounding necessary"
          },
          {
            new BigInteger(String.valueOf(Long.MAX_VALUE)).add(new BigInteger("10")),
            "Column: "
                + intFieldName
                + " (INT64). Value: 9223372036854775817 (java.math.BigInteger). Reason: java.lang.ArithmeticException: BigInteger out of long range"
          }
        };
    for (Object[] invalidValue : invalidIntValues) {
      Object sourceValue = invalidValue[0];
      String expectedError = (String) invalidValue[1];
      try {
        TableRowToStorageApiProto.singularFieldToProtoValue(
            fieldSchema, fieldDescriptor, sourceValue, false, false, () -> null, null);
        fail(
            "Expected to throw an exception converting "
                + sourceValue
                + " of type "
                + invalidValue.getClass()
                + " to INTEGER");
      } catch (SchemaConversionException e) {
        assertEquals("Exception message", expectedError, e.getMessage());
      }
    }
  }

  @Test
  public void testRejectUnknownField() throws Exception {
    TableRow row = new TableRow();
    row.putAll(BASE_TABLE_ROW_NO_F);
    row.set("unknown", "foobar");

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(BASE_TABLE_SCHEMA_NO_F, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(BASE_TABLE_SCHEMA_NO_F);

    thrown.expect(TableRowToStorageApiProto.SchemaConversionException.class);
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        row,
        false,
        false,
        null,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
  }

  @Test
  public void testRejectUnknownFieldF() throws Exception {
    TableRow row = new TableRow();
    List<TableCell> cells = Lists.newArrayList(BASE_TABLE_ROW.getF());
    cells.add(new TableCell().setV("foobar"));
    row.setF(cells);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(BASE_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(BASE_TABLE_SCHEMA);

    thrown.expect(TableRowToStorageApiProto.SchemaConversionException.class);
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        row,
        false,
        false,
        null,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
  }

  @Test
  public void testRejectUnknownNestedField() throws Exception {
    TableRow rowNoF = new TableRow();
    rowNoF.putAll(BASE_TABLE_ROW_NO_F);
    rowNoF.set("unknown", "foobar");

    TableRow topRow = new TableRow().set("nestedValueNoF1", rowNoF);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(NESTED_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(NESTED_TABLE_SCHEMA);

    thrown.expect(TableRowToStorageApiProto.SchemaConversionException.class);
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        topRow,
        false,
        false,
        null,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
  }

  @Test
  public void testRejectUnknownNestedFieldF() throws Exception {
    TableRow rowWithF = new TableRow();
    List<TableCell> cells = Lists.newArrayList(BASE_TABLE_ROW.getF());
    cells.add(new TableCell().setV("foobar"));
    rowWithF.setF(cells);

    TableRow topRow = new TableRow().set("nestedValue1", rowWithF);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(NESTED_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(NESTED_TABLE_SCHEMA);

    thrown.expect(TableRowToStorageApiProto.SchemaConversionException.class);

    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        topRow,
        false,
        false,
        null,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
  }

  @Test
  public void testIgnoreUnknownField() throws Exception {
    TableRow row = new TableRow();
    row.putAll(BASE_TABLE_ROW_NO_F);
    row.set("unknown", "foobar");

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(BASE_TABLE_SCHEMA_NO_F, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(BASE_TABLE_SCHEMA_NO_F);

    TableRow ignored = new TableRow();
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        row,
        true,
        false,
        ignored,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(1, ignored.size());
    assertEquals("foobar", ignored.get("unknown"));
  }

  @Test
  public void testIgnoreUnknownFieldF() throws Exception {
    TableRow row = new TableRow();
    List<TableCell> cells = Lists.newArrayList(BASE_TABLE_ROW.getF());
    cells.add(new TableCell().setV("foobar"));
    row.setF(cells);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(BASE_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(BASE_TABLE_SCHEMA);

    TableRow ignored = new TableRow();
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        row,
        true,
        false,
        ignored,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(BASE_TABLE_ROW.getF().size() + 1, ignored.getF().size());
    assertEquals("foobar", ignored.getF().get(BASE_TABLE_ROW.getF().size()).getV());
  }

  @Test
  public void testIgnoreUnknownNestedField() throws Exception {
    TableRow rowNoFWithUnknowns = new TableRow();
    rowNoFWithUnknowns.putAll(BASE_TABLE_ROW_NO_F);
    rowNoFWithUnknowns.set("unknown", "foobar");
    TableRow rowWithFWithUnknowns = new TableRow();
    List<TableCell> cellsWithUnknowns = Lists.newArrayList(BASE_TABLE_ROW.getF());
    cellsWithUnknowns.add(new TableCell().setV("foobar"));
    rowWithFWithUnknowns.setF(cellsWithUnknowns);
    // Nested records with no unknowns should not show up
    TableRow rowNoF = new TableRow();
    rowNoF.putAll(BASE_TABLE_ROW_NO_F);
    TableRow topRow =
        new TableRow()
            .set("nestedValueNoF1", rowNoFWithUnknowns)
            .set("nestedValue1", rowWithFWithUnknowns)
            .set("nestedValueNoF2", rowNoF)
            .set("unknowntop", "foobar");

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(NESTED_TABLE_SCHEMA, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(NESTED_TABLE_SCHEMA);

    TableRow unknown = new TableRow();
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        topRow,
        true,
        false,
        unknown,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(3, unknown.size());
    assertEquals("foobar", unknown.get("unknowntop"));
    assertEquals(1, ((TableRow) unknown.get("nestedvalue1")).size());
    assertEquals(1, ((TableRow) unknown.get("nestedvaluenof1")).size());
    assertEquals(
        "foobar",
        ((TableRow) unknown.get("nestedvalue1")).getF().get(BASE_TABLE_ROW.getF().size()).getV());
    assertEquals("foobar", ((TableRow) unknown.get("nestedvaluenof1")).get("unknown"));
  }

  @Test
  public void testIgnoreUnknownRepeatedNestedField() throws Exception {
    TableRow doublyNestedRowNoFWithUnknowns = new TableRow();
    doublyNestedRowNoFWithUnknowns.putAll(BASE_TABLE_ROW_NO_F);
    doublyNestedRowNoFWithUnknowns.put("unknown_doubly_nested", "foobar_doubly_nested");
    TableRow nestedRow =
        new TableRow()
            .set("nested_struct", doublyNestedRowNoFWithUnknowns)
            .set("unknown_repeated_struct", "foobar_repeated_struct");
    TableRow repeatedRow =
        new TableRow()
            .set("repeated_struct", Collections.singletonList(nestedRow))
            .set("unknown_top", "foobar_top");

    TableSchema schema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema()
                        .setName("repeated_struct")
                        .setType("STRUCT")
                        .setMode("REPEATED")
                        .setFields(
                            Arrays.asList(
                                new TableFieldSchema()
                                    .setName("nested_struct")
                                    .setType("STRUCT")
                                    .setFields(BASE_TABLE_SCHEMA_NO_F.getFields())))));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(schema);

    TableRow unknown = new TableRow();
    TableRowToStorageApiProto.messageFromTableRow(
        schemaInformation,
        descriptor,
        repeatedRow,
        true,
        false,
        unknown,
        null,
        -1,
        TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    System.out.println(unknown);
    // unkown at top level
    assertEquals(2, unknown.size());
    assertEquals("foobar_top", unknown.get("unknown_top"));

    // unknown in a repeated struct
    List<TableRow> unknownRepeatedStruct = ((List<TableRow>) unknown.get("repeated_struct"));
    System.out.println(unknownRepeatedStruct.get(0));
    assertEquals(1, unknownRepeatedStruct.size());
    assertEquals(2, unknownRepeatedStruct.get(0).size());
    assertEquals(
        "foobar_repeated_struct", unknownRepeatedStruct.get(0).get("unknown_repeated_struct"));

    // unknown in a double nested repeated struct
    TableRow unknownDoublyNestedStruct =
        (TableRow) unknownRepeatedStruct.get(0).get("nested_struct");
    assertEquals(1, unknownDoublyNestedStruct.size());
    assertEquals("foobar_doubly_nested", unknownDoublyNestedStruct.get("unknown_doubly_nested"));
  }

  @Test
  public void testIgnoreUnknownRepeatedNestedFieldWithNoUnknowns() throws Exception {

    List<TableFieldSchema> fields = new ArrayList<>();
    fields.add(new TableFieldSchema().setName("foo").setType("STRING"));
    fields.add(
        new TableFieldSchema()
            .setName("repeated1")
            .setMode("REPEATED")
            .setType("RECORD")
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("key1").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema().setName("key2").setType("STRING"))));
    TableSchema schema = new TableSchema().setFields(fields);
    TableRow tableRow =
        new TableRow()
            .set("foo", "bar")
            .set(
                "repeated1",
                ImmutableList.of(
                    new TableCell().set("key1", "valueA").set("key2", "valueC"),
                    new TableCell().set("key1", "valueB").set("key2", "valueD")));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(schema);
    TableRow unknown = new TableRow();
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            true,
            false,
            unknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(2, msg.getAllFields().size());
    assertTrue(unknown.isEmpty());
  }

  @Test
  public void testIgnoreUnknownRepeatedNestedFieldWithUnknownInRepeatedField() throws Exception {

    List<TableFieldSchema> fields = new ArrayList<>();
    fields.add(new TableFieldSchema().setName("foo").setType("STRING"));
    fields.add(
        new TableFieldSchema()
            .setName("repeated1")
            .setMode("REPEATED")
            .setType("RECORD")
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("key1").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema().setName("key2").setType("STRING"))));
    TableSchema schema = new TableSchema().setFields(fields);
    TableRow tableRow =
        new TableRow()
            .set("foo", "bar")
            .set(
                "repeated1",
                ImmutableList.of(
                    new TableCell().set("key1", "valueA").set("key2", "valueC"),
                    new TableCell()
                        .set("key1", "valueB")
                        .set("key2", "valueD")
                        .set("unknown", "valueE")));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(schema);
    TableRow unknown = new TableRow();
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            true,
            false,
            unknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(2, msg.getAllFields().size());
    assertFalse(unknown.isEmpty());
    assertEquals(2, ((List<?>) unknown.get("repeated1")).size());
    assertNotNull(((List<?>) unknown.get("repeated1")).get(0));
    assertNotNull(((List<?>) unknown.get("repeated1")).get(1));
    assertTrue(((TableRow) ((List<?>) unknown.get("repeated1")).get(0)).isEmpty());
    assertEquals("valueE", ((TableRow) ((List<?>) unknown.get("repeated1")).get(1)).get("unknown"));
  }

  @Test
  public void testMergeUnknownRepeatedNestedFieldWithUnknownInRepeatedField() throws Exception {

    List<TableFieldSchema> fields = new ArrayList<>();
    fields.add(new TableFieldSchema().setName("foo").setType("STRING"));
    fields.add(
        new TableFieldSchema()
            .setName("repeated1")
            .setMode("REPEATED")
            .setType("RECORD")
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("key1").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema().setName("key2").setType("STRING"))));
    TableSchema schema = new TableSchema().setFields(fields);
    TableRow tableRow =
        new TableRow()
            .set("foo", "bar")
            .set(
                "repeated1",
                ImmutableList.of(
                    new TableCell().set("key1", "valueA").set("key2", "valueC"),
                    new TableCell()
                        .set("key1", "valueB")
                        .set("key2", "valueD")
                        .set("unknown", "valueE")));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(schema);
    TableRow unknown = new TableRow();
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            true,
            false,
            unknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertTrue(
        ((TableRow) ((List<?>) unknown.get("repeated1")).get(0)).isEmpty()); // empty tablerow
    assertEquals("valueE", ((TableRow) ((List<?>) unknown.get("repeated1")).get(1)).get("unknown"));

    ByteString bytes =
        TableRowToStorageApiProto.mergeNewFields(
            msg.toByteString(),
            descriptor.toProto(),
            TableRowToStorageApiProto.schemaToProtoTableSchema(schema),
            schemaInformation,
            unknown,
            true);

    DynamicMessage merged = DynamicMessage.parseFrom(descriptor, bytes);
    assertNotNull(merged);
    assertEquals(2, merged.getAllFields().size());
    FieldDescriptor repeated1 = descriptor.findFieldByName("repeated1");
    List<?> array = (List) merged.getField(repeated1);
    assertNotNull(array);
    assertEquals(2, array.size());
  }

  @Test
  public void testMergeUnknownRepeatedNestedFieldWithUnknownInRepeatedFieldWhenSchemaChanges()
      throws Exception {

    List<TableFieldSchema> fields = new ArrayList<>();
    fields.add(new TableFieldSchema().setName("foo").setType("STRING"));
    fields.add(
        new TableFieldSchema()
            .setName("repeated1")
            .setMode("REPEATED")
            .setType("RECORD")
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("key1").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema().setName("key2").setType("STRING"))));
    TableSchema oldSchema = new TableSchema().setFields(fields);

    List<TableFieldSchema> newFields = new ArrayList<>();
    newFields.add(new TableFieldSchema().setName("foo").setType("STRING"));
    newFields.add(
        new TableFieldSchema()
            .setName("repeated1")
            .setMode("REPEATED")
            .setType("RECORD")
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("key1").setType("STRING").setMode("REQUIRED"),
                    new TableFieldSchema().setName("key2").setType("STRING"),
                    new TableFieldSchema().setName("type").setType("STRING"))));
    TableSchema newSchema = new TableSchema().setFields(newFields);
    TableRow tableRow =
        new TableRow()
            .set("foo", "bar")
            .set(
                "repeated1",
                ImmutableList.of(
                    new TableCell().set("key1", "valueA").set("key2", "valueC"),
                    new TableCell()
                        .set("key1", "valueB")
                        .set("key2", "valueD")
                        .set("type", "valueE")));

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(oldSchema, true, false);
    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(oldSchema);
    TableRow unknown = new TableRow();
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            true,
            false,
            unknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertTrue(
        ((TableRow) ((List<?>) unknown.get("repeated1")).get(0)).isEmpty()); // empty tablerow
    assertEquals("valueE", ((TableRow) ((List<?>) unknown.get("repeated1")).get(1)).get("type"));

    // schema is updated
    descriptor = TableRowToStorageApiProto.getDescriptorFromTableSchema(newSchema, true, false);
    schemaInformation = TableRowToStorageApiProto.SchemaInformation.fromTableSchema(newSchema);

    ByteString bytes =
        TableRowToStorageApiProto.mergeNewFields(
            msg.toByteString(),
            descriptor.toProto(),
            TableRowToStorageApiProto.schemaToProtoTableSchema(newSchema),
            schemaInformation,
            unknown,
            true);

    DynamicMessage merged = DynamicMessage.parseFrom(descriptor, bytes);
    assertNotNull(merged);
    assertEquals(2, merged.getAllFields().size());
    FieldDescriptor repeated1 = descriptor.findFieldByName("repeated1");
    List<?> array = (List) merged.getField(repeated1);
    FieldDescriptor type =
        descriptor.findFieldByName("repeated1").getMessageType().findFieldByName("type");
    assertNotNull(array);
    assertEquals(2, array.size());
    assertEquals("valueE", ((DynamicMessage) array.get(1)).getField(type));
  }

  @Test
  public void testCdcFields() throws Exception {
    TableRow tableRow =
        new TableRow()
            .set("nestedValue1", BASE_TABLE_ROW)
            .set("nestedValue2", BASE_TABLE_ROW)
            .set("nestedValueNoF1", BASE_TABLE_ROW_NO_F)
            .set("nestedValueNoF2", BASE_TABLE_ROW_NO_F);

    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(NESTED_TABLE_SCHEMA, true, true);
    assertNotNull(descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN));
    assertNotNull(descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN));

    TableRowToStorageApiProto.SchemaInformation schemaInformation =
        TableRowToStorageApiProto.SchemaInformation.fromTableSchema(NESTED_TABLE_SCHEMA);
    DynamicMessage msg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            tableRow,
            false,
            false,
            null,
            "UPDATE",
            42,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(6, msg.getAllFields().size());

    Map<String, FieldDescriptor> fieldDescriptors =
        descriptor.getFields().stream()
            .collect(Collectors.toMap(FieldDescriptor::getName, Functions.identity()));
    assertEquals(6, fieldDescriptors.size());
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvalue1")), true);
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvalue2")), true);
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvaluenof1")), false);
    assertBaseRecord((DynamicMessage) msg.getField(fieldDescriptors.get("nestedvaluenof2")), false);
    assertEquals("UPDATE", msg.getField(fieldDescriptors.get(StorageApiCDC.CHANGE_TYPE_COLUMN)));
    assertEquals(
        Long.toHexString(42L), msg.getField(fieldDescriptors.get(StorageApiCDC.CHANGE_SQN_COLUMN)));
  }

  @Test
  public void testTableSchemaHash() {
    com.google.cloud.bigquery.storage.v1.TableSchema schema1 =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field1")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                    .build())
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field2")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REQUIRED)
                    .build())
            .build();

    com.google.cloud.bigquery.storage.v1.TableSchema schemaNameDiff =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field1_diff")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                    .build())
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field2")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REQUIRED)
                    .build())
            .build();

    com.google.cloud.bigquery.storage.v1.TableSchema schemaTypeDiff =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field1")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                    .build())
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field2")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REQUIRED)
                    .build())
            .build();

    com.google.cloud.bigquery.storage.v1.TableSchema schemaModeDiff =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field1")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REQUIRED)
                    .build())
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field2")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REQUIRED)
                    .build())
            .build();

    com.google.cloud.bigquery.storage.v1.TableSchema schemaOrderDiff =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field2")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.REQUIRED)
                    .build())
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("field1")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                    .build())
            .build();

    byte[] hash1 = TableRowToStorageApiProto.tableSchemaHash(schema1);
    byte[] hash2 = TableRowToStorageApiProto.tableSchemaHash(schema1);
    byte[] hashNameDiff = TableRowToStorageApiProto.tableSchemaHash(schemaNameDiff);
    byte[] hashTypeDiff = TableRowToStorageApiProto.tableSchemaHash(schemaTypeDiff);
    byte[] hashModeDiff = TableRowToStorageApiProto.tableSchemaHash(schemaModeDiff);
    byte[] hashOrderDiff = TableRowToStorageApiProto.tableSchemaHash(schemaOrderDiff);

    assertTrue(Arrays.equals(hash1, hash2));
    assertFalse(Arrays.equals(hash1, hashNameDiff));
    assertFalse(Arrays.equals(hash1, hashTypeDiff));
    assertFalse(Arrays.equals(hash1, hashModeDiff));
    assertFalse(Arrays.equals(hash1, hashOrderDiff));
  }

  @Test
  public void testTableSchemaHashWithStruct() {
    com.google.cloud.bigquery.storage.v1.TableSchema schemaWithStruct1 =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("structField")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                    .addFields(
                        com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                            .setName("nestedField")
                            .setType(
                                com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                            .setMode(
                                com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                            .build())
                    .build())
            .build();

    com.google.cloud.bigquery.storage.v1.TableSchema schemaWithStructDiff =
        com.google.cloud.bigquery.storage.v1.TableSchema.newBuilder()
            .addFields(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("structField")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT)
                    .setMode(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                    .addFields(
                        com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                            .setName("nestedFieldDiff")
                            .setType(
                                com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                            .setMode(
                                com.google.cloud.bigquery.storage.v1.TableFieldSchema.Mode.NULLABLE)
                            .build())
                    .build())
            .build();

    byte[] hash1 = TableRowToStorageApiProto.tableSchemaHash(schemaWithStruct1);
    byte[] hashDiff = TableRowToStorageApiProto.tableSchemaHash(schemaWithStructDiff);

    assertFalse(Arrays.equals(hash1, hashDiff));
  }

  @Test
  public void testToLowerCaseIfNeeded() {
    String lower = "already_lowercase_123";
    assertFalse(TableRowToStorageApiProto.needsLowerCase(lower));
    assertSame(lower, TableRowToStorageApiProto.toLowerCaseIfNeeded(lower));

    assertTrue(TableRowToStorageApiProto.needsLowerCase("MixedCase"));
    assertEquals("mixedcase", TableRowToStorageApiProto.toLowerCaseIfNeeded("MixedCase"));

    assertTrue(TableRowToStorageApiProto.needsLowerCase("caf\u00C9"));
    assertEquals("caf\u00e9", TableRowToStorageApiProto.toLowerCaseIfNeeded("caf\u00C9"));
  }

  @Test
  public void testDecodeBase64Bytes() {
    for (String encoded : new String[] {"", "YWJj", "YQ==", "YWI=", "YQ", "YWI", "AQID/w=="}) {
      assertArrayEquals(
          BaseEncoding.base64().decode(encoded),
          TableRowToStorageApiProto.decodeBase64Bytes(encoded));
    }
  }

  @Test
  public void testEncodeNumericAndBigNumeric() {
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal("123.45")),
        TableRowToStorageApiProto.encodeNumeric("123.45"));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(new BigDecimal("123.45")),
        TableRowToStorageApiProto.encodeNumeric(new BigDecimal("123.45")));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(BigDecimal.valueOf(12.5d)),
        TableRowToStorageApiProto.encodeNumeric(12.5d));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(BigDecimal.valueOf((double) 12.5f)),
        TableRowToStorageApiProto.encodeNumeric(12.5f));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(BigDecimal.valueOf(7L)),
        TableRowToStorageApiProto.encodeNumeric((short) 7));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(BigDecimal.valueOf(42L)),
        TableRowToStorageApiProto.encodeNumeric(42));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToNumericByteString(BigDecimal.valueOf(99L)),
        TableRowToStorageApiProto.encodeNumeric(99L));
    assertNull(TableRowToStorageApiProto.encodeNumeric(Boolean.TRUE));

    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(new BigDecimal("123.456789")),
        TableRowToStorageApiProto.encodeBigNumeric("123.456789"));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(new BigDecimal("123.456789")),
        TableRowToStorageApiProto.encodeBigNumeric(new BigDecimal("123.456789")));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(BigDecimal.valueOf(12.5d)),
        TableRowToStorageApiProto.encodeBigNumeric(12.5d));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(
            BigDecimal.valueOf((double) 12.5f)),
        TableRowToStorageApiProto.encodeBigNumeric(12.5f));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(BigDecimal.valueOf(7L)),
        TableRowToStorageApiProto.encodeBigNumeric((short) 7));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(BigDecimal.valueOf(42L)),
        TableRowToStorageApiProto.encodeBigNumeric(42));
    assertEquals(
        BigDecimalByteStringEncoder.encodeToBigNumericByteString(BigDecimal.valueOf(99L)),
        TableRowToStorageApiProto.encodeBigNumeric(99L));
    assertNull(TableRowToStorageApiProto.encodeBigNumeric(Boolean.TRUE));
  }

  @Test
  public void testRequiredFieldsBitmaskAt64AndOverflowOver64() throws Exception {
    verifyRequiredFieldsHandling(64);
    verifyRequiredFieldsHandling(70);
  }

  private void verifyRequiredFieldsHandling(int numFields) throws Exception {
    List<TableFieldSchema> fields = new ArrayList<>(numFields);
    TableRow fullRow = new TableRow();
    HashMap<String, Object> fullHashMap = new HashMap<>();
    for (int i = 0; i < numFields; i++) {
      String name = "req_" + i;
      fields.add(new TableFieldSchema().setName(name).setType("STRING").setMode("REQUIRED"));
      fullRow.set(name, "val_" + i);
      fullHashMap.put(name, "val_" + i);
    }
    TableSchema schema = new TableSchema().setFields(fields);
    SchemaInformation schemaInformation = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);

    assertEquals(numFields, schemaInformation.requiredSubFields.size());
    if (numFields == 64) {
      assertEquals(-1L, schemaInformation.allRequiredMask);
    } else if (numFields > 64) {
      assertEquals(0L, schemaInformation.allRequiredMask);
    }

    DynamicMessage rowMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInformation,
            descriptor,
            fullRow,
            false,
            false,
            null,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    DynamicMessage mapMsg =
        TableRowToStorageApiProto.messageFromMap(
            schemaInformation,
            descriptor,
            fullHashMap,
            false,
            false,
            null,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(rowMsg, mapMsg);

    // Drop the first and last required fields and verify SchemaMissingRequiredFieldException.
    TableRow incompleteRow = fullRow.clone();
    incompleteRow.remove("req_0");
    incompleteRow.remove("req_" + (numFields - 1));
    Set<String> expectedMissing = new HashSet<>(Arrays.asList("req_0", "req_" + (numFields - 1)));
    try {
      TableRowToStorageApiProto.messageFromTableRow(
          schemaInformation,
          descriptor,
          incompleteRow,
          false,
          false,
          null,
          null,
          -1,
          TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      fail("Expected SchemaMissingRequiredFieldException");
    } catch (TableRowToStorageApiProto.SchemaMissingRequiredFieldException e) {
      assertEquals(expectedMissing, e.getMissingFields());
    }
  }

  @Test
  public void testLazyUnknownFieldsNoUnknownsAvoidsAllocation() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("foo").setType("STRING"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(new TableFieldSchema().setName("a").setType("INT64"))),
                    new TableFieldSchema()
                        .setName("repeated_nested")
                        .setMode("REPEATED")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("k").setType("STRING")))));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);

    TableRow row =
        new TableRow()
            .set("foo", "bar")
            .set("nested", new TableRow().set("a", 42L))
            .set("repeated_nested", ImmutableList.of(new TableRow().set("k", "v1")));
    TableRow eagerUnknown = new TableRow();
    DynamicMessage eagerMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            row,
            true,
            true,
            eagerUnknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRowToStorageApiProto.LazyUnknownFields lazyUnknown =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            row,
            true,
            true,
            lazyUnknown,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertEquals(eagerMsg, lazyMsg);
    assertTrue(eagerUnknown.isEmpty());
    assertNull(lazyUnknown.row);

    // Also verify positional cell representation with no unknowns avoids allocating lazyUnknown.row
    TableRow positionalRow =
        new TableRow()
            .setF(
                ImmutableList.of(
                    new TableCell().setV("bar"),
                    new TableCell().setV(new TableRow().set("a", 42L)),
                    new TableCell().setV(ImmutableList.of(new TableRow().set("k", "v1")))));
    TableRowToStorageApiProto.LazyUnknownFields lazyPositional =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyPositionalMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            positionalRow,
            true,
            true,
            lazyPositional,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(eagerMsg, lazyPositionalMsg);
    assertNull(lazyPositional.row);
  }

  @Test
  public void testLazyUnknownFieldsMatchesEagerAcrossFlatNestedAndRepeatedStructs()
      throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("Foo").setType("STRING"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(new TableFieldSchema().setName("a").setType("INT64"))),
                    new TableFieldSchema()
                        .setName("repeated_nested")
                        .setMode("REPEATED")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("k").setType("STRING")))));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);

    Map<String, Object> nestedMap = new HashMap<>();
    nestedMap.put("a", 10L);
    nestedMap.put("ExtraNested", "nestedVal");

    List<Object> repeatedItems =
        Arrays.asList(
            new TableRow().set("k", "first"),
            null,
            new TableRow().set("k", "second").set("extra_rep", "repVal"),
            new TableRow().set("k", "third"));

    for (boolean useNonRandomAccess : new boolean[] {false, true}) {
      List<Object> listArg =
          useNonRandomAccess ? nonRandomAccessList(repeatedItems) : new ArrayList<>(repeatedItems);
      TableRow row =
          new TableRow()
              .set("FOO", "bar")
              .set("UnknownTop", "topVal")
              .set("nested", nestedMap)
              .set("repeated_nested", listArg);

      TableRow eagerUnknown = new TableRow();
      DynamicMessage eagerMsg =
          TableRowToStorageApiProto.messageFromTableRow(
              schemaInfo,
              descriptor,
              row,
              true,
              true,
              eagerUnknown,
              null,
              -1,
              TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

      TableRowToStorageApiProto.LazyUnknownFields lazyUnknown =
          new TableRowToStorageApiProto.LazyUnknownFields();
      DynamicMessage lazyMsg =
          TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
              schemaInfo,
              descriptor,
              row,
              true,
              true,
              lazyUnknown,
              null,
              null,
              TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

      assertEquals(eagerMsg, lazyMsg);
      assertNotNull(lazyUnknown.row);
      assertEquals(eagerUnknown, lazyUnknown.row);
    }
  }

  @Test
  public void testLazyUnknownFieldsPositionalCells() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("foo").setType("STRING"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("a").setType("INT64")))));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, true);

    // Use a non-RandomAccess List to exercise normalization as well as trailing unknown cells
    // and nested unknown fields inside a positional cell.
    List<TableCell> cells =
        nonRandomAccessList(
            Arrays.asList(
                new TableCell().setV("hello"),
                new TableCell().setV(new TableRow().set("a", 7L).set("nested_unk", "u")),
                new TableCell().setV("extra1"),
                new TableCell().setV("extra2")));
    // Non-CDC descriptor where descriptor.getFields().size() == 2 so cells 2 and 3 are
    // trailing unknowns.
    Descriptor nonCdcDescriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);
    TableRow positionalRow = new TableRow().setF(cells);

    TableRow eagerUnknown = new TableRow();
    DynamicMessage eagerMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            nonCdcDescriptor,
            positionalRow,
            true,
            true,
            eagerUnknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    TableRowToStorageApiProto.LazyUnknownFields lazyUnknown =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            nonCdcDescriptor,
            positionalRow,
            true,
            true,
            lazyUnknown,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);

    assertEquals(eagerMsg, lazyMsg);
    assertNotNull(lazyUnknown.row);
    assertEquals(eagerUnknown, lazyUnknown.row);

    // Also test positional cells represented as plain HashMaps (non-TableCell).
    HashMap<String, Object> cell0 = new HashMap<>();
    cell0.put("v", "hello");
    HashMap<String, Object> cell1 = new HashMap<>();
    cell1.put("v", new TableRow().set("a", 7L));
    HashMap<String, Object> cell2 = new HashMap<>();
    cell2.put("v", "trailing_map_extra");
    TableRow mapCellsRow = new TableRow();
    mapCellsRow.put("f", Arrays.asList(cell0, cell1, cell2));
    TableRowToStorageApiProto.LazyUnknownFields mapCellsLazyUnknown =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage mapCellsMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            nonCdcDescriptor,
            mapCellsRow,
            true,
            true,
            mapCellsLazyUnknown,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(eagerMsg, mapCellsMsg);
    assertNotNull(mapCellsLazyUnknown.row);
    assertEquals("trailing_map_extra", mapCellsLazyUnknown.row.getF().get(2).getV());

    // Verify CDC fields on positional rows use resolveCdcField properly.
    TableRow cdcRow =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("a", 7L))));
    DynamicMessage cdcMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            cdcRow,
            true,
            true,
            null,
            "UPSERT",
            "seq1",
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(
        "UPSERT", cdcMsg.getField(descriptor.findFieldByName(StorageApiCDC.CHANGE_TYPE_COLUMN)));
    assertEquals(
        "seq1", cdcMsg.getField(descriptor.findFieldByName(StorageApiCDC.CHANGE_SQN_COLUMN)));
  }

  @Test
  public void testLazyUnknownFieldsNullModelFieldKey() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("foo").setType("STRING"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(new TableFieldSchema().setName("a").setType("INT64"))),
                    new TableFieldSchema()
                        .setName("repeated_nested")
                        .setMode("REPEATED")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("k").setType("STRING")))));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);

    HashMap<String, Object> nestedMapWithNullF = new HashMap<>();
    nestedMapWithNullF.put("a", 7L);
    nestedMapWithNullF.put("f", null);

    HashMap<String, Object> repItemWithNullF = new HashMap<>();
    repItemWithNullF.put("k", "v1");
    repItemWithNullF.put("f", null);

    // 1. Top-level TableRow with "F" -> null (lowercased to model field "f" -> null) plus nested
    // single and repeated STRUCT maps carrying unknown "f" -> null.
    TableRow topRow =
        new TableRow()
            .set("foo", "hello")
            .set("F", null)
            .set("nested", nestedMapWithNullF)
            .set("repeated_nested", ImmutableList.of(repItemWithNullF));
    TableRow eagerUnknown = new TableRow();
    DynamicMessage eagerMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            topRow,
            true,
            true,
            eagerUnknown,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRowToStorageApiProto.LazyUnknownFields lazyUnknown =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            topRow,
            true,
            true,
            lazyUnknown,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(eagerMsg, lazyMsg);
    assertTrue(eagerUnknown.isEmpty());
    assertNull(lazyUnknown.row);

    // 2. Unknown "F" -> null alongside a real unknown key in both orders preserves the real key.
    for (boolean nullFFirst : new boolean[] {true, false}) {
      LinkedHashMap<String, Object> nestedWithBoth = new LinkedHashMap<>();
      nestedWithBoth.put("a", 7L);
      if (nullFFirst) {
        nestedWithBoth.put("f", null);
        nestedWithBoth.put("real_unk", "kept");
      } else {
        nestedWithBoth.put("real_unk", "kept");
        nestedWithBoth.put("f", null);
      }
      TableRow rowWithBoth = new TableRow().set("foo", "hello").set("nested", nestedWithBoth);
      if (nullFFirst) {
        rowWithBoth.set("F", null).set("top_unk", "top_val");
      } else {
        rowWithBoth.set("top_unk", "top_val").set("F", null);
      }
      TableRow eagerBoth = new TableRow();
      DynamicMessage eagerBothMsg =
          TableRowToStorageApiProto.messageFromTableRow(
              schemaInfo,
              descriptor,
              rowWithBoth,
              true,
              true,
              eagerBoth,
              null,
              -1,
              TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      TableRowToStorageApiProto.LazyUnknownFields lazyBoth =
          new TableRowToStorageApiProto.LazyUnknownFields();
      DynamicMessage lazyBothMsg =
          TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
              schemaInfo,
              descriptor,
              rowWithBoth,
              true,
              true,
              lazyBoth,
              null,
              null,
              TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      assertEquals(eagerBothMsg, lazyBothMsg);
      assertNotNull(lazyBoth.row);
      assertEquals(eagerBoth, lazyBoth.row);
      assertEquals("top_val", lazyBoth.row.get("top_unk"));
      assertEquals(new TableRow().set("real_unk", "kept"), lazyBoth.row.get("nested"));
    }

    // 3. Direct recordUnknownField with "f" -> null leaves lazyUnknownOut.row null.
    TableRowToStorageApiProto.LazyUnknownFields directLazy =
        new TableRowToStorageApiProto.LazyUnknownFields();
    TableRowToStorageApiProto.recordUnknownField(null, directLazy, "f", null);
    assertNull(directLazy.row);
  }

  @Test
  public void testPositionalCleanAndRepeatedStructUnknownParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("foo").setType("STRING"),
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(new TableFieldSchema().setName("a").setType("INT64"))),
                    new TableFieldSchema()
                        .setName("repeated_nested")
                        .setMode("REPEATED")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("k").setType("STRING"),
                                new TableFieldSchema()
                                    .setName("inner_rep")
                                    .setMode("REPEATED")
                                    .setType("RECORD")
                                    .setFields(
                                        ImmutableList.of(
                                            new TableFieldSchema()
                                                .setName("x")
                                                .setType("INT64")))))));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);

    // 0. Clean positional row with clean STRUCT + clean REPEATED STRUCT and NO unknowns at all.
    TableRow allCleanPositional =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("a", 7L)),
                    new TableCell().setV(Arrays.asList(new TableRow().set("k", "v1")))));
    TableRow eagerAllClean = new TableRow();
    DynamicMessage eagerAllCleanMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            allCleanPositional,
            true,
            true,
            eagerAllClean,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRowToStorageApiProto.LazyUnknownFields lazyAllClean =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyAllCleanMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            allCleanPositional,
            true,
            true,
            lazyAllClean,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(eagerAllCleanMsg, lazyAllCleanMsg);
    assertTrue(eagerAllClean.isEmpty());
    assertNull(lazyAllClean.row);

    // 0b. Clean positional nested STRUCT inside a map row alongside another unknown key.
    TableRow mapWithCleanPositionalNested =
        new TableRow()
            .set("foo", "hello")
            .set("nested", new TableRow().setF(Arrays.asList(new TableCell().setV(7L))))
            .set("top_unk", "u");
    TableRow eagerMapCleanPos = new TableRow();
    DynamicMessage eagerMapCleanPosMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            mapWithCleanPositionalNested,
            true,
            true,
            eagerMapCleanPos,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRowToStorageApiProto.LazyUnknownFields lazyMapCleanPos =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyMapCleanPosMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            mapWithCleanPositionalNested,
            true,
            true,
            lazyMapCleanPos,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(eagerMapCleanPosMsg, lazyMapCleanPosMsg);
    assertNotNull(lazyMapCleanPos.row);
    assertEquals(eagerMapCleanPos, lazyMapCleanPos.row);
    assertEquals(new TableRow().set("top_unk", "u"), lazyMapCleanPos.row);

    // 1. Clean STRUCT + clean REPEATED STRUCT alongside a trailing unknown cell.
    TableRow cleanStructWithTrailing =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("hello"),
                    new TableCell().setV(new TableRow().set("a", 7L)),
                    new TableCell()
                        .setV(
                            Arrays.asList(
                                new TableRow().set("k", "v1"), new TableRow().set("k", "v2"))),
                    new TableCell().setV("trailing_extra")));
    TableRow eagerClean = new TableRow();
    DynamicMessage eagerCleanMsg =
        TableRowToStorageApiProto.messageFromTableRow(
            schemaInfo,
            descriptor,
            cleanStructWithTrailing,
            true,
            true,
            eagerClean,
            null,
            -1,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    TableRowToStorageApiProto.LazyUnknownFields lazyClean =
        new TableRowToStorageApiProto.LazyUnknownFields();
    DynamicMessage lazyCleanMsg =
        TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
            schemaInfo,
            descriptor,
            cleanStructWithTrailing,
            true,
            true,
            lazyClean,
            null,
            null,
            TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(eagerCleanMsg, lazyCleanMsg);
    assertNotNull(lazyClean.row);
    assertEquals(eagerClean, lazyClean.row);
    assertNull(lazyClean.row.getF().get(1).getV());
    assertNull(lazyClean.row.getF().get(2).getV());
    assertEquals("trailing_extra", lazyClean.row.getF().get(3).getV());

    // 2. Repeated STRUCT cell with unknowns across multiple elements (including overlapping keys,
    // null list entries, a 2-level nested repeated STRUCT, and a positional item), tested for both
    // RandomAccess and non-RandomAccess lists.
    TableRow positionalRepItemWithNestedRep =
        new TableRow()
            .setF(
                Arrays.asList(
                    new TableCell().setV("v4"),
                    new TableCell()
                        .setV(
                            Arrays.asList(
                                new TableRow().set("x", 1L),
                                new TableRow().set("x", 2L).set("deep_u", "d"))),
                    new TableCell().setV("pos_extra")));
    List<TableRow> baseRepeatedItems =
        Arrays.asList(
            new TableRow().set("k", "v1"),
            null,
            new TableRow().set("k", "v2").set("u1", "first"),
            new TableRow().set("k", "v3").set("u1", "second").set("u2", "other"),
            new TableRow().set("k", "v_clean"),
            positionalRepItemWithNestedRep);
    for (boolean useNonRandomAccess : new boolean[] {false, true}) {
      List<TableRow> repList =
          useNonRandomAccess ? nonRandomAccessList(baseRepeatedItems) : baseRepeatedItems;
      TableRow repeatedWithUnknowns =
          new TableRow()
              .setF(
                  Arrays.asList(
                      new TableCell().setV("hello"),
                      new TableCell().setV(new TableRow().set("a", 7L)),
                      new TableCell().setV(repList)));
      TableRow eagerRep = new TableRow();
      DynamicMessage eagerRepMsg =
          TableRowToStorageApiProto.messageFromTableRow(
              schemaInfo,
              descriptor,
              repeatedWithUnknowns,
              true,
              true,
              eagerRep,
              null,
              -1,
              TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      TableRowToStorageApiProto.LazyUnknownFields lazyRep =
          new TableRowToStorageApiProto.LazyUnknownFields();
      DynamicMessage lazyRepMsg =
          TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
              schemaInfo,
              descriptor,
              repeatedWithUnknowns,
              true,
              true,
              lazyRep,
              null,
              null,
              TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
      assertEquals(eagerRepMsg, lazyRepMsg);
      assertNotNull(lazyRep.row);
      assertEquals(eagerRep, lazyRep.row);
      assertNull(lazyRep.row.getF().get(1).getV());
      List<TableRow> repUnknownList = (List<TableRow>) lazyRep.row.getF().get(2).getV();
      // Null item is skipped, leaving 5 non-null entries with distinct per-element unknowns.
      assertEquals(5, repUnknownList.size());
      assertTrue(repUnknownList.get(0).isEmpty());
      assertEquals(new TableRow().set("u1", "first"), repUnknownList.get(1));
      assertEquals(new TableRow().set("u1", "second").set("u2", "other"), repUnknownList.get(2));
      assertTrue(repUnknownList.get(3).isEmpty());
      assertEquals("pos_extra", repUnknownList.get(4).getF().get(2).getV());
      List<TableRow> deepUnknownList = (List<TableRow>) repUnknownList.get(4).getF().get(1).getV();
      assertEquals(2, deepUnknownList.size());
      assertTrue(deepUnknownList.get(0).isEmpty());
      assertEquals(new TableRow().set("deep_u", "d"), deepUnknownList.get(1));
    }
  }

  @Test
  public void testNonMapStructValueDoesNotMutateUnknownFields() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema()
                        .setName("nested")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(new TableFieldSchema().setName("a").setType("INT64"))),
                    new TableFieldSchema()
                        .setName("repeated_nested")
                        .setMode("REPEATED")
                        .setType("RECORD")
                        .setFields(
                            ImmutableList.of(
                                new TableFieldSchema().setName("a").setType("INT64")))));
    SchemaInformation schemaInfo = SchemaInformation.fromTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(schema, true, false);

    // 1. Singular STRUCT with non-map value leaves unknownFields empty.
    TableRow badRow = new TableRow().set("nested", "not_a_struct");
    TableRow eagerUnknown = new TableRow();
    assertThrows(
        TableRowToStorageApiProto.SchemaDoesntMatchException.class,
        () ->
            TableRowToStorageApiProto.messageFromTableRow(
                schemaInfo,
                descriptor,
                badRow,
                true,
                true,
                eagerUnknown,
                null,
                -1,
                TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT));
    assertTrue(eagerUnknown.isEmpty());

    // 2. Repeated STRUCT with non-map element does not append a placeholder for the invalid item.
    TableRow badRepeatedRow =
        new TableRow()
            .set(
                "repeated_nested",
                Arrays.asList(new TableRow().set("a", 1L).set("u", "v"), "not_a_struct"));
    TableRow eagerRepUnknown = new TableRow();
    assertThrows(
        TableRowToStorageApiProto.SchemaDoesntMatchException.class,
        () ->
            TableRowToStorageApiProto.messageFromTableRow(
                schemaInfo,
                descriptor,
                badRepeatedRow,
                true,
                true,
                eagerRepUnknown,
                null,
                -1,
                TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT));
    List<TableRow> repUnknownList = (List<TableRow>) eagerRepUnknown.get("repeated_nested");
    assertEquals(1, repUnknownList.size());
    assertEquals(new TableRow().set("u", "v"), repUnknownList.get(0));

    // 3. Direct singularFieldToProtoValue never invokes getUnknownNestedFields for non-map values.
    AtomicBoolean supplierCalled = new AtomicBoolean(false);
    assertThrows(
        TableRowToStorageApiProto.SchemaDoesntMatchException.class,
        () ->
            TableRowToStorageApiProto.singularFieldToProtoValue(
                schemaInfo.getSchemaForField("nested"),
                descriptor.findFieldByName("nested"),
                "not_a_struct",
                true,
                true,
                () -> {
                  supplierCalled.set(true);
                  return new TableRow();
                },
                TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT));
    assertFalse(supplierCalled.get());

    // 4. Verify SchemaInformation.createDescendent computes full names without parentSchemas.
    SchemaInformation rootChild =
        schemaInfo.createDescendent(
            com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                .setName("extra_root")
                .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRING)
                .build());
    assertEquals("extra_root", rootChild.getFullName());
    SchemaInformation nestedChild =
        schemaInfo
            .getSchemaForField("nested")
            .createDescendent(
                com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                    .setName("extra_nested")
                    .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.STRUCT)
                    .build());
    assertEquals("nested.extra_nested", nestedChild.getFullName());
    SchemaInformation grandChild =
        nestedChild.createDescendent(
            com.google.cloud.bigquery.storage.v1.TableFieldSchema.newBuilder()
                .setName("leaf")
                .setType(com.google.cloud.bigquery.storage.v1.TableFieldSchema.Type.INT64)
                .build());
    assertEquals("nested.extra_nested.leaf", grandChild.getFullName());

    // 5. LazyUnknownFields restores parent row in finally when singular nested STRUCT throws.
    TableRow nestedFailRow =
        new TableRow()
            .set("top_unknown", "v")
            .set("nested", new TableRow().set("nested_unknown", "x").set("a", "not_an_int"));
    TableRowToStorageApiProto.LazyUnknownFields lazyOnFail =
        new TableRowToStorageApiProto.LazyUnknownFields();
    assertThrows(
        TableRowToStorageApiProto.SchemaDoesntMatchException.class,
        () ->
            TableRowToStorageApiProto.messageFromTableRowLazyUnknowns(
                schemaInfo,
                descriptor,
                nestedFailRow,
                true,
                true,
                lazyOnFail,
                null,
                null,
                TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT));
    assertEquals(new TableRow().set("top_unknown", "v"), lazyOnFail.row);
  }

  private static <T> List<T> nonRandomAccessList(List<T> delegate) {
    return new AbstractSequentialList<T>() {
      @Override
      public ListIterator<T> listIterator(int index) {
        return delegate.listIterator(index);
      }

      @Override
      public int size() {
        return delegate.size();
      }
    };
  }
}
