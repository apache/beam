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

import static org.apache.beam.model.pipeline.v1.ExternalTransforms.Annotations.Enum.CONFIG_ROW_KEY;
import static org.apache.beam.model.pipeline.v1.ExternalTransforms.Annotations.Enum.CONFIG_ROW_SCHEMA_KEY;
import static org.apache.beam.model.pipeline.v1.ExternalTransforms.Annotations.Enum.SCHEMATRANSFORM_URN_KEY;
import static org.apache.beam.model.pipeline.v1.ExternalTransforms.ExpansionMethods.Enum.SCHEMA_TRANSFORM;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.beam.model.pipeline.v1.ExternalTransforms.SchemaTransformPayload;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.TFRecordReadSchemaTransformProvider;
import org.apache.beam.sdk.providers.GenerateSequenceSchemaTransformProvider;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.util.construction.BeamUrns;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for automatic and explicit {@link SchemaTransform} payload translation. */
@RunWith(JUnit4.class)
public class SchemaTransformTranslationTest {

  @Test
  public void testAutoPreservesPayloadWithoutTranslator() throws IOException {
    Pipeline p = Pipeline.create();
    GenerateSequenceSchemaTransformProvider provider =
        new GenerateSequenceSchemaTransformProvider();
    Row configRow =
        Row.withSchema(provider.configurationSchema())
            .withFieldValue("start", 1L)
            .withFieldValue("end", 10L)
            .withFieldValue("rate", null)
            .build();

    SchemaTransform transform = provider.from(configRow);
    transform.addAnnotation("custom_key", "custom_val".getBytes(StandardCharsets.UTF_8));
    assertEquals(
        BeamUrns.getUrn(SCHEMA_TRANSFORM), PTransformTranslation.urnForTransformOrNull(transform));

    PCollectionRowTuple.empty(p).apply("GenSeq", transform);

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    RunnerApi.PTransform converted = pipelineProto.getComponents().getTransformsOrThrow("GenSeq");
    assertEquals(BeamUrns.getUrn(SCHEMA_TRANSFORM), converted.getSpec().getUrn());
    assertFalse(converted.getEnvironmentId().isEmpty());
    assertTrue(pipelineProto.getComponents().containsEnvironments(converted.getEnvironmentId()));
    assertEquals(
        ByteString.copyFromUtf8(provider.identifier()),
        converted.getAnnotationsMap().get(BeamUrns.getConstant(SCHEMATRANSFORM_URN_KEY)));
    assertEquals(
        ByteString.copyFromUtf8("custom_val"), converted.getAnnotationsMap().get("custom_key"));

    SchemaTransformPayload payload =
        SchemaTransformPayload.parseFrom(converted.getSpec().getPayload());
    assertEquals(provider.identifier(), payload.getIdentifier());
    Schema decodedSchema = SchemaTranslation.schemaFromProto(payload.getConfigurationSchema());
    assertEquals(provider.configurationSchema(), decodedSchema);
    assertEquals(
        configRow, RowCoder.of(decodedSchema).decode(payload.getConfigurationRow().newInput()));
  }

  @Test
  public void testRegisteredTranslatorTakesPrecedence() throws IOException {
    Pipeline p = Pipeline.create();
    TFRecordReadSchemaTransformProvider provider = new TFRecordReadSchemaTransformProvider();
    Row configRow =
        Row.withSchema(provider.configurationSchema())
            .withFieldValue("compression", "AUTO")
            .withFieldValue("error_handling", null)
            .withFieldValue("file_pattern", "/tmp/unused.tfrecord")
            .withFieldValue("validate", false)
            .build();

    PCollectionRowTuple.empty(p).apply("TFRecordRead", provider.from(configRow));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    RunnerApi.PTransform converted =
        pipelineProto.getComponents().getTransformsOrThrow("TFRecordRead");
    // Registered SchemaTransformPayloadTranslator routes through KnownTransformPayloadTranslator,
    // which attaches CONFIG_ROW_KEY and CONFIG_ROW_SCHEMA_KEY in addition to SCHEMATRANSFORM_URN.
    assertEquals(
        ByteString.copyFromUtf8(provider.identifier()),
        converted.getAnnotationsMap().get(BeamUrns.getConstant(SCHEMATRANSFORM_URN_KEY)));
    assertTrue(converted.getAnnotationsMap().containsKey(BeamUrns.getConstant(CONFIG_ROW_KEY)));
    assertTrue(
        converted.getAnnotationsMap().containsKey(BeamUrns.getConstant(CONFIG_ROW_SCHEMA_KEY)));

    SchemaTransformPayload payload =
        SchemaTransformPayload.parseFrom(converted.getSpec().getPayload());
    Schema decodedSchema = SchemaTranslation.schemaFromProto(payload.getConfigurationSchema());
    assertEquals(provider.configurationSchema(), decodedSchema);
    assertEquals(
        configRow, RowCoder.of(decodedSchema).decode(payload.getConfigurationRow().newInput()));
  }

  @Test
  public void testBareSchemaTransformHasEmptySpec() {
    Pipeline p = Pipeline.create();
    SchemaTransform bareTransform =
        new SchemaTransform() {
          @Override
          public PCollectionRowTuple expand(PCollectionRowTuple input) {
            return input;
          }
        };

    assertNull(PTransformTranslation.urnForTransformOrNull(bareTransform));
    PCollectionRowTuple.empty(p).apply("BareSchemaTransform", bareTransform);

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    RunnerApi.PTransform converted =
        pipelineProto.getComponents().getTransformsOrThrow("BareSchemaTransform");
    assertEquals("", converted.getSpec().getUrn());
    assertFalse(
        converted.getAnnotationsMap().containsKey(BeamUrns.getConstant(SCHEMATRANSFORM_URN_KEY)));
  }
}
