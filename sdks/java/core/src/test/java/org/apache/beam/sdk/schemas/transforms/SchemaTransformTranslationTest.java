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

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.beam.model.pipeline.v1.ExternalTransforms.SchemaTransformPayload;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.RunnerApi.FunctionSpec;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.TFRecordReadSchemaTransformProvider;
import org.apache.beam.sdk.providers.GenerateSequenceSchemaTransformProvider;
import org.apache.beam.sdk.providers.GenerateSequenceSchemaTransformProvider.GenerateSequenceConfiguration;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.util.construction.BeamUrns;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.PTransformTranslation.TransformPayloadTranslator;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.util.construction.SdkComponents;
import org.apache.beam.sdk.util.construction.TransformPayloadTranslatorRegistrar;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.InvalidProtocolBufferException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link SchemaTransform} automatic and explicit payload translation. */
@RunWith(JUnit4.class)
public class SchemaTransformTranslationTest {

  @Rule public final transient TemporaryFolder tmpFolder = new TemporaryFolder();

  private static final String CUSTOM_TRANSLATED_URN =
      "beam:transform:test:custom_schema_transform_precedence:v1";

  @DefaultSchema(AutoValueSchema.class)
  @AutoValue
  abstract static class CustomTranslatedConfig {
    abstract String getLabel();

    static CustomTranslatedConfig create(String label) {
      return new AutoValue_SchemaTransformTranslationTest_CustomTranslatedConfig(label);
    }
  }

  private static class CustomTranslatedProvider
      extends TypedSchemaTransformProvider<CustomTranslatedConfig> {
    @Override
    public String identifier() {
      return "beam:schematransform:test:custom_translated:v1";
    }

    @Override
    protected SchemaTransform from(CustomTranslatedConfig configuration) {
      return new CustomTranslatedSchemaTransform(configuration.getLabel());
    }
  }

  public static class CustomTranslatedSchemaTransform extends SchemaTransform {
    private final String label;

    CustomTranslatedSchemaTransform(String label) {
      this.label = label;
    }

    String getLabel() {
      return label;
    }

    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      return input;
    }
  }

  static class CustomTranslatedPayloadTranslator
      implements TransformPayloadTranslator<CustomTranslatedSchemaTransform> {
    @Override
    public String getUrn() {
      return CUSTOM_TRANSLATED_URN;
    }

    @Override
    public FunctionSpec translate(
        AppliedPTransform<?, ?, CustomTranslatedSchemaTransform> application,
        SdkComponents components) {
      return FunctionSpec.newBuilder()
          .setUrn(CUSTOM_TRANSLATED_URN)
          .setPayload(ByteString.copyFromUtf8(application.getTransform().getLabel()))
          .build();
    }
  }

  @AutoService(TransformPayloadTranslatorRegistrar.class)
  public static class CustomTranslatedRegistrar implements TransformPayloadTranslatorRegistrar {
    @Override
    @SuppressWarnings("rawtypes")
    public Map<? extends Class<? extends PTransform>, ? extends TransformPayloadTranslator>
        getTransformPayloadTranslators() {
      return ImmutableMap.<Class<? extends PTransform>, TransformPayloadTranslator>builder()
          .put(CustomTranslatedSchemaTransform.class, new CustomTranslatedPayloadTranslator())
          .build();
    }
  }

  private static class DirectRowSchemaTransformProvider implements SchemaTransformProvider {
    private static final String IDENTIFIER = "beam:schematransform:test:direct_row:v1";

    @Override
    public String identifier() {
      return IDENTIFIER;
    }

    @Override
    public Schema configurationSchema() {
      // Intentionally unsorted to verify non-TypedSchemaTransformProvider schema ordering is kept.
      return Schema.of(
          Field.of("query", FieldType.STRING), Field.nullable("dialect", FieldType.STRING));
    }

    @Override
    public SchemaTransform from(Row configuration) {
      return new SchemaTransform() {
        @Override
        public PCollectionRowTuple expand(PCollectionRowTuple input) {
          return input;
        }
      }.withSchemaTransformMetadata(identifier(), configuration);
    }
  }

  private static List<RunnerApi.PTransform> findSchemaTransformsByIdentifier(
      RunnerApi.Pipeline pipelineProto, String identifier) {
    return pipelineProto.getComponents().getTransformsMap().values().stream()
        .filter(
            tr -> {
              FunctionSpec spec = tr.getSpec();
              if (!BeamUrns.getUrn(SCHEMA_TRANSFORM).equals(spec.getUrn())) {
                return false;
              }
              try {
                return identifier.equals(
                    SchemaTransformPayload.parseFrom(spec.getPayload()).getIdentifier());
              } catch (InvalidProtocolBufferException e) {
                throw new RuntimeException(e);
              }
            })
        .collect(Collectors.toList());
  }

  @Test
  public void testAutoPreservesPayloadForTypedProviderWithoutTranslator() throws IOException {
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
    List<RunnerApi.PTransform> matched =
        findSchemaTransformsByIdentifier(pipelineProto, provider.identifier());
    assertEquals(1, matched.size());

    RunnerApi.PTransform converted = matched.get(0);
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
    Row decodedRow = RowCoder.of(decodedSchema).decode(payload.getConfigurationRow().newInput());
    assertEquals(configRow, decodedRow);
  }

  @Test
  public void testToConfigRowPreservesPayloadForTypedConfig() throws IOException {
    Pipeline p = Pipeline.create();
    GenerateSequenceSchemaTransformProvider provider =
        new GenerateSequenceSchemaTransformProvider();
    GenerateSequenceConfiguration typedConfig =
        GenerateSequenceConfiguration.builder()
            .setStart(0L)
            .setEnd(5L)
            .setRate(
                GenerateSequenceConfiguration.Rate.builder()
                    .setElements(10L)
                    .setSeconds(2L)
                    .build())
            .build();

    Row configRow = provider.toConfigRow(typedConfig);
    assertEquals(provider.configurationSchema(), configRow.getSchema());

    PCollectionRowTuple.empty(p).apply("GenSeqTyped", provider.from(configRow));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> matched =
        findSchemaTransformsByIdentifier(pipelineProto, provider.identifier());
    assertEquals(1, matched.size());

    SchemaTransformPayload payload =
        SchemaTransformPayload.parseFrom(matched.get(0).getSpec().getPayload());
    Schema decodedSchema = SchemaTranslation.schemaFromProto(payload.getConfigurationSchema());
    Row decodedRow = RowCoder.of(decodedSchema).decode(payload.getConfigurationRow().newInput());
    assertEquals(configRow, decodedRow);
    assertEquals(Long.valueOf(0L), decodedRow.getInt64("start"));
    assertEquals(Long.valueOf(5L), decodedRow.getInt64("end"));
    Row rateRow = decodedRow.getRow("rate");
    assertEquals(Long.valueOf(10L), rateRow.getInt64("elements"));
    assertEquals(Long.valueOf(2L), rateRow.getInt64("seconds"));
  }

  @Test
  public void testAutoPreservesPayloadWithReorderedEquivalentConfigRow() throws IOException {
    Pipeline p = Pipeline.create();
    GenerateSequenceSchemaTransformProvider provider =
        new GenerateSequenceSchemaTransformProvider();
    // Provider schema is sorted: [end, rate, start]; pass fields in a different order.
    Schema reorderedSchema =
        Schema.of(
            Field.of("start", FieldType.INT64),
            Field.nullable("end", FieldType.INT64),
            Field.nullable(
                "rate",
                FieldType.row(
                    Schema.of(
                        Field.of("elements", FieldType.INT64),
                        Field.nullable("seconds", FieldType.INT64)))));
    Row reorderedRow =
        Row.withSchema(reorderedSchema)
            .withFieldValue("start", 2L)
            .withFieldValue("end", 8L)
            .withFieldValue("rate", null)
            .build();

    PCollectionRowTuple.empty(p).apply("GenSeqReordered", provider.from(reorderedRow));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> matched =
        findSchemaTransformsByIdentifier(pipelineProto, provider.identifier());
    assertEquals(1, matched.size());

    SchemaTransformPayload payload =
        SchemaTransformPayload.parseFrom(matched.get(0).getSpec().getPayload());
    Schema decodedSchema = SchemaTranslation.schemaFromProto(payload.getConfigurationSchema());
    assertTrue(decodedSchema.assignableTo(provider.configurationSchema()));
    Row decodedRow = RowCoder.of(decodedSchema).decode(payload.getConfigurationRow().newInput());
    assertEquals(Long.valueOf(2L), decodedRow.getInt64("start"));
    assertEquals(Long.valueOf(8L), decodedRow.getInt64("end"));
    assertNull(decodedRow.getRow("rate"));
  }

  @Test
  public void testAutoPreservesPayloadForDirectSchemaTransformProvider() throws IOException {
    Pipeline p = Pipeline.create();
    DirectRowSchemaTransformProvider provider = new DirectRowSchemaTransformProvider();
    Row configRow =
        Row.withSchema(provider.configurationSchema())
            .withFieldValue("query", "SELECT 1")
            .withFieldValue("dialect", "calcite")
            .build();

    PCollectionRowTuple.empty(p).apply("DirectRow", provider.from(configRow));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> matched =
        findSchemaTransformsByIdentifier(pipelineProto, provider.identifier());
    assertEquals(1, matched.size());

    RunnerApi.PTransform converted = matched.get(0);
    assertEquals(
        ByteString.copyFromUtf8(provider.identifier()),
        converted.getAnnotationsMap().get(BeamUrns.getConstant(SCHEMATRANSFORM_URN_KEY)));
    SchemaTransformPayload payload =
        SchemaTransformPayload.parseFrom(converted.getSpec().getPayload());
    Schema decodedSchema = SchemaTranslation.schemaFromProto(payload.getConfigurationSchema());
    assertEquals(provider.configurationSchema(), decodedSchema);
    assertEquals(
        configRow, RowCoder.of(decodedSchema).decode(payload.getConfigurationRow().newInput()));
  }

  @Test
  public void testRegisteredSchemaTransformPayloadTranslatorTakesPrecedence() throws IOException {
    Pipeline p = Pipeline.create();
    File tempFile = tmpFolder.newFile("test.tfrecord");
    TFRecordReadSchemaTransformProvider provider = new TFRecordReadSchemaTransformProvider();
    Row configRow =
        Row.withSchema(provider.configurationSchema())
            .withFieldValue("compression", "AUTO")
            .withFieldValue("error_handling", null)
            .withFieldValue("file_pattern", tempFile.getAbsolutePath())
            .withFieldValue("validate", true)
            .build();

    PCollectionRowTuple.empty(p).apply("TFRecordRead", provider.from(configRow));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> matched =
        findSchemaTransformsByIdentifier(pipelineProto, provider.identifier());
    assertEquals(1, matched.size());

    RunnerApi.PTransform converted = matched.get(0);
    // Registered SchemaTransformPayloadTranslator goes through KnownTransformPayloadTranslator,
    // which attaches SCHEMATRANSFORM_URN_KEY as well as CONFIG_ROW_KEY / CONFIG_ROW_SCHEMA_KEY.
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
  public void testRegisteredCustomPayloadTranslatorTakesPrecedenceOverDefault() {
    Pipeline p = Pipeline.create();
    CustomTranslatedProvider provider = new CustomTranslatedProvider();
    Row configRow =
        Row.withSchema(provider.configurationSchema()).withFieldValue("label", "hello").build();

    SchemaTransform transform = provider.from(configRow);
    // Metadata is attached by TypedSchemaTransformProvider.from(Row), yet the registered
    // TransformPayloadTranslator must still take precedence.
    assertEquals(provider.identifier(), transform.getSchemaTransformIdentifier());
    assertEquals(CUSTOM_TRANSLATED_URN, PTransformTranslation.urnForTransformOrNull(transform));

    PCollectionRowTuple.empty(p).apply("CustomTranslated", transform);

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    RunnerApi.PTransform converted =
        pipelineProto.getComponents().getTransformsMap().get("CustomTranslated");
    assertEquals(CUSTOM_TRANSLATED_URN, converted.getSpec().getUrn());
    assertEquals(ByteString.copyFromUtf8("hello"), converted.getSpec().getPayload());
    assertFalse(
        converted.getAnnotationsMap().containsKey(BeamUrns.getConstant(SCHEMATRANSFORM_URN_KEY)));
  }

  @Test
  public void testSchemaTransformWithoutMetadataOrTranslatorHasEmptySpec() {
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
        pipelineProto.getComponents().getTransformsMap().get("BareSchemaTransform");
    assertEquals("", converted.getSpec().getUrn());
    assertFalse(
        converted.getAnnotationsMap().containsKey(BeamUrns.getConstant(SCHEMATRANSFORM_URN_KEY)));
  }
}
