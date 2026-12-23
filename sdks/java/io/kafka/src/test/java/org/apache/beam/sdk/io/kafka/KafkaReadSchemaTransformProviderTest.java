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
package org.apache.beam.sdk.io.kafka;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.io.ByteStreams;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.utils.YamlUtils;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.MockedConstruction;

/** Tests for {@link KafkaReadSchemaTransformProvider}. */
@RunWith(JUnit4.class)
public class KafkaReadSchemaTransformProviderTest {
  private static final String AVRO_SCHEMA =
      "{\"type\":\"record\",\"namespace\":\"com.example\","
          + "\"name\":\"FullName\",\"fields\":[{\"name\":\"first\",\"type\":\"string\"},"
          + "{\"name\":\"last\",\"type\":\"string\"}]}";

  private static final String PROTO_SCHEMA =
      "syntax = \"proto3\";\n"
          + "\n"
          + "message MyMessage {\n"
          + "  int32 id = 1;\n"
          + "  string name = 2;\n"
          + "  bool active = 3;\n"
          + "\n"
          + "  // Nested field\n\n"
          + "  message Address {\n"
          + "    string street = 1;\n"
          + "    string city = 2;\n"
          + "    string state = 3;\n"
          + "    string zip_code = 4;\n"
          + "  }\n"
          + "\n"
          + "  Address address = 4;\n"
          + "}";

  @Test
  public void testValidConfigurations() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          KafkaReadSchemaTransformConfiguration.builder()
              .setFormat("UNUSUAL_FORMAT")
              .setTopic("a_valid_topic")
              .setBootstrapServers("a_valid_server")
              .build()
              .validate();
        });

    assertThrows(
        IllegalStateException.class,
        () -> {
          KafkaReadSchemaTransformConfiguration.builder()
              .setFormat("UNUSUAL_FORMAT")
              // .setTopic("a_valid_topic")  // Topic is mandatory
              .setBootstrapServers("a_valid_server")
              .build()
              .validate();
        });

    assertThrows(
        IllegalStateException.class,
        () -> {
          KafkaReadSchemaTransformConfiguration.builder()
              .setFormat("UNUSUAL_FORMAT")
              .setTopic("a_valid_topic")
              // .setBootstrapServers("a_valid_server")  // Bootstrap server is mandatory
              .build()
              .validate();
        });
  }

  @Test
  public void testFindTransformAndMakeItWork() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    SchemaTransformProvider kafkaProvider = providers.get(0);
    assertEquals(kafkaProvider.outputCollectionNames(), Lists.newArrayList("output", "errors"));
    assertEquals(kafkaProvider.inputCollectionNames(), Lists.newArrayList());

    assertEquals(
        Sets.newHashSet(
            "bootstrap_servers",
            "topic",
            "schema",
            "auto_offset_reset_config",
            "consumer_config_updates",
            "format",
            "confluent_schema_registry_subject",
            "confluent_schema_registry_url",
            "error_handling",
            "file_descriptor_path",
            "message_name",
            "max_read_time_seconds",
            "redistributed",
            "allow_duplicates",
            "offset_deduplication",
            "redistribute_num_keys",
            "redistribute_by_record_key",
            "with_gcp_adc",
            "num_partitions"),
        kafkaProvider.configurationSchema().getFields().stream()
            .map(field -> field.getName())
            .collect(Collectors.toSet()));
  }

  @Test
  public void testBuildTransformWithAvroSchema() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setFormat("AVRO")
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setSchema(AVRO_SCHEMA)
            .build());
  }

  @Test
  public void testBuildTransformWithAvroSchemaRegistry() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setFormat("AVRO")
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setConfluentSchemaRegistryUrl("anyschemaregistryurl")
            .setConfluentSchemaRegistrySubject("anysubject")
            .build());
  }

  @Test
  public void testBuildTransformWithJsonSchema() throws IOException {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setFormat("JSON")
            .setSchema(
                new String(
                    ByteStreams.toByteArray(
                        Objects.requireNonNull(
                            getClass().getResourceAsStream("/json-schema/basic_json_schema.json"))),
                    StandardCharsets.UTF_8))
            .build());
  }

  @Test
  public void testBuildTransformWithRawFormat() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setFormat("RAW")
            .build());
  }

  @Test
  public void testBuildTransformWithStringFormat() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setFormat("STRING")
            .build());
  }

  @Test
  public void testBuildTransformWithProtoFormat() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);

    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setFormat("PROTO")
            .setMessageName("MyMessage")
            .setFileDescriptorPath(
                Objects.requireNonNull(
                        getClass().getResource("/proto_byte/file_descriptor/proto_byte_utils.pb"))
                    .getPath())
            .build());
  }

  @Test
  public void testBuildTransformWithProtoFormatWrongMessageName() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    SchemaTransform transform =
        kafkaProvider.from(
            KafkaReadSchemaTransformConfiguration.builder()
                .setTopic("anytopic")
                .setBootstrapServers("anybootstrap")
                .setFormat("PROTO")
                .setMessageName("MyOtherMessage")
                .setFileDescriptorPath(
                    Objects.requireNonNull(
                            getClass()
                                .getResource("/proto_byte/file_descriptor/proto_byte_utils.pb"))
                        .getPath())
                .build());

    assertThrows(
        NullPointerException.class,
        () -> transform.expand(PCollectionRowTuple.empty(Pipeline.create())));
  }

  @Test
  public void testBuildTransformWithProtoSchemaFormat() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);

    kafkaProvider.from(
        KafkaReadSchemaTransformConfiguration.builder()
            .setTopic("anytopic")
            .setBootstrapServers("anybootstrap")
            .setFormat("PROTO")
            .setMessageName("MyMessage")
            .setSchema(PROTO_SCHEMA)
            .build());
  }

  @Test
  public void testBuildTransformWithoutProtoSchemaFormat() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);
    SchemaTransform transform =
        kafkaProvider.from(
            KafkaReadSchemaTransformConfiguration.builder()
                .setTopic("anytopic")
                .setBootstrapServers("anybootstrap")
                .setFormat("PROTO")
                .setMessageName("MyMessage")
                .build());

    assertThrows(
        IllegalArgumentException.class,
        () -> transform.expand(PCollectionRowTuple.empty(Pipeline.create())));
  }

  @Test
  public void testBuildTransformWithManaged() {
    List<String> configs =
        Arrays.asList(
            "topic: topic_1\n" + "bootstrap_servers: some bootstrap\n" + "format: RAW",
            "topic: topic_2\n" + "bootstrap_servers: some bootstrap\n" + "format: STRING",
            "topic: topic_3\n"
                + "bootstrap_servers: some bootstrap\n"
                + "schema: '{\"type\":\"record\",\"name\":\"my_record\",\"fields\":[{\"name\":\"bool\",\"type\":\"boolean\"}]}'",
            "topic: topic_4\n"
                + "bootstrap_servers: some bootstrap\n"
                + "confluent_schema_registry_url: some-url\n"
                + "confluent_schema_registry_subject: some-subject\n"
                + "format: RAW",
            "topic: topic_5\n"
                + "bootstrap_servers: some bootstrap\n"
                + "format: PROTO\n"
                + "schema: '"
                + PROTO_SCHEMA
                + "'\n"
                + "message_name: MyMessage",
            "topic: topic_6\n"
                + "bootstrap_servers: some bootstrap\n"
                + "format: RAW\n"
                + "with_gcp_adc: true\n"
                + "num_partitions: 3\n"
                + "redistributed: true\n"
                + "redistribute_num_keys: 10\n"
                + "allow_duplicates: false\n"
                + "offset_deduplication: true\n"
                + "redistribute_by_record_key: true",
            "topic: topic_7\n"
                + "bootstrap_servers: some bootstrap\n"
                + "format: AVRO\n"
                + "schema:\n"
                + "  type: record\n"
                + "  name: my_record\n"
                + "  fields:\n"
                + "    - name: bool\n"
                + "      type: boolean",
            "topic: topic_8\n"
                + "bootstrap_servers: some bootstrap\n"
                + "format: JSON\n"
                + "schema:\n"
                + "  type: \"object\"\n"
                + "  properties:\n"
                + "    value: { type: \"string\" }\n"
                + "auto_offset_reset_config: earliest");

    try (MockedConstruction<CachedSchemaRegistryClient> registry =
        mockConstruction(
            CachedSchemaRegistryClient.class,
            (client, context) -> {
              assertEquals("some-url", context.arguments().get(0));
              when(client.getLatestSchemaMetadata("some-subject"))
                  .thenReturn(new SchemaMetadata(1, 1, AVRO_SCHEMA));
            })) {
      for (String config : configs) {
        Managed.read(Managed.KAFKA)
            .withConfig(YamlUtils.yamlStringToMap(config))
            .expand(PBegin.in(Pipeline.create()));
      }
      assertFalse("Expected topic_4 to use the schema registry", registry.constructed().isEmpty());
    }
  }

  @Test
  public void testBuildTransformWithNumPartitions() {
    KafkaReadSchemaTransformProvider kafkaProvider = new KafkaReadSchemaTransformProvider();
    SchemaTransform transformWithPartitions =
        kafkaProvider.from(
            KafkaReadSchemaTransformConfiguration.builder()
                .setTopic("anytopic")
                .setBootstrapServers("anybootstrap")
                .setFormat("RAW")
                .setNumPartitions(3)
                .build());
    Pipeline pipelineWithPartitions = Pipeline.create();
    transformWithPartitions.expand(PCollectionRowTuple.empty(pipelineWithPartitions));
    AtomicReference<KafkaIO.Read<?, ?>> readWithPartitions = new AtomicReference<>();
    pipelineWithPartitions.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
            if (node.getTransform() instanceof KafkaIO.Read) {
              readWithPartitions.set((KafkaIO.Read<?, ?>) node.getTransform());
            }
            return CompositeBehavior.ENTER_TRANSFORM;
          }
        });
    assertNotNull(readWithPartitions.get());
    assertEquals(
        Arrays.asList(
            new TopicPartition("anytopic", 0),
            new TopicPartition("anytopic", 1),
            new TopicPartition("anytopic", 2)),
        readWithPartitions.get().getTopicPartitions());
    assertTrue(
        readWithPartitions.get().getTopics() == null
            || readWithPartitions.get().getTopics().isEmpty());
  }

  @Test
  public void testBuildTransformWithRedistribute() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == KafkaReadSchemaTransformProvider.class)
            .collect(Collectors.toList());
    KafkaReadSchemaTransformProvider kafkaProvider =
        (KafkaReadSchemaTransformProvider) providers.get(0);

    SchemaTransform validTransform =
        kafkaProvider.from(
            KafkaReadSchemaTransformConfiguration.builder()
                .setTopic("anytopic")
                .setBootstrapServers("anybootstrap")
                .setFormat("RAW")
                .setRedistributed(true)
                .setRedistributeNumKeys(10)
                .setAllowDuplicates(false)
                .setOffsetDeduplication(true)
                .setRedistributeByRecordKey(true)
                .build());
    validTransform.expand(PCollectionRowTuple.empty(Pipeline.create()));

    SchemaTransform invalidTransform =
        kafkaProvider.from(
            KafkaReadSchemaTransformConfiguration.builder()
                .setTopic("anytopic")
                .setBootstrapServers("anybootstrap")
                .setFormat("RAW")
                .setRedistributeNumKeys(10)
                .build());
    assertThrows(
        IllegalStateException.class,
        () -> invalidTransform.expand(PCollectionRowTuple.empty(Pipeline.create())));
  }

  // This test verifies that the schema for KafkaReadSchemaTransformConfiguration is correctly
  // generated. This schema is used when KafkaReadSchemaTransformConfiguration are
  // serialized/deserialized with
  // SchemaCoder.
  @Test
  public void testKafkaReadSchemaTransformConfigurationSchema() throws NoSuchSchemaException {
    Schema schema =
        SchemaRegistry.createDefault().getSchema(KafkaReadSchemaTransformConfiguration.class);

    assertEquals(19, schema.getFieldCount());

    // Check field name, type, and nullability. Descriptions are not checked as they are not
    // critical for serialization.
    assertEquals(
        Schema.Field.of("bootstrapServers", Schema.FieldType.STRING)
            .withDescription(schema.getField(0).getDescription()),
        schema.getField(0));

    assertEquals(
        Schema.Field.nullable("confluentSchemaRegistryUrl", Schema.FieldType.STRING)
            .withDescription(schema.getField(1).getDescription()),
        schema.getField(1));

    assertEquals(
        Schema.Field.nullable("format", Schema.FieldType.STRING)
            .withDescription(schema.getField(2).getDescription()),
        schema.getField(2));

    assertEquals(
        Schema.Field.nullable("confluentSchemaRegistrySubject", Schema.FieldType.STRING)
            .withDescription(schema.getField(3).getDescription()),
        schema.getField(3));

    assertEquals(
        Schema.Field.nullable("schema", Schema.FieldType.STRING)
            .withDescription(schema.getField(4).getDescription()),
        schema.getField(4));

    assertEquals(
        Schema.Field.nullable("fileDescriptorPath", Schema.FieldType.STRING)
            .withDescription(schema.getField(5).getDescription()),
        schema.getField(5));

    assertEquals(
        Schema.Field.nullable("messageName", Schema.FieldType.STRING)
            .withDescription(schema.getField(6).getDescription()),
        schema.getField(6));

    assertEquals(
        Schema.Field.nullable("autoOffsetResetConfig", Schema.FieldType.STRING)
            .withDescription(schema.getField(7).getDescription()),
        schema.getField(7));

    assertEquals(
        Schema.Field.nullable(
                "consumerConfigUpdates",
                Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.STRING))
            .withDescription(schema.getField(8).getDescription()),
        schema.getField(8));

    assertEquals(
        Schema.Field.of("topic", Schema.FieldType.STRING)
            .withDescription(schema.getField(9).getDescription()),
        schema.getField(9));

    assertEquals(
        Schema.Field.nullable("maxReadTimeSeconds", Schema.FieldType.INT32)
            .withDescription(schema.getField(10).getDescription()),
        schema.getField(10));

    Schema actualRowSchemaForErrorHandling = schema.getField(11).getType().getRowSchema();

    assertEquals(
        Schema.Field.nullable(
                "errorHandling",
                Schema.FieldType.row(
                    Schema.of(
                        Schema.Field.of("output", Schema.FieldType.STRING)
                            .withDescription(
                                actualRowSchemaForErrorHandling.getField(0).getDescription()))))
            .withDescription(schema.getField(11).getDescription()),
        schema.getField(11));

    assertEquals(
        Schema.Field.nullable("redistributed", Schema.FieldType.BOOLEAN)
            .withDescription(schema.getField(12).getDescription()),
        schema.getField(12));

    assertEquals(
        Schema.Field.nullable("allowDuplicates", Schema.FieldType.BOOLEAN)
            .withDescription(schema.getField(13).getDescription()),
        schema.getField(13));

    assertEquals(
        Schema.Field.nullable("redistributeNumKeys", Schema.FieldType.INT32)
            .withDescription(schema.getField(14).getDescription()),
        schema.getField(14));

    assertEquals(
        Schema.Field.nullable("offsetDeduplication", Schema.FieldType.BOOLEAN)
            .withDescription(schema.getField(15).getDescription()),
        schema.getField(15));

    assertEquals(
        Schema.Field.nullable("redistributeByRecordKey", Schema.FieldType.BOOLEAN)
            .withDescription(schema.getField(16).getDescription()),
        schema.getField(16));

    assertEquals(
        Schema.Field.nullable("withGcpAdc", Schema.FieldType.BOOLEAN)
            .withDescription(schema.getField(17).getDescription()),
        schema.getField(17));

    assertEquals(
        Schema.Field.nullable("numPartitions", Schema.FieldType.INT32)
            .withDescription(schema.getField(18).getDescription()),
        schema.getField(18));
  }
}
