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
package org.apache.beam.sdk.util.construction;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import java.nio.charset.StandardCharsets;
import org.apache.beam.model.expansion.v1.ExpansionApi;
import org.apache.beam.model.pipeline.v1.Endpoints;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link ExternalTranslation}. */
@RunWith(JUnit4.class)
public class ExternalTranslationTest {
  @Test
  public void testTranslation() {
    Pipeline p = TestPipeline.create();
    TestExpansionServiceClientFactory clientFactory = new TestExpansionServiceClientFactory();
    p.apply(External.of("", new byte[] {}, "", clientFactory));
    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    assertThat(
        pipelineProto.getRequirementsList(),
        containsInAnyOrder(clientFactory.response.getRequirementsList().toArray()));
    assertThat(
        pipelineProto.getComponents().getPcollectionsMap().keySet(),
        containsInAnyOrder(
            clientFactory.response.getComponents().getPcollectionsMap().keySet().toArray()));
    assertThat(
        pipelineProto.getComponents().getTransformsMap().keySet(),
        hasItems(
            clientFactory
                .response
                .getComponents()
                .getTransformsMap()
                .keySet()
                .toArray(new String[0])));
  }

  @Test
  public void testAnnotationsAndDisplayDataPreserved() {
    RunnerApi.DisplayData expandedRootDisplayData =
        Iterables.getOnlyElement(
            DisplayDataTranslation.toProto(
                DisplayData.from(
                    builder -> builder.add(DisplayData.item("expandedRootKey", "expandedVal")))));
    RunnerApi.DisplayData nestedDisplayData =
        Iterables.getOnlyElement(
            DisplayDataTranslation.toProto(
                DisplayData.from(
                    builder -> builder.add(DisplayData.item("nestedKey", "nestedVal")))));

    ExpansionServiceClientFactory clientFactory =
        new ExpansionServiceClientFactory() {
          @Override
          public ExpansionServiceClient getExpansionServiceClient(
              Endpoints.ApiServiceDescriptor endpoint) {
            return new ExpansionServiceClient() {
              @Override
              public ExpansionApi.ExpansionResponse expand(ExpansionApi.ExpansionRequest request) {
                Pipeline expandedPipeline = TestPipeline.create();
                expandedPipeline.apply(Create.of(1, 2, 3));
                SdkComponents sdkComponents =
                    SdkComponents.create(expandedPipeline.getOptions())
                        .withNewIdPrefix(request.getNamespace());
                RunnerApi.Pipeline expandedProto =
                    PipelineTranslation.toProto(expandedPipeline, sdkComponents);
                String rootId = Iterables.getOnlyElement(expandedProto.getRootTransformIdsList());
                RunnerApi.Components.Builder componentsBuilder =
                    expandedProto.getComponents().toBuilder();

                RunnerApi.PTransform rootTransform =
                    componentsBuilder.getTransformsOrThrow(rootId).toBuilder()
                        .setUniqueName(rootId)
                        .putAnnotations(
                            "schematransform_urn",
                            ByteString.copyFromUtf8("beam:schematransform:test:v1"))
                        .putAnnotations(
                            "shared_key", ByteString.copyFromUtf8("from_expansion_service"))
                        .addDisplayData(expandedRootDisplayData)
                        .build();
                componentsBuilder.removeTransforms(rootId);

                String nestedId = rootTransform.getSubtransforms(0);
                RunnerApi.PTransform nestedTransform =
                    componentsBuilder.getTransformsOrThrow(nestedId).toBuilder()
                        .putAnnotations(
                            "nested_annotation", ByteString.copyFromUtf8("nested_value"))
                        .addDisplayData(nestedDisplayData)
                        .build();
                componentsBuilder.putTransforms(nestedId, nestedTransform);

                return ExpansionApi.ExpansionResponse.newBuilder()
                    .setComponents(componentsBuilder.build())
                    .setTransform(rootTransform)
                    .addAllRequirements(expandedProto.getRequirementsList())
                    .build();
              }

              @Override
              public ExpansionApi.DiscoverSchemaTransformResponse discover(
                  ExpansionApi.DiscoverSchemaTransformRequest request) {
                return null;
              }

              @Override
              public void close() throws Exception {}
            };
          }

          @Override
          public void close() throws Exception {}
        };

    Pipeline p = TestPipeline.create();
    PTransform<PBegin, PCollection<Integer>> externalTransform =
        External.<PBegin, Integer>of("", new byte[] {}, "", clientFactory)
            .addAnnotation("local_key", "local_value".getBytes(StandardCharsets.UTF_8))
            .addAnnotation("shared_key", "from_local".getBytes(StandardCharsets.UTF_8))
            .setDisplayData(ImmutableList.of(DisplayData.item("localRootKey", "localRootVal")));
    p.apply(externalTransform);

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    String translatedRootId = Iterables.getOnlyElement(pipelineProto.getRootTransformIdsList());
    RunnerApi.PTransform translatedRoot =
        pipelineProto.getComponents().getTransformsOrThrow(translatedRootId);

    // Root annotations from both expansion service and local ExpandableTransform are preserved;
    // local annotations override expansion-service annotations on key collision.
    assertThat(
        translatedRoot.getAnnotationsMap().get("schematransform_urn"),
        equalTo(ByteString.copyFromUtf8("beam:schematransform:test:v1")));
    assertThat(
        translatedRoot.getAnnotationsMap().get("local_key"),
        equalTo(ByteString.copyFromUtf8("local_value")));
    assertThat(
        translatedRoot.getAnnotationsMap().get("shared_key"),
        equalTo(ByteString.copyFromUtf8("from_local")));

    // Root display data from both expansion service and local ExpandableTransform are preserved.
    RunnerApi.DisplayData expectedLocalRootDisplayData =
        Iterables.getOnlyElement(
            DisplayDataTranslation.toProto(DisplayData.from(externalTransform)));
    assertThat(translatedRoot.getDisplayDataList(), hasItem(expandedRootDisplayData));
    assertThat(translatedRoot.getDisplayDataList(), hasItem(expectedLocalRootDisplayData));

    // Nested expanded subtransform annotations and display data are preserved.
    String translatedNestedId = translatedRoot.getSubtransforms(0);
    RunnerApi.PTransform translatedNested =
        pipelineProto.getComponents().getTransformsOrThrow(translatedNestedId);
    assertThat(
        translatedNested.getAnnotationsMap().get("nested_annotation"),
        equalTo(ByteString.copyFromUtf8("nested_value")));
    assertThat(translatedNested.getDisplayDataList(), hasItem(nestedDisplayData));
  }

  static class TestExpansionServiceClientFactory implements ExpansionServiceClientFactory {
    ExpansionApi.ExpansionResponse response;

    @Override
    public ExpansionServiceClient getExpansionServiceClient(
        Endpoints.ApiServiceDescriptor endpoint) {
      return new ExpansionServiceClient() {
        @Override
        public ExpansionApi.ExpansionResponse expand(ExpansionApi.ExpansionRequest request) {
          Pipeline p = TestPipeline.create();
          p.apply(Create.of(1, 2, 3));
          SdkComponents sdkComponents =
              SdkComponents.create(p.getOptions()).withNewIdPrefix(request.getNamespace());
          RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p, sdkComponents);
          String transformId = Iterables.getOnlyElement(pipelineProto.getRootTransformIdsList());
          RunnerApi.Components components = pipelineProto.getComponents();
          ImmutableList.Builder<String> requirementsBuilder = ImmutableList.builder();
          requirementsBuilder.addAll(pipelineProto.getRequirementsList());
          requirementsBuilder.add("ExternalTranslationTest_Requirement_URN");
          response =
              ExpansionApi.ExpansionResponse.newBuilder()
                  .setComponents(components)
                  .setTransform(
                      components.getTransformsOrThrow(transformId).toBuilder()
                          .setUniqueName(transformId))
                  .addAllRequirements(requirementsBuilder.build())
                  .build();
          return response;
        }

        @Override
        public ExpansionApi.DiscoverSchemaTransformResponse discover(
            ExpansionApi.DiscoverSchemaTransformRequest request) {
          return null;
        }

        @Override
        public void close() throws Exception {
          // do nothing
        }
      };
    }

    @Override
    public void close() throws Exception {
      // do nothing
    }
  }
}
