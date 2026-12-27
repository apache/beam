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
package org.apache.beam.sdk.io.gcp.spanner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.SpannerOptions;
import com.google.spanner.v1.DirectedReadOptions;
import org.apache.beam.sdk.extensions.gcp.auth.TestCredential;
import org.apache.beam.sdk.options.ValueProvider.StaticValueProvider;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

@RunWith(JUnit4.class)
public class SpannerAccessorTest {

  private FakeServiceFactory serviceFactory;

  @Before
  public void setUp() throws Exception {

    serviceFactory = new FakeServiceFactory();
  }

  @Test
  public void testCreateOnlyOnce() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    SpannerAccessor acc1 = SpannerAccessor.getOrCreate(config1);
    SpannerAccessor acc2 = SpannerAccessor.getOrCreate(config1);
    SpannerAccessor acc3 = SpannerAccessor.getOrCreate(config1);

    acc1.close();
    acc2.close();
    acc3.close();

    // getDatabaseClient and close() only called once.
    verify(serviceFactory.mockSpanner(), times(1))
        .getDatabaseClient(DatabaseId.of("project", "test1", "test1"));
    verify(serviceFactory.mockSpanner(), times(1)).close();
  }

  @Test
  public void testRefCountedSpannerAccessorDifferentDbsOnlyOnce() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();
    SpannerConfig config2 =
        config1.toBuilder()
            .setInstanceId(StaticValueProvider.of("test2"))
            .setDatabaseId(StaticValueProvider.of("test2"))
            .build();

    SpannerAccessor acc1a = SpannerAccessor.getOrCreate(config1);
    SpannerAccessor acc1b = SpannerAccessor.getOrCreate(config1);

    SpannerAccessor acc2a = SpannerAccessor.getOrCreate(config2);
    SpannerAccessor acc2b = SpannerAccessor.getOrCreate(config2);

    acc1a.close();
    acc2a.close();
    acc1b.close();
    acc2b.close();

    // getDatabaseClient called once each for the separate instances.
    verify(serviceFactory.mockSpanner(), times(1))
        .getDatabaseClient(eq(DatabaseId.of("project", "test1", "test1")));
    verify(serviceFactory.mockSpanner(), times(1))
        .getDatabaseClient(eq(DatabaseId.of("project", "test2", "test2")));
    verify(serviceFactory.mockSpanner(), times(2)).close();
  }

  @Test
  public void testCreateWithValidDatabaseRole() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .setDatabaseRole(StaticValueProvider.of("test-role"))
            .build();

    SpannerAccessor acc1 = SpannerAccessor.getOrCreate(config1);
    acc1.close();

    // getDatabaseClient and close() only called once.
    verify(serviceFactory.mockSpanner(), times(1))
        .getDatabaseClient(DatabaseId.of("project", "test1", "test1"));
    verify(serviceFactory.mockSpanner(), times(1)).close();
  }

  @Test
  public void testCreateWithEmptyDatabaseRole() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .setDatabaseRole(StaticValueProvider.of(""))
            .build();

    SpannerAccessor acc1 = SpannerAccessor.getOrCreate(config1);
    acc1.close();

    // getDatabaseClient and close() only called once.
    verify(serviceFactory.mockSpanner(), times(1))
        .getDatabaseClient(DatabaseId.of("project", "test1", "test1"));
    verify(serviceFactory.mockSpanner(), times(1)).close();
  }

  @Test
  public void testBuildSpannerOptionsWithCredential() {
    TestCredential testCredential = new TestCredential();
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test-instance"))
            .setDatabaseId(StaticValueProvider.of("test-db"))
            .setDatabaseRole(StaticValueProvider.of("test-role"))
            .setCredentials(StaticValueProvider.of(testCredential))
            .build();

    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals("project", options.getProjectId());
    assertEquals("test-role", options.getDatabaseRole());
    assertEquals(testCredential, options.getCredentials());
  }

  private static final String DEFAULT_HOST = "https://batch-spanner.googleapis.com/";

  @Test
  public void testBuildSpannerOptionsWithNoHost() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    assertEquals(DEFAULT_HOST, config1.getHostValue());
    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(DEFAULT_HOST, options.getHost());
  }

  @Test
  public void testBuildSpannerOptionsWithNullHost() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setHost((StaticValueProvider<String>) null)
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    assertEquals(DEFAULT_HOST, config1.getHostValue());
    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(DEFAULT_HOST, options.getHost());
  }

  @Test
  public void testBuildSpannerOptionsWithNullHostValue() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setHost(StaticValueProvider.of((String) null))
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    assertEquals(DEFAULT_HOST, config1.getHostValue());
    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(DEFAULT_HOST, options.getHost());
  }

  @Test
  public void testBuildSpannerOptionsWithEmptyHost() {
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setHost(StaticValueProvider.of(""))
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    assertEquals(DEFAULT_HOST, config1.getHostValue());
    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(DEFAULT_HOST, options.getHost());
  }

  @Test
  public void testBuildSpannerOptionsWithCustomHost() {
    final String host = "https://alternative-host.example.org";
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setHost(StaticValueProvider.of(host))
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    assertEquals(host, config1.getHostValue());
    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(host, options.getHost());
  }

  @Test
  public void testBuildSpannerOptionsWithDirectedReadOptions() {
    DirectedReadOptions directedReadOptions =
        DirectedReadOptions.newBuilder()
            .setIncludeReplicas(
                DirectedReadOptions.IncludeReplicas.newBuilder()
                    .addReplicaSelections(
                        DirectedReadOptions.ReplicaSelection.newBuilder()
                            .setLocation("us-central1")
                            .setType(DirectedReadOptions.ReplicaSelection.Type.READ_ONLY)))
            .build();
    SpannerConfig config1 =
        SpannerConfig.create().toBuilder()
            .setServiceFactory(serviceFactory)
            .setDirectedReadOptions(StaticValueProvider.of(directedReadOptions))
            .setProjectId(StaticValueProvider.of("project"))
            .setInstanceId(StaticValueProvider.of("test1"))
            .setDatabaseId(StaticValueProvider.of("test1"))
            .build();

    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(directedReadOptions, options.getDirectedReadOptions());
  }

  @Test
  public void testBuildSpannerOptionsWithDirectedReadOptionsJson() {
    String jsonString =
        "{\"includeReplicas\":{\"replicaSelections\":[{\"location\":\"us-east1\",\"type\":\"READ_WRITE\"}]}}";
    SpannerConfig config1 =
        SpannerConfig.create()
            .withServiceFactory(serviceFactory)
            .withProjectId("project")
            .withInstanceId("test1")
            .withDatabaseId("test1")
            .withDirectedReadOptions(jsonString);

    SpannerOptions options = SpannerAccessor.buildSpannerOptions(config1);
    assertEquals(
        DirectedReadOptions.ReplicaSelection.Type.READ_WRITE,
        options.getDirectedReadOptions().getIncludeReplicas().getReplicaSelections(0).getType());
    assertEquals(
        "us-east1",
        options
            .getDirectedReadOptions()
            .getIncludeReplicas()
            .getReplicaSelections(0)
            .getLocation());
  }

  @Test
  public void testDifferentProjectsWithSameDatabaseNames() {
    serviceFactory = spy(serviceFactory);
    FakeServiceFactory metadataService = new FakeServiceFactory();
    DatabaseAdminClient sourceAdmin = mock(DatabaseAdminClient.class);
    DatabaseAdminClient metadataAdmin = mock(DatabaseAdminClient.class);
    when(serviceFactory.mockSpanner().getDatabaseAdminClient()).thenReturn(sourceAdmin);
    when(metadataService.mockSpanner().getDatabaseAdminClient()).thenReturn(metadataAdmin);
    doAnswer(
            invocation -> {
              String project = ((SpannerOptions) invocation.getArgument(0)).getProjectId();
              if ("source-project".equals(project)) {
                return serviceFactory.mockSpanner();
              }
              assertEquals("metadata-project", project);
              return metadataService.mockSpanner();
            })
        .when(serviceFactory)
        .create(any(SpannerOptions.class));
    SpannerConfig source =
        SpannerConfig.create()
            .withProjectId("source-project")
            .withInstanceId("instance")
            .withDatabaseId("database")
            .withServiceFactory(serviceFactory);
    SpannerConfig metadata = source.withProjectId("metadata-project");
    SpannerAccessor sourceAccessor = SpannerAccessor.getOrCreate(source);
    SpannerAccessor metadataAccessor = SpannerAccessor.getOrCreate(metadata);
    try {
      assertNotSame(sourceAccessor, metadataAccessor);
      assertSame(serviceFactory.mockDatabaseClient(), sourceAccessor.getDatabaseClient());
      assertSame(metadataService.mockDatabaseClient(), metadataAccessor.getDatabaseClient());
      assertSame(sourceAdmin, sourceAccessor.getDatabaseAdminClient());
      assertSame(metadataAdmin, metadataAccessor.getDatabaseAdminClient());
      assertEquals("source-project", SpannerAccessor.buildSpannerOptions(source).getProjectId());
      assertEquals(
          "metadata-project", SpannerAccessor.buildSpannerOptions(metadata).getProjectId());
      SpannerAccessor reused = SpannerAccessor.getOrCreate(metadata);
      try {
        assertSame(metadataAccessor, reused);
      } finally {
        reused.close();
      }
      verify(serviceFactory.mockSpanner())
          .getDatabaseClient(DatabaseId.of("source-project", "instance", "database"));
      verify(metadataService.mockSpanner())
          .getDatabaseClient(DatabaseId.of("metadata-project", "instance", "database"));
      ArgumentCaptor<SpannerOptions> options = ArgumentCaptor.forClass(SpannerOptions.class);
      verify(serviceFactory, times(2)).create(options.capture());
      assertEquals("source-project", options.getAllValues().get(0).getProjectId());
      assertEquals("metadata-project", options.getAllValues().get(1).getProjectId());
      // Each accessor obtains administration from its own project-scoped Spanner service.
      verify(serviceFactory.mockSpanner()).getDatabaseAdminClient();
      verify(metadataService.mockSpanner()).getDatabaseAdminClient();
    } finally {
      sourceAccessor.close();
      metadataAccessor.close();
    }
  }
}
