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
package org.apache.beam.sdk.io.aws2.options;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static software.amazon.awssdk.core.SdkSystemSetting.AWS_REGION;

import java.net.URI;
import java.util.function.Supplier;
import org.apache.beam.sdk.io.aws2.auth.FakeSecretRegistrar;
import org.apache.beam.sdk.io.aws2.auth.SecretCredentialsProvider;
import org.apache.beam.sdk.io.aws2.common.HttpClientConfiguration;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.util.construction.PipelineOptionsTranslation;
import org.junit.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;

public class AwsOptionsTest {

  private AwsOptions serializeDeserialize(AwsOptions opts) {
    return SerializationTestUtil.serializeDeserialize(PipelineOptions.class, opts)
        .as(AwsOptions.class);
  }

  private AwsOptions create(String... args) {
    return PipelineOptionsFactory.fromArgs(args).as(AwsOptions.class);
  }

  @Test
  public void testSerializeDeserializeDefaults() {
    AwsOptions options = create();

    // trigger factories
    assertThat(withRegionProperty(Region.US_WEST_1, () -> options.getAwsRegion()))
        .isEqualTo(Region.US_WEST_1);
    assertThat(options.getAwsCredentialsProvider())
        .isEqualTo(DefaultCredentialsProvider.create()); // by instance

    AwsOptions copy = serializeDeserialize(options);
    assertThat(copy.getAwsRegion()).isEqualTo(options.getAwsRegion());
    assertThat(copy.getAwsCredentialsProvider())
        .isEqualTo(options.getAwsCredentialsProvider()); // by instance

    assertThat(copy.getEndpoint()).isNull();
    assertThat(options.getEndpoint()).isNull();

    assertThat(copy.getProxyConfiguration()).isNull();
    assertThat(options.getProxyConfiguration()).isNull();

    assertThat(copy.getHttpClientConfiguration()).isNull();
    assertThat(options.getHttpClientConfiguration()).isNull();
  }

  @Test
  public void testSetAwsRegion() {
    AwsOptions options = create("--awsRegion=us-west-1");
    assertThat(options.getAwsRegion()).isEqualTo(Region.US_WEST_1);
    assertThat(serializeDeserialize(options).getAwsRegion()).isEqualTo(Region.US_WEST_1);
  }

  @Test
  public void testSetAwsCredentialsProvider() {
    AwsOptions options =
        create(
            "--awsCredentialsProvider={\"@type\":\"StaticCredentialsProvider\",\"accessKeyId\":\"key\",\"secretAccessKey\":\"secret\"}");
    AwsCredentialsProvider expected =
        StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret"));
    assertThat(options.getAwsCredentialsProvider())
        .isEqualToComparingFieldByFieldRecursively(expected);
    assertThat(serializeDeserialize(options).getAwsCredentialsProvider())
        .isEqualToComparingFieldByFieldRecursively(expected);
  }

  @Test
  public void testSetEndpoint() {
    AwsOptions options = create("--endpoint=https://localhost:8080");
    assertThat(options.getEndpoint()).isEqualTo(URI.create("https://localhost:8080"));
    assertThat(serializeDeserialize(options).getEndpoint())
        .isEqualTo(URI.create("https://localhost:8080"));
  }

  @Test
  public void testSetProxyConfiguration() {
    AwsOptions options =
        create(
            "--proxyConfiguration={\"endpoint\":\"https://localhost:8080\", \"username\":\"user\", \"password\":\"pw\"}");
    ProxyConfiguration expected =
        ProxyConfiguration.builder()
            .endpoint(URI.create("https://localhost:8080"))
            .username("user")
            .password("pw")
            .build();
    assertThat(options.getProxyConfiguration())
        .isEqualToIgnoringGivenFields(expected, "useSystemPropertyValues");
    assertThat(serializeDeserialize(options).getProxyConfiguration())
        .isEqualToIgnoringGivenFields(expected, "useSystemPropertyValues");
  }

  @Test
  public void testSetHttpClientConfiguration() {
    AwsOptions options =
        create(
            "--httpClientConfiguration={"
                + "\"connectionAcquisitionTimeout\":100,"
                + "\"connectionMaxIdleTime\":200,"
                + "\"connectionTimeout\":300,"
                + "\"connectionTimeToLive\":400,"
                + "\"socketTimeout\":500,"
                + "\"readTimeout\":600,"
                + "\"writeTimeout\":700,"
                + "\"maxConnections\":10}");

    HttpClientConfiguration expected =
        HttpClientConfiguration.builder()
            .connectionAcquisitionTimeout(100)
            .connectionMaxIdleTime(200)
            .connectionTimeout(300)
            .connectionTimeToLive(400)
            .socketTimeout(500)
            .readTimeout(600)
            .writeTimeout(700)
            .maxConnections(10)
            .build();

    assertThat(options.getHttpClientConfiguration()).isEqualTo(expected);
    assertThat(serializeDeserialize(options).getHttpClientConfiguration()).isEqualTo(expected);
  }

  @Test
  public void testSetAwsRegionName() {
    AwsOptions options = create("--awsRegionName=us-west-1");
    assertThat(options.getAwsRegionName()).isEqualTo("us-west-1");
    assertThat(AwsOptionsResolver.region(options)).isEqualTo(Region.US_WEST_1);
    assertThat(AwsOptionsResolver.region(serializeDeserialize(options)))
        .isEqualTo(Region.US_WEST_1);
  }

  @Test
  public void testAwsRegionNamePrecedenceAndFallback() {
    // --awsRegionName takes precedence over deprecated --awsRegion and ambient AWS_REGION.
    AwsOptions both = create("--awsRegion=us-west-1", "--awsRegionName=us-east-1");
    assertThat(AwsOptionsResolver.region(both)).isEqualTo(Region.US_EAST_1);

    assertThat(
            withRegionProperty(
                Region.EU_WEST_2,
                () -> AwsOptionsResolver.region(create("--awsRegionName=us-east-1"))))
        .isEqualTo(Region.US_EAST_1);

    // Blank --awsRegionName falls back to --awsRegion / AWS_REGION.
    assertThat(AwsOptionsResolver.region(create("--awsRegion=us-west-1", "--awsRegionName= ")))
        .isEqualTo(Region.US_WEST_1);
    assertThat(withRegionProperty(Region.EU_WEST_2, () -> AwsOptionsResolver.region(create())))
        .isEqualTo(Region.EU_WEST_2);

    // Mutating --awsRegionName works even after the deprecated getter cached a default.
    assertThat(
            withRegionProperty(
                Region.EU_WEST_2,
                () -> {
                  AwsOptions options = create();
                  assertThat(AwsOptionsResolver.region(options)).isEqualTo(Region.EU_WEST_2);
                  options.setAwsRegionName("us-east-1");
                  return AwsOptionsResolver.region(options);
                }))
        .isEqualTo(Region.US_EAST_1);
  }

  @Test
  public void testSetAwsEndpointUrl() {
    AwsOptions options = create("--awsEndpointUrl=https://localhost:4566");
    URI expected = URI.create("https://localhost:4566");
    assertThat(options.getAwsEndpointUrl()).isEqualTo("https://localhost:4566");
    assertThat(AwsOptionsResolver.endpoint(options)).isEqualTo(expected);
    assertThat(AwsOptionsResolver.endpoint(serializeDeserialize(options))).isEqualTo(expected);
  }

  @Test
  public void testAwsEndpointUrlPrecedenceAndFallback() {
    // --awsEndpointUrl takes precedence over deprecated --endpoint.
    AwsOptions both =
        create("--endpoint=https://localhost:4566", "--awsEndpointUrl=https://localhost:8080");
    assertThat(AwsOptionsResolver.endpoint(both)).isEqualTo(URI.create("https://localhost:8080"));

    // Blank --awsEndpointUrl falls back to --endpoint.
    AwsOptions blank = create("--endpoint=https://localhost:4566", "--awsEndpointUrl= ");
    assertThat(AwsOptionsResolver.endpoint(blank)).isEqualTo(URI.create("https://localhost:4566"));

    // Updating or clearing --awsEndpointUrl after a read reflects the new value.
    AwsOptions mutable = create("--awsEndpointUrl=https://localhost:4566");
    assertThat(AwsOptionsResolver.endpoint(mutable))
        .isEqualTo(URI.create("https://localhost:4566"));
    mutable.setAwsEndpointUrl("https://localhost:8080");
    assertThat(AwsOptionsResolver.endpoint(mutable))
        .isEqualTo(URI.create("https://localhost:8080"));
    mutable.setAwsEndpointUrl("");
    assertThat(AwsOptionsResolver.endpoint(mutable)).isNull();
  }

  @Test
  public void testInvalidAwsEndpointUrl() {
    for (String badUrl :
        new String[] {
          "http://bad host", "localhost:4566", "s3.example.com", "//localhost:4566", "https:///path"
        }) {
      AwsOptions options = create("--awsEndpointUrl=" + badUrl);
      assertThatThrownBy(() -> AwsOptionsResolver.endpoint(options))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Invalid --awsEndpointUrl");
    }

    // Valid endpoints including underscore hostnames (e.g. Docker services) and IPv6 literals.
    assertThat(AwsOptionsResolver.endpoint(create("--awsEndpointUrl=http://my_localstack:4566")))
        .isEqualTo(URI.create("http://my_localstack:4566"));
    assertThat(AwsOptionsResolver.endpoint(create("--awsEndpointUrl=http://[::1]:4566")))
        .isEqualTo(URI.create("http://[::1]:4566"));
  }

  @Test
  public void testCredentialsFromRawKeys() {
    AwsOptions options = create("--awsAccessKeyId=key", "--awsSecretAccessKey=secret");
    AwsCredentialsProvider expected =
        StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret"));
    assertThat(AwsOptionsResolver.credentialsProvider(options))
        .isEqualToComparingFieldByFieldRecursively(expected);
    assertThat(AwsOptionsResolver.credentialsProvider(serializeDeserialize(options)))
        .isEqualToComparingFieldByFieldRecursively(expected);

    AwsOptions session =
        create("--awsAccessKeyId=key", "--awsSecretAccessKey=secret", "--awsSessionToken=token");
    assertThat(AwsOptionsResolver.credentialsProvider(session))
        .isEqualToComparingFieldByFieldRecursively(
            StaticCredentialsProvider.create(
                AwsSessionCredentials.create("key", "secret", "token")));
  }

  @Test
  public void testCredentialsFromSecretManager() {
    String keySpec = FakeSecretRegistrar.spec("key");
    String secretSpec = FakeSecretRegistrar.spec("secret");
    AwsOptions options =
        create(
            "--awsCredentialsSecretManager=" + FakeSecretRegistrar.NAME,
            "--awsAccessKeyId=" + keySpec,
            "--awsSecretAccessKey=" + secretSpec);
    SecretCredentialsProvider expected =
        SecretCredentialsProvider.create(FakeSecretRegistrar.NAME, keySpec, secretSpec);
    assertThat(AwsOptionsResolver.credentialsProvider(options)).isEqualTo(expected);

    // Only the specs are serialized; the provider resolves them lazily on the deserialized copy.
    AwsOptions copy = serializeDeserialize(options);
    AwsCredentialsProvider resolved = AwsOptionsResolver.credentialsProvider(copy);
    assertThat(resolved).isEqualTo(expected);
    assertThat(resolved.resolveCredentials().accessKeyId()).isEqualTo("key");
  }

  @Test
  public void testIncompleteCredentialOptions() {
    assertThatThrownBy(() -> AwsOptionsResolver.credentialsProvider(create("--awsAccessKeyId=key")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be set together");
    assertThatThrownBy(
            () -> AwsOptionsResolver.credentialsProvider(create("--awsSecretAccessKey=secret")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be set together");
    assertThatThrownBy(
            () ->
                AwsOptionsResolver.credentialsProvider(
                    create("--awsCredentialsSecretManager=GoogleCloudSecretManager")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("require --awsAccessKeyId");
  }

  @Test
  public void testAwsSecretsManagerCannotHoldCredentials() {
    AwsOptions options =
        create(
            "--awsCredentialsSecretManager=AwsSecretsManager",
            "--awsAccessKeyId=key",
            "--awsSecretAccessKey=secret");
    assertThatThrownBy(() -> AwsOptionsResolver.credentialsProvider(options))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("cannot be AWS Secrets Manager");
  }

  @Test
  public void testCredentialKeysTakePrecedenceOverCredentialsProvider() {
    AwsOptions options =
        create(
            "--awsCredentialsProvider={\"@type\":\"StaticCredentialsProvider\",\"accessKeyId\":\"other\",\"secretAccessKey\":\"other\"}",
            "--awsAccessKeyId=key",
            "--awsSecretAccessKey=secret");
    assertThat(AwsOptionsResolver.credentialsProvider(options))
        .isEqualToComparingFieldByFieldRecursively(
            StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret")));

    // Mutating credential key options works even after getAwsCredentialsProvider cached a default.
    AwsOptions mutable = create();
    assertThat(mutable.getAwsCredentialsProvider()).isEqualTo(DefaultCredentialsProvider.create());
    mutable.setAwsAccessKeyId("key");
    mutable.setAwsSecretAccessKey("secret");
    assertThat(AwsOptionsResolver.credentialsProvider(mutable))
        .isEqualToComparingFieldByFieldRecursively(
            StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret")));
  }

  @Test
  public void testPythonCrossLanguageOptions() {
    // Options as sent by the Python SDK (e.g. in an expansion request), which uses the
    // snake_case names of the --aws_* options.
    String keySpec = FakeSecretRegistrar.spec("key");
    String secretSpec = FakeSecretRegistrar.spec("secret");
    String json =
        "{"
            + "\"beam:option:aws_region_name:v1\": \"us-west-1\","
            + "\"beam:option:aws_endpoint_url:v1\": \"https://localhost:4566\","
            + "\"beam:option:aws_credentials_secret_manager:v1\": \""
            + FakeSecretRegistrar.NAME
            + "\","
            + "\"beam:option:aws_access_key_id:v1\": "
            + jsonString(keySpec)
            + ","
            + "\"beam:option:aws_secret_access_key:v1\": "
            + jsonString(secretSpec)
            + "}";
    AwsOptions options = PipelineOptionsTranslation.fromJson(json).as(AwsOptions.class);

    assertThat(AwsOptionsResolver.region(options)).isEqualTo(Region.US_WEST_1);
    assertThat(AwsOptionsResolver.endpoint(options))
        .isEqualTo(URI.create("https://localhost:4566"));
    assertThat(AwsOptionsResolver.credentialsProvider(options))
        .isEqualTo(SecretCredentialsProvider.create(FakeSecretRegistrar.NAME, keySpec, secretSpec));
  }

  private static String jsonString(String value) {
    return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }

  @Test
  public void testOptionsFromPythonNames() {
    // The Python SDK sends --aws_region_name and --aws_endpoint_url with these URNs.
    AwsOptions options =
        PipelineOptionsTranslation.fromJson(
                "{\"beam:option:aws_region_name:v1\": \"us-west-2\","
                    + " \"beam:option:aws_endpoint_url:v1\": \"https://localhost:4566\"}")
            .as(AwsOptions.class);
    assertThat(options.getAwsRegionName()).isEqualTo("us-west-2");
    assertThat(AwsOptionsResolver.region(options)).isEqualTo(Region.US_WEST_2);
    assertThat(AwsOptionsResolver.endpoint(options))
        .isEqualTo(URI.create("https://localhost:4566"));
  }

  private <T> T withRegionProperty(Region region, Supplier<T> fun) {
    String oldRegion = System.getProperty(AWS_REGION.property());
    System.setProperty(AWS_REGION.property(), region.id());
    try {
      return fun.get();
    } finally {
      if (oldRegion == null) {
        System.clearProperty(AWS_REGION.property());
      } else {
        System.setProperty(AWS_REGION.property(), oldRegion);
      }
    }
  }
}
