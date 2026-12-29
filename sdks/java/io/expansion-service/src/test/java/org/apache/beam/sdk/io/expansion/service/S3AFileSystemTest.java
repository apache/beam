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
package org.apache.beam.sdk.io.expansion.service;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.STS;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.apache.hadoop.fs.s3a.auth.STSClientFactory;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;

/**
 * Smoke test verifying {@code io-expansion-service} can operate {@code hadoop-aws} {@link
 * S3AFileSystem} and STS credentials via LocalStack on the modular AWS SDK v2 classpath (without
 * {@code software.amazon.awssdk:bundle}).
 */
@RunWith(JUnit4.class)
public class S3AFileSystemTest {

  private static final String BUCKET = "beam-s3a-smoke-test";

  @ClassRule
  public static LocalStackContainer localstack =
      new LocalStackContainer(DockerImageName.parse("localstack/localstack:0.13.1"))
          .withServices(S3, STS);

  @Test
  public void testModularAwsSdkClasspath() throws Exception {
    // Confirm the monolithic software.amazon.awssdk:bundle is excluded (Ec2Client is only present
    // in the full bundle, not in the modular S3/STS/AWS SDK v2 artifacts).
    assertThrows(
        ClassNotFoundException.class,
        () -> Class.forName("software.amazon.awssdk.services.ec2.Ec2Client"));
    assertEquals(S3AFileSystem.class, FileSystem.getFileSystemClass("s3a", new Configuration()));
  }

  @Test
  public void testS3AReadWriteWithLocalStack() throws Exception {
    try (S3Client s3 =
        S3Client.builder()
            .httpClientBuilder(ApacheHttpClient.builder())
            .endpointOverride(localstack.getEndpointOverride(S3))
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(
                        localstack.getAccessKey(), localstack.getSecretKey())))
            .region(Region.of(localstack.getRegion()))
            .forcePathStyle(true)
            .build()) {
      s3.createBucket(b -> b.bucket(BUCKET));
    }

    Configuration conf = newS3AConf();
    try (FileSystem fs = FileSystem.get(URI.create("s3a://" + BUCKET + "/"), conf)) {
      assertTrue(fs instanceof S3AFileSystem);

      Path file = new Path("s3a://" + BUCKET + "/dir/hello.txt");
      try (FSDataOutputStream out = fs.create(file, true)) {
        out.write("hello s3a".getBytes(StandardCharsets.UTF_8));
      }

      assertTrue(fs.exists(file));
      FileStatus[] statuses = fs.listStatus(new Path("s3a://" + BUCKET + "/dir"));
      assertEquals(1, statuses.length);
      assertEquals("hello.txt", statuses[0].getPath().getName());

      try (FSDataInputStream in = fs.open(file)) {
        assertEquals("hello s3a", new String(in.readAllBytes(), StandardCharsets.UTF_8));
      }

      assertTrue(fs.delete(file, false));
      assertFalse(fs.exists(file));
    }
  }

  @Test
  public void testStsAssumeRoleWithLocalStack() throws Exception {
    Configuration conf = newS3AConf();
    StaticCredentialsProvider baseCreds =
        StaticCredentialsProvider.create(
            AwsBasicCredentials.create(localstack.getAccessKey(), localstack.getSecretKey()));

    // Build STS client through hadoop-aws's STSClientFactory (which configures ApacheHttpClient,
    // retry policy, and proxy settings) and override endpoint to LocalStack HTTP STS.
    try (StsClient sts =
        STSClientFactory.builder(conf, BUCKET, baseCreds)
            .endpointOverride(localstack.getEndpointOverride(STS))
            .region(Region.of(localstack.getRegion()))
            .build()) {
      AssumeRoleResponse response =
          sts.assumeRole(
              r ->
                  r.roleArn("arn:aws:iam::000000000000:role/test-role")
                      .roleSessionName("beam-smoke-test"));
      assertNotNull(response.credentials().accessKeyId());
      assertNotNull(response.credentials().secretAccessKey());
      assertNotNull(response.credentials().sessionToken());
    }
  }

  private static Configuration newS3AConf() {
    Configuration conf = new Configuration();
    conf.set("fs.s3a.impl", S3AFileSystem.class.getName());
    conf.set("fs.s3a.endpoint", localstack.getEndpointOverride(S3).toString());
    conf.set("fs.s3a.endpoint.region", localstack.getRegion());
    conf.setBoolean("fs.s3a.path.style.access", true);
    conf.setBoolean("fs.s3a.connection.ssl.enabled", false);
    conf.setBoolean("fs.s3a.audit.enabled", false);
    conf.setBoolean("fs.s3a.impl.disable.cache", true);
    conf.set(
        "fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
    conf.set("fs.s3a.access.key", localstack.getAccessKey());
    conf.set("fs.s3a.secret.key", localstack.getSecretKey());
    return conf;
  }
}
