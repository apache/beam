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
import static org.junit.Assert.assertThrows;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit test verifying {@code io-expansion-service} resolves {@code hadoop-aws} {@link
 * S3AFileSystem} on the modular AWS SDK v2 classpath without {@code software.amazon.awssdk:bundle}.
 */
@RunWith(JUnit4.class)
public class S3AFileSystemTest {

  @Test
  public void testModularAwsSdkClasspath() throws Exception {
    // Confirm the monolithic software.amazon.awssdk:bundle is excluded (Ec2Client is only present
    // in the full bundle, not in the modular S3/STS/AWS SDK v2 artifacts).
    assertThrows(
        ClassNotFoundException.class,
        () -> Class.forName("software.amazon.awssdk.services.ec2.Ec2Client"));
    assertEquals(S3AFileSystem.class, FileSystem.getFileSystemClass("s3a", new Configuration()));
  }
}
