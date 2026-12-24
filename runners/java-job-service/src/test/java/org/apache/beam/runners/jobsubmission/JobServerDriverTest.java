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
package org.apache.beam.runners.jobsubmission;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeNoException;
import static org.mockito.Mockito.mock;

import com.google.common.net.InetAddresses;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import org.apache.beam.model.jobmanagement.v1.JobApi.PrepareJobRequest;
import org.apache.beam.model.jobmanagement.v1.JobApi.PrepareJobResponse;
import org.apache.beam.model.jobmanagement.v1.JobServiceGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.model.pipeline.v1.RunnerApi.Pipeline;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Struct;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ManagedChannel;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.kohsuke.args4j.CmdLineParser;

/** Tests for {@link JobServerDriver}. */
@RunWith(JUnit4.class)
public class JobServerDriverTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test(timeout = 30_000)
  public void testFixedPortsWithLocalhost() throws Exception {
    InetAddress bindAddress = InetAddress.getByName("localhost");
    int[] ports = allocateFreePorts(bindAddress);
    assertFixedPortJobServer("localhost", bindAddress, ports[0], ports[1], "localhost");
  }

  @Test(timeout = 30_000)
  public void testFixedPortsWithUnbracketedIpv6Host() throws Exception {
    InetAddress bindAddress;
    int[] ports;
    try {
      bindAddress = InetAddresses.forString("::1");
      ports = allocateFreePorts(bindAddress);
    } catch (IOException e) {
      assumeNoException("IPv6 loopback ::1 is not available", e);
      return;
    }
    assertFixedPortJobServer("::1", bindAddress, ports[0], ports[1], "[::1]");
  }

  private void assertFixedPortJobServer(
      String jobHost, InetAddress bindAddress, int jobPort, int artifactPort, String expectedHost)
      throws Exception {
    JobServerDriver.ServerConfiguration config = new JobServerDriver.ServerConfiguration();
    new CmdLineParser(config)
        .parseArgument(
            "--job-host=" + jobHost,
            "--job-port=" + jobPort,
            "--artifact-port=" + artifactPort,
            "--expansion-port=-1",
            "--artifacts-dir=" + temporaryFolder.newFolder().getAbsolutePath());

    JobServerDriver driver =
        new JobServerDriver(
            config,
            JobServerDriver.createJobServerFactory(config),
            JobServerDriver.createArtifactServerFactory(config),
            () -> mock(JobInvoker.class)) {};

    ManagedChannel channel = null;
    try {
      String jobServerUrl = driver.start();
      String expectedJobUrl = expectedHost + ":" + jobPort;
      String expectedArtifactUrl = expectedHost + ":" + artifactPort;
      assertThat(jobServerUrl, is(expectedJobUrl));
      assertThat(driver.getJobServerUrl(), is(expectedJobUrl));

      channel =
          ManagedChannelFactory.createDefault()
              .forDescriptor(ApiServiceDescriptor.newBuilder().setUrl(jobServerUrl).build());
      PrepareJobResponse response =
          JobServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(10, TimeUnit.SECONDS)
              .prepare(
                  PrepareJobRequest.newBuilder()
                      .setJobName("test-job")
                      .setPipeline(Pipeline.getDefaultInstance())
                      .setPipelineOptions(Struct.getDefaultInstance())
                      .build());

      assertThat(response.getArtifactStagingEndpoint().getUrl(), is(expectedArtifactUrl));
      assertTrue(acceptsConnections(bindAddress, artifactPort));
    } finally {
      try {
        if (channel != null) {
          channel.shutdownNow();
          channel.awaitTermination(5, TimeUnit.SECONDS);
        }
      } finally {
        driver.stop();
      }
    }
  }

  private static int[] allocateFreePorts(InetAddress bindAddress) throws IOException {
    try (ServerSocket jobSocket = new ServerSocket(0, 50, bindAddress);
        ServerSocket artifactSocket = new ServerSocket(0, 50, bindAddress)) {
      return new int[] {jobSocket.getLocalPort(), artifactSocket.getLocalPort()};
    }
  }

  private static boolean acceptsConnections(InetAddress address, int port) {
    try (Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress(address, port), 5000);
      return true;
    } catch (IOException e) {
      return false;
    }
  }
}
