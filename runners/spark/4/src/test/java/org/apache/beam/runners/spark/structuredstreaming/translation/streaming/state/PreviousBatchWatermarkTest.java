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
package org.apache.beam.runners.spark.structuredstreaming.translation.streaming.state;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.UUID;
import org.apache.beam.runners.spark.structuredstreaming.SparkSessionRule;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.util.SerializableConfiguration;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import scala.reflect.ClassTag;

/** Tests for {@link PreviousBatchWatermark}. */
@RunWith(JUnit4.class)
public class PreviousBatchWatermarkTest {

  @ClassRule public static final SparkSessionRule SESSION = new SparkSessionRule();

  @Rule public final TemporaryFolder checkpoint = new TemporaryFolder();

  private PreviousBatchWatermark watermark;

  @Before
  public void setUp() {
    Broadcast<SerializableConfiguration> hadoopConf =
        SESSION
            .getSession()
            .sparkContext()
            .broadcast(
                new SerializableConfiguration(new Configuration()),
                ClassTag.apply(SerializableConfiguration.class));
    watermark = new PreviousBatchWatermark(checkpoint.getRoot().toString(), hadoopConf);
  }

  @Test
  public void testFirstBatchHasNoBound() {
    assertEquals(Long.MIN_VALUE, watermark.before(UUID.randomUUID(), 0));
  }

  @Test
  public void testFailedReadThrowsAndIsRetried() throws Exception {
    UUID runId = UUID.randomUUID();
    assertThrows(IllegalStateException.class, () -> watermark.before(runId, 1));
    writeOffsets(0, 5000);
    assertEquals(5000, watermark.before(runId, 1));
  }

  @Test
  public void testMalformedLogErrorNamesThePath() throws Exception {
    File offsets = checkpoint.newFolder("offsets");
    Files.write(new File(offsets, "0").toPath(), "v1".getBytes(StandardCharsets.UTF_8));
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> watermark.before(UUID.randomUUID(), 1));
    assertTrue(e.getMessage(), e.getMessage().contains("offsets/0"));
  }

  @Test
  public void testReusedCheckpointLocationIsReadAgain() throws Exception {
    writeOffsets(0, 5000);
    assertEquals(5000, watermark.before(UUID.randomUUID(), 1));
    writeOffsets(0, 1000);
    assertEquals(1000, watermark.before(UUID.randomUUID(), 1));
  }

  private void writeOffsets(long batchId, long watermarkMillis) throws Exception {
    File offsets = new File(checkpoint.getRoot(), "offsets");
    offsets.mkdirs();
    String entry =
        "v1\n{\"batchWatermarkMs\":" + watermarkMillis + ",\"batchTimestampMs\":0,\"conf\":{}}\n-";
    Files.write(
        new File(offsets, Long.toString(batchId)).toPath(), entry.getBytes(StandardCharsets.UTF_8));
  }
}
