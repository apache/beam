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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.io.ByteStreams;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.OffsetSeqMetadata;
import org.apache.spark.util.SerializableConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The watermark of a query's previous batch, read from the {@code offsets} log under its checkpoint
 * location. Spark filters late events against it but keeps it inside {@code
 * TransformWithStateExec}. The log is durable, so every task attempt of a batch, on any executor
 * and after a restart, reads the same value.
 */
public final class PreviousBatchWatermark implements Serializable {

  private static final Logger LOG = LoggerFactory.getLogger(PreviousBatchWatermark.class);

  /** Offset log entries never change once written, so a read is cached by its path. */
  private static final Cache<String, Long> WATERMARKS =
      CacheBuilder.newBuilder().maximumSize(10_000).build();

  private final String checkpointLocation;
  private final Broadcast<SerializableConfiguration> hadoopConf;

  public PreviousBatchWatermark(
      String checkpointLocation, Broadcast<SerializableConfiguration> hadoopConf) {
    this.checkpointLocation = checkpointLocation;
    this.hadoopConf = hadoopConf;
  }

  /**
   * The watermark of the batch before {@code batchId}, or {@link Long#MIN_VALUE} for the first
   * batch or if the log cannot be read, which filters no late data.
   */
  long before(long batchId) {
    if (batchId <= 0) {
      return Long.MIN_VALUE;
    }
    Path path = new Path(new Path(checkpointLocation, "offsets"), Long.toString(batchId - 1));
    try {
      return WATERMARKS.get(path.toString(), () -> read(path));
    } catch (ExecutionException | RuntimeException e) {
      LOG.warn("Failed to read the batch watermark from {}.", path, e);
      return Long.MIN_VALUE;
    }
  }

  /** Line 0 of an offset log entry is the version, line 1 the batch metadata. */
  private long read(Path path) throws IOException {
    CheckpointFileManager fm = CheckpointFileManager.create(path, hadoopConf.value().value());
    String metadata;
    try (FSDataInputStream in = fm.open(path)) {
      metadata = new String(ByteStreams.toByteArray(in), StandardCharsets.UTF_8).split("\n", 3)[1];
    }
    return OffsetSeqMetadata.apply(metadata).batchWatermarkMs();
  }
}
