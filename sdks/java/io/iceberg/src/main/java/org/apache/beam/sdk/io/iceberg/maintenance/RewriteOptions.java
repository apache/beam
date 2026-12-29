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
package org.apache.beam.sdk.io.iceberg.maintenance;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import java.util.function.Consumer;
import org.apache.iceberg.RewriteJobOrder;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;

/**
 * The options that rewriting data files accepts, and the names and defaults that only Beam uses,
 * such as the delete cache's limits.
 */
final class RewriteOptions {

  /** Same option named in Spark's action (not named in Iceberg core). */
  static final String CACHE_DELETE_FILES = "cache-delete-files";

  static final boolean CACHE_DELETE_FILES_DEFAULT = false;

  /** Each option with a check that throws for a value Iceberg can't read. */
  private static final ImmutableMap<String, Consumer<String>> CHECKS =
      ImmutableMap.<String, Consumer<String>>builder()
          .put(RewriteDataFiles.TARGET_FILE_SIZE_BYTES, Long::parseLong)
          .put(RewriteDataFiles.MAX_FILE_GROUP_SIZE_BYTES, Long::parseLong)
          .put(RewriteDataFiles.REWRITE_JOB_ORDER, RewriteJobOrder::fromName)
          .put(RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER, RewriteOptions::checkBoolean)
          .put(RewriteDataFiles.OUTPUT_SPEC_ID, Integer::parseInt)
          .put(RewriteDataFiles.REMOVE_DANGLING_DELETES, RewriteOptions::checkBoolean)
          .put(SizeBasedFileRewritePlanner.MIN_FILE_SIZE_BYTES, Long::parseLong)
          .put(SizeBasedFileRewritePlanner.MAX_FILE_SIZE_BYTES, Long::parseLong)
          .put(SizeBasedFileRewritePlanner.MIN_INPUT_FILES, Integer::parseInt)
          .put(SizeBasedFileRewritePlanner.REWRITE_ALL, RewriteOptions::checkBoolean)
          .put(SizeBasedFileRewritePlanner.MAX_FILE_GROUP_INPUT_FILES, Long::parseLong)
          .put(BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD, Integer::parseInt)
          .put(BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD, Double::parseDouble)
          .put(BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE, Integer::parseInt)
          .put(CACHE_DELETE_FILES, RewriteOptions::checkBoolean)
          .build();

  /** The snapshot summary key that stamps a rewrite's commit with its run id. */
  static final String RUN_ID_PROPERTY = "beam.rewrite-data-files.run-id";

  static final String RESERVED_PREFIX = "beam.rewrite-data-files.";

  // The delete cache's limits
  static final long CACHE_MAX_ENTRY_SIZE_BYTES = 64L * 1024 * 1024;
  static final long CACHE_MAX_TOTAL_SIZE_BYTES = 128L * 1024 * 1024;
  static final Duration CACHE_EXPIRE_AFTER_ACCESS = Duration.ofMinutes(10);

  private RewriteOptions() {}

  /** Throws if the option isn't supported or its value can't be read. Planning checks the range. */
  static void check(String key, String value) {
    Consumer<String> check =
        checkArgumentNotNull(
            CHECKS.get(key),
            "Unsupported option '%s'. The supported ones are %s.",
            key,
            CHECKS.keySet());
    try {
      check.accept(value);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format("Invalid value '%s' for option '%s'.", value, key), e);
    }
  }

  private static void checkBoolean(String value) {
    // Iceberg would read anything else as false
    checkArgument(
        value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false"),
        "Expected true or false.");
  }
}
