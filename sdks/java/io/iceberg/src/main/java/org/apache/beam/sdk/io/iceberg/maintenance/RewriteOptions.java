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

import com.google.common.collect.ImmutableSet;
import java.time.Duration;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;

/**
 * Every option key that rewriting data files accepts, in {@link #KEYS}. It also holds the names and
 * defaults that only Beam uses, such as the delete cache's limits.
 */
final class RewriteOptions {

  /** Same option named in Spark's action (not named in Iceberg core). */
  static final String CACHE_DELETE_FILES = "cache-delete-files";

  static final boolean CACHE_DELETE_FILES_DEFAULT = false;

  static final ImmutableSet<String> KEYS =
      ImmutableSet.of(
          RewriteDataFiles.TARGET_FILE_SIZE_BYTES,
          RewriteDataFiles.MAX_FILE_GROUP_SIZE_BYTES,
          RewriteDataFiles.REWRITE_JOB_ORDER,
          RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER,
          RewriteDataFiles.OUTPUT_SPEC_ID,
          RewriteDataFiles.REMOVE_DANGLING_DELETES,
          SizeBasedFileRewritePlanner.MIN_FILE_SIZE_BYTES,
          SizeBasedFileRewritePlanner.MAX_FILE_SIZE_BYTES,
          SizeBasedFileRewritePlanner.MIN_INPUT_FILES,
          SizeBasedFileRewritePlanner.REWRITE_ALL,
          SizeBasedFileRewritePlanner.MAX_FILE_GROUP_INPUT_FILES,
          BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD,
          BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD,
          BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE,
          CACHE_DELETE_FILES);

  static final ImmutableSet<String> BOOLEAN_KEYS =
      ImmutableSet.of(
          RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER,
          RewriteDataFiles.REMOVE_DANGLING_DELETES,
          SizeBasedFileRewritePlanner.REWRITE_ALL,
          CACHE_DELETE_FILES);

  /** The snapshot summary key that stamps a rewrite's commit with its run id. */
  static final String RUN_ID_PROPERTY = "beam.rewrite-data-files.run-id";

  static final String RESERVED_PREFIX = "beam.rewrite-data-files.";

  // The delete cache's limits
  static final long CACHE_MAX_ENTRY_SIZE_BYTES = 64L * 1024 * 1024;
  static final long CACHE_MAX_TOTAL_SIZE_BYTES = 128L * 1024 * 1024;
  static final Duration CACHE_EXPIRE_AFTER_ACCESS = Duration.ofMinutes(10);

  private RewriteOptions() {}
}
