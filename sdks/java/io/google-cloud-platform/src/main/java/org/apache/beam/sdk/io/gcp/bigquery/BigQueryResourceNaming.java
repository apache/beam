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
package org.apache.beam.sdk.io.gcp.bigquery;

import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.BIGQUERY_JOB_TEMPLATE;

import com.google.api.services.bigquery.model.TableReference;
import com.google.common.base.Strings;
import com.google.common.hash.Hashing;
import java.util.Optional;
import java.util.regex.Pattern;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * This class contains utilities to standardize how resources are named by BigQueryIO.
 *
 * <p>Resources can be any type of BigQuery job started by BigQueryIO and temporary BigQuery
 * resources created by BigQueryIO.
 *
 * <p>Some examples are: - BigQuery jobs - Export jobs - Query jobs - Load jobs - Copy jobs -
 * Temporary datasets - Temporary tables.
 *
 * <p>BigQuery resource naming follows this convention: {@code
 * "beam_bq_job_{TYPE}_{JOB_ID}_{STEP}_{RANDOM}"}.
 *
 * <p>This class has no backwards compatibility guarantees. It is considered internal.
 */
class BigQueryResourceNaming {

  /**
   * Generate a BigQuery job ID based on a prefix from {@link
   * BigQueryResourceNaming::createJobIdPrefix}, with destination information added to it.
   *
   * @param prefix A prefix generated in {@link BigQueryResourceNaming::createJobIdPrefix}.
   * @param tableDestination A descriptor of the destination table.
   * @param partition A partition number in the destination table.
   * @param index
   * @return
   */
  static String createJobIdWithDestination(
      String prefix, TableDestination tableDestination, int partition, long index) {
    // Job ID must be different for each partition of each table.
    String destinationHash =
        Hashing.murmur3_128().hashUnencodedChars(tableDestination.toString()).toString();
    String jobId = String.format("%s_%s", prefix, destinationHash);
    if (partition >= 0) {
      jobId += String.format("_%05d", partition);
    }
    if (index >= 0) {
      jobId += String.format("_%05d", index);
    }
    return jobId;
  }

  public enum JobType {
    LOAD,
    TEMP_TABLE_LOAD,
    COPY,
    EXPORT,
    QUERY,
    SCHEMA_UPDATE,
  }

  /**
   * Generate a name to be used for BigQuery jobs. The name can be used as-is, or as a prefix for BQ
   * job names that have destinations appended to them.
   *
   * @param jobName The name of the Apache Beam job.
   * @param stepUuid A uuid representing the step from which the job is launched
   * @param type The job type.
   * @param random A random string to use when naming jobs. If no random string is provided, then
   *     the parameter will be ignored.
   * @return
   */
  static String createJobIdPrefix(
      String jobName, String stepUuid, JobType type, @Nullable String random) {
    jobName = jobName.replaceAll("-", "");
    String result =
        BIGQUERY_JOB_TEMPLATE
            .replaceFirst("\\{TYPE}", type.toString())
            .replaceFirst("\\{JOB_ID}", jobName)
            .replaceFirst("\\{STEP}", stepUuid);

    if (random != null) {
      return result.replaceFirst("\\{RANDOM}", random);
    } else {
      return result.replaceFirst("_\\{RANDOM}", "");
    }
  }

  static String createJobIdPrefix(String jobName, String stepUuid, JobType type) {
    return createJobIdPrefix(jobName, stepUuid, type, null);
  }

  private static final String TEMP_TABLE_JOB_TEMPLATE =
      BIGQUERY_JOB_TEMPLATE
          .replace("_{STEP}", "")
          .replace("_{RANDOM}", "")
          .replace("{TYPE}", JobType.TEMP_TABLE_LOAD.toString());

  private static final Pattern TEMP_TABLE_SUFFIX_PATTERN =
      Pattern.compile("_[0-9a-f]{32}_[0-9a-f]{32}_[0-9]{5,}(_[0-9]{5,})?");

  static TableReference createTempTableReference(
      String projectId, String jobUuid, Optional<String> tempDatasetIdOpt) {
    String tempDatasetId = tempDatasetIdOpt.orElse("temp_dataset_" + jobUuid);
    String queryTempTableId = "temp_table_" + jobUuid;
    return new TableReference()
        .setProjectId(projectId)
        .setDatasetId(tempDatasetId)
        .setTableId(queryTempTableId);
  }

  /**
   * Resolves the effective project ID for {@code tableRef}, falling back to {@link
   * BigQueryOptions#getBigQueryProject()} and then {@link BigQueryOptions#getProject()}.
   */
  static @Nullable String resolveProjectId(TableReference tableRef, BigQueryOptions options) {
    if (!Strings.isNullOrEmpty(tableRef.getProjectId())) {
      return tableRef.getProjectId();
    }
    return options.getBigQueryProject() == null
        ? options.getProject()
        : options.getBigQueryProject();
  }

  /**
   * Validates that {@code tempTable} matches the expected project, dataset, and temporary load
   * table naming pattern for {@code jobName}.
   */
  static void validateTempTableReference(
      @Nullable TableReference tempTable,
      @Nullable String expectedProject,
      @Nullable String expectedDataset,
      @Nullable String jobName) {
    if (tempTable == null) {
      throw new IllegalArgumentException("Temporary table reference must not be null.");
    }
    if (expectedProject == null || expectedProject.isEmpty()) {
      throw new IllegalArgumentException("Expected project ID must be non-empty.");
    }
    if (expectedDataset == null || expectedDataset.isEmpty()) {
      throw new IllegalArgumentException("Expected dataset ID must be non-empty.");
    }
    if (jobName == null || jobName.isEmpty()) {
      throw new IllegalArgumentException("Job name must be non-empty.");
    }
    String sanitizedJobName = jobName.replace("-", "");
    if (sanitizedJobName.isEmpty()) {
      throw new IllegalArgumentException("Sanitized job name must be non-empty.");
    }
    String actualProject = tempTable.getProjectId();
    if (!expectedProject.equals(actualProject)) {
      throw new IllegalArgumentException(
          String.format(
              "Temporary table project %s does not match expected project %s.",
              actualProject, expectedProject));
    }
    String actualDataset = tempTable.getDatasetId();
    if (!expectedDataset.equals(actualDataset)) {
      throw new IllegalArgumentException(
          String.format(
              "Temporary table dataset %s does not match expected dataset %s.",
              actualDataset, expectedDataset));
    }
    String expectedPrefix = TEMP_TABLE_JOB_TEMPLATE.replace("{JOB_ID}", sanitizedJobName);
    String actualTableId = tempTable.getTableId();
    if (actualTableId == null
        || !actualTableId.startsWith(expectedPrefix)
        || !TEMP_TABLE_SUFFIX_PATTERN
            .matcher(actualTableId.substring(expectedPrefix.length()))
            .matches()) {
      throw new IllegalArgumentException(
          String.format(
              "Temporary table ID %s does not match expected temporary table naming pattern for"
                  + " job %s.",
              actualTableId, jobName));
    }
  }
}
