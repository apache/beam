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
    jobName = jobName.replace("-", "");
    String result =
        BIGQUERY_JOB_TEMPLATE.replace("{TYPE}", type.toString()).replace("{STEP}", stepUuid);

    if (random != null) {
      result = result.replace("{RANDOM}", random);
    } else {
      result = result.replace("_{RANDOM}", "");
    }
    return result.replace("{JOB_ID}", jobName);
  }

  static String createJobIdPrefix(String jobName, String stepUuid, JobType type) {
    return createJobIdPrefix(jobName, stepUuid, type, null);
  }

  private static final String TEMPLATE_WITHOUT_RANDOM =
      BIGQUERY_JOB_TEMPLATE.replace("_{RANDOM}", "");
  private static final String SANITIZED_JOB_NAME_REGEX = "[^\\s-]+";
  private static final Pattern SANITIZED_JOB_NAME_PATTERN =
      Pattern.compile(SANITIZED_JOB_NAME_REGEX);
  private static final Pattern STEP_UUID_PATTERN = Pattern.compile("[0-9a-f]{32}");
  private static final String TEMP_TABLE_JOB_TEMPLATE =
      TEMPLATE_WITHOUT_RANDOM
          .replace("_{STEP}", "")
          .replace("{TYPE}", JobType.TEMP_TABLE_LOAD.toString());

  private static final Pattern TEMP_TABLE_SUFFIX_PATTERN =
      Pattern.compile("_[0-9a-f]{32}_[0-9a-f]{32}_[0-9]{5,}(_[0-9]{5,})?");
  private static final Pattern TEMP_TABLE_ANY_JOB_PATTERN = buildTempTableAnyJobPattern();

  private static Pattern buildTempTableAnyJobPattern() {
    int jobIdIdx = TEMP_TABLE_JOB_TEMPLATE.indexOf("{JOB_ID}");
    String beforeJobId = TEMP_TABLE_JOB_TEMPLATE.substring(0, jobIdIdx);
    String afterJobId = TEMP_TABLE_JOB_TEMPLATE.substring(jobIdIdx + "{JOB_ID}".length());
    return Pattern.compile(
        Pattern.quote(beforeJobId)
            + SANITIZED_JOB_NAME_REGEX
            + Pattern.quote(afterJobId)
            + TEMP_TABLE_SUFFIX_PATTERN.pattern());
  }

  /**
   * Extracts the sanitized job name from a prefix generated by {@link #createJobIdPrefix(String,
   * String, JobType)} using a 32-hex-character UUID step token, or returns {@code null} if {@code
   * jobIdPrefix} does not match that template.
   */
  static @Nullable String extractSanitizedJobName(@Nullable String jobIdPrefix, JobType type) {
    if (jobIdPrefix == null) {
      return null;
    }
    String typeTemplate = TEMPLATE_WITHOUT_RANDOM.replace("{TYPE}", type.toString());
    int jobIdIdx = typeTemplate.indexOf("{JOB_ID}");
    int stepIdx = typeTemplate.indexOf("{STEP}");
    if (jobIdIdx < 0 || stepIdx < 0 || stepIdx < jobIdIdx) {
      return null;
    }
    String beforeJobId = typeTemplate.substring(0, jobIdIdx);
    String between = typeTemplate.substring(jobIdIdx + "{JOB_ID}".length(), stepIdx);
    String afterStep = typeTemplate.substring(stepIdx + "{STEP}".length());
    if (!jobIdPrefix.startsWith(beforeJobId) || !jobIdPrefix.endsWith(afterStep)) {
      return null;
    }
    String middle =
        jobIdPrefix.substring(beforeJobId.length(), jobIdPrefix.length() - afterStep.length());
    int suffixLen = between.length() + 32;
    if (middle.length() <= suffixLen) {
      return null;
    }
    String jobNamePart = middle.substring(0, middle.length() - suffixLen);
    String sepAndStep = middle.substring(middle.length() - suffixLen);
    if (!sepAndStep.startsWith(between)) {
      return null;
    }
    String stepPart = sepAndStep.substring(between.length());
    if (!STEP_UUID_PATTERN.matcher(stepPart).matches()
        || !SANITIZED_JOB_NAME_PATTERN.matcher(jobNamePart).matches()) {
      return null;
    }
    return jobNamePart;
  }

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

  private static TableReference validateTempTableProjectAndDataset(
      @Nullable TableReference tempTable,
      @Nullable String expectedProject,
      @Nullable String expectedDataset) {
    if (tempTable == null) {
      throw new IllegalArgumentException("Temporary table reference must not be null.");
    }
    if (expectedProject == null || expectedProject.isEmpty()) {
      throw new IllegalArgumentException("Expected project ID must be non-empty.");
    }
    if (expectedDataset == null || expectedDataset.isEmpty()) {
      throw new IllegalArgumentException("Expected dataset ID must be non-empty.");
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
    return tempTable;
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
    TableReference validated =
        validateTempTableProjectAndDataset(tempTable, expectedProject, expectedDataset);
    if (jobName == null || jobName.isEmpty()) {
      throw new IllegalArgumentException("Job name must be non-empty.");
    }
    String sanitizedJobName = jobName.replace("-", "");
    if (!SANITIZED_JOB_NAME_PATTERN.matcher(sanitizedJobName).matches()) {
      throw new IllegalArgumentException(
          "Sanitized job name must be non-empty and contain no whitespace.");
    }
    String expectedPrefix = TEMP_TABLE_JOB_TEMPLATE.replace("{JOB_ID}", sanitizedJobName);
    String actualTableId = validated.getTableId();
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

  /**
   * Validates that {@code tempTable} matches the expected project, dataset, and structural
   * temporary load table naming pattern for any sanitized job name.
   *
   * <p>Used during triggered streaming cleanup where a pipeline restored from a snapshot or
   * savepoint under a new {@code --jobName} still produces temporary tables prefixed with the
   * original persisted job name while {@code TempTableCleanupFn} avoids adding side inputs for
   * streaming update compatibility.
   */
  static void validateTempTableReferenceForAnyJob(
      @Nullable TableReference tempTable,
      @Nullable String expectedProject,
      @Nullable String expectedDataset) {
    TableReference validated =
        validateTempTableProjectAndDataset(tempTable, expectedProject, expectedDataset);
    String actualTableId = validated.getTableId();
    if (actualTableId == null || !TEMP_TABLE_ANY_JOB_PATTERN.matcher(actualTableId).matches()) {
      throw new IllegalArgumentException(
          String.format(
              "Temporary table ID %s does not match expected temporary table naming pattern.",
              actualTableId));
    }
  }
}
