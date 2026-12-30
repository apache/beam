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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.matchesPattern;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import com.google.api.services.bigquery.model.TableReference;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryResourceNaming.JobType;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class BigQueryResourceNamingTest {

  public static final String BQ_JOB_PATTERN_REGEXP =
      "beam_bq_job_[A-Z]+_[a-z0-9-]+_[a-z0-9-]+(_[A-Za-z0-9-]+)?";

  @Test
  public void testJobTypesInNames() {
    assertEquals(
        "beam_bq_job_EXPORT_beamappjobtest_abcd",
        BigQueryResourceNaming.createJobIdPrefix("beamapp-job-test", "abcd", JobType.EXPORT));

    assertEquals(
        "beam_bq_job_LOAD_beamappjobtest_abcd",
        BigQueryResourceNaming.createJobIdPrefix("beamapp-job-test", "abcd", JobType.LOAD));

    assertEquals(
        "beam_bq_job_QUERY_beamappjobtest_abcd",
        BigQueryResourceNaming.createJobIdPrefix("beamapp-job-test", "abcd", JobType.QUERY));

    assertEquals(
        "beam_bq_job_COPY_beamappjobtest_abcd",
        BigQueryResourceNaming.createJobIdPrefix("beamapp-job-test", "abcd", JobType.COPY));
  }

  @Test
  public void testJobRandomInNames() {
    assertEquals(
        "beam_bq_job_EXPORT_beamappjobtest_abcd_RANDOME",
        BigQueryResourceNaming.createJobIdPrefix(
            "beamapp-job-test", "abcd", JobType.EXPORT, "RANDOME"));
  }

  @Test
  public void testMatchesBigQueryJobTemplate() {
    assertThat(
        BigQueryResourceNaming.createJobIdPrefix(
            "beamapp-job-test", "abcd", JobType.EXPORT, "RANDOME"),
        matchesPattern(BQ_JOB_PATTERN_REGEXP));

    assertThat(
        BigQueryResourceNaming.createJobIdPrefix("beamapp-job-test", "abcd", JobType.COPY),
        matchesPattern(BQ_JOB_PATTERN_REGEXP));
  }

  @Test
  public void testResolveProjectId() {
    BigQueryOptions options = PipelineOptionsFactory.as(BigQueryOptions.class);
    options.setProject("default-project");
    options.setBigQueryProject("bq-project");

    TableReference explicitProject = BigQueryHelpers.parseTableSpec("explicit-proj:ds.tbl");
    assertEquals(
        "explicit-proj", BigQueryResourceNaming.resolveProjectId(explicitProject, options));

    // Project-less "dataset.table" resolves bigQueryProject ahead of project.
    TableReference projectLess = BigQueryHelpers.parseTableSpec("ds.tbl");
    assertEquals("bq-project", BigQueryResourceNaming.resolveProjectId(projectLess, options));

    // Empty project ID also falls back to bigQueryProject.
    TableReference emptyProject =
        new TableReference().setProjectId("").setDatasetId("ds").setTableId("tbl");
    assertEquals("bq-project", BigQueryResourceNaming.resolveProjectId(emptyProject, options));

    // Falls back to project when bigQueryProject is unset.
    options.setBigQueryProject(null);
    assertEquals("default-project", BigQueryResourceNaming.resolveProjectId(projectLess, options));

    // Returns null when no project is configured anywhere.
    options.setProject(null);
    assertNull(BigQueryResourceNaming.resolveProjectId(projectLess, options));
  }

  @Test
  public void testValidateTempTableReferenceAcceptsValidReferences() {
    String stepUuid = "0123456789abcdef0123456789abcdef";
    TableDestination destination = new TableDestination("proj:ds.tbl$20200101", null);

    // Standard hyphenated job name with partition and index.
    String prefix =
        BigQueryResourceNaming.createJobIdPrefix(
            "beamapp-job-test", stepUuid, JobType.TEMP_TABLE_LOAD);
    String tableIdWithIndex =
        BigQueryResourceNaming.createJobIdWithDestination(prefix, destination, 1, 0);
    BigQueryResourceNaming.validateTempTableReference(
        new TableReference()
            .setProjectId("proj")
            .setDatasetId("temp_ds")
            .setTableId(tableIdWithIndex),
        "proj",
        "temp_ds",
        "beamapp-job-test");

    // Omitted index (index < 0) and >5-digit partition.
    String tableIdWithoutIndex =
        BigQueryResourceNaming.createJobIdWithDestination(prefix, destination, 123456, -1);
    BigQueryResourceNaming.validateTempTableReference(
        new TableReference()
            .setProjectId("proj")
            .setDatasetId("temp_ds")
            .setTableId(tableIdWithoutIndex),
        "proj",
        "temp_ds",
        "beamapp-job-test");

    // Regex metacharacters in job name (including '.' and '+' and '$').
    String destHash = "fedcba9876543210fedcba9876543210";
    TableReference specialJobRef =
        new TableReference()
            .setProjectId("proj")
            .setDatasetId("temp_ds")
            .setTableId(
                "beam_bq_job_TEMP_TABLE_LOAD_bq.job+1$2_" + stepUuid + "_" + destHash + "_00001");
    BigQueryResourceNaming.validateTempTableReference(
        specialJobRef, "proj", "temp_ds", "bq-.job+1$2");
  }

  @Test
  public void testValidateTempTableReferenceRejectsInvalidReferences() {
    String stepUuid = "0123456789abcdef0123456789abcdef";
    String destHash = "fedcba9876543210fedcba9876543210";
    String validTableId =
        "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid + "_" + destHash + "_00001_00000";
    TableReference validRef =
        new TableReference().setProjectId("proj").setDatasetId("ds").setTableId(validTableId);

    // Null/empty arguments and hyphen-only job name.
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(null, "proj", "ds", "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, null, "ds", "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, "", "ds", "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, "proj", null, "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, "proj", "", "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, "proj", "ds", null));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, "proj", "ds", ""));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryResourceNaming.validateTempTableReference(validRef, "proj", "ds", "---"));

    // Project / dataset mismatches and null table ID.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryResourceNaming.validateTempTableReference(
                new TableReference()
                    .setProjectId("other-proj")
                    .setDatasetId("ds")
                    .setTableId(validTableId),
                "proj",
                "ds",
                "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryResourceNaming.validateTempTableReference(
                new TableReference()
                    .setProjectId("proj")
                    .setDatasetId("other-ds")
                    .setTableId(validTableId),
                "proj",
                "ds",
                "prod"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryResourceNaming.validateTempTableReference(
                new TableReference().setProjectId("proj").setDatasetId("ds").setTableId(null),
                "proj",
                "ds",
                "prod"));

    // Job name prefix collisions ("prod" vs "prod2" / "prod_2") and wrong JobType.
    String[] invalidTableIds =
        new String[] {
          "existing_table",
          "beam_bq_job_LOAD_prod_" + stepUuid + "_" + destHash + "_00001_00000",
          "beam_bq_job_TEMP_TABLE_LOAD_prod2_" + stepUuid + "_" + destHash + "_00001_00000",
          "beam_bq_job_TEMP_TABLE_LOAD_prod_2_" + stepUuid + "_" + destHash + "_00001_00000",
          // Uppercase hex rejected.
          "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid.toUpperCase() + "_" + destHash + "_00001",
          "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid + "_" + destHash.toUpperCase() + "_00001",
          // 31-char and 33-char hex rejected.
          "beam_bq_job_TEMP_TABLE_LOAD_prod_"
              + stepUuid.substring(0, 31)
              + "_"
              + destHash
              + "_00001",
          "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid + "0_" + destHash + "_00001",
          "beam_bq_job_TEMP_TABLE_LOAD_prod_"
              + stepUuid
              + "_"
              + destHash.substring(0, 31)
              + "_00001",
          // Too-short partition/index (<5 digits), missing partition, and trailing characters.
          "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid + "_" + destHash + "_0001",
          "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid + "_" + destHash + "_00001_0001",
          "beam_bq_job_TEMP_TABLE_LOAD_prod_" + stepUuid + "_" + destHash,
          validTableId + "_extra",
          validTableId + "_00000",
        };
    for (String invalidTableId : invalidTableIds) {
      assertThrows(
          "Expected rejection for tableId=" + invalidTableId,
          IllegalArgumentException.class,
          () ->
              BigQueryResourceNaming.validateTempTableReference(
                  new TableReference()
                      .setProjectId("proj")
                      .setDatasetId("ds")
                      .setTableId(invalidTableId),
                  "proj",
                  "ds",
                  "prod"));
    }
  }
}
