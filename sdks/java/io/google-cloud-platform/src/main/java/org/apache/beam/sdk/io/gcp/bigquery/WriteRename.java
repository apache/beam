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

import static com.google.common.base.Preconditions.checkArgument;

import com.google.api.services.bigquery.model.EncryptionConfiguration;
import com.google.api.services.bigquery.model.JobConfigurationTableCopy;
import com.google.api.services.bigquery.model.JobReference;
import com.google.api.services.bigquery.model.TableReference;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;
import java.io.IOException;
import java.io.Serializable;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryHelpers.PendingJobManager;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.CreateDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryResourceNaming.JobType;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.DatasetService;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.JobService;
import org.apache.beam.sdk.io.gcp.bigquery.WriteTables.Result;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Lineage;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Copies temporary tables to destination table. The input element is an {@link Iterable} that
 * provides the list of all temporary tables created for a given {@link TableDestination}.
 */
class WriteRename
    extends PTransform<
        PCollection<Iterable<KV<TableDestination, WriteTables.Result>>>,
        PCollection<TableDestination>> {

  private final BigQueryServices bqServices;
  private final PCollectionView<String> jobIdToken;

  // In the triggered scenario, the user-supplied create and write dispositions only apply to the
  // first trigger pane, as that's when when the table is created. Subsequent loads should always
  // append to the table, and so use CREATE_NEVER and WRITE_APPEND dispositions respectively.
  private final WriteDisposition firstPaneWriteDisposition;
  private final CreateDisposition firstPaneCreateDisposition;
  private final int maxRetryJobs;
  private final @Nullable String kmsKey;
  private final @Nullable ValueProvider<String> loadJobProjectId;
  private final @Nullable ValueProvider<String> loadJobReservation;
  private final PCollectionView<String> copyJobIdPrefixView;
  private final @Nullable String tempDataset;
  private final @Nullable DynamicDestinations<?, TableDestination> staticDestinations;
  private final boolean allowAnyCleanupJobName;

  public WriteRename(
      BigQueryServices bqServices,
      PCollectionView<String> jobIdToken,
      WriteDisposition writeDisposition,
      CreateDisposition createDisposition,
      int maxRetryJobs,
      @Nullable String kmsKey,
      @Nullable ValueProvider<String> loadJobProjectId,
      @Nullable ValueProvider<String> loadJobReservation,
      PCollectionView<String> copyJobIdPrefixView) {
    this(
        bqServices,
        jobIdToken,
        writeDisposition,
        createDisposition,
        maxRetryJobs,
        kmsKey,
        loadJobProjectId,
        loadJobReservation,
        copyJobIdPrefixView,
        null,
        null,
        false);
  }

  WriteRename(
      BigQueryServices bqServices,
      PCollectionView<String> jobIdToken,
      WriteDisposition writeDisposition,
      CreateDisposition createDisposition,
      int maxRetryJobs,
      @Nullable String kmsKey,
      @Nullable ValueProvider<String> loadJobProjectId,
      @Nullable ValueProvider<String> loadJobReservation,
      PCollectionView<String> copyJobIdPrefixView,
      @Nullable String tempDataset,
      @Nullable DynamicDestinations<?, TableDestination> staticDestinations,
      boolean allowAnyCleanupJobName) {
    this.bqServices = bqServices;
    this.jobIdToken = jobIdToken;
    this.firstPaneWriteDisposition = writeDisposition;
    this.firstPaneCreateDisposition = createDisposition;
    this.maxRetryJobs = maxRetryJobs;
    this.kmsKey = kmsKey;
    this.loadJobProjectId = loadJobProjectId;
    this.loadJobReservation = loadJobReservation;
    this.copyJobIdPrefixView = copyJobIdPrefixView;
    this.tempDataset = tempDataset;
    this.staticDestinations = staticDestinations;
    this.allowAnyCleanupJobName = allowAnyCleanupJobName;
  }

  @Override
  public PCollection<TableDestination> expand(
      PCollection<Iterable<KV<TableDestination, Result>>> input) {
    return input
        .apply(
            "WriteRename",
            ParDo.of(
                    new WriteRenameFn(
                        bqServices,
                        jobIdToken,
                        firstPaneWriteDisposition,
                        firstPaneCreateDisposition,
                        maxRetryJobs,
                        kmsKey,
                        loadJobProjectId,
                        loadJobReservation,
                        tempDataset,
                        staticDestinations))
                .withSideInputs(copyJobIdPrefixView))
        // We apply a fusion break here to ensure that on retries, the temp table renaming won't
        // attempt to rename a temp table that was previously deleted in TempTableCleanupFn
        .apply(Reshuffle.viaRandomKey())
        .apply(
            "RemoveTempTables",
            ParDo.of(
                new TempTableCleanupFn(
                    bqServices, tempDataset, staticDestinations, allowAnyCleanupJobName)))
        .setCoder(TableDestinationCoder.of());
  }

  public static class PendingJobData implements Serializable {

    final BigQueryHelpers.PendingJob retryJob;
    final TableDestination tableDestination;
    final List<String> tempTables;
    final BoundedWindow window;

    public PendingJobData(
        BigQueryHelpers.PendingJob retryJob,
        TableDestination tableDestination,
        List<String> tempTables,
        BoundedWindow window) {
      this.retryJob = retryJob;
      this.tableDestination = tableDestination;
      this.tempTables = tempTables;
      this.window = window;
    }
  }

  public static class WriteRenameFn
      extends DoFn<
          Iterable<KV<TableDestination, WriteTables.Result>>, KV<TableDestination, List<String>>> {
    private static final Logger LOG = LoggerFactory.getLogger(WriteRenameFn.class);

    private final BigQueryServices bqServices;
    private final PCollectionView<String> jobIdToken;

    // In the triggered scenario, the user-supplied create and write dispositions only apply to the
    // first trigger pane, as that's when when the table is created. Subsequent loads should always
    // append to the table, and so use CREATE_NEVER and WRITE_APPEND dispositions respectively.
    private final WriteDisposition firstPaneWriteDisposition;
    private final CreateDisposition firstPaneCreateDisposition;
    private final int maxRetryJobs;
    private final @Nullable String kmsKey;
    private final @Nullable ValueProvider<String> loadJobProjectId;
    private final @Nullable ValueProvider<String> loadJobReservation;
    private final @Nullable String tempDataset;
    private final @Nullable DynamicDestinations<?, TableDestination> staticDestinations;
    private transient @Nullable DatasetService datasetService;

    // All pending copy jobs.
    private List<PendingJobData> pendingJobs = Lists.newArrayList();

    public WriteRenameFn(
        BigQueryServices bqServices,
        PCollectionView<String> jobIdToken,
        WriteDisposition writeDisposition,
        CreateDisposition createDisposition,
        int maxRetryJobs,
        @Nullable String kmsKey,
        @Nullable ValueProvider<String> loadJobProjectId,
        @Nullable ValueProvider<String> loadJobReservation) {
      this(
          bqServices,
          jobIdToken,
          writeDisposition,
          createDisposition,
          maxRetryJobs,
          kmsKey,
          loadJobProjectId,
          loadJobReservation,
          null,
          null);
    }

    WriteRenameFn(
        BigQueryServices bqServices,
        PCollectionView<String> jobIdToken,
        WriteDisposition writeDisposition,
        CreateDisposition createDisposition,
        int maxRetryJobs,
        @Nullable String kmsKey,
        @Nullable ValueProvider<String> loadJobProjectId,
        @Nullable ValueProvider<String> loadJobReservation,
        @Nullable String tempDataset,
        @Nullable DynamicDestinations<?, TableDestination> staticDestinations) {
      this.bqServices = bqServices;
      this.jobIdToken = jobIdToken;
      this.firstPaneWriteDisposition = writeDisposition;
      this.firstPaneCreateDisposition = createDisposition;
      this.maxRetryJobs = maxRetryJobs;
      this.kmsKey = kmsKey;
      this.loadJobProjectId = loadJobProjectId;
      this.loadJobReservation = loadJobReservation;
      this.tempDataset = tempDataset;
      this.staticDestinations = staticDestinations;
    }

    @StartBundle
    public void startBundle(StartBundleContext c) {
      pendingJobs.clear();
    }

    @Teardown
    public void onTeardown() {
      try {
        if (datasetService != null) {
          datasetService.close();
          datasetService = null;
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }

    @ProcessElement
    public void processElement(
        @Element Iterable<KV<TableDestination, WriteTables.Result>> element,
        ProcessContext c,
        BoundedWindow window)
        throws Exception {
      Multimap<TableDestination, WriteTables.Result> tempTables = ArrayListMultimap.create();
      for (KV<TableDestination, WriteTables.Result> entry : element) {
        tempTables.put(entry.getKey(), entry.getValue());
      }
      for (Map.Entry<TableDestination, Collection<WriteTables.Result>> entry :
          tempTables.asMap().entrySet()) {
        // Process each destination table.
        // Do not copy if no temp tables are provided.
        if (!entry.getValue().isEmpty()) {
          PendingJobData pendingJob = startWriteRename(entry.getKey(), entry.getValue(), c, window);
          pendingJobs.add(pendingJob);
          Lineage.getSinks()
              .add(
                  "bigquery",
                  BigQueryHelpers.dataCatalogSegments(
                      pendingJob.tableDestination.getTableReference(),
                      c.getPipelineOptions().as(BigQueryOptions.class)));
        }
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext c) throws Exception {
      DatasetService datasetService =
          getDatasetService(c.getPipelineOptions().as(BigQueryOptions.class));
      PendingJobManager jobManager = new PendingJobManager();
      for (PendingJobData pendingJob : pendingJobs) {
        jobManager.addPendingJob(
            pendingJob.retryJob,
            j -> {
              try {
                if (pendingJob.tableDestination.getTableDescription() != null) {
                  TableReference ref = pendingJob.tableDestination.getTableReference();
                  datasetService.patchTableDescription(
                      ref.clone()
                          .setTableId(BigQueryHelpers.stripPartitionDecorator(ref.getTableId())),
                      pendingJob.tableDestination.getTableDescription());
                }
                c.output(
                    KV.of(pendingJob.tableDestination, pendingJob.tempTables),
                    pendingJob.window.maxTimestamp(),
                    pendingJob.window);
                return null;
              } catch (IOException | InterruptedException e) {
                return e;
              }
            });
      }
      jobManager.waitForDone();
    }

    private DatasetService getDatasetService(PipelineOptions pipelineOptions) throws IOException {
      if (datasetService == null) {
        datasetService = bqServices.getDatasetService(pipelineOptions.as(BigQueryOptions.class));
      }
      return datasetService;
    }

    private PendingJobData startWriteRename(
        TableDestination finalTableDestination,
        Iterable<WriteTables.Result> tempTableNames,
        ProcessContext c,
        BoundedWindow window)
        throws Exception {
      // The pane may have advanced either here due to triggering or due to an upstream trigger. We
      // check the upstream
      // trigger to handle the case where an earlier pane triggered the single-partition path. If
      // this
      // happened, then the
      // table will already exist so we want to append to the table.
      WriteTables.@Nullable Result firstTempTable = Iterables.getFirst(tempTableNames, null);
      boolean isFirstPane =
          firstTempTable != null && firstTempTable.isFirstPane() && c.pane().isFirst();
      WriteDisposition writeDisposition =
          isFirstPane ? firstPaneWriteDisposition : WriteDisposition.WRITE_APPEND;
      CreateDisposition createDisposition =
          isFirstPane ? firstPaneCreateDisposition : CreateDisposition.CREATE_NEVER;
      BigQueryOptions options = c.getPipelineOptions().as(BigQueryOptions.class);
      TableReference finalTableRef;
      if (staticDestinations != null) {
        TableDestination configuredDestination = staticDestinations.getDestination(null);
        finalTableRef = resolveTableReferenceWithDefaultProject(configuredDestination, options);
        if (!matchesResolvedTable(finalTableDestination, finalTableRef, options)) {
          throw new IllegalArgumentException(
              String.format(
                  "Table destination %s does not match configured table %s.",
                  finalTableDestination, configuredDestination));
        }
        // Re-bind the destination table reference while preserving finalTableDestination metadata
        // (such as description populated by MatchTableDynamicDestinations for existing tables).
        finalTableDestination = finalTableDestination.withTableReference(finalTableRef);
      } else {
        if (finalTableDestination == null || finalTableDestination.getTableSpec() == null) {
          throw new IllegalArgumentException("Final table destination must not be null.");
        }
        finalTableRef = finalTableDestination.getTableReference();
      }
      @Nullable String expectedProject =
          BigQueryResourceNaming.resolveProjectId(finalTableRef, options);
      @Nullable String expectedDataset =
          tempDataset != null ? tempDataset : finalTableRef.getDatasetId();
      String copyJobIdPrefix = c.sideInput(jobIdToken);
      @Nullable String persistedJobName =
          BigQueryResourceNaming.extractSanitizedJobName(copyJobIdPrefix, JobType.COPY);
      @Nullable String expectedJobName =
          persistedJobName != null ? persistedJobName : options.getJobName();
      List<TableReference> tempTables =
          StreamSupport.stream(tempTableNames.spliterator(), false)
              .map(
                  result -> {
                    TableReference tempTable =
                        BigQueryHelpers.fromJsonString(result.getTableName(), TableReference.class);
                    BigQueryResourceNaming.validateTempTableReference(
                        tempTable, expectedProject, expectedDataset, expectedJobName);
                    return tempTable;
                  })
              .collect(Collectors.toList());

      // We maintain string versions of the temp tables in order to make pendingJobData serializable
      List<String> tempTableStrings =
          StreamSupport.stream(tempTableNames.spliterator(), false)
              .map(Result::getTableName)
              .collect(Collectors.toList());
      ;

      // Make sure each destination table gets a unique job id.
      String jobIdPrefix =
          BigQueryResourceNaming.createJobIdWithDestination(
              copyJobIdPrefix, finalTableDestination, -1, c.pane().getIndex());

      BigQueryHelpers.PendingJob retryJob =
          startCopy(
              bqServices.getJobService(c.getPipelineOptions().as(BigQueryOptions.class)),
              getDatasetService(c.getPipelineOptions().as(BigQueryOptions.class)),
              jobIdPrefix,
              finalTableRef,
              tempTables,
              writeDisposition,
              createDisposition,
              kmsKey,
              loadJobProjectId,
              loadJobReservation);
      return new PendingJobData(retryJob, finalTableDestination, tempTableStrings, window);
    }

    private BigQueryHelpers.PendingJob startCopy(
        JobService jobService,
        DatasetService datasetService,
        String jobIdPrefix,
        TableReference ref,
        List<TableReference> tempTables,
        WriteDisposition writeDisposition,
        CreateDisposition createDisposition,
        @Nullable String kmsKey,
        @Nullable ValueProvider<String> loadJobProjectId,
        @Nullable ValueProvider<String> loadJobReservation) {
      JobConfigurationTableCopy copyConfig =
          new JobConfigurationTableCopy()
              .setSourceTables(tempTables)
              .setDestinationTable(ref)
              .setWriteDisposition(writeDisposition.name())
              .setCreateDisposition(createDisposition.name());
      if (kmsKey != null) {
        copyConfig.setDestinationEncryptionConfiguration(
            new EncryptionConfiguration().setKmsKeyName(kmsKey));
      }

      String bqLocation =
          BigQueryHelpers.getDatasetLocation(
              datasetService, ref.getProjectId(), ref.getDatasetId());

      String projectId =
          loadJobProjectId == null || loadJobProjectId.get() == null
              ? ref.getProjectId()
              : loadJobProjectId.get();
      String reservation = loadJobReservation == null ? null : loadJobReservation.get();
      checkArgument(
          reservation == null || !reservation.isEmpty(), "loadJobReservation cannot be empty");
      BigQueryHelpers.PendingJob retryJob =
          new BigQueryHelpers.PendingJob(
              jobId -> {
                JobReference jobRef =
                    new JobReference()
                        .setProjectId(projectId)
                        .setJobId(jobId.getJobId())
                        .setLocation(bqLocation);
                LOG.info(
                    "Starting copy job for table {} using  {}, job id iteration {}",
                    ref,
                    jobRef,
                    jobId.getRetryIndex());
                try {
                  if (reservation == null) {
                    jobService.startCopyJob(jobRef, copyConfig);
                  } else {
                    jobService.startCopyJob(jobRef, copyConfig, reservation);
                  }
                } catch (IOException | InterruptedException e) {
                  if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                  }
                  LOG.warn("Copy job {} failed.", jobRef, e);
                  throw new RuntimeException(e);
                }
                return null;
              },
              // Function to poll the result of a load job.
              jobId -> {
                JobReference jobRef =
                    new JobReference()
                        .setProjectId(projectId)
                        .setJobId(jobId.getJobId())
                        .setLocation(bqLocation);
                try {
                  return jobService.pollJob(jobRef, BatchLoads.LOAD_JOB_POLL_MAX_RETRIES);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
              },
              // Function to lookup a job.
              jobId -> {
                JobReference jobRef =
                    new JobReference()
                        .setProjectId(projectId)
                        .setJobId(jobId.getJobId())
                        .setLocation(bqLocation);
                try {
                  return jobService.getJob(jobRef);
                } catch (InterruptedException | IOException e) {
                  if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                  }
                  throw new RuntimeException(e);
                }
              },
              maxRetryJobs,
              jobIdPrefix);
      return retryJob;
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);

      builder
          .add(
              DisplayData.item("firstPaneWriteDisposition", firstPaneWriteDisposition.toString())
                  .withLabel("Write Disposition"))
          .add(
              DisplayData.item("firstPaneCreateDisposition", firstPaneCreateDisposition.toString())
                  .withLabel("Create Disposition"))
          .add(
              DisplayData.item("launchesBigQueryJobs", true)
                  .withLabel("This transform launches BigQuery jobs to read/write elements."));
    }
  }

  public static class TempTableCleanupFn
      extends DoFn<KV<TableDestination, List<String>>, TableDestination> {

    private static final Logger LOG = LoggerFactory.getLogger(TempTableCleanupFn.class);
    static final String INVALID_TEMP_TABLE_COUNTER_NAME = "skippedInvalidTempTables";

    private final BigQueryServices bqServices;
    private final @Nullable String tempDataset;
    private final @Nullable DynamicDestinations<?, TableDestination> staticDestinations;
    private final boolean allowAnyCleanupJobName;
    private final Counter invalidTempTableCounter =
        Metrics.counter(TempTableCleanupFn.class, INVALID_TEMP_TABLE_COUNTER_NAME);
    private transient @Nullable DatasetService datasetService;

    public TempTableCleanupFn(BigQueryServices bqServices) {
      this(bqServices, null, null, false);
    }

    TempTableCleanupFn(
        BigQueryServices bqServices,
        @Nullable String tempDataset,
        @Nullable DynamicDestinations<?, TableDestination> staticDestinations,
        boolean allowAnyCleanupJobName) {
      this.bqServices = bqServices;
      this.tempDataset = tempDataset;
      this.staticDestinations = staticDestinations;
      this.allowAnyCleanupJobName = allowAnyCleanupJobName;
    }

    @ProcessElement
    public void processElement(
        PipelineOptions pipelineOptions,
        @Element KV<TableDestination, List<String>> tempTable,
        OutputReceiver<TableDestination> destinationOutputReceiver) {
      BigQueryOptions bqOptions = pipelineOptions.as(BigQueryOptions.class);
      @Nullable String jobName = bqOptions.getJobName();

      TableDestination outputDestination;
      TableReference expectedDestRef;
      boolean destinationMatched = true;
      if (staticDestinations != null) {
        TableDestination configuredDestination = staticDestinations.getDestination(null);
        expectedDestRef = resolveTableReferenceWithDefaultProject(configuredDestination, bqOptions);
        @Nullable TableDestination elementDestination = tempTable.getKey();
        destinationMatched = matchesResolvedTable(elementDestination, expectedDestRef, bqOptions);
        if (destinationMatched && elementDestination != null) {
          outputDestination = elementDestination.withTableReference(expectedDestRef);
        } else {
          outputDestination = configuredDestination.withTableReference(expectedDestRef);
          LOG.error(
              "Destination {} does not match configured destination {} during temp table cleanup.",
              elementDestination,
              outputDestination);
          invalidTempTableCounter.inc();
        }
      } else {
        @Nullable TableDestination elementDestination = tempTable.getKey();
        if (elementDestination == null || elementDestination.getTableSpec() == null) {
          LOG.error("Skipping temp table cleanup for null destination.");
          invalidTempTableCounter.inc();
          return;
        }
        try {
          expectedDestRef = resolveTableReferenceWithDefaultProject(elementDestination, bqOptions);
        } catch (IllegalArgumentException e) {
          LOG.error(
              "Skipping temp table cleanup for invalid destination {}.", elementDestination, e);
          invalidTempTableCounter.inc();
          return;
        }
        outputDestination = elementDestination;
      }

      @Nullable String expectedProject = expectedDestRef.getProjectId();
      @Nullable String expectedDataset =
          tempDataset != null ? tempDataset : expectedDestRef.getDatasetId();

      List<String> rawTempTables = tempTable.getValue();
      List<TableReference> validTableReferences = Lists.newArrayList();
      for (String tableName : rawTempTables) {
        TableReference tableRef;
        try {
          tableRef = BigQueryHelpers.fromJsonString(tableName, TableReference.class);
          if (allowAnyCleanupJobName) {
            BigQueryResourceNaming.validateTempTableReferenceForAnyJob(
                tableRef, expectedProject, expectedDataset);
          } else {
            BigQueryResourceNaming.validateTempTableReference(
                tableRef, expectedProject, expectedDataset, jobName);
          }
        } catch (RuntimeException e) {
          LOG.error("Skipping deletion of unexpected table reference {}.", tableName, e);
          invalidTempTableCounter.inc();
          continue;
        }
        validTableReferences.add(tableRef);
      }

      if (!validTableReferences.isEmpty()) {
        removeTemporaryTables(getDatasetService(pipelineOptions), validTableReferences);
      }

      // Skip emitting WriteResult when the static destination key did not match or when a
      // non-empty batch had no valid temporary tables.
      if (!destinationMatched) {
        LOG.error(
            "Suppressing output for mismatched destination {} (expected {}).",
            tempTable.getKey(),
            outputDestination);
        return;
      }
      if (!rawTempTables.isEmpty() && validTableReferences.isEmpty()) {
        LOG.error(
            "Suppressing output for destination {} because no temporary tables passed validation.",
            outputDestination);
        return;
      }
      destinationOutputReceiver.output(outputDestination);
    }

    private DatasetService getDatasetService(PipelineOptions pipelineOptions) {
      if (datasetService == null) {
        datasetService = bqServices.getDatasetService(pipelineOptions.as(BigQueryOptions.class));
      }
      return datasetService;
    }

    @VisibleForTesting
    public static void removeTemporaryTables(
        DatasetService datasetService, List<TableReference> tempTables) {
      for (TableReference tableRef : tempTables) {
        try {
          LOG.debug("Deleting table {}", BigQueryHelpers.toJsonString(tableRef));
          datasetService.deleteTable(tableRef);
        } catch (Exception e) {
          LOG.warn("Failed to delete the table {}", BigQueryHelpers.toJsonString(tableRef), e);
        }
      }
    }

    @Teardown
    public void onTeardown() {
      try {
        if (datasetService != null) {
          datasetService.close();
          datasetService = null;
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  private static TableReference resolveTableReferenceWithDefaultProject(
      TableDestination destination, BigQueryOptions options) {
    TableReference ref = destination.getTableReference();
    @Nullable String resolvedProject = BigQueryResourceNaming.resolveProjectId(ref, options);
    if (Strings.isNullOrEmpty(ref.getProjectId())
        && resolvedProject != null
        && !resolvedProject.isEmpty()) {
      ref.setProjectId(resolvedProject);
    }
    return ref;
  }

  private static boolean matchesResolvedTable(
      @Nullable TableDestination actualDestination,
      TableReference expectedResolvedRef,
      BigQueryOptions options) {
    if (actualDestination == null || actualDestination.getTableSpec() == null) {
      return false;
    }
    try {
      TableReference actualRef =
          resolveTableReferenceWithDefaultProject(actualDestination, options);
      return expectedResolvedRef.equals(actualRef);
    } catch (IllegalArgumentException e) {
      return false;
    }
  }
}
