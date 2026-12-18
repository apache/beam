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

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler.DefaultErrorHandler;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollection.IsBounded;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.PInput;
import org.apache.beam.sdk.values.POutput;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode;
import org.apache.iceberg.exceptions.ValidationException;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * Deletes the files under Iceberg table locations that table metadata does not reference.
 *
 * <p>The input is a bounded collection of table identifiers, in the dotted form ({@code db.table})
 * or the JSON form accepted by {@link
 * org.apache.beam.sdk.io.iceberg.IcebergUtils#parseTableIdentifier}. Each identifier is rendered in
 * a canonical form ({@link org.apache.beam.sdk.io.iceberg.IcebergUtils#tableIdentifierToString}),
 * and a table given more than once is cleaned once; identifiers that differ only in case are not
 * merged. The output has a {@link DeleteOrphanFilesResult} for each table that was cleaned, keyed
 * by its canonical identifier, and the location of every orphan file found:
 *
 * <pre>{@code
 * DeleteOrphanFiles.Output output =
 *     pipeline
 *         .apply(Create.of("db.events", "db.clicks"))
 *         .apply(
 *             IcebergIO.deleteOrphanFiles(catalogConfig)
 *                 .olderThan(Instant.parse("2026-12-01T00:00:00Z"))
 *                 .dryRun(true));
 * PCollection<KV<String, DeleteOrphanFilesResult>> results = output.getResults();
 * PCollection<KV<String, String>> orphanFiles = output.getOrphanFiles();
 * }</pre>
 *
 * <h3>How orphans are found</h3>
 *
 * <p>For each table, the files under the table's location that were last modified before the cutoff
 * ({@link #olderThan}, by default three days before the pipeline is constructed) are listed,
 * skipping hidden files and directories (names starting with {@code _} or {@code .}, except
 * partition directories). Every file that the table's metadata references is collected: the
 * manifest lists, manifests, data files and delete files of every snapshot, including snapshots
 * that only branches or tags keep, the current metadata file and the metadata files in its metadata
 * log, the version hint file, and every statistics and partition statistics file. A listed file
 * that nothing references is an orphan, including metadata files older than the current metadata
 * log.
 *
 * <p>Locations are compared by their path, within one table, and then by scheme and authority,
 * ignoring the case of schemes and authorities. Schemes and authorities can be declared equal with
 * {@link #equalSchemes} and {@link #equalAuthorities}; {@code s3a} and {@code s3n} are equal to
 * {@code s3} by default. A listed file whose path is referenced only under other schemes or
 * authorities is a conflict, handled as {@link #prefixMismatchMode} says: by default ({@link
 * PrefixMismatchMode#ERROR ERROR}) the table fails and nothing is deleted from it. Paths are
 * compared case-sensitively, so on a case-insensitive or Unicode-normalizing local file system a
 * referenced file listed under another spelling is an orphan.
 *
 * <p>Files are listed with a Hadoop {@code FileSystem} by default, which needs a Hadoop file system
 * for the table's scheme (there is none for {@code s3://}; {@code s3a://} needs {@code hadoop-aws})
 * and is configured only from the catalog's configuration properties, so credentials that only the
 * table's {@code FileIO} has, such as vended credentials, are not used. {@link #usePrefixListing}
 * lists with the table's {@code FileIO} instead, which object store {@code FileIO}s such as {@code
 * S3FileIO} and {@code GCSFileIO} support.
 *
 * <h3>Failure semantics</h3>
 *
 * <p>Every table that is planned is listed and compared with its metadata before any file is
 * deleted from any table. By default, a table that fails, including a table with conflicts, fails
 * the pipeline before anything is deleted. With {@link #withErrorHandler}, a table that cannot be
 * planned (for example, it does not exist, its identifier is malformed, garbage collection is
 * disabled, or its format version is not supported) or that has conflicts is instead sent to the
 * error handler as a {@link BadRecord} whose record is the canonical table identifier (or the raw
 * input when malformed), and the other tables continue. A malformed identifier is sent each time
 * it appears in the input, and any other table once. Nothing is deleted from a table that is sent
 * to the error handler, and it has no result.
 * Failures to list a table's location or to read its manifest lists or manifests still fail the
 * pipeline, also before anything is deleted.
 *
 * <p>Failed deletions do not fail the pipeline: they are logged and counted in the {@code
 * failedFileDeletions} metric. The result counts every orphan found, including files whose deletion
 * failed. Some {@code FileIO} implementations do not report every failed deletion. Unless {@link
 * #dryRun} is set, the outputs are emitted only after every orphan file has been deleted or has
 * failed to be deleted.
 *
 * <h3>Safety</h3>
 *
 * <p>Table metadata is read once, when each table is planned. A file written before the cutoff but
 * committed after that read is not referenced by the metadata that was read, and is deleted if it
 * is listed. Do not run orphan file cleanup concurrently with commits that add such files, for
 * example adding existing files to a table, and set the cutoff at least as far in the past as the
 * longest a writer may take between writing a file and committing it. A cutoff closer to the
 * present than that can delete files that are about to be committed, corrupting the table.
 *
 * <p>The default cutoff is computed when the pipeline is constructed. For a pipeline that is
 * constructed long before it runs, such as a template, the default cutoff is further in the past
 * than three days when the pipeline runs, which only keeps more files; set {@link #olderThan}
 * explicitly to control it.
 *
 * <p>Garbage collection must be enabled on every input table: a table with {@code
 * gc.enabled=false}, the setting for tables that share files with other tables, is refused. This
 * transform cannot detect tables that share files or locations on its own. In particular, if one
 * table's location contains another table's location, cleaning the outer table lists the inner
 * table's files, which the outer table's metadata does not reference, and deletes them, whatever
 * the inner table's settings. Do not clean such an outer table: set {@code gc.enabled=false} on it,
 * so that this transform refuses it. Data or metadata written outside the table location ({@code
 * write.data.path}, {@code write.metadata.path}) is not listed.
 *
 * <p>The input is processed in the global window, whatever its windowing, so that each table is
 * planned once. The outputs are in the global window.
 *
 * <h3>Comparison with Spark</h3>
 *
 * <p>This transform matches Iceberg's Spark {@code DeleteOrphanFiles} action, which cleans one
 * table, with these differences: many tables are processed in one pipeline, each with its own
 * result; failed tables can be sent to an error handler instead of failing the pipeline; the whole
 * table location is always listed, as there is no {@code location} or {@code compareToFileList}
 * option; files are deleted in batches of {@link #withDeleteBatchSize}, and {@link #dryRun} skips
 * deletion, rather than using a custom delete function; and conflicts are judged more
 * conservatively. A listed file that any referenced file matches is kept, even if other referenced
 * files with the same path differ in scheme or authority; equal-scheme and equal-authority mappings
 * apply whatever the case of the scheme or authority; and mappings that could not make their values
 * equal are rejected instead of silently leaving the values different.
 */
@AutoValue
public abstract class DeleteOrphanFiles
    extends PTransform<PCollection<String>, DeleteOrphanFiles.Output> {

  /** The default age of the files that are deleted. */
  static final long DEFAULT_OLDER_THAN_MILLIS = TimeUnit.DAYS.toMillis(3);

  /** Describes a table with conflicts. */
  static final String CONFLICTS_FOUND =
      "Table metadata references files that match listed files except for their scheme or"
          + " authority. Nothing was deleted from the table.";

  abstract IcebergCatalogConfig getCatalogConfig();

  abstract @Nullable Instant getOlderThan();

  abstract boolean getDryRun();

  abstract PrefixMismatchMode getPrefixMismatchMode();

  abstract ImmutableMap<String, String> getEqualSchemes();

  abstract ImmutableMap<String, String> getEqualAuthorities();

  abstract boolean getUsePrefixListing();

  abstract int getDeleteBatchSize();

  abstract BadRecordRouter getBadRecordRouter();

  abstract ErrorHandler<BadRecord, ?> getBadRecordErrorHandler();

  abstract Builder toBuilder();

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setCatalogConfig(IcebergCatalogConfig catalogConfig);

    abstract Builder setOlderThan(@Nullable Instant olderThan);

    abstract Builder setDryRun(boolean dryRun);

    abstract Builder setPrefixMismatchMode(PrefixMismatchMode prefixMismatchMode);

    abstract Builder setEqualSchemes(ImmutableMap<String, String> equalSchemes);

    abstract Builder setEqualAuthorities(ImmutableMap<String, String> equalAuthorities);

    abstract Builder setUsePrefixListing(boolean usePrefixListing);

    abstract Builder setDeleteBatchSize(int deleteBatchSize);

    abstract Builder setBadRecordRouter(BadRecordRouter badRecordRouter);

    abstract Builder setBadRecordErrorHandler(ErrorHandler<BadRecord, ?> badRecordErrorHandler);

    abstract DeleteOrphanFiles build();
  }

  /**
   * Returns a transform that deletes orphan files from tables in the catalog of {@code
   * catalogConfig}, with the default options. Prefer {@code
   * IcebergIO.deleteOrphanFiles(catalogConfig)}.
   */
  public static DeleteOrphanFiles of(IcebergCatalogConfig catalogConfig) {
    checkArgumentNotNull(catalogConfig, "catalogConfig must not be null");
    return new AutoValue_DeleteOrphanFiles.Builder()
        .setCatalogConfig(catalogConfig)
        .setDryRun(false)
        .setPrefixMismatchMode(PrefixMismatchMode.ERROR)
        .setEqualSchemes(ImmutableMap.of())
        .setEqualAuthorities(ImmutableMap.of())
        .setUsePrefixListing(false)
        .setDeleteBatchSize(BatchDeleteFiles.DEFAULT_BATCH_SIZE)
        .setBadRecordRouter(BadRecordRouter.THROWING_ROUTER)
        .setBadRecordErrorHandler(new DefaultErrorHandler<>())
        .build();
  }

  /**
   * Only deletes files last modified before {@code timestamp}. Defaults to three days before the
   * pipeline is constructed.
   *
   * <p>Files newer than the cutoff may belong to commits in progress. Set it at least as far in the
   * past as the longest a writer may take between writing a file and committing it: a cutoff closer
   * to the present can delete files that are about to be committed, corrupting the table.
   */
  public DeleteOrphanFiles olderThan(Instant timestamp) {
    checkArgumentNotNull(timestamp, "timestamp must not be null");
    return toBuilder().setOlderThan(timestamp).build();
  }

  /**
   * Whether to find orphan files without deleting them. Defaults to false. The outputs report the
   * files that would have been deleted.
   */
  public DeleteOrphanFiles dryRun(boolean dryRun) {
    return toBuilder().setDryRun(dryRun).build();
  }

  /**
   * What to do with a listed file whose path the metadata references only under other schemes or
   * authorities. Defaults to {@link PrefixMismatchMode#ERROR ERROR}, which fails the table without
   * deleting anything from it; {@link PrefixMismatchMode#IGNORE IGNORE} keeps such files, and
   * {@link PrefixMismatchMode#DELETE DELETE} deletes them, which cannot be undone. Prefer declaring
   * equal schemes and authorities with {@link #equalSchemes} and {@link #equalAuthorities}.
   */
  public DeleteOrphanFiles prefixMismatchMode(PrefixMismatchMode mode) {
    checkArgumentNotNull(mode, "mode must not be null");
    return toBuilder().setPrefixMismatchMode(mode).build();
  }

  /**
   * Schemes to treat as equal, in addition to {@code s3a} and {@code s3n}, which are equal to
   * {@code s3}. A key may list several schemes separated by commas (for example {@code "s3a,s3n" ->
   * "s3"}). Replaces any schemes set before.
   *
   * <p>Schemes are compared ignoring case, so keys and values may be given in any case, and keys
   * that differ only in case name the same scheme.
   *
   * <p>Each scheme is mapped only once, so every equal scheme must be mapped directly to the same
   * final scheme: a scheme may not be mapped to a scheme that is itself mapped to another one,
   * including through the defaults (for example, {@code "s3" -> "s3a"} would swap {@code s3} and
   * {@code s3a}; map {@code "s3,s3a,s3n" -> "s3a"} instead). Such mappings, and other invalid ones,
   * are rejected rather than silently making the schemes differ.
   *
   * @throws IllegalArgumentException if a key or value is null or blank, if a scheme is mapped to
   *     two different values, or if a scheme is mapped to a scheme that is itself mapped to another
   */
  public DeleteOrphanFiles equalSchemes(Map<String, String> equalSchemes) {
    checkArgumentNotNull(equalSchemes, "equalSchemes must not be null");
    validate(equalSchemes, getEqualAuthorities());
    return toBuilder().setEqualSchemes(ImmutableMap.copyOf(equalSchemes)).build();
  }

  /**
   * Authorities to treat as equal, in the same form and with the same rules as {@link
   * #equalSchemes}, without defaults. Replaces any authorities set before. Like schemes,
   * authorities are compared ignoring case.
   *
   * @throws IllegalArgumentException if a key or value is null or blank, if an authority is mapped
   *     to two different values, or if an authority is mapped to an authority that is itself mapped
   *     to another
   */
  public DeleteOrphanFiles equalAuthorities(Map<String, String> equalAuthorities) {
    checkArgumentNotNull(equalAuthorities, "equalAuthorities must not be null");
    validate(getEqualSchemes(), equalAuthorities);
    return toBuilder().setEqualAuthorities(ImmutableMap.copyOf(equalAuthorities)).build();
  }

  /** Validates the maps as the policy that {@link #expand} builds from them would. */
  private void validate(Map<String, String> equalSchemes, Map<String, String> equalAuthorities) {
    OrphanLocationPolicy.of(getPrefixMismatchMode(), equalSchemes, equalAuthorities);
  }

  /**
   * Whether to list files with the table's {@code FileIO} prefix operations instead of a Hadoop
   * {@code FileSystem}. Defaults to false.
   */
  public DeleteOrphanFiles usePrefixListing(boolean usePrefixListing) {
    return toBuilder().setUsePrefixListing(usePrefixListing).build();
  }

  /**
   * Deletes at most {@code batchSize} files of a table in each delete request. Defaults to 10,000.
   *
   * @throws IllegalArgumentException if {@code batchSize} is not positive
   */
  public DeleteOrphanFiles withDeleteBatchSize(int batchSize) {
    checkArgument(batchSize > 0, "Batch size must be positive, but was %s", batchSize);
    return toBuilder().setDeleteBatchSize(batchSize).build();
  }

  /**
   * Sends tables that cannot be planned or that have conflicts to {@code errorHandler} instead of
   * failing the pipeline. See the class documentation for which failures are sent.
   */
  public DeleteOrphanFiles withErrorHandler(ErrorHandler<BadRecord, ?> errorHandler) {
    checkArgumentNotNull(errorHandler, "errorHandler must not be null");
    return toBuilder()
        .setBadRecordErrorHandler(errorHandler)
        .setBadRecordRouter(BadRecordRouter.RECORDING_ROUTER)
        .build();
  }

  /** The outputs of {@link DeleteOrphanFiles}. */
  public static final class Output implements POutput {
    private static final TupleTag<KV<String, DeleteOrphanFilesResult>> RESULTS_TAG =
        new TupleTag<KV<String, DeleteOrphanFilesResult>>() {};
    private static final TupleTag<KV<String, String>> ORPHAN_FILES_TAG =
        new TupleTag<KV<String, String>>() {};

    private final Pipeline pipeline;
    private final PCollection<KV<String, DeleteOrphanFilesResult>> results;
    private final PCollection<KV<String, String>> orphanFiles;

    private Output(
        Pipeline pipeline,
        PCollection<KV<String, DeleteOrphanFilesResult>> results,
        PCollection<KV<String, String>> orphanFiles) {
      this.pipeline = pipeline;
      this.results = results;
      this.orphanFiles = orphanFiles;
    }

    /**
     * A result for each table that was planned without failing and had no conflicts, keyed by its
     * canonical identifier, including tables without orphans. Emitted after every orphan file was
     * deleted or failed to be deleted. With {@link #dryRun}, nothing was deleted, and the counts
     * are the files that would have been deleted.
     */
    public PCollection<KV<String, DeleteOrphanFilesResult>> getResults() {
      return results;
    }

    /**
     * The location of each orphan file found, keyed by the canonical identifier of its table.
     * Emitted after every orphan file was deleted or failed to be deleted. With {@link #dryRun},
     * the files that would have been deleted.
     */
    public PCollection<KV<String, String>> getOrphanFiles() {
      return orphanFiles;
    }

    @Override
    public Pipeline getPipeline() {
      return pipeline;
    }

    @Override
    public Map<TupleTag<?>, PValue> expand() {
      return ImmutableMap.of(RESULTS_TAG, results, ORPHAN_FILES_TAG, orphanFiles);
    }

    @Override
    public void finishSpecifyingOutput(
        String transformName, PInput input, PTransform<?, ?> transform) {}
  }

  @Override
  public Output expand(PCollection<String> tables) {
    checkArgument(
        tables.isBounded() == IsBounded.BOUNDED,
        "DeleteOrphanFiles requires a bounded input collection of table identifiers");
    Pipeline pipeline = tables.getPipeline();
    Coder<SnapshotDescriptor> descriptorCoder;
    Coder<FileInfo> fileInfoCoder;
    Coder<ListingDescriptor> listingCoder;
    Coder<DeleteOrphanFilesResult> resultCoder;
    try {
      descriptorCoder = pipeline.getSchemaRegistry().getSchemaCoder(SnapshotDescriptor.class);
      fileInfoCoder = pipeline.getSchemaRegistry().getSchemaCoder(FileInfo.class);
      listingCoder = pipeline.getSchemaRegistry().getSchemaCoder(ListingDescriptor.class);
      resultCoder = pipeline.getSchemaRegistry().getSchemaCoder(DeleteOrphanFilesResult.class);
    } catch (NoSuchSchemaException e) {
      throw new IllegalStateException("Maintenance types must have schemas", e);
    }
    KvCoder<String, String> stringPairCoder =
        KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of());
    KvCoder<String, DeleteOrphanFilesResult> keyedResultCoder =
        KvCoder.of(StringUtf8Coder.of(), resultCoder);
    long olderThanMillis = resolveOlderThanMillis();

    // Canonicalize the identifiers and remove duplicates, so that each table is planned once.
    PCollectionTuple canonical =
        tables
            .apply(
                "GlobalWindow",
                Window.<String>into(new GlobalWindows())
                    .triggering(DefaultTrigger.of())
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply(
                "Canonicalize",
                ParDo.of(new CanonicalizeFn(getBadRecordRouter()))
                    .withOutputTags(
                        CanonicalizeFn.TABLES, TupleTagList.of(BadRecordRouter.BAD_RECORD_TAG)));
    addErrors(canonical);

    PCollectionTuple planned =
        canonical
            .get(CanonicalizeFn.TABLES)
            .setCoder(StringUtf8Coder.of())
            .apply("Distinct", Distinct.create())
            .apply(
                "Plan",
                ParDo.of(
                        new PlanOrphanCleanupFn(
                            getCatalogConfig(),
                            olderThanMillis,
                            getUsePrefixListing(),
                            getBadRecordRouter()))
                    .withOutputTags(
                        PlanOrphanCleanupFn.SNAPSHOTS,
                        TupleTagList.of(PlanOrphanCleanupFn.REACHABLE_FILES)
                            .and(PlanOrphanCleanupFn.LISTINGS)
                            .and(PlanOrphanCleanupFn.PLANNED_TABLES)
                            .and(BadRecordRouter.BAD_RECORD_TAG)));
    addErrors(planned);

    PCollection<FileInfo> walked =
        planned
            .get(PlanOrphanCleanupFn.SNAPSHOTS)
            .setCoder(descriptorCoder)
            .apply("WalkSnapshots", WalkSnapshots.of(getCatalogConfig()));
    PCollection<FileInfo> listed =
        planned
            .get(PlanOrphanCleanupFn.LISTINGS)
            .setCoder(listingCoder)
            .apply("ListStorage", ListStorage.of(getCatalogConfig()));
    SetDifference.Result difference =
        PCollectionList.of(walked)
            .and(planned.get(PlanOrphanCleanupFn.REACHABLE_FILES).setCoder(fileInfoCoder))
            .and(listed)
            .apply("FlattenFiles", Flatten.pCollections())
            .setCoder(fileInfoCoder)
            .apply(
                "FindOrphans",
                SetDifference.withConflicts(
                    OrphanLocationPolicy.of(
                        getPrefixMismatchMode(), getEqualSchemes(), getEqualAuthorities())));

    // A table with conflicts fails, or is sent to the error handler, and its orphans and its result
    // are dropped by reading the reported tables as a side input. Every step that leads to a
    // deletion reads this side input, which is only ready once every table has been planned,
    // listed and compared, and every conflict reported. So no file is deleted from any table
    // before then, and in the default mode a failure in those steps, including a conflict, fails
    // the pipeline before anything is deleted. The side input is kept in every prefix mismatch
    // mode, even those that report no conflicts, for this reason.
    PCollectionTuple reported =
        difference
            .conflicts()
            .apply("GroupConflicts", GroupByKey.create())
            .apply(
                "ReportConflicts",
                ParDo.of(new ReportConflictsFn(getBadRecordRouter()))
                    .withOutputTags(
                        ReportConflictsFn.REPORTED_TABLES,
                        TupleTagList.of(BadRecordRouter.BAD_RECORD_TAG)));
    addErrors(reported);
    PCollectionView<Map<String, Boolean>> conflictingTables =
        reported
            .get(ReportConflictsFn.REPORTED_TABLES)
            .setCoder(KvCoder.of(StringUtf8Coder.of(), BooleanCoder.of()))
            .apply("ConflictingTables", View.asMap());

    PCollection<FileInfo> orphans =
        difference
            .deletions()
            .apply(
                "DropConflictingOrphans",
                ParDo.of(
                        new DropConflictingTablesFn<FileInfo>(
                            conflictingTables, FileInfo::getTableIdentifier))
                    .withSideInputs(conflictingTables))
            .setCoder(fileInfoCoder);
    PCollection<String> cleanedTables =
        planned
            .get(PlanOrphanCleanupFn.PLANNED_TABLES)
            .setCoder(StringUtf8Coder.of())
            .apply(
                "DropConflictingTables",
                ParDo.of(
                        new DropConflictingTablesFn<String>(
                            conflictingTables, (String table) -> table))
                    .withSideInputs(conflictingTables))
            .setCoder(StringUtf8Coder.of());

    PCollection<KV<String, String>> orphanFiles =
        orphans
            .apply(
                "OrphanLocations",
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.strings()))
                    .via(file -> KV.of(file.getTableIdentifier(), file.getPath())))
            .setCoder(stringPairCoder);
    TypeDescriptor<KV<String, DeleteOrphanFilesResult>> resultType =
        TypeDescriptors.kvs(
            TypeDescriptors.strings(), TypeDescriptor.of(DeleteOrphanFilesResult.class));
    PCollection<KV<String, DeleteOrphanFilesResult>> found =
        orphans
            .apply(
                "CountOrphans",
                MapElements.into(resultType)
                    .via(
                        file ->
                            KV.of(
                                file.getTableIdentifier(),
                                DeleteOrphanFilesResult.ofOrphanFiles(1L))))
            .setCoder(keyedResultCoder);
    PCollection<KV<String, DeleteOrphanFilesResult>> zeros =
        cleanedTables
            .apply(
                "ZeroResults",
                MapElements.into(resultType)
                    .via(table -> KV.of(table, DeleteOrphanFilesResult.zeros())))
            .setCoder(keyedResultCoder);
    PCollection<KV<String, DeleteOrphanFilesResult>> results =
        PCollectionList.of(found)
            .and(zeros)
            .apply("FlattenResults", Flatten.pCollections())
            .apply("SumPerTable", Combine.perKey(DeleteOrphanFilesResult.sum()))
            .setCoder(keyedResultCoder);

    // A dry run does not apply the deletion step at all. Otherwise, the outputs wait for every
    // deletion to finish, so that nothing downstream sees them before the files are deleted.
    if (!getDryRun()) {
      PCollection<KV<String, FileCategoryCounts>> deleted =
          orphans.apply(
              "DeleteOrphans",
              BatchDeleteFiles.of(getCatalogConfig()).withBatchSize(getDeleteBatchSize()));
      orphanFiles =
          orphanFiles
              .apply("OrphanLocationsAfterDeletion", Wait.on(deleted))
              .setCoder(stringPairCoder);
      results = results.apply("ResultsAfterDeletion", Wait.on(deleted)).setCoder(keyedResultCoder);
    }
    return new Output(pipeline, results, orphanFiles);
  }

  private long resolveOlderThanMillis() {
    Instant olderThan = getOlderThan();
    return olderThan != null
        ? olderThan.getMillis()
        : System.currentTimeMillis() - DEFAULT_OLDER_THAN_MILLIS;
  }

  private void addErrors(PCollectionTuple outputs) {
    getBadRecordErrorHandler()
        .addErrorCollection(
            outputs
                .get(BadRecordRouter.BAD_RECORD_TAG)
                .setCoder(BadRecord.getCoder(outputs.getPipeline())));
  }

  @Override
  public void populateDisplayData(DisplayData.Builder builder) {
    super.populateDisplayData(builder);
    builder
        .addIfNotNull(
            DisplayData.item("olderThan", getOlderThan()).withLabel("Delete Files Older Than"))
        .add(DisplayData.item("dryRun", getDryRun()).withLabel("Dry Run"))
        .add(
            DisplayData.item("prefixMismatchMode", getPrefixMismatchMode().toString())
                .withLabel("Prefix Mismatch Mode"))
        .add(
            DisplayData.item("usePrefixListing", getUsePrefixListing())
                .withLabel("Use Prefix Listing"))
        .add(
            DisplayData.item("deleteBatchSize", getDeleteBatchSize())
                .withLabel("Delete Batch Size"));
    if (!getEqualSchemes().isEmpty()) {
      builder.add(
          DisplayData.item("equalSchemes", getEqualSchemes().toString())
              .withLabel("Equal Schemes"));
    }
    if (!getEqualAuthorities().isEmpty()) {
      builder.add(
          DisplayData.item("equalAuthorities", getEqualAuthorities().toString())
              .withLabel("Equal Authorities"));
    }
  }

  /**
   * Canonicalizes table identifiers ({@link ResolveTables#canonicalize}), sending malformed ones to
   * the {@link BadRecordRouter}.
   */
  private static class CanonicalizeFn extends DoFn<String, String> {
    static final TupleTag<String> TABLES = new TupleTag<String>() {};

    private final BadRecordRouter badRecordRouter;

    CanonicalizeFn(BadRecordRouter badRecordRouter) {
      this.badRecordRouter = badRecordRouter;
    }

    @ProcessElement
    public void processElement(@Element String tableIdentifier, MultiOutputReceiver output)
        throws Exception {
      String canonical;
      try {
        canonical = ResolveTables.canonicalize(tableIdentifier);
      } catch (RuntimeException e) {
        PlanOrphanCleanupFn.route(badRecordRouter, output, tableIdentifier, e);
        return;
      }
      output.get(TABLES).output(canonical);
    }
  }

  /**
   * Fails each table with conflicts, or sends it to the {@link BadRecordRouter}, with a {@link
   * ValidationException} listing its conflicts, and then outputs the table, keyed by its
   * identifier.
   */
  private static class ReportConflictsFn
      extends DoFn<KV<String, Iterable<String>>, KV<String, Boolean>> {
    static final TupleTag<KV<String, Boolean>> REPORTED_TABLES =
        new TupleTag<KV<String, Boolean>>() {};

    private final BadRecordRouter badRecordRouter;

    ReportConflictsFn(BadRecordRouter badRecordRouter) {
      this.badRecordRouter = badRecordRouter;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<String>> tableConflicts, MultiOutputReceiver output)
        throws Exception {
      TreeSet<String> conflicts = new TreeSet<>();
      for (String conflict : tableConflicts.getValue()) {
        conflicts.add(conflict);
      }
      String table = tableConflicts.getKey();
      ValidationException conflict =
          new ValidationException(
              "Unable to determine whether certain files of table %s are orphans. Its metadata"
                  + " references files that match listed files except for their scheme or"
                  + " authority. Inspect the conflicting schemes and authorities, given as"
                  + " (referenced, listed), and declare the ones that are equal with"
                  + " equalSchemes() and equalAuthorities(). Set prefixMismatchMode to IGNORE to"
                  + " keep the remaining conflicting files, or to DELETE only if you are certain"
                  + " that the remaining conflicting schemes and authorities are different; deleted"
                  + " files cannot be recovered. Conflicting schemes and authorities: %s.",
              table, conflicts);
      badRecordRouter.route(output, table, StringUtf8Coder.of(), conflict, CONFLICTS_FOUND);
      output.get(REPORTED_TABLES).output(KV.of(table, true));
    }
  }

  /** Drops the elements of tables with conflicts. */
  private static class DropConflictingTablesFn<T> extends DoFn<T, T> {
    private final PCollectionView<Map<String, Boolean>> conflictingTables;
    private final SerializableFunction<T, String> tableIdentifier;

    DropConflictingTablesFn(
        PCollectionView<Map<String, Boolean>> conflictingTables,
        SerializableFunction<T, String> tableIdentifier) {
      this.conflictingTables = conflictingTables;
      this.tableIdentifier = tableIdentifier;
    }

    @ProcessElement
    public void processElement(ProcessContext context) {
      T element = context.element();
      if (!context.sideInput(conflictingTables).containsKey(tableIdentifier.apply(element))) {
        context.output(element);
      }
    }
  }
}
