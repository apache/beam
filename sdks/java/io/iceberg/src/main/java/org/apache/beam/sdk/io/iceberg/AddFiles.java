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
package org.apache.beam.sdk.io.iceberg;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.io.iceberg.AddFiles.ConvertToDataFile.DATA_FILES;
import static org.apache.beam.sdk.io.iceberg.AddFiles.ConvertToDataFile.ERRORS;
import static org.apache.beam.sdk.metrics.Metrics.counter;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.sdk.values.PCollection.IsBounded.UNBOUNDED;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.io.iceberg.SchemaEvolutionConfig.UnverifiableFileHandling;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.orc.OrcMetrics;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageType;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Registers existing Parquet, ORC or Avro files in an Iceberg table without rewriting them: each
 * path becomes a {@link DataFile} with partition metadata and column stats, batched into manifests
 * and committed as snapshots.
 *
 * <p>{@link AddFiles} is offered as a Managed transform. Its input is a {@link PCollection} of
 * {@link Row}s with a single string field, the file's path, and its options are listed in {@link
 * AddFilesSchemaTransformProvider.Configuration}:
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", "db.sales",
 *         "catalog_properties", Map.of("type", "rest", "uri", catalogUri),
 *         "error_handling", Map.of("output", "errors"));
 *
 * PCollectionRowTuple result =
 *     paths.apply(Managed.write(Managed.ICEBERG_ADD_FILES).withConfig(config));
 * }</pre>
 *
 * <p>Outputs: {@code snapshots} (one row per commit), {@code errors} (one row per file that could
 * not be registered: {@code file}, {@code error}), and {@code dry_run_report} when a dry run is
 * configured. Through Managed, error rows are only output when {@code error_handling} is set, under
 * the name it gives.
 *
 * <p><b>Schema evolution.</b> With schema evolution options set ({@link SchemaEvolutionConfig}), a
 * pre-pass reads every Parquet footer, classifies the change each distinct file schema needs on the
 * table (add a column, relax a required column, promote a type), commits the allowed changes in one
 * transaction, and only then registers the files. Manifest entries are immutable, so this ordering
 * is what guarantees that every registered file carries stats for every column it has. Files whose
 * schema needs a change that is not allowed, or that conflicts with the table or with another file,
 * are incompatible: by default the pipeline fails before committing anything, or routes them to
 * {@code errors} (see {@link SchemaEvolutionConfig.IncompatibleSchemaHandling}). The per-file
 * checks read Parquet footers: an ORC or Avro file, or a pinned column the footer has no null count
 * for, cannot be verified and goes to {@code errors} unless {@link
 * SchemaEvolutionConfig.UnverifiableFileHandling#ACCEPT} registers it on trust. On {@code main},
 * the pre-pass creates a missing table from the union of the file schemas. If no readable Parquet
 * schema can seed it, nothing is created and every file goes to {@code errors}. Schema evolution
 * currently requires bounded input; unbounded input with options set is rejected at construction.
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", "db.sales",
 *         "catalog_properties", catalogProperties,
 *         "schema_evolution_options", List.of("ALLOW_FIELD_ADDITION", "ALLOW_TYPE_PROMOTION"),
 *         "required_columns", List.of("id"));
 * paths.apply(Managed.write(Managed.ICEBERG_ADD_FILES).withConfig(config));
 * }</pre>
 *
 * <p>Without options the table schema is never changed and files register as-is: columns the table
 * does not have get no stats and are not readable, and a nested column the table does not know can
 * make that file, and any scan that includes it, fail in an Iceberg reader.
 */
public class AddFiles extends PTransform<PCollection<String>, PCollectionRowTuple> {
  static final String OUTPUT_TAG = "snapshots";
  static final String ERROR_TAG = "errors";

  /** Only present with {@link SchemaEvolutionConfig#getDryRun()}. */
  static final String DRY_RUN_TAG = "dry_run_report";

  private static final Duration DEFAULT_TRIGGER_INTERVAL = Duration.standardMinutes(10);
  private static final Counter numManifestFilesAdded =
      counter(AddFiles.class, "numManifestFilesAdded");
  private static final Counter numDataFilesAdded = counter(AddFiles.class, "numDataFilesAdded");
  private static final Counter numErrorFiles = counter(AddFiles.class, "numErrorFiles");
  static final String UNCHECKED_FORMAT_COUNTER = "numUncheckedFormatFiles";
  static final String UNPROVEN_PINS_COUNTER = "numUnprovenPinFiles";
  private static final Counter numUncheckedFormatFiles =
      counter(AddFiles.class, UNCHECKED_FORMAT_COUNTER);
  private static final Counter numUnprovenPinFiles = counter(AddFiles.class, UNPROVEN_PINS_COUNTER);
  private static final Logger LOG = LoggerFactory.getLogger(AddFiles.class);
  private static final int DEFAULT_DATAFILES_PER_MANIFEST = 10_000;
  private static final int DEFAULT_MAX_MANIFESTS_PER_SNAPSHOT = 100;
  static final Schema ERROR_SCHEMA =
      Schema.builder().addStringField("file").addStringField("error").build();

  /**
   * Error rows from the dynamic path, which names the table the file was headed for; empty when
   * none could be determined. Single-table mode keeps {@link #ERROR_SCHEMA} as it was, so adding
   * dynamic destinations does not change the shape of an existing pipeline's error output.
   */
  static final Schema DYNAMIC_ERROR_SCHEMA =
      Schema.builder()
          .addStringField("file")
          .addStringField("error")
          .addStringField("table")
          .build();

  private static final long MANIFEST_PREFIX = UUID.randomUUID().getMostSignificantBits();
  private final IcebergCatalogConfig catalogConfig;
  private final String tableIdentifier;
  private @Nullable Duration intervalTrigger;
  private @Nullable String pathPattern;
  private @Nullable String branch;
  private final int manifestFileSize;
  private final @Nullable String locationPrefix;
  private final @Nullable List<String> partitionFields;
  private final @Nullable List<String> sortFields;
  private final @Nullable Map<String, String> tableProps;
  private final SchemaEvolutionConfig evolution;
  private CommitSchemaUnion.Committer committer = CommitSchemaUnion.DEFAULT_COMMITTER;

  public AddFiles(
      IcebergCatalogConfig catalogConfig,
      String tableIdentifier,
      @Nullable String locationPrefix,
      @Nullable List<String> partitionFields,
      @Nullable List<String> sortFields,
      @Nullable Map<String, String> tableProps,
      @Nullable Integer manifestFileSize,
      @Nullable Duration intervalTrigger) {
    this(
        catalogConfig,
        tableIdentifier,
        locationPrefix,
        partitionFields,
        sortFields,
        tableProps,
        manifestFileSize,
        intervalTrigger,
        null);
  }

  /**
   * @param locationPrefix when set on a partitioned table, the partition is read from the path
   *     after this prefix instead of from the file's column stats. A table partitioned by {@code
   *     dt} then accepts files under {@code dt=2024-01-15/} that have no {@code dt} column
   * @param partitionFields partition spec applied when the table is created by this transform
   * @param sortFields sort order applied when the table is created by this transform
   * @param tableProps table properties applied when the table is created by this transform
   * @param manifestFileSize data files per manifest
   * @param intervalTrigger streaming only: how often manifests are committed
   * @param evolution schema evolution settings; null or no options means the schema is never
   *     changed
   */
  public AddFiles(
      IcebergCatalogConfig catalogConfig,
      String tableIdentifier,
      @Nullable String locationPrefix,
      @Nullable List<String> partitionFields,
      @Nullable List<String> sortFields,
      @Nullable Map<String, String> tableProps,
      @Nullable Integer manifestFileSize,
      @Nullable Duration intervalTrigger,
      @Nullable SchemaEvolutionConfig evolution) {
    this.evolution = evolution != null ? evolution : SchemaEvolutionConfig.disabled();
    this.catalogConfig = catalogConfig;
    this.tableIdentifier = tableIdentifier;
    this.partitionFields = partitionFields;
    this.sortFields = sortFields;
    this.tableProps = tableProps;
    this.intervalTrigger = intervalTrigger;
    this.manifestFileSize =
        manifestFileSize != null ? manifestFileSize : DEFAULT_DATAFILES_PER_MANIFEST;
    this.locationPrefix = locationPrefix;
  }

  /**
   * Appends files to the named Iceberg branch on every destination table. Pass {@code null} to use
   * the default branch, {@code main}. Any other branch must already exist. Tags are read-only.
   *
   * <p>Iceberg shares the schema and name mapping across all branches of a table.
   */
  public AddFiles withBranch(@Nullable String branch) {
    IcebergUtils.validateBranchName(branch);
    this.branch = branch;
    return this;
  }

  /**
   * A rule that routes each file to a destination table, read from the file's own path: a glob with
   * {@code {name}} placeholders, whose captures fill in the table identifier as a template. So
   * {@code gs://lake/export/{tbl}/**} with table {@code sales.{tbl}} routes a file under {@code
   * export/orders/} to {@code sales.orders}.
   *
   * <p>Everything that can be settled without the input is settled here: a mistyped pattern, a
   * template naming something the pattern never captures, or an option this cannot be combined with
   * is one exception at submit time, not one error row per file.
   */
  public AddFiles withPathPattern(String pathPattern) {
    // these are the only copies; the YAML keys are named because the provider defers to them.
    // checkArgument, not checkState: PathPattern below throws the same for a bad pattern, and the
    // provider used to throw it for these.
    Preconditions.checkArgument(
        evolution.isEnabled(),
        "A path pattern needs schema evolution (schema_evolution_options in YAML): the pre-pass is"
            + " what decides each table.");
    Preconditions.checkArgument(
        !evolution.getDryRun(),
        "A dry run of a path pattern (dry_run in YAML) is not supported yet.");
    Preconditions.checkArgument(
        Strings.isNullOrEmpty(locationPrefix),
        "A path pattern cannot be combined with a location prefix (location_prefix in YAML): one"
            + " fixed prefix cannot stop short of each file's own table folder, so the folder ends"
            + " up inside the partition path ('orders/dt=2024-01-15/' where the table is"
            + " partitioned only by 'dt').");
    PathPattern compiled = PathPattern.compile(pathPattern);
    compiled.checkRenderable(tableIdentifier);
    this.pathPattern = pathPattern;
    return this;
  }

  /**
   * Collapses batch input to one window, for two reasons: the schema pre-pass is one pass over the
   * whole input, and {@link GroupIntoBatches} sizes per key and window, so upstream windowing only
   * divides {@code manifestFileSize} into smaller manifests and more snapshots. The default trigger
   * keeps a triggered input from firing the pre-pass more than once.
   *
   * <p>Streaming keeps the caller's windowing: the snapshots output descends from this, and a
   * global window under the default trigger never closes.
   *
   * <p>Applied before the input branches rather than after, so the error output of each branch
   * shares this windowing. {@code FlattenErrors} rejects a mix.
   */
  private static PCollection<String> collapseToOneWindow(PCollection<String> input) {
    return input.apply(
        "CollapseToOneWindow",
        Window.<String>into(new GlobalWindows())
            .triggering(DefaultTrigger.of())
            .discardingFiredPanes());
  }

  @Override
  public PCollectionRowTuple expand(PCollection<String> input) {
    if (input.isBounded().equals(UNBOUNDED)) {
      Preconditions.checkArgument(
          !evolution.isEnabled(),
          "Schema evolution is not yet supported for unbounded input: run a batch pipeline or"
              + " remove the schema evolution options.");
      intervalTrigger = intervalTrigger != null ? intervalTrigger : DEFAULT_TRIGGER_INTERVAL;
      LOG.info(
          "AddFiles configured to generate a new manifest after accumulating {} files, or after {} seconds.",
          manifestFileSize,
          intervalTrigger.getStandardSeconds());
    } else {
      checkState(
          intervalTrigger == null,
          "Specifying an interval trigger is only supported for streaming pipelines.");
    }

    if (!Strings.isNullOrEmpty(locationPrefix)) {
      LOG.info(
          "AddFiles configured to build partition metadata after the prefix: '{}'", locationPrefix);
    }

    CommitSchemaUnion.Settings settings =
        new CommitSchemaUnion.Settings(
            evolution,
            evolution.incompatibleSchemaHandlingFor(input.isBounded()),
            new CommitSchemaUnion.NewTableSettings(partitionFields, sortFields, tableProps),
            branch);

    // every stage that can reject a file appends here; one Flatten publishes them together
    List<PCollection<Row>> errorSources = new ArrayList<>();

    PCollection<String> files =
        input.isBounded().equals(UNBOUNDED) ? input : collapseToOneWindow(input);

    PCollection<KV<String, String>> keyedPaths;

    if (pathPattern != null) {
      PCollectionTuple routed =
          files.apply(
              "RouteFiles",
              ParDo.of(new RouteFiles(checkStateNotNull(pathPattern), tableIdentifier))
                  .withOutputTags(RouteFiles.ROUTED, TupleTagList.of(RouteFiles.ERRORS)));
      errorSources.add(routed.get(RouteFiles.ERRORS).setRowSchema(DYNAMIC_ERROR_SCHEMA));

      PCollection<KV<String, String>> routedPaths =
          routed
              .get(RouteFiles.ROUTED)
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));

      PCollectionView<Map<String, SchemaCommitVerdict>> verdicts =
          verdictView(distinctSchemasPerTable(routedPaths), settings);

      PCollectionTuple gated =
          routedPaths.apply(
              "TableGate",
              ParDo.of(new TableGate(verdicts))
                  .withSideInputs(verdicts)
                  .withOutputTags(TableGate.RELEASED, TupleTagList.of(TableGate.ERRORS)));
      errorSources.add(gated.get(TableGate.ERRORS).setRowSchema(DYNAMIC_ERROR_SCHEMA));
      keyedPaths =
          gated
              .get(TableGate.RELEASED)
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
    } else {
      PCollection<String> paths = files;
      if (evolution.isEnabled()) {
        PCollection<List<CollectDistinctSchemas.SchemaGroup>> schemas = distinctSchemas(files);
        if (evolution.getDryRun()) {
          return report(schemas, settings);
        }
        PCollection<SchemaCommitVerdict> committed = commitSchema(schemas, settings);
        paths = files.apply("WaitForSchemaCommit", Wait.on(committed));
      }

      keyedPaths =
          paths.apply(
              "KeyByTable",
              WithKeys.<String, String>of(tableIdentifier).withKeyType(TypeDescriptors.strings()));
    }

    PCollectionTuple dataFiles =
        keyedPaths.apply(
            "ConvertToDataFiles",
            ParDo.of(
                    new ConvertToDataFile(
                        catalogConfig,
                        pathPattern != null,
                        locationPrefix,
                        partitionFields,
                        sortFields,
                        tableProps,
                        evolution,
                        branch))
                .withOutputTags(DATA_FILES, TupleTagList.of(ERRORS)));
    SchemaCoder<SerializableDataFile> sdfCoder;
    SchemaCoder<ManifestKey> manifestKeyCoder;
    try {
      SchemaRegistry schemas = SchemaRegistry.createDefault();
      sdfCoder = schemas.getSchemaCoder(SerializableDataFile.class);
      manifestKeyCoder = schemas.getSchemaCoder(ManifestKey.class);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    PCollection<KV<ManifestKey, SerializableDataFile>> keyedFiles =
        dataFiles
            .get(DATA_FILES)
            .setCoder(KvCoder.of(StringUtf8Coder.of(), sdfCoder))
            .apply(
                "AddTableAndSpecIdKey",
                ParDo.of(
                    new DoFn<
                        KV<String, SerializableDataFile>, KV<ManifestKey, SerializableDataFile>>() {
                      @ProcessElement
                      public void process(
                          @Element KV<String, SerializableDataFile> element,
                          OutputReceiver<KV<ManifestKey, SerializableDataFile>> out) {
                        SerializableDataFile file = element.getValue();
                        out.output(
                            KV.of(
                                ManifestKey.of(element.getKey(), file.getPartitionSpecId()), file));
                      }
                    }))
            .setCoder(KvCoder.of(manifestKeyCoder, sdfCoder));

    GroupIntoBatches<ManifestKey, SerializableDataFile> batchDataFiles =
        GroupIntoBatches.ofSize(manifestFileSize);
    GroupIntoBatches<String, byte[]> batchManifestFiles =
        GroupIntoBatches.ofSize(DEFAULT_MAX_MANIFESTS_PER_SNAPSHOT);

    if (keyedFiles.isBounded().equals(UNBOUNDED)) {
      batchDataFiles = batchDataFiles.withMaxBufferingDuration(checkStateNotNull(intervalTrigger));
      batchManifestFiles =
          batchManifestFiles.withMaxBufferingDuration(checkStateNotNull(intervalTrigger));
    }

    PCollection<KV<ManifestKey, Iterable<SerializableDataFile>>> groupedFiles =
        keyedFiles.apply("GroupDataFilesIntoBatches", batchDataFiles);

    PCollection<KV<String, byte[]>> manifests =
        groupedFiles.apply("CreateManifests", ParDo.of(new CreateManifests(catalogConfig)));

    PCollection<Row> snapshots =
        manifests
            .apply("GatherManifests", batchManifestFiles)
            .apply("CommitManifests", ParDo.of(new CommitManifestFilesDoFn(catalogConfig, branch)))
            .setRowSchema(SnapshotInfo.getSchema());

    errorSources.add(
        dataFiles
            .get(ERRORS)
            .setRowSchema(pathPattern == null ? ERROR_SCHEMA : DYNAMIC_ERROR_SCHEMA));

    PCollection<Row> errors =
        PCollectionList.of(errorSources).apply("FlattenErrors", Flatten.pCollections());

    return PCollectionRowTuple.of(OUTPUT_TAG, snapshots, ERROR_TAG, errors);
  }

  /** The footer read is keyed, so the single-table path supplies its one table as the key. */
  private PCollection<KV<String, CollectDistinctSchemas.SchemaGroup>> fileSchemas(
      PCollection<KV<String, String>> keyed) {
    return keyed
        .apply("ReadFooterSchema", ParDo.of(new ReadFooterSchema(evolution, locationPrefix)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), CollectDistinctSchemas.groupCoder()));
  }

  private PCollection<List<CollectDistinctSchemas.SchemaGroup>> distinctSchemas(
      PCollection<String> windowed) {
    PCollection<KV<String, String>> keyed =
        windowed.apply(
            "KeyBySingleTable",
            WithKeys.<String, String>of(tableIdentifier).withKeyType(TypeDescriptors.strings()));
    return fileSchemas(keyed)
        .apply("DropTableKey", Values.create())
        .setCoder(CollectDistinctSchemas.groupCoder())
        .apply(
            "CollectDistinctSchemas",
            Combine.globally(new CollectDistinctSchemas()).withoutDefaults());
  }

  /** One schema union per table: the same CombineFn, lifted to a per-key combine. */
  private PCollection<KV<String, List<CollectDistinctSchemas.SchemaGroup>>> distinctSchemasPerTable(
      PCollection<KV<String, String>> routed) {
    return fileSchemas(routed)
        .apply("CollectDistinctSchemasPerTable", Combine.perKey(new CollectDistinctSchemas()));
  }

  /** The verdicts, as a map the gate can look a table up in. */
  private PCollectionView<Map<String, SchemaCommitVerdict>> verdictView(
      PCollection<KV<String, List<CollectDistinctSchemas.SchemaGroup>>> schemas,
      CommitSchemaUnion.Settings settings) {
    SchemaCoder<SchemaCommitVerdict> verdictCoder;
    try {
      verdictCoder = SchemaRegistry.createDefault().getSchemaCoder(SchemaCommitVerdict.class);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    return schemas
        .apply(
            "CommitSchemaPerTable",
            ParDo.of(new CommitSchemaPerTable(catalogConfig, settings, committer)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), verdictCoder))
        .apply("VerdictsByTable", View.asMap());
  }

  /** Commits the plan for the window's schemas once; the signal releases the gated paths. */
  private PCollection<SchemaCommitVerdict> commitSchema(
      PCollection<List<CollectDistinctSchemas.SchemaGroup>> schemas,
      CommitSchemaUnion.Settings settings) {
    return schemas.apply(
        "CommitSchemaOnce",
        ParDo.of(new CommitSchemaOnce(catalogConfig, tableIdentifier, settings, committer)));
  }

  /** Reports the plan for the window's schemas instead; nothing is committed or registered. */
  private PCollectionRowTuple report(
      PCollection<List<CollectDistinctSchemas.SchemaGroup>> schemas,
      CommitSchemaUnion.Settings settings) {
    PCollection<Row> report =
        schemas
            .apply(
                "DryRunReport",
                ParDo.of(new DryRunReport(catalogConfig, tableIdentifier, settings)))
            .setRowSchema(DryRunReport.REPORT_SCHEMA);

    PCollection<Row> emptySnapshots =
        schemas
            .getPipeline()
            .apply("NoSnapshots", Create.empty(RowCoder.of(SnapshotInfo.getSchema())))
            .setRowSchema(SnapshotInfo.getSchema());
    PCollection<Row> emptyErrors =
        schemas
            .getPipeline()
            .apply("NoErrors", Create.empty(RowCoder.of(ERROR_SCHEMA)))
            .setRowSchema(ERROR_SCHEMA);
    return PCollectionRowTuple.of(OUTPUT_TAG, emptySnapshots)
        .and(ERROR_TAG, emptyErrors)
        .and(DRY_RUN_TAG, report);
  }

  static Table loadTable(Catalog catalog, TableIdentifier tableId, @Nullable String branch) {
    if (IcebergUtils.isMainBranch(branch)) {
      return catalog.loadTable(tableId);
    }
    try {
      Table table = catalog.loadTable(tableId);
      IcebergUtils.branchHead(table, branch);
      return table;
    } catch (NoSuchTableException e) {
      throw new IllegalArgumentException(
          String.format("Cannot write to branch '%s': table %s does not exist", branch, tableId),
          e);
    }
  }

  /** Test hook: how the schema pre-pass commits its transaction. */
  AddFiles withSchemaCommitter(CommitSchemaUnion.Committer committer) {
    this.committer = committer;
    return this;
  }

  /**
   * Reads incoming file paths, extracts Iceberg metadata, and converts them into {@link
   * SerializableDataFile} objects.
   *
   * <p><b>Asynchronous Bundle Processing:</b> Because file I/O, catalog lookups, and metadata
   * inference can be highly latency-bound, this DoFn implements an asynchronous processing pattern
   * to maximize throughput. By default, Beam processes elements in a bundle sequentially. To avoid
   * bottlenecking the pipeline, we use an internal {@link BoundedAsyncTasks} to process multiple
   * files concurrently within a single DoFn instance.
   *
   * <p><b>Lifecycle & Thread Safety:</b>
   *
   * <ul>
   *   <li><b>{@link ProcessElement}:</b> Submits the heavy lifting (format inference, metrics
   *       collection, and partition resolution) to a background thread pool and emits results as
   *       they complete.
   *   <li><b>{@link FinishBundle}:</b> Blocks and awaits the completion of all futures in the
   *       current bundle. It safely emits the successfully parsed {@link DataFile}s, or error rows,
   *       back to the runner on the main thread, as {@link MultiOutputReceiver} is not thread-safe.
   * </ul>
   */
  static class ConvertToDataFile
      extends DoFn<KV<String, String>, KV<String, SerializableDataFile>> {
    private final IcebergCatalogConfig catalogConfig;
    private final boolean dynamic;
    private final @Nullable String branch;
    public static final TupleTag<Row> ERRORS = new TupleTag<>();
    public static final TupleTag<KV<String, SerializableDataFile>> DATA_FILES = new TupleTag<>();
    private final @Nullable String prefix;
    private final @Nullable List<String> partitionFields;
    private final @Nullable List<String> sortFields;
    private final @Nullable Map<String, String> tableProps;
    private final SchemaEvolutionConfig evolution;
    private transient @MonotonicNonNull BoundedAsyncTasks<ProcessResult> tasks;
    private transient @MonotonicNonNull Set<String> warned;
    private transient @MonotonicNonNull ConcurrentMap<String, TableState> states;

    /** One table's cached handle and flags; the single-table fields became a map of these. */
    private static final class TableState {
      volatile @Nullable Table table;
      volatile boolean missing;
      final AtomicBoolean refreshedThisBundle = new AtomicBoolean();
    }

    private TableState stateFor(String tableName) {
      ConcurrentMap<String, TableState> map = checkStateNotNull(states);
      TableState existing = map.get(tableName);
      if (existing != null) {
        return existing;
      }
      TableState created = new TableState();
      TableState raced = map.putIfAbsent(tableName, created);
      return raced != null ? raced : created;
    }

    // Number of parallel threads processing incoming files
    private static final int THREAD_POOL_SIZE = 10;
    private static final int MAX_IN_FLIGHT_TASKS = 100;

    public ConvertToDataFile(
        IcebergCatalogConfig catalogConfig,
        boolean dynamic,
        @Nullable String prefix,
        @Nullable List<String> partitionFields,
        @Nullable List<String> sortFields,
        @Nullable Map<String, String> tableProps) {
      this(
          catalogConfig,
          dynamic,
          prefix,
          partitionFields,
          sortFields,
          tableProps,
          SchemaEvolutionConfig.disabled(),
          null);
    }

    public ConvertToDataFile(
        IcebergCatalogConfig catalogConfig,
        boolean dynamic,
        @Nullable String prefix,
        @Nullable List<String> partitionFields,
        @Nullable List<String> sortFields,
        @Nullable Map<String, String> tableProps,
        SchemaEvolutionConfig evolution,
        @Nullable String branch) {
      this.branch = branch;
      this.catalogConfig = catalogConfig;
      this.dynamic = dynamic;
      this.prefix = prefix;
      this.partitionFields = partitionFields;
      this.sortFields = sortFields;
      this.tableProps = tableProps;
      this.evolution = evolution;
    }

    static final String PREFIX_ERROR = "File path did not start with the specified prefix";
    private static final String UNKNOWN_FORMAT_ERROR = "Could not determine the file's format";
    static final String NOT_PARQUET_ERROR =
        UNKNOWN_FORMAT_ERROR + ": the file name has no extension and the file is not Parquet: ";
    static final String UNKNOWN_PARTITION_ERROR = "Could not determine the file's partition: ";
    static final String UNREADABLE_SCHEMA_ERROR = "Could not read the file's schema: ";
    static final String UNCOVERED_ERROR = "Table schema does not cover the file after refresh: ";
    static final String FIELD_ID_ERROR =
        "The file's Parquet field ids do not match the table's, and readers resolve its columns"
            + " by those ids: ";
    static final String PINNED_COLUMN_ERROR = "Pinned required column ";
    static final String MISSING_TABLE_ERROR =
        "Table does not exist and the schema pre-pass could not create it (no readable Parquet"
            + " schema seeded it, or every file schema was refused): ";
    static final String UNCHECKED_FORMAT_ERROR =
        "Schema evolution is enabled but coverage and pin checks support only Parquet;"
            + " refusing to register an unchecked file of format ";

    /**
     * What a file registered under {@link UnverifiableFileHandling#ACCEPT} could not be checked
     * for.
     */
    enum Unverified {
      FORMAT,
      PIN_STATISTICS
    }

    /** Verdict of the per-file checks: an error, or none plus what was left unverified. */
    private static final class Verdict {
      static final Verdict OK = new Verdict(null, null);

      final @Nullable String error;
      final @Nullable Unverified unverified;

      private Verdict(@Nullable String error, @Nullable Unverified unverified) {
        this.error = error;
        this.unverified = unverified;
      }

      static Verdict error(String message) {
        return new Verdict(message, null);
      }

      static Verdict unverified(Unverified what) {
        return new Verdict(null, what);
      }
    }

    private static class ProcessResult {
      final String table;
      final @Nullable SerializableDataFile dataFile;
      final @Nullable Row errorRow;

      /** Counted on the processing thread: metrics touched from the executor are lost. */
      final @Nullable Unverified unverified;

      final Instant timestamp;
      final BoundedWindow window;
      final PaneInfo paneInfo;

      ProcessResult(
          String table,
          @Nullable SerializableDataFile dataFile,
          @Nullable Row errorRow,
          @Nullable Unverified unverified,
          Instant timestamp,
          BoundedWindow window,
          PaneInfo paneInfo) {
        checkState(
            dataFile == null || errorRow == null,
            "Expected only one of dataFile or errorRow, but got both:%n\tfile: %s%n\terror: %s",
            dataFile != null ? dataFile.getPath() : null,
            errorRow);
        this.table = table;
        this.dataFile = dataFile;
        this.errorRow = errorRow;
        this.unverified = unverified;
        this.timestamp = timestamp;
        this.window = window;
        this.paneInfo = paneInfo;
      }
    }

    @Setup
    public void setup() {
      tasks = new BoundedAsyncTasks<>(THREAD_POOL_SIZE, MAX_IN_FLIGHT_TASKS);
      warned = ConcurrentHashMap.newKeySet();
      states = new ConcurrentHashMap<>();
    }

    /** Clears anything left behind if the runner reuses this instance after a failed bundle. */
    @StartBundle
    public void startBundle() {
      checkStateNotNull(tasks).cancelAll();
      for (TableState state : checkStateNotNull(states).values()) {
        state.refreshedThisBundle.set(false);
      }
    }

    @Teardown
    public void teardown() {
      if (tasks != null) {
        tasks.shutdown();
      }
    }

    @ProcessElement
    public void process(
        @Element KV<String, String> element,
        @Timestamp Instant timestamp,
        BoundedWindow window,
        PaneInfo paneInfo,
        MultiOutputReceiver output)
        throws Exception {
      Callable<ProcessResult> task =
          createProcessTask(element.getKey(), element.getValue(), timestamp, window, paneInfo);
      checkStateNotNull(tasks).submit(task, result -> outputResult(result, output));
    }

    private void outputResult(ProcessResult result, MultiOutputReceiver output) {
      if (result.errorRow != null) {
        output
            .get(ERRORS)
            .outputWindowedValue(
                result.errorRow,
                result.timestamp,
                Collections.singleton(result.window),
                result.paneInfo);
        numErrorFiles.inc();
      } else if (result.dataFile != null) {
        output
            .get(DATA_FILES)
            .outputWindowedValue(
                KV.of(result.table, result.dataFile),
                result.timestamp,
                Collections.singleton(result.window),
                result.paneInfo);
        countUnverified(result);
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) throws Exception {
      checkStateNotNull(tasks).awaitAll(result -> outputAtFinish(result, context));
    }

    private static void outputAtFinish(ProcessResult result, FinishBundleContext context) {
      if (result.errorRow != null) {
        context.output(ERRORS, result.errorRow, result.timestamp, result.window);
        numErrorFiles.inc();
      } else if (result.dataFile != null) {
        context.output(
            DATA_FILES, KV.of(result.table, result.dataFile), result.timestamp, result.window);
        countUnverified(result);
      }
    }

    private static void countUnverified(ProcessResult result) {
      if (result.unverified == Unverified.FORMAT) {
        numUncheckedFormatFiles.inc();
      } else if (result.unverified == Unverified.PIN_STATISTICS) {
        numUnprovenPinFiles.inc();
      }
    }

    private Callable<ProcessResult> createProcessTask(
        String tableName,
        String filePath,
        Instant timestamp,
        BoundedWindow window,
        PaneInfo paneInfo) {

      return () -> {
        TableState state = stateFor(tableName);
        FileFormat format;
        @Nullable ParquetMetadata parquetFooter = null;
        if (hasNoExtension(filePath)) {
          try {
            parquetFooter = ParquetFooters.read(filePath);
          } catch (Exception e) {
            return errorResult(
                tableName,
                filePath,
                NOT_PARQUET_ERROR + errorMessage(e),
                timestamp,
                window,
                paneInfo);
          }
          format = FileFormat.PARQUET;
        } else {
          try {
            format = inferFormat(filePath);
          } catch (UnknownFormatException e) {
            return errorResult(
                tableName, filePath, UNKNOWN_FORMAT_ERROR, timestamp, window, paneInfo);
          }
        }

        // ---- Infrastructure phase. Failures propagate so the runner retries the bundle;
        // per-file error rows here would silently drop in-flight files on a transient blip.
        // Only conditions that are properties of the file go to the error output.
        if (state.missing) {
          return errorResult(
              tableName, filePath, MISSING_TABLE_ERROR + tableName, timestamp, window, paneInfo);
        }
        if (state.table == null) {
          synchronized (state) {
            if (state.table == null) {
              try {
                state.table = getOrCreateTable(tableName, filePath, format);
              } catch (FileNotFoundException e) {
                return errorResult(
                    tableName, filePath, errorMessage(e), timestamp, window, paneInfo);
              } catch (NoSuchTableException e) {
                state.missing = true;
                return errorResult(
                    tableName,
                    filePath,
                    MISSING_TABLE_ERROR + tableName,
                    timestamp,
                    window,
                    paneInfo);
              }
            }
          }
        }
        Table table = checkStateNotNull(state.table);

        // Check if the file path contains the provided prefix
        if (table.spec().isPartitioned()
            && !Strings.isNullOrEmpty(prefix)
            && !filePath.startsWith(checkStateNotNull(prefix))) {
          return errorResult(tableName, filePath, PREFIX_ERROR, timestamp, window, paneInfo);
        }

        if (table.schema().columns().isEmpty() && firstTime(tableName, "empty schema")) {
          LOG.warn(
              "Table {} has no columns: files register with no readable columns and no stats."
                  + " Enable schema evolution to infer the schema from the files.",
              tableName);
        }

        // ---- Per-file phase: every failure below is one error row, never a failed bundle.
        if (format.equals(FileFormat.PARQUET) && parquetFooter == null) {
          try {
            parquetFooter = ParquetFooters.read(filePath);
          } catch (Exception e) {
            return errorResult(tableName, filePath, errorMessage(e), timestamp, window, paneInfo);
          }
        }
        Verdict verdict = Verdict.OK;
        if (evolution.isEnabled()) {
          verdict = verify(table, tableName, state, filePath, format, parquetFooter);
        }
        if (verdict.error != null) {
          return errorResult(tableName, filePath, verdict.error, timestamp, window, paneInfo);
        }

        // What readers resolve a file without field ids with, so its metrics and partition agree
        // with what they read.
        NameMapping mapping =
            NameMappingUtils.forReaders(
                table.schema(),
                NameMappingUtils.parseOrNull(
                    table.properties().get(TableProperties.DEFAULT_NAME_MAPPING)));
        ParquetFieldIds.@Nullable Resolved resolvedFooter = null;
        if (parquetFooter != null) {
          try {
            resolvedFooter = ParquetFieldIds.resolve(parquetFooter, table, mapping);
          } catch (ParquetFieldIds.ConflictException e) {
            return errorResult(
                tableName, filePath, FIELD_ID_ERROR + e.getMessage(), timestamp, window, paneInfo);
          }
        }

        InputFile inputFile = table.io().newInputFile(filePath);

        Metrics metrics;
        try {
          metrics =
              getFileMetrics(
                  inputFile,
                  format,
                  MetricsConfig.forTable(table),
                  mapping,
                  table.schema(),
                  resolvedFooter);
        } catch (Exception e) {
          return errorResult(tableName, filePath, errorMessage(e), timestamp, window, paneInfo);
        }

        // Figure out which partition this DataFile should go to
        String partitionPath = "";
        @Nullable PartitionKey partitionFromMetrics = null;
        boolean partitioned = table.spec().isPartitioned();
        if (partitioned && !Strings.isNullOrEmpty(prefix)) {
          // option 1: use directory structure to determine partition
          // Note: we don't validate the DataFile content here
          partitionPath = getPartitionFromFilePath(table, filePath);
        } else if (partitioned) {
          try {
            // option 2: examine DataFile min/max statistics to determine partition
            partitionFromMetrics =
                getPartitionFromMetrics(metrics, inputFile, table, mapping, resolvedFooter);
          } catch (UnknownPartitionException e) {
            return errorResult(
                tableName,
                filePath,
                UNKNOWN_PARTITION_ERROR + e.getMessage(),
                timestamp,
                window,
                paneInfo);
          } catch (RuntimeException e) {
            // e.g. a bound that does not decode as the table's type: one error row, not a failed
            // bundle
            return errorResult(
                tableName,
                filePath,
                UNKNOWN_PARTITION_ERROR + errorMessage(e),
                timestamp,
                window,
                paneInfo);
          }
        }

        try {
          DataFiles.Builder builder =
              DataFiles.builder(table.spec())
                  .withPath(filePath)
                  .withFormat(format)
                  .withMetrics(metrics)
                  .withFileSizeInBytes(inputFile.getLength());
          if (partitionFromMetrics != null) {
            // Set as values: a path string cannot carry a null ("flag=null" parses as false).
            builder = builder.withPartition(partitionFromMetrics);
          } else {
            builder = builder.withPartitionPath(partitionPath);
          }
          DataFile df = builder.build();
          return new ProcessResult(
              tableName,
              SerializableDataFile.from(df, table.spec()),
              null,
              verdict.unverified,
              timestamp,
              window,
              paneInfo);
        } catch (Exception e) {
          // getLength is a per-file read (e.g. the file was deleted mid-flight).
          return errorResult(tableName, filePath, errorMessage(e), timestamp, window, paneInfo);
        }
      };
    }

    /**
     * The checks the options promise, in order: a format the checks can read, a convertible schema,
     * coverage by the table, pins. The first failure is the verdict.
     */
    private Verdict verify(
        Table table,
        String tableName,
        TableState state,
        String filePath,
        FileFormat format,
        @Nullable ParquetMetadata footer) {
      if (!format.equals(FileFormat.PARQUET)) {
        if (evolution.getUnverifiableFileHandling() == UnverifiableFileHandling.REJECT) {
          return Verdict.error(UNCHECKED_FORMAT_ERROR + format.name());
        }
        if (firstTime(tableName, "unchecked format")) {
          LOG.warn(
              "Registering {} files in table {} unchecked (UnverifiableFileHandling.ACCEPT):"
                  + " coverage and pin checks read only Parquet, so a required column such a file"
                  + " lacks or holds nulls in fails reads of the table, not registration. First"
                  + " file: {}",
              format,
              tableName,
              filePath);
        }
        return Verdict.unverified(Unverified.FORMAT);
      }
      ParquetMetadata parquetFooter = checkStateNotNull(footer, "Parquet checks need the footer");
      org.apache.iceberg.Schema fileSchema;
      try {
        fileSchema = FileSchemas.effective(parquetFooter);
      } catch (Exception e) {
        return Verdict.error(UNREADABLE_SCHEMA_ERROR + errorMessage(e));
      }
      Set<Integer> identityPartitionColumnsFromPath =
          identityPartitionColumnsFromPath(table, filePath);
      @Nullable String uncovered =
          uncoveredReason(table, state, fileSchema, identityPartitionColumnsFromPath);
      if (uncovered != null) {
        return Verdict.error(uncovered);
      }
      return checkPins(
          table, tableName, filePath, fileSchema, parquetFooter, identityPartitionColumnsFromPath);
    }

    /**
     * Identity partition columns this file may lack because its path gives them a value: {@code dt}
     * for a file under {@code dt=2024-01-15/} when the table is partitioned by {@code dt}. Empty
     * without a prefix.
     */
    private Set<Integer> identityPartitionColumnsFromPath(Table table, String filePath) {
      if (Strings.isNullOrEmpty(prefix) || table.spec().isUnpartitioned()) {
        return Collections.emptySet();
      }
      return PartitionPaths.identityColumnsFilledByKeys(
          table.spec(), PartitionPaths.partitionKeysInPath(filePath, prefix));
    }

    /**
     * The pre-pass commits the schema before paths reach this stage, so the cached table normally
     * covers every file. If not, refresh once per bundle (a commit may have landed since the table
     * was cached) and report the remaining delta. Never changes the schema.
     */
    private @Nullable String uncoveredReason(
        Table table,
        TableState state,
        org.apache.iceberg.Schema fileSchema,
        Set<Integer> identityPartitionColumnsFromPath) {
      SchemaDelta delta = SchemaDelta.classify(table, fileSchema, identityPartitionColumnsFromPath);
      if (delta.isEmpty()) {
        return null;
      }
      // a commit can land after the table was cached; one refresh per bundle is enough to see it,
      // and a bundle full of routed files must not load the table once per file
      if (state.refreshedThisBundle.compareAndSet(false, true)) {
        synchronized (state) {
          table.refresh();
        }
      }
      delta = SchemaDelta.classify(table, fileSchema, identityPartitionColumnsFromPath);
      if (delta.isEmpty()) {
        return null;
      }
      String reason = delta.disallowedReason(evolution);
      if (reason.isEmpty()) {
        reason = "changes not applied: " + String.join("; ", delta.descriptions());
      }
      return UNCOVERED_ERROR + reason;
    }

    /**
     * A pinned column must be present and provably null-free; a zero-row file is vacuously fine.
     * The evidence is the footer's own null counts read by the tighten rules ({@link
     * FileSchemas#nullCount}), never the Metrics built for the DataFile: the table's
     * write.metadata.metrics configuration shapes those (mode none, or the inferred-column cap on
     * wide schemas, drops the counts) and must not be able to turn pin enforcement off. A pin with
     * no count is a violation under REJECT; under ACCEPT it is recorded as unproven and the walk
     * goes on, so a pin the footer does count nulls for still fails the file.
     */
    private Verdict checkPins(
        Table table,
        String tableName,
        String filePath,
        org.apache.iceberg.Schema fileSchema,
        ParquetMetadata footer,
        Set<Integer> identityPartitionColumnsFromPath) {
      List<String> unproven = new ArrayList<>();
      for (String pinned : evolution.getRequiredColumns()) {
        org.apache.iceberg.types.Types.@Nullable NestedField tableField =
            table.schema().findField(pinned);
        if (tableField == null) {
          continue;
        }
        if (fileSchema.findField(pinned) == null) {
          if (identityPartitionColumnsFromPath.contains(tableField.fieldId())) {
            // the path gives it a value, e.g. dt=2024-01-15, so it is never null
            continue;
          }
          return Verdict.error(PINNED_COLUMN_ERROR + pinned + " is absent from the file");
        }
        @Nullable Long nulls = FileSchemas.nullCount(footer, fileSchema, pinned);
        if (nulls == null) {
          if (evolution.getUnverifiableFileHandling() == UnverifiableFileHandling.REJECT) {
            return Verdict.error(
                PINNED_COLUMN_ERROR + pinned + " has no null count statistics in the file");
          }
          unproven.add(pinned);
          continue;
        }
        if (nulls > 0) {
          return Verdict.error(
              PINNED_COLUMN_ERROR + pinned + " has " + nulls + " null(s) in the file");
        }
      }
      if (unproven.isEmpty()) {
        return Verdict.OK;
      }
      if (firstTime(tableName, "unproven pins")) {
        LOG.warn(
            "Registering files in table {} whose footer has no null count statistics for pinned"
                + " column(s) {} on trust (UnverifiableFileHandling.ACCEPT): nulls there fail"
                + " reads of the table, not registration. First file: {}",
            tableName,
            unproven,
            filePath);
      }
      return Verdict.unverified(Unverified.PIN_STATISTICS);
    }

    /** Once per instance per key: at volume a line per file would drown the log. */
    private boolean firstTime(String tableName, String key) {
      return checkStateNotNull(warned).add(tableName + ":" + key);
    }

    private ProcessResult errorResult(
        String tableName,
        String filePath,
        String message,
        Instant timestamp,
        BoundedWindow window,
        PaneInfo pane) {
      Row errorRow;
      if (dynamic) {
        errorRow =
            Row.withSchema(DYNAMIC_ERROR_SCHEMA).addValues(filePath, message, tableName).build();
      } else {
        errorRow = Row.withSchema(ERROR_SCHEMA).addValues(filePath, message).build();
      }
      return new ProcessResult(tableName, null, errorRow, null, timestamp, window, pane);
    }

    static <W, T> T transformValue(Transform<W, T> transform, Type type, ByteBuffer bytes) {
      return transform.bind(type).apply(Conversions.fromByteBuffer(type, bytes));
    }

    private Table getOrCreateTable(String tableName, String filePath, FileFormat format)
        throws IOException {
      TableIdentifier tableId = IcebergUtils.parseTableIdentifier(tableName);
      try {
        return loadTable(catalogConfig.catalog(), tableId, branch);
      } catch (NoSuchTableException e) {
        if (evolution.isEnabled()) {
          // the pre-pass is the only creator then, and it has already declined
          throw e;
        }
        try {
          org.apache.iceberg.Schema schema = getSchema(filePath, format);
          PartitionSpec spec = PartitionUtils.toPartitionSpec(partitionFields, schema);
          SortOrder sortOrder = SortOrderUtils.toSortOrder(sortFields, schema);
          Map<String, String> properties =
              tableProps != null ? new HashMap<>(tableProps) : new HashMap<>();
          if (properties.get(TableProperties.DEFAULT_NAME_MAPPING) == null) {
            // Forces Name based resolution instead of position based resolution
            NameMapping mapping = MappingUtil.create(schema);
            String mappingJson = NameMappingParser.toJson(mapping);
            properties.put(TableProperties.DEFAULT_NAME_MAPPING, mappingJson);
          }

          return catalogConfig
              .catalog()
              .buildTable(tableId, schema)
              .withPartitionSpec(spec)
              .withSortOrder(sortOrder)
              .withProperties(properties)
              .create();

        } catch (AlreadyExistsException e2) { // if table already exists, just load it
          return catalogConfig.catalog().loadTable(tableId);
        }
      }
    }

    /**
     * We don't have a table yet, so we don't know which FileIO to use to read these files. Instead,
     * we use Beam's FileSystem utilities to read the file and extract its schema to create the
     * table
     */
    private static org.apache.iceberg.Schema getSchema(String filePath, FileFormat format)
        throws IOException {
      Preconditions.checkArgument(
          format.equals(FileFormat.PARQUET), "Table creation is only supported for Parquet files.");
      MessageType messageType = ParquetFooters.read(filePath).getFileMetaData().getSchema();
      return ParquetSchemaUtil.convert(messageType);
    }

    private String getPartitionFromFilePath(Table table, String filePath) {
      if (table.spec().isUnpartitioned()) {
        return "";
      }
      return PartitionPaths.relative(filePath, checkStateNotNull(prefix));
    }

    /**
     * Examines the min/max values of each partition column to determine the destination partition.
     *
     * <p>If the transformed min/max values are not equal for any given column, we won't be able to
     * determine the partition. We also cannot fall back to a "null" partition, because that will
     * also get skipped by most queries.
     *
     * <p>In these cases, we output the DataFile to the DLQ, because assigning an incorrect
     * partition may lead to it being incorrectly ignored by downstream queries.
     */
    static PartitionKey getPartitionFromMetrics(
        Metrics metrics,
        InputFile inputFile,
        Table table,
        NameMapping mapping,
        ParquetFieldIds.@Nullable Resolved footer)
        throws UnknownPartitionException {
      List<PartitionField> fields = table.spec().fields();
      List<Integer> sourceIds =
          fields.stream().map(PartitionField::sourceId).collect(Collectors.toList());
      // Iceberg looks metrics modes up by the file's column names, which differ from the table's
      // after a rename.
      List<String> metricsNames = new ArrayList<>();
      if (footer != null) {
        metricsNames = footer.columnNames(sourceIds);
      } else {
        for (int sourceId : sourceIds) {
          metricsNames.add(table.schema().findColumnName(sourceId));
        }
      }
      // The table's metrics are reused only when they hold every partition column's exact bounds.
      // Truncated bounds (under Iceberg's default, truncate(16), a 23-character value is stored as
      // two different 16-character bounds) and nanos bounds rounded outward work for pruning but
      // cannot name the partition. Recollected metrics are not attached to the DataFile.
      Metrics partitionMetrics;
      if (orEmpty(metrics.lowerBounds()).keySet().containsAll(sourceIds)
          && orEmpty(metrics.upperBounds()).keySet().containsAll(sourceIds)
          && fullMetrics(table, metricsNames)
          && (footer == null || !BoundAdjustment.roundsBounds(footer, table.schema(), sourceIds))) {
        partitionMetrics = metrics;
      } else if (footer != null) {
        partitionMetrics =
            BoundAdjustment.partitionMetrics(
                footer, table.schema(), fullMetricsFor(metricsNames), mapping);
      } else {
        partitionMetrics =
            getFileMetrics(
                inputFile,
                inferFormat(inputFile.location()),
                fullMetricsFor(metricsNames),
                mapping,
                table.schema(),
                null);
      }

      PartitionKey pk = new PartitionKey(table.spec(), table.schema());

      // read metadata from footer and set partition based on min/max transformed values
      for (int i = 0; i < fields.size(); i++) {
        PartitionField field = fields.get(i);
        Type type = table.schema().findType(field.sourceId());
        Transform<?, ?> transform = field.transform();

        // Make a best effort estimate by comparing the lower and upper transformed values.
        // If the transformed values are equal, assume that the DataFile's data safely
        // aligns with the same partition.
        ByteBuffer lowerBytes = orEmpty(partitionMetrics.lowerBounds()).get(field.sourceId());
        ByteBuffer upperBytes = orEmpty(partitionMetrics.upperBounds()).get(field.sourceId());
        if (lowerBytes == null && upperBytes == null) {
          // No bounds. The null partition is right only when every value is known to be null;
          // otherwise the partition is unknowable and must not be guessed.
          if (allValuesNull(partitionMetrics, field.sourceId())
              || lacksColumn(footer, field.sourceId())) {
            continue;
          }
          throw new UnknownPartitionException(
              "No column bounds for partition source column "
                  + table.schema().findColumnName(field.sourceId())
                  + " (statistics are missing, or are not collected for its type, e.g. INT96, or"
                  + " for this file format); set a location prefix to partition by path instead");
        } else if (lowerBytes == null || upperBytes == null) {
          throw new UnknownPartitionException(
              "Only one of the min/max was was null, for field "
                  + table.schema().findColumnName(field.sourceId()));
        }
        Object lowerTransformedValue = transformValue(transform, type, lowerBytes);
        Object upperTransformedValue = transformValue(transform, type, upperBytes);

        if (!Objects.deepEquals(lowerTransformedValue, upperTransformedValue)) {
          // The DataFile contains values that align to different partitions, so we cannot
          // safely determine a partition.
          throw new UnknownPartitionException(
              "Min and max transformed values were not equal, for column: " + field.name());
        }
        // Bounds ignore nulls, and a null row belongs to the null partition.
        if (lowerTransformedValue != null && hasNulls(partitionMetrics, field.sourceId())) {
          throw new UnknownPartitionException(
              "Column has both null and non-null values, which belong to different partitions: "
                  + table.schema().findColumnName(field.sourceId()));
        }

        pk.set(i, lowerTransformedValue);
      }

      return pk;
    }

    /**
     * Full metrics for the named columns and none for the rest: another column whose bounds cannot
     * be collected must not fail the inference.
     */
    private static MetricsConfig fullMetricsFor(List<String> columnNames) {
      Map<String, String> props = new HashMap<>();
      props.put(TableProperties.DEFAULT_WRITE_METRICS_MODE, "none");
      for (String columnName : columnNames) {
        props.put(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + columnName, "full");
      }
      return MetricsConfig.fromProperties(props);
    }

    private static boolean fullMetrics(Table table, List<String> metricsNames) {
      MetricsConfig config = MetricsConfig.forTable(table);
      for (String name : metricsNames) {
        if (!(config.columnMode(name) instanceof MetricsModes.Full)) {
          return false;
        }
      }
      return true;
    }

    /** Avro metrics carry null bound maps. */
    private static Map<Integer, ByteBuffer> orEmpty(@Nullable Map<Integer, ByteBuffer> bounds) {
      if (bounds == null) {
        return Collections.emptyMap();
      }
      return bounds;
    }

    /** True when the file is empty or the column's null count equals its value count. */
    private static boolean allValuesNull(Metrics metrics, int fieldId) {
      Long records = metrics.recordCount();
      if (records != null && records == 0) {
        return true;
      }
      Map<Integer, Long> valueCounts = metrics.valueCounts();
      Map<Integer, Long> nullCounts = metrics.nullValueCounts();
      if (valueCounts == null || nullCounts == null) {
        return false;
      }
      Long valueCount = valueCounts.get(fieldId);
      Long nullCount = nullCounts.get(fieldId);
      return valueCount != null && nullCount != null && valueCount.equals(nullCount);
    }

    private static boolean hasNulls(Metrics metrics, int fieldId) {
      Map<Integer, Long> nullCounts = metrics.nullValueCounts();
      if (nullCounts == null) {
        return false;
      }
      Long nullCount = nullCounts.get(fieldId);
      return nullCount != null && nullCount > 0;
    }

    /**
     * True when a Parquet file does not contain the column at all, e.g. it was written before the
     * column existed. Every row then reads as null. Unknown for other formats.
     */
    private static boolean lacksColumn(ParquetFieldIds.@Nullable Resolved footer, int fieldId) {
      if (footer == null) {
        return false;
      }
      // A partition source is a leaf column, so the file's leaf columns are enough.
      for (ColumnDescriptor column : footer.footer().getFileMetaData().getSchema().getColumns()) {
        org.apache.parquet.schema.Type.ID id = column.getPrimitiveType().getId();
        if (id != null && id.intValue() == fieldId) {
          return false;
        }
      }
      return true;
    }
  }

  /**
   * Writes batches of {@link SerializableDataFile}s (grouped by Partition Spec ID) into {@link
   * ManifestFile}s.
   *
   * <p>Returns the byte-encoded {@link ManifestFile}, to be reconstructed and committed by
   * downstream {@link CommitManifestFilesDoFn}.
   */
  static class CreateManifests
      extends DoFn<KV<ManifestKey, Iterable<SerializableDataFile>>, KV<String, byte[]>> {
    private final IcebergCatalogConfig catalogConfig;
    private transient @MonotonicNonNull Map<String, Table> tables;

    public CreateManifests(IcebergCatalogConfig catalogConfig) {
      this.catalogConfig = catalogConfig;
    }

    @ProcessElement
    public void process(
        @Element KV<ManifestKey, Iterable<SerializableDataFile>> batch,
        OutputReceiver<KV<String, byte[]>> output)
        throws IOException {
      if (!batch.getValue().iterator().hasNext()) {
        return;
      }
      String identifier = batch.getKey().getTable();
      if (tables == null) {
        tables = new HashMap<>();
      }
      Table table = tables.get(identifier);
      if (table == null) {
        table = catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(identifier));
        tables.put(identifier, table);
      }

      PartitionSpec spec =
          checkStateNotNull(table.specs().get(batch.getKey().getPartitionSpecId()));

      String manifestPath =
          String.format(
              "%s/metadata/%s-%s-m0.avro", table.location(), MANIFEST_PREFIX, UUID.randomUUID());
      int numDataFiles = 0;
      ManifestFile manifestFile;
      try (ManifestWriter<DataFile> writer = createManifestWriter(table, spec, manifestPath)) {
        for (SerializableDataFile sdf : batch.getValue()) {
          DataFile df = sdf.createDataFile(table.specs());
          writer.add(df);
          numDataFiles++;
        }
        writer.close();
        manifestFile = writer.toManifestFile();

        // Provide a non-null dummy Snapshot ID to avoid encoding/decoding Null exceptions.
        // The snapshot ID will be overwritten when the file is committed.
        ((GenericManifestFile) manifestFile).set(6, -1L);
      }

      output.output(KV.of(identifier, ManifestFiles.encode(manifestFile)));
      numDataFilesAdded.inc(numDataFiles);
    }

    /** Encrypts the manifest when the table is encrypted. */
    @SuppressWarnings("argument")
    private static ManifestWriter<DataFile> createManifestWriter(
        Table table, PartitionSpec spec, String manifestPath) {
      EncryptedOutputFile outputFile =
          EncryptingFileIO.combine(table.io(), table.encryption())
              .newEncryptingOutputFile(manifestPath);
      return ManifestFiles.write(1, spec, outputFile, null);
    }
  }

  /**
   * A stateful {@link DoFn} that commits batches of files to an Iceberg table.
   *
   * <p>Addresses two primary concerns:
   *
   * <ul>
   *   <li><b>Concurrency:</b> Being stateful on a dummy {@code Void} key forces the runner to
   *       process batches sequentially, preventing concurrent commit conflicts on the Iceberg
   *       table.
   *   <li><b>Idempotency:</b> Prevents duplicate commits during bundle failures by calculating a
   *       deterministic hash for the file set. This ID is stored in the Iceberg {@code Snapshot}
   *       summary, under the key {@code "beam.add-files-commit-id"}. Before committing, the DoFn
   *       traverses backwards through recent snapshots to check if the current batch's ID is
   *       already present.
   * </ul>
   *
   * <p>Outputs the resulting Iceberg {@link Snapshot} information.
   */
  static class CommitManifestFilesDoFn extends DoFn<KV<String, Iterable<byte[]>>, Row> {
    private final IcebergCatalogConfig catalogConfig;
    private final @Nullable String branch;
    private transient @MonotonicNonNull Map<String, Table> tables = null;
    private static final String COMMIT_ID_KEY = "beam.add-files-commit-id";

    @StateId("lastCommitTimestamp")
    private final StateSpec<ValueState<Long>> lastCommitTimestamp =
        StateSpecs.value(VarLongCoder.of());

    public CommitManifestFilesDoFn(IcebergCatalogConfig catalogConfig, @Nullable String branch) {
      this.catalogConfig = catalogConfig;
      this.branch = branch;
    }

    private static void ensureNameMappingPresent(Table table) {
      // Forces name-based resolution: zero-copy files typically don't carry
      // field ids, so any schema column missing from the mapping is unreadable
      // in registered files. Registration resolves files with
      // NameMappingUtils.forReaders, which must agree with what this stores.
      @Nullable NameMapping existing =
          NameMappingUtils.parseOrNull(
              table.properties().get(TableProperties.DEFAULT_NAME_MAPPING));
      if (existing != null && NameMappingUtils.covers(existing, table.schema().asStruct())) {
        return;
      }
      if (existing != null) {
        LOG.info(
            "Name mapping of table {} does not cover its schema; regenerating it, preserving "
                + "custom names where possible.",
            table.name());
      }
      String mappingJson = NameMappingUtils.regenerate(table.schema(), existing);
      table.updateProperties().set(TableProperties.DEFAULT_NAME_MAPPING, mappingJson).commit();
    }

    @ProcessElement
    public void process(
        @Element KV<String, Iterable<byte[]>> batch,
        @AlwaysFetched @StateId("lastCommitTimestamp") ValueState<Long> lastCommitTimestamp,
        OutputReceiver<Row> output)
        throws IOException {
      List<ManifestFile> manifests = new ArrayList<>();
      for (byte[] bytes : batch.getValue()) {
        manifests.add(ManifestFiles.decode(bytes));
      }
      String commitId = commitHash(manifests);
      String identifier = batch.getKey();
      if (tables == null) {
        tables = new HashMap<>();
      }
      Table table = tables.get(identifier);
      if (table == null) {
        table = catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(identifier));
        tables.put(identifier, table);
      }
      table.refresh();
      @Nullable Snapshot head = IcebergUtils.branchHead(table, branch);
      ensureNameMappingPresent(table);

      if (shouldSkip(table, head, commitId, lastCommitTimestamp.read())) {
        return;
      }

      int numManifests = 0;
      AppendFiles appendFiles = table.newFastAppend();
      for (ManifestFile file : manifests) {
        appendFiles.appendManifest(file);
        numManifests++;
      }
      appendFiles.set(COMMIT_ID_KEY, commitId);
      LOG.info("Committing {} files, with commit ID: {}", numManifests, commitId);
      IcebergUtils.commitToBranch(table, appendFiles, branch);

      Snapshot snapshot = checkStateNotNull(IcebergUtils.branchHead(table, branch));
      output.output(SnapshotInfo.fromSnapshot(snapshot).toRow());
      lastCommitTimestamp.write(snapshot.timestampMillis());
      numManifestFilesAdded.inc(numManifests);
    }

    private String commitHash(Iterable<ManifestFile> files) {
      Hasher hasher = Hashing.sha256().newHasher();

      // Extract, sort, and hash to ensure deterministic output
      List<String> paths = new ArrayList<>();
      for (ManifestFile file : files) {
        paths.add(file.path());
      }
      Collections.sort(paths);

      for (String path : paths) {
        hasher.putString(path, StandardCharsets.UTF_8);
      }
      return hasher.hash().toString();
    }

    /**
     * Performs a look-back through Iceberg table history to determine if this specific batch of
     * files has already been successfully committed.
     */
    static boolean shouldSkip(
        Table table,
        @Nullable Snapshot current,
        String commitUID,
        @Nullable Long lastCommitTimestamp) {
      if (lastCommitTimestamp == null) {
        return false;
      }

      // check past snapshots to see if they contain the commit ID
      while (current != null && current.timestampMillis() > lastCommitTimestamp) {
        Map<String, String> summary = current.summary();
        if (summary != null && commitUID.equals(summary.get(COMMIT_ID_KEY))) {
          return true; // commit already happened, we should skip
        }
        if (current.parentId() == null) {
          break;
        }
        current = table.snapshot(current.parentId());
      }

      return false;
    }
  }

  @SuppressWarnings("argument")
  static Metrics getFileMetrics(
      InputFile file,
      FileFormat format,
      MetricsConfig config,
      NameMapping mapping,
      org.apache.iceberg.Schema tableSchema,
      ParquetFieldIds.@Nullable Resolved parquetFooter) {
    switch (format) {
      case PARQUET:
        return BoundAdjustment.footerMetrics(
            checkStateNotNull(parquetFooter, "Parquet metrics require the resolved footer"),
            tableSchema,
            config,
            mapping);
      case ORC:
        return OrcMetrics.fromInputFile(file, config, mapping);
      case AVRO:
        return new Metrics(Avro.rowCount(file), null, null, null, null);
      default:
        throw new UnsupportedOperationException("Unsupported format: " + format);
    }
  }

  /**
   * Some exceptions carry a null message (bare EOFException, NPE); the error-routing path must
   * never throw on one.
   */
  static String errorMessage(Throwable e) {
    return e.getMessage() != null ? e.getMessage() : e.toString();
  }

  /** Attempt to infer file format from extension. */
  public static FileFormat inferFormat(String path) {
    String lowerPath = path.toLowerCase();

    if (lowerPath.endsWith(".parquet") || lowerPath.endsWith(".pqt")) {
      return FileFormat.PARQUET;
    } else if (lowerPath.endsWith(".orc")) {
      return FileFormat.ORC;
    } else if (lowerPath.endsWith(".avro")) {
      return FileFormat.AVRO;
    } else {
      throw new UnknownFormatException();
    }
  }

  /**
   * A name with no extension, as Hive and other engines write by default, says nothing about the
   * format, so the file is read to see whether it is Parquet. A name with a dot names some format.
   */
  static boolean hasNoExtension(String path) {
    String name = path.substring(path.lastIndexOf('/') + 1);
    return !name.isEmpty() && name.indexOf('.') < 0;
  }

  static class UnknownFormatException extends IllegalArgumentException {}

  static class UnknownPartitionException extends IllegalStateException {
    UnknownPartitionException(String msg) {
      super(msg);
    }
  }
}
