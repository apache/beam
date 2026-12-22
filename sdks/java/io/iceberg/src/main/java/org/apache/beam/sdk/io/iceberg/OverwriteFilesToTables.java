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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.sdk.values.TypeDescriptors.strings;

import com.google.auto.value.AutoValue;
import com.google.common.collect.Iterables;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldNumber;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.HistoryEntry;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.util.SnapshotUtil;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;

/** Commits all files for a destination in one Iceberg snapshot, even across input windows. */
class OverwriteFilesToTables
    extends PTransform<PCollection<FileWriteResult>, PCollection<KV<String, SnapshotInfo>>> {
  enum Mode {
    TABLE,
    PARTITIONS
  }

  private static final String COMMIT_ID = "beam.overwrite.id";
  private final IcebergCatalogConfig catalogConfig;
  private final DynamicDestinations destinations;
  private final Mode mode;

  OverwriteFilesToTables(
      IcebergCatalogConfig catalogConfig, DynamicDestinations destinations, Mode mode) {
    this.catalogConfig = catalogConfig;
    this.destinations = destinations;
    this.mode = mode;
  }

  boolean requiresPartitionedTable() {
    return mode == Mode.PARTITIONS;
  }

  static void validatePartitionedTable(PartitionSpec spec, String tableName) {
    ValidationException.check(
        spec.isPartitioned(),
        "Cannot overwrite partitions of unpartitioned table %s. Use 'overwrite' to replace the whole table.",
        tableName);
  }

  static <T extends @NonNull Object> Window<T> globalWindow() {
    return Window.<T>into(new GlobalWindows())
        .triggering(DefaultTrigger.of())
        .withAllowedLateness(Duration.ZERO)
        .discardingFiredPanes();
  }

  @Override
  public PCollection<KV<String, SnapshotInfo>> expand(PCollection<FileWriteResult> input) {
    @Nullable String fixedTable = destinations.getStaticTableIdentifier();
    PCollection<String> tables;
    if (mode == Mode.TABLE && fixedTable != null) {
      // A fixed table still needs a commit when no writer produced a file.
      tables = input.getPipeline().apply("Fixed overwrite destination", Create.of(fixedTable));
    } else {
      tables =
          input
              .apply(
                  "Table identifiers",
                  MapElements.into(strings()).via(FileWriteResult::getTableIdentifierString))
              .apply("Tables with new files", Distinct.create());
    }

    // Flink batch can supply a single-use iterable. Group tagged inputs so the committer reads
    // each file once, even if the plan is the last item in the group.
    TypeDescriptor<CommitInput> type = TypeDescriptor.of(CommitInput.class);
    PCollection<CommitInput> plans =
        tables.apply("Prepare overwrites", MapElements.into(type).via(this::prepare));
    PCollection<CommitInput> files =
        input.apply("Tag data files", MapElements.into(type).via(CommitInput::file));
    return PCollectionList.of(plans)
        .and(files)
        .apply(Flatten.pCollections())
        .apply("Key by table", WithKeys.of(CommitInput::table).withKeyType(strings()))
        .apply("Group overwrite files by table", GroupByKey.create())
        .apply(
            "Commit overwrites",
            ParDo.of(new CommitFn(catalogConfig, mode, mode == Mode.TABLE && fixedTable != null)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), SnapshotInfo.getCoder()));
  }

  private CommitInput prepare(String identifier) {
    if (mode == Mode.TABLE && destinations.getStaticTableIdentifier() != null) {
      IcebergDestination destination = destinations.instantiateDestination(identifier);
      Table table =
          RecordWriterManager.loadOrCreateTable(
              catalogConfig.catalog(), destination, destinations.getDataSchema(), false);
      return CommitInput.plan(
          Plan.of(IcebergUtils.tableIdentifierToString(destination.getTableIdentifier()), table));
    }
    return CommitInput.plan(
        Plan.of(
            identifier,
            catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(identifier))));
  }

  @AutoValue
  @DefaultSchema(AutoValueSchema.class)
  abstract static class CommitInput {
    @SchemaFieldNumber("0")
    abstract @Nullable Plan getPlan();

    @SchemaFieldNumber("1")
    abstract @Nullable FileWriteResult getFile();

    static CommitInput plan(Plan plan) {
      return new AutoValue_OverwriteFilesToTables_CommitInput(plan, null);
    }

    static CommitInput file(FileWriteResult file) {
      return new AutoValue_OverwriteFilesToTables_CommitInput(null, file);
    }

    String table() {
      @Nullable Plan plan = getPlan();
      return plan != null
          ? plan.getTable()
          : checkStateNotNull(getFile()).getTableIdentifierString();
    }
  }

  @AutoValue
  @DefaultSchema(AutoValueSchema.class)
  abstract static class Plan {
    @SchemaFieldNumber("0")
    abstract String getTable();

    @SchemaFieldNumber("1")
    abstract String getTableUuid();

    @SchemaFieldNumber("2")
    abstract @Nullable Long getBaseSnapshotId();

    @SchemaFieldNumber("3")
    abstract String getCommitId();

    @SchemaFieldNumber("4")
    abstract int getHistorySize();

    @SchemaFieldNumber("5")
    abstract @Nullable Long getHeadTimestamp();

    private static @Nullable Long headTimestamp(Table table) {
      @Nullable HistoryEntry entry = Iterables.getLast(table.history(), null);
      return entry == null ? null : entry.timestampMillis();
    }

    static Plan of(String identifier, Table table) {
      return new AutoValue_OverwriteFilesToTables_Plan(
          identifier,
          table.uuid().toString(),
          snapshotId(table.currentSnapshot()),
          UUID.randomUUID().toString(),
          table.history().size(),
          headTimestamp(table));
    }

    private static @Nullable Long snapshotId(@Nullable Snapshot snapshot) {
      return snapshot == null ? null : snapshot.snapshotId();
    }

    private void validateTable(Table table) {
      ValidationException.check(
          getTableUuid().equals(table.uuid().toString()),
          "Table %s was replaced before the overwrite",
          getTable());
    }

    private @Nullable Snapshot committedSnapshot(Table table) {
      validateTable(table);
      @Nullable Snapshot head = table.currentSnapshot();
      if (head != null) {
        @Nullable Long baseSnapshotId = getBaseSnapshotId();
        Iterable<Snapshot> ancestors =
            baseSnapshotId == null
                ? SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot)
                : SnapshotUtil.ancestorsBetween(table, head.snapshotId(), baseSnapshotId);
        for (Snapshot snapshot : ancestors) {
          if (snapshot.summary() != null
              && getCommitId().equals(snapshot.summary().get(COMMIT_ID))) {
            return snapshot;
          }
        }
      }
      return null;
    }

    private boolean validate(
        Table table, Iterable<Snapshot> ancestors, @Nullable PartitionSpec spec) {
      validateTable(table);
      ValidationException.check(
          spec == null || spec.specId() == table.spec().specId(),
          "Cannot overwrite partitions of %s: the partition spec changed during the write",
          getTable());
      @Nullable Snapshot head = Iterables.getFirst(ancestors, null);
      ValidationException.check(
          Objects.equals(getBaseSnapshotId(), snapshotId(head)),
          "Cannot overwrite %s: the current snapshot changed after Beam prepared the overwrite",
          getTable());
      // A rollback can restore the original snapshot ID after a successful overwrite.
      ValidationException.check(
          getHistorySize() == table.history().size()
              && Objects.equals(getHeadTimestamp(), headTimestamp(table)),
          "Cannot overwrite %s: snapshot history changed after Beam prepared the overwrite",
          getTable());
      if (spec != null) {
        validateLiveFiles(table, spec, head);
      }
      return true;
    }

    private void validateLiveFiles(Table table, PartitionSpec spec, @Nullable Snapshot head) {
      if (head != null && table.specs().size() > 1) {
        // Iceberg matches partitions by spec ID. Files under an older spec could survive the
        // overwrite.
        for (ManifestFile manifest : head.dataManifests(table.io())) {
          ValidationException.check(
              manifest.partitionSpecId() == spec.specId()
                  || (!manifest.hasAddedFiles() && !manifest.hasExistingFiles()),
              "Rewrite older data files in %s to the current partition spec before overwriting partitions",
              table.name());
        }
      }
    }
  }

  static class CommitFn extends DoFn<KV<String, Iterable<CommitInput>>, KV<String, SnapshotInfo>> {
    private final IcebergCatalogConfig catalogConfig;
    private final Mode mode;
    private final boolean allowEmpty;
    private final Distribution committedBytes =
        Metrics.distribution(RecordWriter.class, "committedDataFileByteSize");
    private final Distribution committedRecords =
        Metrics.distribution(RecordWriter.class, "committedDataFileRecordCount");

    CommitFn(IcebergCatalogConfig catalogConfig, Mode mode, boolean allowEmpty) {
      this.allowEmpty = allowEmpty;
      this.catalogConfig = catalogConfig;
      this.mode = mode;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<CommitInput>> element,
        OutputReceiver<KV<String, SnapshotInfo>> out) {
      String identifier = element.getKey();
      Table table =
          catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(identifier));
      Snapshot snapshot = commit(table, element.getValue());
      out.outputWithTimestamp(
          KV.of(identifier, SnapshotInfo.fromSnapshot(snapshot)),
          GlobalWindow.INSTANCE.maxTimestamp());
    }

    Snapshot commit(Table table, Iterable<CommitInput> inputs) {
      SnapshotUpdate<?> update;
      Consumer<DataFile> addFile;
      @Nullable PartitionSpec spec = mode == Mode.PARTITIONS ? table.spec() : null;
      if (spec != null) {
        ReplacePartitions replace = table.newReplacePartitions();
        update = replace;
        addFile = replace::addFile;
      } else {
        OverwriteFiles overwrite =
            table.newOverwrite().overwriteByRowFilter(Expressions.alwaysTrue());
        update = overwrite;
        addFile = overwrite::addFile;
      }
      Map<Integer, PartitionSpec> specs = table.specs();
      @Nullable Plan prepared = null;
      boolean hasFiles = false;
      boolean staleSpec = false;
      for (CommitInput input : inputs) {
        @Nullable Plan candidate = input.getPlan();
        if (candidate != null) {
          ValidationException.check(
              prepared == null, "Multiple overwrite plans for %s", table.name());
          prepared = candidate;
          continue;
        }
        FileWriteResult file = checkStateNotNull(input.getFile());
        hasFiles = true;
        if (spec != null && file.getSerializableDataFile().getPartitionSpecId() != spec.specId()) {
          staleSpec = true;
          continue;
        }
        DataFile data = file.getDataFile(specs);
        addFile.accept(data);
        committedBytes.update(data.fileSizeInBytes());
        committedRecords.update(data.recordCount());
      }
      Plan plan = checkStateNotNull(prepared, "Missing overwrite plan for %s", table.name());
      @Nullable Snapshot committed = plan.committedSnapshot(table);
      if (committed != null) {
        return committed;
      }
      if (spec != null) {
        validatePartitionedTable(spec, table.name());
        ValidationException.check(
            !staleSpec, "New files for %s must use the current partition spec", plan.getTable());
      }
      ValidationException.check(
          allowEmpty || hasFiles, "No files for overwrite of %s", plan.getTable());
      update.set(COMMIT_ID, plan.getCommitId());
      // Iceberg checks the refreshed head on every commit attempt, including its own retries.
      update.validateWith(ancestors -> plan.validate(table, ancestors, spec));
      try {
        update.commit();
      } catch (CommitStateUnknownException | ValidationException e) {
        table.refresh();
        @Nullable Snapshot recovered = plan.committedSnapshot(table);
        if (recovered != null) {
          return recovered;
        }
        throw e;
      }
      Metrics.counter(OverwriteFilesToTables.class, "snapshotsCreated").inc();
      return checkStateNotNull(
          plan.committedSnapshot(table), "Missing overwrite snapshot for %s", plan.getTable());
    }
  }
}
