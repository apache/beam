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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.iceberg.util.SnapshotUtil.ancestorsOf;

import com.google.common.base.MoreObjects;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.iceberg.IcebergIO.ReadRows.StartingStrategy;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptedInputFile;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.ParquetReader;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Helper class for source operations. */
public class ReadUtils {
  // default is 8MB. keep this low to avoid overwhelming memory
  static final int MAX_FILE_BUFFER_SIZE = 1 << 18; // 256KB
  private static final Collection<String> READ_PROPERTIES_TO_REMOVE =
      Sets.newHashSet(
          "parquet.read.filter",
          "parquet.private.read.filter.predicate",
          "parquet.read.support.class",
          "parquet.crypto.factory.class");

  public static CloseableIterable<Record> createReader(
      ContentScanTask<?> task, Table table, IcebergScanConfig scanConfig) {
    return createReader(
        table,
        scanConfig,
        scanConfig.getRequiredSchema(),
        task.spec(),
        task.file(),
        null,
        task.start(),
        task.length(),
        task.residual());
  }

  /**
   * Returns the file a Parquet reader should actually open for {@code decrypted}, the result of
   * {@link org.apache.iceberg.encryption.EncryptionManager#decrypt}.
   */
  public static InputFile parquetInputFile(InputFile decrypted) {
    return decrypted instanceof NativeEncryptionInputFile
        ? ((NativeEncryptionInputFile) decrypted).encryptedInputFile()
        : decrypted;
  }

  /** Returns the Parquet decryption properties, or null if the file is not encrypted. */
  public static @Nullable FileDecryptionProperties parquetDecryption(InputFile decrypted) {
    if (!(decrypted instanceof NativeEncryptionInputFile)) {
      return null;
    }
    NativeEncryptionInputFile nativeFile = (NativeEncryptionInputFile) decrypted;
    return FileDecryptionProperties.builder()
        .withFooterKey(ByteBuffers.toByteArray(nativeFile.keyMetadata().encryptionKey()))
        .withAADPrefix(ByteBuffers.toByteArray(nativeFile.keyMetadata().aadPrefix()))
        .build();
  }

  public static CloseableIterable<Record> createReader(
      Table table,
      IcebergScanConfig scanConfig,
      Schema requiredSchema,
      PartitionSpec spec,
      ContentFile<?> file,
      @Nullable Long fileSequenceNumber,
      long start,
      long length,
      Expression residual) {
    EncryptedInputFile encryptedInput =
        EncryptedFiles.encryptedInput(table.io().newInputFile(file.location()), file.keyMetadata());
    InputFile decrypted = table.encryption().decrypt(encryptedInput);
    InputFile inputFile = parquetInputFile(decrypted);
    @Nullable FileDecryptionProperties decryptionProperties = parquetDecryption(decrypted);

    Map<Integer, ?> idToConstants = PartitionUtils.constantsMap(spec, file, fileSequenceNumber);

    ParquetReadOptions.Builder optionsBuilder;
    if (inputFile instanceof HadoopInputFile) {
      // remove read properties already set that may conflict with this read
      Configuration conf = new Configuration(((HadoopInputFile) inputFile).getConf());
      for (String property : READ_PROPERTIES_TO_REMOVE) {
        conf.unset(property);
      }
      optionsBuilder = HadoopReadOptions.builder(conf);
    } else {
      optionsBuilder = ParquetReadOptions.builder();
    }
    optionsBuilder =
        optionsBuilder
            .withRange(start, start + length)
            .withMaxAllocationInBytes(MAX_FILE_BUFFER_SIZE);
    if (decryptionProperties != null) {
      optionsBuilder = optionsBuilder.withDecryption(decryptionProperties);
    }

    @Nullable String nameMapping = table.properties().get(TableProperties.DEFAULT_NAME_MAPPING);
    NameMapping mapping =
        nameMapping != null ? NameMappingParser.fromJson(nameMapping) : NameMapping.empty();

    ParquetReader<Record> records =
        new ParquetReader<>(
            inputFile,
            requiredSchema,
            optionsBuilder.build(),
            // TODO(ahmedabu98): Implement a Parquet-to-Beam Row reader, bypassing conversion to
            // Iceberg Record
            fileSchema ->
                GenericParquetReaders.buildReader(requiredSchema, fileSchema, idToConstants),
            mapping,
            residual,
            false,
            true);
    return maybeApplyFilter(records, scanConfig, requiredSchema);
  }

  /**
   * Returns the first snapshot to read, or null to start from the earliest one. When from_timestamp
   * is set, null means that no snapshot was committed at or after it.
   */
  public static @Nullable Long getFromSnapshotInclusive(Table table, IcebergScanConfig scanConfig) {
    @Nullable StartingStrategy startingStrategy = scanConfig.getStartingStrategy();
    boolean isStreaming = MoreObjects.firstNonNull(scanConfig.getStreaming(), false);
    if (startingStrategy == null) {
      startingStrategy = isStreaming ? StartingStrategy.LATEST : StartingStrategy.EARLIEST;
    }

    // 1. fetch from from_snapshot
    @Nullable Long fromSnapshot = scanConfig.getFromSnapshotInclusive();
    // 2. fetch from from_timestamp
    @Nullable Long fromTimestamp = scanConfig.getFromTimestamp();
    if (fromTimestamp != null) {
      @Nullable Snapshot snapshot = firstSnapshotAtOrAfter(table, scanConfig, fromTimestamp);
      return snapshot != null ? snapshot.snapshotId() : null;
    }
    // 3. get current snapshot if starting_strategy is LATEST
    if (fromSnapshot == null && startingStrategy.equals(StartingStrategy.LATEST)) {
      @Nullable Snapshot currentSnapshot = IcebergUtils.branchHead(table, scanConfig.getBranch());
      if (currentSnapshot != null) {
        fromSnapshot = currentSnapshot.snapshotId();
      }
    }

    return fromSnapshot;
  }

  private static @Nullable Snapshot firstSnapshotAtOrAfter(
      Table table, IcebergScanConfig scanConfig, long timestamp) {
    if (scanConfig.getBranch() == null) {
      return SnapshotUtil.oldestAncestorAfter(table, timestamp);
    }
    @Nullable Snapshot head = IcebergUtils.branchHead(table, scanConfig.getBranch());
    if (head == null) {
      return null;
    }
    @Nullable Snapshot first = null;
    for (Snapshot snapshot : ancestorsOf(head.snapshotId(), table::snapshot)) {
      if (snapshot.timestampMillis() < timestamp) {
        return first;
      }
      first = snapshot;
    }
    checkState(
        first == null || first.parentId() == null || first.timestampMillis() == timestamp,
        "Cannot determine the first snapshot at or after %s on branch '%s': earlier snapshots have expired",
        timestamp,
        scanConfig.getBranch());
    return first;
  }

  public static @Nullable Long getFromSnapshotExclusive(Table table, IcebergScanConfig scanConfig) {
    @Nullable Long fromSnapshot = getFromSnapshotInclusive(table, scanConfig);

    // incremental append scan can only be configured with an *exclusive* starting snapshot,
    // so we need to provide this snapshot's parent id.
    if (fromSnapshot != null) {
      Snapshot snapshot =
          checkArgumentNotNull(
              table.snapshot(fromSnapshot), "Starting snapshot %s no longer exists", fromSnapshot);
      fromSnapshot = snapshot.parentId();
    }

    // if snapshot is still null, the scan will default to the oldest snapshot, i.e. EARLIEST
    return fromSnapshot;
  }

  /**
   * Returns true if the range holds no snapshot and none can still arrive. A batch read looks at
   * the snapshots committed so far. A streaming read can only be empty once its to_timestamp has
   * passed, since until then new commits can still fall in its range. Snapshot bounds never make a
   * range empty, because they must name existing snapshots.
   */
  public static boolean isEmptyRange(Table table, IcebergScanConfig scanConfig) {
    if (scanConfig.getFromSnapshotInclusive() != null || scanConfig.getToSnapshot() != null) {
      return false;
    }
    @Nullable Long toTimestamp = scanConfig.getToTimestamp();
    if (MoreObjects.firstNonNull(scanConfig.getStreaming(), false)
        && (toTimestamp == null || !hasPassed(toTimestamp))) {
      return false;
    }
    @Nullable Snapshot head = IcebergUtils.branchHead(table, scanConfig.getBranch());
    if (head == null) {
      return true;
    }
    @Nullable Long fromTimestamp = scanConfig.getFromTimestamp();
    if (fromTimestamp == null && toTimestamp == null) {
      return false;
    }
    @Nullable Snapshot first =
        fromTimestamp != null
            ? firstSnapshotAtOrAfter(table, scanConfig, fromTimestamp)
            : SnapshotUtil.oldestAncestorOf(table, head.snapshotId());
    return first == null || (toTimestamp != null && first.timestampMillis() > toTimestamp);
  }

  /** Returns true if no new commit can come at or before {@code timestampMillis} anymore. */
  public static boolean hasPassed(long timestampMillis) {
    return timestampMillis < System.currentTimeMillis();
  }

  /**
   * Returns the last snapshot to read: to_snapshot, or the last snapshot committed at or before
   * to_timestamp, which is null if there is none. Null without either bound reads to the latest.
   */
  public static @Nullable Long getToSnapshot(Table table, IcebergScanConfig scanConfig) {
    @Nullable Long toTimestamp = scanConfig.getToTimestamp();
    if (toTimestamp != null) {
      if (scanConfig.getBranch() == null) {
        return SnapshotUtil.nullableSnapshotIdAsOfTime(table, toTimestamp);
      }
      // Iceberg's history log only tracks main. Walk back from the selected branch instead.
      @Nullable Snapshot head = IcebergUtils.branchHead(table, scanConfig.getBranch());
      if (head == null) {
        return null;
      }
      for (Snapshot snapshot : ancestorsOf(head.snapshotId(), table::snapshot)) {
        if (snapshot.timestampMillis() <= toTimestamp) {
          return snapshot.snapshotId();
        }
      }
      return null;
    }
    return getExplicitToSnapshot(table, scanConfig);
  }

  /** Checks an explicit end snapshot against the branch without resolving a timestamp bound. */
  public static @Nullable Long getExplicitToSnapshot(Table table, IcebergScanConfig scanConfig) {
    @Nullable Long toSnapshot = scanConfig.getToSnapshot();
    if (toSnapshot != null && scanConfig.getBranch() != null) {
      @Nullable Snapshot head = IcebergUtils.branchHead(table, scanConfig.getBranch());
      checkArgument(
          head != null && SnapshotUtil.isAncestorOf(table, head.snapshotId(), toSnapshot),
          "End snapshot %s is not on branch '%s'",
          toSnapshot,
          scanConfig.getBranch());
    }
    return toSnapshot;
  }

  /**
   * Returns a list of snapshots in the range (fromSnapshotId, toSnapshotId], ordered
   * chronologically.
   */
  public static List<SnapshotInfo> snapshotsBetween(
      Table table, String tableIdentifier, @Nullable Long fromSnapshotId, long toSnapshotId) {
    long from = MoreObjects.firstNonNull(fromSnapshotId, -1L);
    @SuppressWarnings("return")
    List<SnapshotInfo> snapshotIds =
        Lists.newArrayList(
                Lists.newArrayList(
                    ancestorsOf(
                        toSnapshotId,
                        snapshotId -> snapshotId != from ? table.snapshot(snapshotId) : null)))
            .stream()
            .map(s -> SnapshotInfo.fromSnapshot(s, tableIdentifier))
            .sorted(Comparator.comparingLong(SnapshotInfo::getSequenceNumber))
            .collect(Collectors.toList());

    return snapshotIds;
  }

  public static CloseableIterable<Record> maybeApplyFilter(
      CloseableIterable<Record> iterable, IcebergScanConfig scanConfig) {
    return maybeApplyFilter(iterable, scanConfig, scanConfig.getRequiredSchema());
  }

  public static CloseableIterable<Record> maybeApplyFilter(
      CloseableIterable<Record> iterable, IcebergScanConfig scanConfig, Schema requiredSchema) {
    InternalRecordWrapper wrapper = new InternalRecordWrapper(requiredSchema.asStruct());
    Expression filter = scanConfig.getFilter();
    Evaluator evaluator = scanConfig.getEvaluator(requiredSchema);
    if (filter != null && evaluator != null && filter.op() != Expression.Operation.TRUE) {
      return CloseableIterable.filter(iterable, record -> evaluator.eval(wrapper.wrap(record)));
    }
    return iterable;
  }

  /**
   * Adds the equality delete fields that {@code projection} lacks, under their parent structs.
   * Fields already in {@code projection} are kept as they are, even if the table has since renamed
   * or promoted them.
   */
  public static Schema withEqualityFields(
      Schema tableSchema, Schema projection, Set<Integer> equalityFieldIds) {
    Set<Integer> missingIds =
        Sets.difference(equalityFieldIds, TypeUtil.getProjectedIds(projection));
    if (missingIds.isEmpty()) {
      return projection;
    }
    Types.StructType missing = TypeUtil.select(tableSchema, missingIds).asStruct();
    return new Schema(withFields(projection.asStruct(), missing).fields());
  }

  /**
   * Finds a top-level field in the table's current schema, or else in the newest older schema that
   * has it. An equality delete still applies after its column is dropped, so the delete filter
   * needs that column. It gets a new name, because a later column may have taken its name and a
   * schema can't have two fields with the same name. Nested fields are left out: the filter would
   * add one as a top-level column, which reads as null in both data and delete files and so matches
   * every row.
   */
  public static Function<Integer, Types.NestedField> fieldLookup(Table table) {
    Schema current = table.schema();
    return id -> {
      Types.NestedField field = current.asStruct().field(id);
      if (field != null) {
        return field;
      }
      Types.NestedField dropped =
          checkArgumentNotNull(
              table.schemas().values().stream()
                  .sorted(Comparator.comparingInt(Schema::schemaId).reversed())
                  .map(schema -> schema.asStruct().field(id))
                  .filter(Objects::nonNull)
                  .findFirst()
                  .orElse(null),
              "Cannot find top-level field %s in any schema of table %s",
              id,
              table.name());
      return Types.NestedField.from(dropped).withName(dropped.name() + "_dropped_" + id).build();
    };
  }

  /** Adds the fields of {@code extra} that {@code struct} lacks, recursing into shared structs. */
  private static Types.StructType withFields(Types.StructType struct, Types.StructType extra) {
    List<Types.NestedField> fields = Lists.newArrayList(struct.fields());
    for (Types.NestedField field : extra.fields()) {
      Types.@Nullable NestedField existing = struct.field(field.fieldId());
      if (existing == null) {
        fields.add(field);
      } else if (existing.type().isStructType()) {
        Types.StructType merged =
            withFields(existing.type().asStructType(), field.type().asStructType());
        fields.set(
            fields.indexOf(existing), Types.NestedField.from(existing).ofType(merged).build());
      }
    }
    return Types.StructType.of(fields);
  }
}
