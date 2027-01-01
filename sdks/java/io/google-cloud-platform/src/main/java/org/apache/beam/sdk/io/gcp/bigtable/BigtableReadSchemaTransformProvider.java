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
package org.apache.beam.sdk.io.gcp.bigtable;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import com.google.bigtable.v2.Cell;
import com.google.bigtable.v2.Column;
import com.google.bigtable.v2.Family;
import com.google.bigtable.v2.RowFilter;
import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ByteString;
import com.google.protobuf.TextFormat;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransformConfiguration;
import org.apache.beam.sdk.io.range.ByteKey;
import org.apache.beam.sdk.io.range.ByteKeyRange;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldDescription;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldName;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldNumber;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * An implementation of {@link TypedSchemaTransformProvider} for Bigtable Read jobs configured via
 * {@link BigtableReadSchemaTransformConfiguration}.
 *
 * <p><b>Internal only:</b> This class is actively being worked on, and it will likely change. We
 * provide no backwards compatibility guarantees, and it should not be implemented outside the Beam
 * repository.
 */
@AutoService(SchemaTransformProvider.class)
public class BigtableReadSchemaTransformProvider
    extends TypedSchemaTransformProvider<BigtableReadSchemaTransformConfiguration> {
  private static final String OUTPUT_TAG = "output";

  public static final Schema CELL_SCHEMA =
      Schema.builder().addByteArrayField("value").addInt64Field("timestamp_micros").build();

  public static final Schema ROW_SCHEMA =
      Schema.builder()
          .addByteArrayField("key")
          .addMapField(
              "column_families",
              Schema.FieldType.STRING,
              Schema.FieldType.map(
                  Schema.FieldType.STRING,
                  Schema.FieldType.array(Schema.FieldType.row(CELL_SCHEMA))))
          .build();
  public static final Schema FLATTENED_ROW_SCHEMA =
      Schema.builder()
          .addByteArrayField("key")
          .addStringField("family_name")
          .addByteArrayField("column_qualifier")
          .addArrayField("cells", Schema.FieldType.row(CELL_SCHEMA))
          .build();

  @Override
  protected SchemaTransform from(BigtableReadSchemaTransformConfiguration configuration) {
    return new BigtableReadSchemaTransform(configuration);
  }

  @Override
  public String identifier() {
    return "beam:schematransform:org.apache.beam:bigtable_read:v1";
  }

  @Override
  public String description() {
    return "Reads data from a Google Cloud Bigtable table.\n"
        + "The transform requires the project ID, instance ID, and table ID parameters.\n"
        + "Optionally, the output can be flattened or nested rows, and reads can be configured\n"
        + "with row_filter, app_profile, key_ranges, and max_buffer_element_count.\n"
        + "Example usage:\n"
        + "  - type: ReadFromBigTable\n"
        + "    config:\n"
        + "      project: \"my-gcp-project\"\n"
        + "      instance: \"my-bigtable-instance\"\n"
        + "      table: \"my-table\"\n";
  }

  @Override
  public List<String> outputCollectionNames() {
    return Collections.singletonList(OUTPUT_TAG);
  }

  /** Configuration for reading from Bigtable. */
  @DefaultSchema(AutoValueSchema.class)
  @AutoValue
  public abstract static class BigtableReadSchemaTransformConfiguration implements Serializable {

    /**
     * Represents a half-open key range {@code [start_key, end_key)} for Bigtable reads.
     *
     * <p>Explicit {@link SchemaFieldName} and {@link SchemaFieldNumber} annotations are required
     * because {@link Schema#toSnakeCase()}, {@link Row#toCamelCase()}, and {@link Schema#sorted()}
     * do not recurse into {@code ARRAY<ROW>} elements.
     */
    @DefaultSchema(AutoValueSchema.class)
    @AutoValue
    public abstract static class KeyRange implements Serializable {
      @SchemaFieldName("start_key")
      @SchemaFieldNumber("0")
      @SchemaFieldDescription(
          "Inclusive start key (raw bytes) of the range. If omitted or empty, starts from the"
              + " beginning of the table.")
      @SuppressWarnings("mutable")
      public abstract byte @Nullable [] getStartKey();

      @SchemaFieldName("end_key")
      @SchemaFieldNumber("1")
      @SchemaFieldDescription(
          "Exclusive end key (raw bytes) of the range. If omitted or empty, reads through the"
              + " end of the table.")
      @SuppressWarnings("mutable")
      public abstract byte @Nullable [] getEndKey();

      public static Builder builder() {
        return new AutoValue_BigtableReadSchemaTransformProvider_BigtableReadSchemaTransformConfiguration_KeyRange
            .Builder();
      }

      /** Builder for {@link KeyRange}. */
      @AutoValue.Builder
      public abstract static class Builder {
        public abstract Builder setStartKey(byte @Nullable [] startKey);

        public abstract Builder setEndKey(byte @Nullable [] endKey);

        public abstract KeyRange build();
      }
    }

    /** Validates the configuration parameters. */
    public void validate() {
      String emptyStringMessage =
          "Invalid Bigtable Read configuration: %s should not be a non-empty String";
      checkArgument(!this.getTableId().isEmpty(), String.format(emptyStringMessage, "table"));
      checkArgument(!this.getInstanceId().isEmpty(), String.format(emptyStringMessage, "instance"));
      checkArgument(!this.getProjectId().isEmpty(), String.format(emptyStringMessage, "project"));

      String rowFilter = this.getRowFilter();
      if (rowFilter != null) {
        checkArgument(
            !rowFilter.trim().isEmpty(),
            "Invalid Bigtable Read configuration: row_filter must not be empty when specified");
        parseRowFilter(rowFilter);
      }

      String appProfileId = this.getAppProfileId();
      if (appProfileId != null) {
        checkArgument(
            !appProfileId.trim().isEmpty(),
            "Invalid Bigtable Read configuration: app_profile_id must not be empty when specified");
      }

      List<KeyRange> keyRanges = this.getKeyRanges();
      if (keyRanges != null) {
        checkArgument(
            !keyRanges.isEmpty(),
            "Invalid Bigtable Read configuration: key_ranges must not be empty when specified");
        List<ByteKeyRange> byteKeyRanges = toByteKeyRanges(keyRanges);
        List<ByteKeyRange> sortedRanges = new ArrayList<>(byteKeyRanges);
        sortedRanges.sort(Comparator.comparing(ByteKeyRange::getStartKey));
        for (int i = 0; i < sortedRanges.size() - 1; i++) {
          checkArgument(
              !sortedRanges.get(i).overlaps(sortedRanges.get(i + 1)),
              "Invalid Bigtable Read configuration: key_ranges must not overlap, but %s overlaps %s",
              sortedRanges.get(i),
              sortedRanges.get(i + 1));
        }
      }

      Integer maxBufferElementCount = this.getMaxBufferElementCount();
      if (maxBufferElementCount != null) {
        checkArgument(
            maxBufferElementCount > 0,
            "Invalid Bigtable Read configuration: max_buffer_element_count must be positive, got %s",
            maxBufferElementCount);
      }
    }

    public static Builder builder() {
      return new AutoValue_BigtableReadSchemaTransformProvider_BigtableReadSchemaTransformConfiguration
              .Builder()
          .setFlatten(true);
    }

    @SchemaFieldDescription("Bigtable table ID to read from.")
    public abstract String getTableId();

    @SchemaFieldDescription("Bigtable instance ID to connect to.")
    public abstract String getInstanceId();

    @SchemaFieldDescription("Google Cloud project ID containing the Bigtable instance.")
    public abstract String getProjectId();

    @SchemaFieldDescription(
        "If set to false, output rows are nested; if true or omitted, output rows are flattened.")
    public abstract @Nullable Boolean getFlatten();

    @SchemaFieldDescription(
        "Text-format com.google.bigtable.v2.RowFilter proto used to filter rows read from Bigtable"
            + " (e.g. \"cells_per_column_limit_filter: 1\" or \"chain { filters {"
            + " family_name_regex_filter: \\\"cf1\\\" } filters { cells_per_column_limit_filter: 1"
            + " } }\"). See the RowFilter proto reference"
            + " (https://cloud.google.com/bigtable/docs/reference/data/rpc/google.bigtable.v2#google.bigtable.v2.RowFilter),"
            + " the Bigtable filters guide (https://cloud.google.com/bigtable/docs/using-filters),"
            + " and the Protocol Buffers text format spec"
            + " (https://protobuf.dev/reference/protobuf/textformat-spec/) for all supported"
            + " filters and syntax.")
    public abstract @Nullable String getRowFilter();

    @SchemaFieldDescription("Bigtable app profile ID to use for the read.")
    public abstract @Nullable String getAppProfileId();

    @SchemaFieldDescription(
        "List of non-overlapping half-open key ranges [start_key, end_key) to read from Bigtable."
            + " Keys are raw byte arrays (in YAML, specify either a UTF-8 string or base64-encoded"
            + " bytes with !!binary); omitting or leaving start_key or end_key empty makes that"
            + " bound open-ended.")
    public abstract @Nullable List<KeyRange> getKeyRanges();

    @SchemaFieldDescription(
        "Maximum number of elements to buffer per read segment. Must be a positive integer. When"
            + " set, breaks read requests into smaller segments.")
    public abstract @Nullable Integer getMaxBufferElementCount();

    /** Builder for the {@link BigtableReadSchemaTransformConfiguration}. */
    @AutoValue.Builder
    public abstract static class Builder {
      public abstract Builder setTableId(String tableId);

      public abstract Builder setInstanceId(String instanceId);

      public abstract Builder setProjectId(String projectId);

      public abstract Builder setFlatten(@Nullable Boolean flatten);

      public abstract Builder setRowFilter(@Nullable String rowFilter);

      public abstract Builder setAppProfileId(@Nullable String appProfileId);

      public abstract Builder setKeyRanges(@Nullable List<KeyRange> keyRanges);

      public abstract Builder setMaxBufferElementCount(@Nullable Integer maxBufferElementCount);

      /** Builds a {@link BigtableReadSchemaTransformConfiguration} instance. */
      public abstract BigtableReadSchemaTransformConfiguration build();
    }
  }

  private static RowFilter parseRowFilter(String rowFilterTextProto) {
    RowFilter parsed;
    try {
      parsed = TextFormat.parse(rowFilterTextProto, RowFilter.class);
    } catch (TextFormat.ParseException e) {
      throw new IllegalArgumentException(
          "Invalid Bigtable Read configuration: failed to parse row_filter as RowFilter text proto:"
              + " "
              + e.getMessage(),
          e);
    }
    checkArgument(
        parsed.getFilterCase() != RowFilter.FilterCase.FILTER_NOT_SET,
        "Invalid Bigtable Read configuration: row_filter did not specify any filter");
    return parsed;
  }

  private static List<ByteKeyRange> toByteKeyRanges(
      List<BigtableReadSchemaTransformConfiguration.KeyRange> keyRanges) {
    List<ByteKeyRange> result = new ArrayList<>(keyRanges.size());
    for (BigtableReadSchemaTransformConfiguration.KeyRange range : keyRanges) {
      checkArgument(
          range != null,
          "Invalid Bigtable Read configuration: key_ranges cannot contain null elements");
      byte @Nullable [] startKey = range.getStartKey();
      byte @Nullable [] endKey = range.getEndKey();
      ByteKey startByteKey =
          (startKey == null || startKey.length == 0) ? ByteKey.EMPTY : ByteKey.copyFrom(startKey);
      ByteKey endByteKey =
          (endKey == null || endKey.length == 0) ? ByteKey.EMPTY : ByteKey.copyFrom(endKey);
      if (!endByteKey.isEmpty()) {
        checkArgument(
            startByteKey.compareTo(endByteKey) < 0,
            "Invalid Bigtable Read configuration: start_key (%s) must be strictly less than"
                + " end_key (%s) when end_key is specified",
            startByteKey,
            endByteKey);
      }
      result.add(ByteKeyRange.of(startByteKey, endByteKey));
    }
    return result;
  }

  /**
   * A {@link SchemaTransform} for Bigtable reads, configured with {@link
   * BigtableReadSchemaTransformConfiguration} and instantiated by {@link
   * BigtableReadSchemaTransformProvider}.
   */
  @VisibleForTesting
  static class BigtableReadSchemaTransform extends SchemaTransform {
    private final BigtableReadSchemaTransformConfiguration configuration;
    private final @Nullable String emulatorHost;

    BigtableReadSchemaTransform(BigtableReadSchemaTransformConfiguration configuration) {
      this(configuration, null);
    }

    private BigtableReadSchemaTransform(
        BigtableReadSchemaTransformConfiguration configuration, @Nullable String emulatorHost) {
      configuration.validate();
      this.configuration = configuration;
      this.emulatorHost = emulatorHost;
    }

    @VisibleForTesting
    BigtableReadSchemaTransform withEmulator(String emulatorHost) {
      return new BigtableReadSchemaTransform(configuration, emulatorHost);
    }

    @VisibleForTesting
    BigtableIO.Read buildBigtableRead() {
      BigtableIO.Read read =
          BigtableIO.read()
              .withTableId(configuration.getTableId())
              .withInstanceId(configuration.getInstanceId())
              .withProjectId(configuration.getProjectId());

      String rowFilter = configuration.getRowFilter();
      if (rowFilter != null) {
        read = read.withRowFilter(parseRowFilter(rowFilter));
      }

      String appProfileId = configuration.getAppProfileId();
      if (appProfileId != null) {
        read = read.withAppProfileId(appProfileId);
      }

      List<BigtableReadSchemaTransformConfiguration.KeyRange> keyRanges =
          configuration.getKeyRanges();
      if (keyRanges != null) {
        read = read.withKeyRanges(toByteKeyRanges(keyRanges));
      }

      Integer maxBufferElementCount = configuration.getMaxBufferElementCount();
      if (maxBufferElementCount != null) {
        read = read.withMaxBufferElementCount(maxBufferElementCount);
      }

      if (emulatorHost != null) {
        read = read.withEmulator(emulatorHost);
      }

      return read;
    }

    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      checkArgument(
          input.getAll().isEmpty(),
          String.format(
              "Input to %s is expected to be empty, but is not.", getClass().getSimpleName()));

      PCollection<com.google.bigtable.v2.Row> bigtableRows =
          input.getPipeline().apply(buildBigtableRead());

      Schema outputSchema =
          Boolean.FALSE.equals(configuration.getFlatten()) ? ROW_SCHEMA : FLATTENED_ROW_SCHEMA;

      PCollection<Row> beamRows =
          bigtableRows
              .apply("ConvertToBeamRows", ParDo.of(new BigtableRowConverterDoFn(configuration)))
              .setRowSchema(outputSchema);

      return PCollectionRowTuple.of(OUTPUT_TAG, beamRows);
    }
  }

  /**
   * A {@link DoFn} that converts a Bigtable {@link com.google.bigtable.v2.Row} to a Beam {@link
   * Row}. It supports both a nested representation and a flattened representation where each column
   * becomes a separate output element.
   */
  private static class BigtableRowConverterDoFn extends DoFn<com.google.bigtable.v2.Row, Row> {
    private final BigtableReadSchemaTransformConfiguration configuration;

    BigtableRowConverterDoFn(BigtableReadSchemaTransformConfiguration configuration) {
      this.configuration = configuration;
    }

    private List<Row> convertCells(List<Cell> bigtableCells) {
      List<Row> beamCells = new ArrayList<>();
      for (Cell cell : bigtableCells) {
        Row cellRow =
            Row.withSchema(CELL_SCHEMA)
                .withFieldValue("value", cell.getValue().toByteArray())
                .withFieldValue("timestamp_micros", cell.getTimestampMicros())
                .build();
        beamCells.add(cellRow);
      }
      return beamCells;
    }

    @ProcessElement
    public void processElement(
        @Element com.google.bigtable.v2.Row bigtableRow, OutputReceiver<Row> out) {
      // The builder defaults flatten to true. We check for an explicit false setting to disable it.

      if (Boolean.FALSE.equals(configuration.getFlatten())) {
        // Non-flattening logic (original behavior): one output row per Bigtable row.
        Map<String, Map<String, List<Row>>> families = new HashMap<>();
        for (Family fam : bigtableRow.getFamiliesList()) {
          Map<String, List<Row>> columns = new HashMap<>();
          for (Column col : fam.getColumnsList()) {

            List<Cell> bigTableCells = col.getCellsList();

            List<Row> cells = convertCells(bigTableCells);

            columns.put(col.getQualifier().toStringUtf8(), cells);
          }
          families.put(fam.getName(), columns);
        }
        Row beamRow =
            Row.withSchema(ROW_SCHEMA)
                .withFieldValue("key", bigtableRow.getKey().toByteArray())
                .withFieldValue("column_families", families)
                .build();
        out.output(beamRow);
      } else {
        // Flattening logic (new behavior): one output row per column qualifier.
        byte[] key = bigtableRow.getKey().toByteArray();
        for (Family fam : bigtableRow.getFamiliesList()) {
          String familyName = fam.getName();
          for (Column col : fam.getColumnsList()) {
            ByteString qualifierName = col.getQualifier();
            List<Row> cells = new ArrayList<>();
            for (Cell cell : col.getCellsList()) {
              Row cellRow =
                  Row.withSchema(CELL_SCHEMA)
                      .withFieldValue("value", cell.getValue().toByteArray())
                      .withFieldValue("timestamp_micros", cell.getTimestampMicros())
                      .build();
              cells.add(cellRow);
            }

            Row flattenedRow =
                Row.withSchema(FLATTENED_ROW_SCHEMA)
                    .withFieldValue("key", key)
                    .withFieldValue("family_name", familyName)
                    .withFieldValue("column_qualifier", qualifierName.toByteArray())
                    .withFieldValue("cells", cells)
                    .build();
            out.output(flattenedRow);
          }
        }
      }
    }
  }
}
