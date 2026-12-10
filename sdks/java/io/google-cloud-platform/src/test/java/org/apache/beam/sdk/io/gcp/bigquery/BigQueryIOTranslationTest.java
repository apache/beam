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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.google.api.services.bigquery.model.Clustering;
import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableReference;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.api.services.bigquery.model.TimePartitioning;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest.MissingValueInterpretation;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.avro.SchemaBuilder;
import org.apache.beam.model.pipeline.v1.ExternalTransforms;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.extensions.protobuf.Proto3SchemaMessages;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.TypedRead;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.TypedRead.QueryPriority;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.CreateDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.SchemaUpdateOption;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition;
import org.apache.beam.sdk.io.gcp.testing.FakeBigQueryServices;
import org.apache.beam.sdk.io.gcp.testing.FakeDatasetService;
import org.apache.beam.sdk.io.gcp.testing.FakeJobService;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.options.ValueProvider.StaticValueProvider;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.util.construction.BeamUrns;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.junit.Test;

public class BigQueryIOTranslationTest {

  private static class DeferredReservation implements ValueProvider<String> {
    @Override
    public String get() {
      throw new IllegalStateException("Reservation is not available during translation");
    }

    @Override
    public boolean isAccessible() {
      return false;
    }
  }

  // A mapping from Read transform builder methods to the corresponding schema fields in
  // BigQueryIOTranslation.
  static final Map<String, String> READ_TRANSFORM_SCHEMA_MAPPING = new HashMap<>();

  static {
    READ_TRANSFORM_SCHEMA_MAPPING.put("getJsonTableRef", "json_table_ref");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getQuery", "query");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getValidate", "validate");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getFlattenResults", "flatten_results");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getUseLegacySql", "use_legacy_sql");
    READ_TRANSFORM_SCHEMA_MAPPING.put(
        "getWithTemplateCompatibility", "with_template_compatibility");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getBigQueryServices", "bigquery_services");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getParseFn", "parse_fn");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getDatumReaderFactory", "datum_reader_factory");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getQueryPriority", "query_priority");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getQueryLocation", "query_location");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getQueryTempDataset", "query_temp_dataset");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getQueryTempProject", "query_temp_project");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getMethod", "method");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getFormat", "format");
    READ_TRANSFORM_SCHEMA_MAPPING.put(
        "getDirectReadPicosTimestampPrecision", "direct_read_picos_timestamp_precision");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getSelectedFields", "selected_fields");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getRowRestriction", "row_restriction");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getCoder", "coder");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getKmsKey", "kms_key");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getTypeDescriptor", "type_descriptor");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getToBeamRowFn", "to_beam_row_fn");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getFromBeamRowFn", "from_beam_row_fn");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getUseAvroLogicalTypes", "use_avro_logical_types");
    READ_TRANSFORM_SCHEMA_MAPPING.put(
        "getProjectionPushdownApplied", "projection_pushdown_applied");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getBadRecordRouter", "bad_record_router");
    READ_TRANSFORM_SCHEMA_MAPPING.put("getBadRecordErrorHandler", "bad_record_error_handler");
  }

  static final Map<String, String> WRITE_TRANSFORM_SCHEMA_MAPPING = new HashMap<>();

  static {
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getJsonTableRef", "json_table_ref");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getTableFunction", "table_function");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getFormatFunction", "format_function");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getFormatRecordOnFailureFunction", "format_record_on_failure_function");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getAvroRowWriterFactory", "avro_row_writer_factory");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getAvroSchemaFactory", "avro_schema_factory");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getUseAvroLogicalTypes", "use_avro_logical_types");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getDynamicDestinations", "dynamic_destinations");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getJsonSchema", "json_schema");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getJsonTimePartitioning", "json_time_partitioning");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getJsonClustering", "clustering");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getCreateDisposition", "create_disposition");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getWriteDisposition", "write_disposition");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getSchemaUpdateOptions", "schema_update_options");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getTableDescription", "table_description");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getBigLakeConfiguration", "biglake_configuration");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getValidate", "validate");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getBigQueryServices", "bigquery_services");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getMaxFilesPerBundle", "max_files_per_bundle");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getMaxFileSize", "max_file_size");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getNumFileShards", "num_file_shards");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getNumStorageWriteApiStreams", "num_storage_write_api_streams");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getPropagateSuccessfulStorageApiWrites", "propagate_successful_storage_api_writes");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getPropagateSuccessfulStorageApiWritesPredicate",
        "propagate_successful_storage_api_writes_predicate");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getMaxFilesPerPartition", "max_files_per_partition");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getMaxBytesPerPartition", "max_bytes_per_partition");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getTriggeringFrequency", "triggering_frequency");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getMethod", "method");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getLoadJobProjectId", "load_job_project_id");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getLoadJobReservation", "load_job_reservation");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getFailedInsertRetryPolicy", "failed_insert_retry_policy");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getCustomGcsTempLocation", "custom_gcs_temp_location");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getExtendedErrorInfo", "extended_error_info");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getSkipInvalidRows", "skip_invalid_rows");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getIgnoreUnknownValues", "ignore_unknown_values");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getIgnoreInsertIds", "ignore_insert_ids");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getMaxRetryJobs", "max_retry_jobs");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getKmsKey", "kms_key");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getPrimaryKey", "primary_key");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getDefaultMissingValueInterpretation", "default_missing_value_interpretation");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getOptimizeWrites", "optimize_writes");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getUseBeamSchema", "use_beam_schema");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getAutoSharding", "auto_sharding");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getPropagateSuccessful", "propagate_successful");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getAutoSchemaUpdate", "auto_schema_update");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getAutoSchemaUpdateStrictTimeout", "auto_schema_update_strict_timeout_ms");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getWriteProtosClass", "write_protos_class");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getDirectWriteProtos", "direct_write_protos");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getDeterministicRecordIdFn", "deterministic_record_id_fn");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getWriteTempDataset", "write_temp_dataset");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put(
        "getRowMutationInformationFn", "row_mutation_information_fn");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getBadRecordRouter", "bad_record_router");
    WRITE_TRANSFORM_SCHEMA_MAPPING.put("getBadRecordErrorHandler", "bad_record_error_handler");
  }

  @Test
  public void testReCreateReadTransformFromRowTable() {
    // setting a subset of fields here.
    BigQueryIO.TypedRead<TableRow> readTransform =
        BigQueryIO.readTableRows()
            .from("dummyproject:dummydataset.dummytable")
            .withMethod(TypedRead.Method.DIRECT_READ)
            .withKmsKey("dummykmskey")
            .withTemplateCompatibility();

    BigQueryIOTranslation.BigQueryIOReadTranslator translator =
        new BigQueryIOTranslation.BigQueryIOReadTranslator();
    Row row = translator.toConfigRow(readTransform);

    BigQueryIO.TypedRead<TableRow> readTransformFromRow =
        (BigQueryIO.TypedRead<TableRow>)
            translator.fromConfigRow(row, PipelineOptionsFactory.create());
    assertNotNull(readTransformFromRow.getTable());
    assertEquals("dummyproject", readTransformFromRow.getTable().getProjectId());
    assertEquals("dummydataset", readTransformFromRow.getTable().getDatasetId());
    assertEquals("dummytable", readTransformFromRow.getTable().getTableId());
    assertEquals(TypedRead.Method.DIRECT_READ, readTransformFromRow.getMethod());
    assertEquals("dummykmskey", readTransformFromRow.getKmsKey());
    assertTrue(readTransformFromRow.getWithTemplateCompatibility());
  }

  static class DummyParseFn implements SerializableFunction<SchemaAndRecord, Object> {
    @Override
    public Object apply(SchemaAndRecord input) {
      return null;
    }
  }

  static class DummyAvroSchemaFactory
      implements SerializableFunction<TableSchema, org.apache.avro.Schema> {
    @Override
    public org.apache.avro.Schema apply(TableSchema input) {
      return SchemaBuilder.record("dummy").fields().endRecord();
    }
  }

  static class DummyDeterministicRecordIdFn implements SerializableFunction<TableRow, String> {
    @Override
    public String apply(TableRow input) {
      return "id";
    }
  }

  static class DummyRowMutationInfoFn
      implements SerializableFunction<TableRow, RowMutationInformation> {
    @Override
    public RowMutationInformation apply(TableRow input) {
      return RowMutationInformation.of(RowMutationInformation.MutationType.UPSERT, 1L);
    }
  }

  static class DummyFormatFn implements SerializableFunction<TableRow, TableRow> {
    @Override
    public TableRow apply(TableRow input) {
      return input;
    }
  }

  static class DummyTableFn<T>
      implements SerializableFunction<ValueInSingleWindow<T>, TableDestination> {
    @Override
    public TableDestination apply(ValueInSingleWindow<T> input) {
      return new TableDestination("p:d.t", "desc");
    }
  }

  static class DummyDynamicDestinations extends DynamicDestinations<TableRow, String> {
    @Override
    public String getDestination(ValueInSingleWindow<TableRow> element) {
      return "dest";
    }

    @Override
    public TableDestination getTable(String destination) {
      return new TableDestination("p:d.t", "desc");
    }

    @Override
    public TableSchema getSchema(String destination) {
      return new TableSchema();
    }
  }

  @Test
  public void testReCreateReadTransformFromRowQuery() {
    // setting a subset of fields here.
    BigQueryIO.TypedRead<?> readTransform =
        BigQueryIO.read(new DummyParseFn())
            .fromQuery("dummyquery")
            .useAvroLogicalTypes()
            .usingStandardSql();

    BigQueryIOTranslation.BigQueryIOReadTranslator translator =
        new BigQueryIOTranslation.BigQueryIOReadTranslator();
    Row row = translator.toConfigRow(readTransform);

    BigQueryIO.TypedRead<?> readTransformFromRow =
        translator.fromConfigRow(row, PipelineOptionsFactory.create());
    assertEquals("dummyquery", readTransformFromRow.getQuery().get());
    assertNotNull(readTransformFromRow.getParseFn());
    assertTrue(readTransformFromRow.getParseFn() instanceof DummyParseFn);
    assertTrue(readTransformFromRow.getUseAvroLogicalTypes());
    assertFalse(readTransformFromRow.getUseLegacySql());
  }

  @Test
  public void testReadTransformRowIncludesAllFields() {
    // These fields do not represent properties of the transform.
    List<String> fieldsToIgnore =
        ImmutableList.of("getFinalSchema", "getTableProvider", "getTable");

    List<String> getMethodNames =
        Arrays.stream(BigQueryIO.TypedRead.class.getDeclaredMethods())
            .map(
                method -> {
                  return method.getName();
                })
            .filter(methodName -> methodName.startsWith("get"))
            .filter(methodName -> !fieldsToIgnore.contains(methodName))
            .collect(Collectors.toList());

    // Just to make sure that this does not pass trivially.
    assertTrue(getMethodNames.size() > 0);

    for (String getMethodName : getMethodNames) {
      assertTrue(
          "Method "
              + getMethodName
              + " will not be tracked when upgrading the 'BigQueryIO.TypedRead' transform. Please update"
              + "'BigQueryIOTranslation.BigQueryIOReadTranslator' to track the new method "
              + "and update this test.",
          READ_TRANSFORM_SCHEMA_MAPPING.keySet().contains(getMethodName));
    }

    // Confirming that all fields mentioned in `READ_TRANSFORM_SCHEMA_MAPPING` are
    // actually available in the schema.
    READ_TRANSFORM_SCHEMA_MAPPING.values().stream()
        .forEach(
            fieldName -> {
              assertTrue(
                  "Field name "
                      + fieldName
                      + " was not found in the transform schema defined in "
                      + "BigQueryIOTranslation.BigQueryIOReadTranslator.",
                  BigQueryIOTranslation.BigQueryIOReadTranslator.schema
                      .getFieldNames()
                      .contains(fieldName));
            });
  }

  @Test
  public void testReCreateWriteTransformFromRowTable() {
    // setting a subset of fields here.
    Clustering testClustering = new Clustering().setFields(Arrays.asList("a", "b", "c"));
    BigQueryIO.Write<?> writeTransform =
        BigQueryIO.write()
            .to("dummyproject:dummydataset.dummytable")
            .withAutoSharding()
            .withTriggeringFrequency(org.joda.time.Duration.millis(10000))
            .withWriteDisposition(WriteDisposition.WRITE_TRUNCATE)
            .withCreateDisposition(CreateDisposition.CREATE_NEVER)
            .withClustering(testClustering)
            .withLoadJobReservation("projects/p/locations/us/reservations/r")
            .withKmsKey("dummykmskey");

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.56.0");
    BigQueryIO.Write<?> writeTransformFromRow =
        (BigQueryIO.Write<?>) translator.fromConfigRow(row, options);
    assertNotNull(writeTransformFromRow.getTable());
    assertEquals("dummyproject", writeTransformFromRow.getTable().get().getProjectId());
    assertEquals("dummydataset", writeTransformFromRow.getTable().get().getDatasetId());
    assertEquals("dummytable", writeTransformFromRow.getTable().get().getTableId());
    assertEquals(WriteDisposition.WRITE_TRUNCATE, writeTransformFromRow.getWriteDisposition());
    assertEquals(CreateDisposition.CREATE_NEVER, writeTransformFromRow.getCreateDisposition());
    assertEquals("dummykmskey", writeTransformFromRow.getKmsKey());
    assertEquals(
        "projects/p/locations/us/reservations/r",
        writeTransformFromRow.getLoadJobReservation().get());
    assertEquals(
        BigQueryHelpers.toJsonString(testClustering),
        writeTransformFromRow.getJsonClustering().get());
  }

  @Test
  public void testWriteReservationProviderRemainsDeferredDuringTranslation() {
    BigQueryIO.Write<?> write =
        BigQueryIO.write()
            .to("dummyproject:dummydataset.dummytable")
            .withLoadJobReservation(new DeferredReservation());
    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(write);
    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored = translator.fromConfigRow(row, options);
    assertNotNull(restored.getLoadJobReservation());
    assertFalse(restored.getLoadJobReservation().isAccessible());
  }

  @Test
  public void testReadOldWriteConfigWithoutReservation() {
    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(BigQueryIO.write().to("dummyproject:dummydataset.dummytable"));
    Schema.Builder schema = Schema.builder();
    Map<String, Object> values = new HashMap<>();
    for (Schema.Field field : row.getSchema().getFields()) {
      if (!field.getName().equals("load_job_reservation")) {
        schema.addField(field);
        values.put(field.getName(), row.getValue(field.getName()));
      }
    }
    Row oldRow = Row.withSchema(schema.build()).withFieldValues(values).build();
    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored = translator.fromConfigRow(oldRow, options);
    assertNull(restored.getLoadJobReservation());
  }

  @Test
  public void testReCreateWriteTransformDropsLegacyMaxRetryJobsDefault() {
    // an SDK older than 2.78.0 put 1000 in every config row, so this is what a pipeline that never
    // called withMaxRetryJobs looks like once one of those versions has serialized it
    BigQueryIO.Write<?> writeTransform =
        BigQueryIO.write()
            .to("dummyproject:dummydataset.dummytable")
            .withMaxRetryJobs(BatchLoads.DEFAULT_MAX_RETRY_JOBS_UNBOUNDED);

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.77.0");
    BigQueryIO.Write<?> writeTransformFromRow =
        (BigQueryIO.Write<?>) translator.fromConfigRow(row, options);

    // unset, so a bounded write falls back to BatchLoads' default of 3 as it did before the
    // upgrade, rather than jumping to 1000
    assertNull(writeTransformFromRow.getMaxRetryJobs());
  }

  @Test
  public void testReCreateWriteTransformKeepsLegacyMaxRetryJobsOtherThanDefault() {
    BigQueryIO.Write<?> writeTransform =
        BigQueryIO.write().to("dummyproject:dummydataset.dummytable").withMaxRetryJobs(7);

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.77.0");
    BigQueryIO.Write<?> writeTransformFromRow =
        (BigQueryIO.Write<?>) translator.fromConfigRow(row, options);

    // 7 was never a default in any version, so the pipeline must have asked for it
    assertEquals(Integer.valueOf(7), writeTransformFromRow.getMaxRetryJobs());
  }

  @Test
  public void testReCreateWriteTransformKeepsMaxRetryJobsFromCurrentVersion() {
    BigQueryIO.Write<?> writeTransform =
        BigQueryIO.write()
            .to("dummyproject:dummydataset.dummytable")
            .withMaxRetryJobs(BatchLoads.DEFAULT_MAX_RETRY_JOBS_UNBOUNDED);

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> writeTransformFromRow =
        (BigQueryIO.Write<?>) translator.fromConfigRow(row, options);

    // 2.78.0 and later only write this field when the pipeline set it, so 1000 is a real choice
    // here
    assertEquals(
        Integer.valueOf(BatchLoads.DEFAULT_MAX_RETRY_JOBS_UNBOUNDED),
        writeTransformFromRow.getMaxRetryJobs());
  }

  @Test
  public void testWriteTransformRowIncludesAllFields() {
    // These fields do not represent properties of the transform.
    List<String> fieldsToIgnore =
        ImmutableList.of(
            "getSchemaFromView",
            "getStorageApiNumStreams",
            "getStorageApiTriggeringFrequency",
            "getTableWithDefaultProject",
            "getTable");

    List<String> getMethodNames =
        Arrays.stream(BigQueryIO.Write.class.getDeclaredMethods())
            .map(
                method -> {
                  return method.getName();
                })
            .filter(methodName -> methodName.startsWith("get"))
            .filter(methodName -> !fieldsToIgnore.contains(methodName))
            .collect(Collectors.toList());

    // Just to make sure that this does not pass trivially.
    assertTrue(getMethodNames.size() > 0);

    for (String getMethodName : getMethodNames) {
      assertTrue(
          "Method "
              + getMethodName
              + " will not be tracked when upgrading the 'BigQueryIO.Write' transform. Please update"
              + "'BigQueryIOTranslation.BigQueryIOWriteTranslator' to track the new method "
              + "and update this test.",
          WRITE_TRANSFORM_SCHEMA_MAPPING.keySet().contains(getMethodName));
    }

    // Confirming that all fields mentioned in `WRITE_TRANSFORM_SCHEMA_MAPPING` are
    // actually available in the schema.
    WRITE_TRANSFORM_SCHEMA_MAPPING.values().stream()
        .forEach(
            fieldName -> {
              assertTrue(
                  "Field name "
                      + fieldName
                      + " was not found in the transform schema defined in "
                      + "BigQueryIOTranslation.BigQueryIOWriteTranslator.",
                  BigQueryIOTranslation.BigQueryIOWriteTranslator.schema
                      .getFieldNames()
                      .contains(fieldName));
            });
  }

  @Test
  public void testReCreateReadTransformFromRowWithDirectReadPicosTimestampPrecision() {
    BigQueryIO.TypedRead<TableRow> readTransform =
        BigQueryIO.readTableRows()
            .from("dummyproject:dummydataset.dummytable")
            .withMethod(TypedRead.Method.DIRECT_READ)
            .withDirectReadPicosTimestampPrecision(TimestampPrecision.PICOS);

    BigQueryIOTranslation.BigQueryIOReadTranslator translator =
        new BigQueryIOTranslation.BigQueryIOReadTranslator();
    Row row = translator.toConfigRow(readTransform);

    BigQueryIO.TypedRead<TableRow> readTransformFromRow =
        (BigQueryIO.TypedRead<TableRow>)
            translator.fromConfigRow(row, PipelineOptionsFactory.create());

    assertEquals(
        TimestampPrecision.PICOS, readTransformFromRow.getDirectReadPicosTimestampPrecision());
  }

  @Test
  public void testReCreateReadTransformWithSchemaAndSelectedFields() {
    BigQueryIO.TypedRead<TableRow> readTransform =
        BigQueryIO.readTableRowsWithSchema()
            .from("dummyproject:dummydataset.dummytable")
            .withMethod(TypedRead.Method.DIRECT_READ)
            .withFormat(DataFormat.ARROW)
            .withSelectedFields(Arrays.asList("col1", "col2"))
            .withRowRestriction("col1 > 5")
            .withKmsKey("dummykmskey")
            .withoutValidation()
            .useAvroLogicalTypes()
            .withDirectReadPicosTimestampPrecision(TimestampPrecision.PICOS);

    BigQueryIOTranslation.BigQueryIOReadTranslator translator =
        new BigQueryIOTranslation.BigQueryIOReadTranslator();
    Row row = translator.toConfigRow(readTransform);
    assertNotNull(row.getBytes("from_beam_row_fn"));
    assertNotNull(row.getBytes("to_beam_row_fn"));
    assertEquals(
        Arrays.asList("col1", "col2"), ImmutableList.copyOf(row.getArray("selected_fields")));

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.TypedRead<TableRow> restored =
        (BigQueryIO.TypedRead<TableRow>) translator.fromConfigRow(row, options);

    assertNotNull(restored.getFromBeamRowFn());
    assertNotNull(restored.getToBeamRowFn());
    assertEquals(TypeDescriptor.of(TableRow.class), restored.getTypeDescriptor());
    assertNotNull(restored.getCoder());
    assertEquals(DataFormat.ARROW, restored.getFormat());
    assertEquals(Arrays.asList("col1", "col2"), restored.getSelectedFields().get());
    for (String field : restored.getSelectedFields().get()) {
      assertNotNull(field);
    }
    assertEquals("col1 > 5", restored.getRowRestriction().get());
    assertEquals("dummykmskey", restored.getKmsKey());
    assertFalse(restored.getValidate());
    assertTrue(restored.getUseAvroLogicalTypes());
    assertEquals(TimestampPrecision.PICOS, restored.getDirectReadPicosTimestampPrecision());
  }

  @Test
  public void testReCreateReadTransformFromRowQueryAllQueryFields() {
    BigQueryIO.TypedRead<?> readTransform =
        BigQueryIO.read(new DummyParseFn())
            .fromQuery("SELECT * FROM dummy")
            .usingStandardSql()
            .withoutResultFlattening()
            .withQueryPriority(QueryPriority.INTERACTIVE)
            .withQueryLocation("US")
            .withQueryTempProjectAndDataset("temp_project", "temp_dataset")
            .withKmsKey("dummykmskey");

    BigQueryIOTranslation.BigQueryIOReadTranslator translator =
        new BigQueryIOTranslation.BigQueryIOReadTranslator();
    Row row = translator.toConfigRow(readTransform);

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.TypedRead<?> restored = translator.fromConfigRow(row, options);

    assertEquals("SELECT * FROM dummy", restored.getQuery().get());
    assertFalse(restored.getUseLegacySql());
    assertFalse(restored.getFlattenResults());
    assertEquals(QueryPriority.INTERACTIVE, restored.getQueryPriority());
    assertEquals("US", restored.getQueryLocation());
    assertEquals("temp_project", restored.getQueryTempProject());
    assertEquals("temp_dataset", restored.getQueryTempDataset());
    assertEquals("dummykmskey", restored.getKmsKey());
  }

  @Test
  public void testReadOldReadConfigWithLegacyFromBeamRowFnSchemaAndMissingTimestampPrecision() {
    BigQueryIOTranslation.BigQueryIOReadTranslator translator =
        new BigQueryIOTranslation.BigQueryIOReadTranslator();
    Row row =
        translator.toConfigRow(
            BigQueryIO.readTableRows().from("dummyproject:dummydataset.dummytable"));

    Schema.Builder oldSchemaBuilder = Schema.builder();
    Map<String, Object> values = new HashMap<>();
    for (Schema.Field field : row.getSchema().getFields()) {
      if (field.getName().equals("direct_read_picos_timestamp_precision")) {
        continue;
      }
      if (field.getName().equals("from_beam_row_fn")) {
        oldSchemaBuilder.addNullableStringField("from_beam_row_fn");
        values.put("from_beam_row_fn", null);
      } else {
        oldSchemaBuilder.addField(field);
        values.put(field.getName(), row.getValue(field.getName()));
      }
    }
    Row oldRow = Row.withSchema(oldSchemaBuilder.build()).withFieldValues(values).build();
    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.TypedRead<?> restored = translator.fromConfigRow(oldRow, options);
    assertNull(restored.getFromBeamRowFn());
    assertNull(restored.getDirectReadPicosTimestampPrecision());
  }

  @Test
  public void testReCreateWriteTransformFromRowAllFixedAndExtendedFields() {
    TimePartitioning timePartitioning = new TimePartitioning().setType("DAY").setField("ts");
    Clustering clustering = new Clustering().setFields(Arrays.asList("a", "b"));
    TableSchema tableSchema =
        new TableSchema()
            .setFields(ImmutableList.of(new TableFieldSchema().setName("col1").setType("STRING")));
    Map<String, String> bigLakeConfig =
        ImmutableMap.of("connectionId", "my-conn", "storageUri", "gs://my-bucket/path");

    BigQueryIO.Write<TableRow> writeTransform =
        BigQueryIO.writeTableRows()
            .to("dummyproject:dummydataset.dummytable")
            .withSchema(tableSchema)
            .withTimePartitioning(timePartitioning)
            .withClustering(clustering)
            .withCreateDisposition(CreateDisposition.CREATE_IF_NEEDED)
            .withWriteDisposition(WriteDisposition.WRITE_APPEND)
            .withSchemaUpdateOptions(ImmutableSet.of(SchemaUpdateOption.ALLOW_FIELD_ADDITION))
            .withTableDescription("my table description")
            .withBigLakeConfiguration(bigLakeConfig)
            .withoutValidation()
            .withMaxFilesPerBundle(10)
            .withMaxFileSize(1024L)
            .withNumFileShards(4)
            .withNumStorageWriteApiStreams(8)
            .withPropagateSuccessfulStorageApiWrites(Predicates.alwaysTrue())
            .withMaxFilesPerPartition(50)
            .withMaxBytesPerPartition(2048L)
            .withTriggeringFrequency(org.joda.time.Duration.standardSeconds(30))
            .withMethod(Write.Method.FILE_LOADS)
            .withLoadJobProjectId("my-load-project")
            .withLoadJobReservation("projects/p/locations/us/reservations/r")
            .withFailedInsertRetryPolicy(InsertRetryPolicy.retryTransientErrors())
            .withCustomGcsTempLocation(StaticValueProvider.of("gs://my-bucket/temp"))
            .withExtendedErrorInfo()
            .skipInvalidRows()
            .ignoreUnknownValues()
            .ignoreInsertIds()
            .withMaxRetryJobs(5)
            .withKmsKey("dummykmskey")
            .withPrimaryKey(Arrays.asList("pk1", "pk2"))
            .withDefaultMissingValueInterpretation(MissingValueInterpretation.NULL_VALUE)
            .optimizedWrites()
            .useBeamSchema()
            .withAutoSharding()
            .withSuccessfulInsertsPropagation(false)
            .withAutoSchemaUpdateConsistent(true, org.joda.time.Duration.standardSeconds(15))
            .withDirectWriteProtos(false)
            .useAvroLogicalTypes()
            .withAvroSchemaFactory(new DummyAvroSchemaFactory())
            .withDeterministicRecordIdFn(new DummyDeterministicRecordIdFn())
            .withFormatRecordOnFailureFunction(new DummyFormatFn())
            .withWriteTempDataset("my_temp_dataset")
            .withRowMutationInformationFn(new DummyRowMutationInfoFn());

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);

    assertEquals(
        BigQueryHelpers.toJsonString(timePartitioning), row.getString("json_time_partitioning"));
    assertEquals("my_temp_dataset", row.getString("write_temp_dataset"));
    assertEquals("my-load-project", row.getString("load_job_project_id"));
    assertNotNull(row.getBytes("avro_schema_factory"));

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored = translator.fromConfigRow(row, options);

    assertEquals(BigQueryHelpers.toJsonString(tableSchema), restored.getJsonSchema().get());
    assertEquals(
        BigQueryHelpers.toJsonString(timePartitioning), restored.getJsonTimePartitioning().get());
    assertEquals(BigQueryHelpers.toJsonString(clustering), restored.getJsonClustering().get());
    assertEquals(CreateDisposition.CREATE_IF_NEEDED, restored.getCreateDisposition());
    assertEquals(WriteDisposition.WRITE_APPEND, restored.getWriteDisposition());
    assertEquals(
        ImmutableSet.of(SchemaUpdateOption.ALLOW_FIELD_ADDITION),
        restored.getSchemaUpdateOptions());
    assertEquals("my table description", restored.getTableDescription());
    assertEquals(bigLakeConfig, restored.getBigLakeConfiguration());
    assertFalse(restored.getValidate());
    assertEquals(Integer.valueOf(10), restored.getMaxFilesPerBundle());
    assertEquals(Long.valueOf(1024L), restored.getMaxFileSize());
    assertEquals(4, restored.getNumFileShards());
    assertEquals(8, restored.getNumStorageWriteApiStreams());
    assertTrue(restored.getPropagateSuccessfulStorageApiWrites());
    assertNotNull(restored.getPropagateSuccessfulStorageApiWritesPredicate());
    assertEquals(50, restored.getMaxFilesPerPartition());
    assertEquals(2048L, restored.getMaxBytesPerPartition());
    assertEquals(org.joda.time.Duration.standardSeconds(30), restored.getTriggeringFrequency());
    assertEquals(Write.Method.FILE_LOADS, restored.getMethod());
    assertEquals("my-load-project", restored.getLoadJobProjectId().get());
    assertEquals("projects/p/locations/us/reservations/r", restored.getLoadJobReservation().get());
    assertNotNull(restored.getFailedInsertRetryPolicy());
    assertEquals("gs://my-bucket/temp", restored.getCustomGcsTempLocation().get());
    assertTrue(restored.getExtendedErrorInfo());
    assertTrue(restored.getSkipInvalidRows());
    assertTrue(restored.getIgnoreUnknownValues());
    assertTrue(restored.getIgnoreInsertIds());
    assertEquals(Integer.valueOf(5), restored.getMaxRetryJobs());
    assertEquals("dummykmskey", restored.getKmsKey());
    assertEquals(Arrays.asList("pk1", "pk2"), restored.getPrimaryKey());
    for (String pkCol : restored.getPrimaryKey()) {
      assertNotNull(pkCol);
    }
    assertEquals(
        MissingValueInterpretation.NULL_VALUE, restored.getDefaultMissingValueInterpretation());
    assertTrue(restored.getOptimizeWrites());
    assertTrue(restored.getUseBeamSchema());
    assertTrue(restored.getAutoSharding());
    assertFalse(restored.getPropagateSuccessful());
    assertTrue(restored.getAutoSchemaUpdate());
    assertEquals(
        org.joda.time.Duration.standardSeconds(15), restored.getAutoSchemaUpdateStrictTimeout());
    assertFalse(restored.getDirectWriteProtos());
    assertTrue(restored.getUseAvroLogicalTypes());
    assertTrue(restored.getAvroSchemaFactory() instanceof DummyAvroSchemaFactory);
    assertTrue(restored.getDeterministicRecordIdFn() instanceof DummyDeterministicRecordIdFn);
    assertNotNull(restored.getFormatFunction());
    assertNotNull(restored.getFormatRecordOnFailureFunction());
    assertEquals("my_temp_dataset", restored.getWriteTempDataset());
    assertTrue(restored.getRowMutationInformationFn() instanceof DummyRowMutationInfoFn);
  }

  @Test
  public void testReCreateWriteTransformWithJsonTimePartitioning() {
    String jsonPartitioning = "{\"type\":\"HOUR\",\"field\":\"event_time\"}";
    BigQueryIO.Write<?> writeTransform =
        BigQueryIO.write()
            .to("dummyproject:dummydataset.dummytable")
            .withJsonTimePartitioning(StaticValueProvider.of(jsonPartitioning));

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);
    assertEquals(jsonPartitioning, row.getString("json_time_partitioning"));

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored = translator.fromConfigRow(row, options);
    assertEquals(jsonPartitioning, restored.getJsonTimePartitioning().get());
  }

  @Test
  public void testReCreateWriteProtosTransformFromRow() {
    BigQueryIO.Write<Proto3SchemaMessages.Primitive> writeTransform =
        BigQueryIO.writeProtos(Proto3SchemaMessages.Primitive.class)
            .to("dummyproject:dummydataset.dummytable")
            .withDirectWriteProtos(false);

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(writeTransform);
    assertNotNull(row.getBytes("write_protos_class"));

    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored = translator.fromConfigRow(row, options);
    assertEquals(Proto3SchemaMessages.Primitive.class, restored.getWriteProtosClass());
    assertFalse(restored.getDirectWriteProtos());
  }

  @Test
  public void testReCreateWriteTransformWithAvroAndTableDestinations() {
    BigQueryIO.Write<?> avroWrite =
        BigQueryIO.writeGenericRecords()
            .to(new DummyTableFn<>())
            .withAvroSchemaFactory(new DummyAvroSchemaFactory());

    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");

    Row avroRow = translator.toConfigRow(avroWrite);
    BigQueryIO.Write<?> restoredAvro = translator.fromConfigRow(avroRow, options);
    assertNotNull(restoredAvro.getAvroRowWriterFactory());
    assertTrue(restoredAvro.getAvroSchemaFactory() instanceof DummyAvroSchemaFactory);
    assertTrue(restoredAvro.getTableFunction() instanceof DummyTableFn);

    BigQueryIO.Write<TableRow> dynWrite =
        BigQueryIO.writeTableRows().to(new DummyDynamicDestinations());
    Row dynRow = translator.toConfigRow(dynWrite);
    BigQueryIO.Write<?> restoredDyn = translator.fromConfigRow(dynRow, options);
    assertTrue(restoredDyn.getDynamicDestinations() instanceof DummyDynamicDestinations);
  }

  @Test
  public void testReadOldWriteConfigWithoutNewerOptionalFields() {
    BigQueryIOTranslation.BigQueryIOWriteTranslator translator =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator();
    Row row = translator.toConfigRow(BigQueryIO.write().to("dummyproject:dummydataset.dummytable"));
    List<String> omittedFields =
        Arrays.asList(
            "biglake_configuration",
            "auto_schema_update_strict_timeout_ms",
            "load_job_reservation");
    Schema.Builder schema = Schema.builder();
    Map<String, Object> values = new HashMap<>();
    for (Schema.Field field : row.getSchema().getFields()) {
      if (!omittedFields.contains(field.getName())) {
        schema.addField(field);
        values.put(field.getName(), row.getValue(field.getName()));
      }
    }
    Row oldRow = Row.withSchema(schema.build()).withFieldValues(values).build();
    PipelineOptions options = PipelineOptionsFactory.create();
    options.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored = translator.fromConfigRow(oldRow, options);
    assertNull(restored.getBigLakeConfiguration());
    assertNull(restored.getAutoSchemaUpdateStrictTimeout());
    assertNull(restored.getLoadJobReservation());
  }

  @Test
  public void testWriteTransformPipelineProtoTranslationAttachesConfigRow() throws IOException {
    BigQueryOptions options = PipelineOptionsFactory.as(BigQueryOptions.class);
    options.setTempLocation("gs://dummy-bucket/temp");
    Pipeline p = Pipeline.create(options);

    TableSchema tableSchema =
        new TableSchema()
            .setFields(ImmutableList.of(new TableFieldSchema().setName("k").setType("STRING")));
    TimePartitioning timePartitioning = new TimePartitioning().setType("DAY").setField("ts");
    p.apply(
            Create.of(Collections.singletonList(new TableRow().set("k", "v")))
                .withCoder(TableRowJsonCoder.of()))
        .apply(
            BigQueryIO.writeTableRows()
                .to("dummyproject:dummydataset.dummytable")
                .withoutValidation()
                .withSchema(tableSchema)
                .withMethod(Write.Method.FILE_LOADS)
                .withTimePartitioning(timePartitioning)
                .withWriteTempDataset("my_temp_dataset")
                .withLoadJobProjectId("my-load-project")
                .withAvroSchemaFactory(new DummyAvroSchemaFactory()));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> writeTransforms =
        pipelineProto.getComponents().getTransformsMap().values().stream()
            .filter(
                tr ->
                    tr.getSpec()
                        .getUrn()
                        .equals(
                            BigQueryIOTranslation.BigQueryIOWriteTranslator
                                .BIGQUERY_WRITE_TRANSFORM_URN))
            .collect(Collectors.toList());
    assertEquals(1, writeTransforms.size());

    Map<String, ByteString> annotations = writeTransforms.get(0).getAnnotationsMap();
    String configRowKey = BeamUrns.getConstant(ExternalTransforms.Annotations.Enum.CONFIG_ROW_KEY);
    String configRowSchemaKey =
        BeamUrns.getConstant(ExternalTransforms.Annotations.Enum.CONFIG_ROW_SCHEMA_KEY);
    assertTrue(
        "Expected config_row annotation to be present", annotations.containsKey(configRowKey));
    assertTrue(
        "Expected config_row_schema annotation to be present",
        annotations.containsKey(configRowSchemaKey));

    Schema decodedSchema =
        SchemaTranslation.schemaFromProto(
            SchemaApi.Schema.parseFrom(annotations.get(configRowSchemaKey)));
    Row decodedRow = RowCoder.of(decodedSchema).decode(annotations.get(configRowKey).newInput());
    assertEquals(
        BigQueryHelpers.toJsonString(timePartitioning),
        decodedRow.getString("json_time_partitioning"));
    assertEquals("my_temp_dataset", decodedRow.getString("write_temp_dataset"));
    assertEquals("my-load-project", decodedRow.getString("load_job_project_id"));
    assertNotNull(decodedRow.getBytes("avro_schema_factory"));

    PipelineOptions restoreOptions = PipelineOptionsFactory.create();
    restoreOptions.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator()
            .fromConfigRow(decodedRow, restoreOptions);
    assertEquals(
        BigQueryHelpers.toJsonString(timePartitioning), restored.getJsonTimePartitioning().get());
    assertEquals("my_temp_dataset", restored.getWriteTempDataset());
    assertEquals("my-load-project", restored.getLoadJobProjectId().get());
    assertTrue(restored.getAvroSchemaFactory() instanceof DummyAvroSchemaFactory);
  }

  @Test
  public void testWriteStorageApiTransformPipelineProtoTranslationAttachesConfigRow()
      throws IOException {
    Pipeline p = Pipeline.create();
    TableSchema tableSchema =
        new TableSchema()
            .setFields(
                ImmutableList.of(
                    new TableFieldSchema().setName("pk1").setType("STRING"),
                    new TableFieldSchema().setName("pk2").setType("STRING")));
    TimePartitioning timePartitioning = new TimePartitioning().setType("DAY").setField("ts");
    p.apply(
            Create.of(Collections.singletonList(new TableRow().set("pk1", "a").set("pk2", "b")))
                .withCoder(TableRowJsonCoder.of()))
        .apply(
            BigQueryIO.writeTableRows()
                .to("dummyproject:dummydataset.dummytable")
                .withoutValidation()
                .withSchema(tableSchema)
                .withMethod(Write.Method.STORAGE_WRITE_API)
                .withTimePartitioning(timePartitioning)
                .withPrimaryKey(Arrays.asList("pk1", "pk2")));

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> writeTransforms =
        pipelineProto.getComponents().getTransformsMap().values().stream()
            .filter(
                tr ->
                    tr.getSpec()
                        .getUrn()
                        .equals(
                            BigQueryIOTranslation.BigQueryIOWriteTranslator
                                .BIGQUERY_WRITE_TRANSFORM_URN))
            .collect(Collectors.toList());
    assertEquals(1, writeTransforms.size());

    Map<String, ByteString> annotations = writeTransforms.get(0).getAnnotationsMap();
    String configRowKey = BeamUrns.getConstant(ExternalTransforms.Annotations.Enum.CONFIG_ROW_KEY);
    String configRowSchemaKey =
        BeamUrns.getConstant(ExternalTransforms.Annotations.Enum.CONFIG_ROW_SCHEMA_KEY);
    assertTrue(
        "Expected config_row annotation to be present", annotations.containsKey(configRowKey));
    assertTrue(
        "Expected config_row_schema annotation to be present",
        annotations.containsKey(configRowSchemaKey));

    Schema decodedSchema =
        SchemaTranslation.schemaFromProto(
            SchemaApi.Schema.parseFrom(annotations.get(configRowSchemaKey)));
    Row decodedRow = RowCoder.of(decodedSchema).decode(annotations.get(configRowKey).newInput());
    assertEquals(
        BigQueryHelpers.toJsonString(timePartitioning),
        decodedRow.getString("json_time_partitioning"));
    assertEquals(
        Arrays.asList("pk1", "pk2"), ImmutableList.copyOf(decodedRow.getArray("primary_key")));

    PipelineOptions restoreOptions = PipelineOptionsFactory.create();
    restoreOptions.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.Write<?> restored =
        new BigQueryIOTranslation.BigQueryIOWriteTranslator()
            .fromConfigRow(decodedRow, restoreOptions);
    assertEquals(
        BigQueryHelpers.toJsonString(timePartitioning), restored.getJsonTimePartitioning().get());
    assertEquals(Arrays.asList("pk1", "pk2"), restored.getPrimaryKey());
  }

  @Test
  public void testReadTransformPipelineProtoTranslationAttachesConfigRow()
      throws IOException, InterruptedException {
    FakeDatasetService.setUp();
    FakeDatasetService fakeDatasetService = new FakeDatasetService();
    fakeDatasetService.createDataset("dummyproject", "dummydataset", "", "", null);
    Table table =
        new Table()
            .setTableReference(
                new TableReference()
                    .setProjectId("dummyproject")
                    .setDatasetId("dummydataset")
                    .setTableId("dummytable"))
            .setSchema(
                new TableSchema()
                    .setFields(
                        ImmutableList.of(
                            new TableFieldSchema().setName("name").setType("STRING"),
                            new TableFieldSchema().setName("number").setType("INTEGER"))));
    fakeDatasetService.createTable(table);
    FakeBigQueryServices fakeBqServices =
        new FakeBigQueryServices()
            .withJobService(new FakeJobService())
            .withDatasetService(fakeDatasetService);

    Pipeline p = Pipeline.create();
    p.apply(
        BigQueryIO.readTableRowsWithSchema()
            .from("dummyproject:dummydataset.dummytable")
            .withMethod(TypedRead.Method.DIRECT_READ)
            .withSelectedFields(Arrays.asList("name", "number"))
            .withRowRestriction("number > 0")
            .withDirectReadPicosTimestampPrecision(TimestampPrecision.PICOS)
            .withTestServices(fakeBqServices)
            .withoutValidation());

    RunnerApi.Pipeline pipelineProto = PipelineTranslation.toProto(p);
    List<RunnerApi.PTransform> readTransforms =
        pipelineProto.getComponents().getTransformsMap().values().stream()
            .filter(
                tr ->
                    tr.getSpec()
                        .getUrn()
                        .equals(
                            BigQueryIOTranslation.BigQueryIOReadTranslator
                                .BIGQUERY_READ_TRANSFORM_URN))
            .collect(Collectors.toList());
    assertEquals(1, readTransforms.size());

    Map<String, ByteString> annotations = readTransforms.get(0).getAnnotationsMap();
    String configRowKey = BeamUrns.getConstant(ExternalTransforms.Annotations.Enum.CONFIG_ROW_KEY);
    String configRowSchemaKey =
        BeamUrns.getConstant(ExternalTransforms.Annotations.Enum.CONFIG_ROW_SCHEMA_KEY);
    assertTrue(
        "Expected config_row annotation to be present", annotations.containsKey(configRowKey));
    assertTrue(
        "Expected config_row_schema annotation to be present",
        annotations.containsKey(configRowSchemaKey));

    Schema decodedSchema =
        SchemaTranslation.schemaFromProto(
            SchemaApi.Schema.parseFrom(annotations.get(configRowSchemaKey)));
    Row decodedRow = RowCoder.of(decodedSchema).decode(annotations.get(configRowKey).newInput());
    assertNotNull(decodedRow.getBytes("from_beam_row_fn"));
    assertEquals(
        Arrays.asList("name", "number"),
        ImmutableList.copyOf(decodedRow.getArray("selected_fields")));
    assertEquals("number > 0", decodedRow.getString("row_restriction"));

    PipelineOptions restoreOptions = PipelineOptionsFactory.create();
    restoreOptions.as(StreamingOptions.class).setUpdateCompatibilityVersion("2.78.0");
    BigQueryIO.TypedRead<?> restored =
        new BigQueryIOTranslation.BigQueryIOReadTranslator()
            .fromConfigRow(decodedRow, restoreOptions);
    assertNotNull(restored.getFromBeamRowFn());
    assertNotNull(restored.getToBeamRowFn());
    assertEquals(Arrays.asList("name", "number"), restored.getSelectedFields().get());
    assertEquals("number > 0", restored.getRowRestriction().get());
    assertEquals(TimestampPrecision.PICOS, restored.getDirectReadPicosTimestampPrecision());
  }
}
