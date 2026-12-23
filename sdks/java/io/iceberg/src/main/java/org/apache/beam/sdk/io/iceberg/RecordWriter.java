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

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.IOException;
import java.util.Map;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.formats.FileWriterBuilder;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressFBWarnings(
    value = "CT_CONSTRUCTOR_THROW",
    justification =
        "Pre-existing finding, not triaged yet."
            + " Making the class final or moving the throwing code"
            + " into a static factory method may fix it.")
class RecordWriter {
  private static final Logger LOG = LoggerFactory.getLogger(RecordWriter.class);
  private final Counter activeIcebergWriters =
      Metrics.counter(RecordWriter.class, "activeIcebergWriters");
  private final Counter dataFilesWritten = Metrics.counter(RecordWriter.class, "dataFilesWritten");
  private final DataWriter<Record> icebergDataWriter;
  private final Table table;
  private final String absoluteFilename;
  private final FileFormat fileFormat;

  RecordWriter(
      Catalog catalog, IcebergDestination destination, String filename, PartitionKey partitionKey)
      throws IOException {
    this(
        catalog.loadTable(destination.getTableIdentifier()),
        destination.getFileFormat(),
        filename,
        partitionKey,
        null);
  }

  RecordWriter(Table table, FileFormat fileFormat, String filename, StructLike partitionKey)
      throws IOException {
    this(table, fileFormat, filename, partitionKey, null);
  }

  RecordWriter(
      Table table,
      FileFormat fileFormat,
      String filename,
      StructLike partitionKey,
      @Nullable Map<String, String> writeProperties)
      throws IOException {
    this.table = table;
    this.fileFormat = fileFormat;

    if (table.spec().isUnpartitioned()) {
      absoluteFilename =
          fileFormat.addExtension(table.locationProvider().newDataLocation(filename));
    } else {
      absoluteFilename =
          fileFormat.addExtension(
              table.locationProvider().newDataLocation(table.spec(), partitionKey, filename));
    }
    // table.io() may return a shared FileIO instance.
    // FileIO lifecycle is managed by RecordWriterManager.close().
    OutputFile tmpFile = table.io().newOutputFile(absoluteFilename);
    EncryptedOutputFile encryptedOutputFile = table.encryption().encrypt(tmpFile);
    EncryptionKeyMetadata keyMetadata = encryptedOutputFile.keyMetadata();

    switch (fileFormat) {
      case AVRO:
      case PARQUET:
        break;
      case ORC:
        throw new UnsupportedOperationException("ORC file format not currently supported.");
      default:
        throw new RuntimeException("Unknown File Format: " + fileFormat);
    }

    FileWriterBuilder<DataWriter<Record>, ?> writerBuilder =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedOutputFile)
            .schema(table.schema())
            .spec(table.spec())
            .metricsConfig(MetricsConfig.forTable(table))
            .partition(partitionKey)
            .keyMetadata(keyMetadata)
            .overwrite();
    if (fileFormat == FileFormat.PARQUET) {
      setParquetProperties(writerBuilder, table.properties());
      if (writeProperties != null && !writeProperties.isEmpty()) {
        setParquetProperties(writerBuilder, writeProperties);
      }
    } else {
      writerBuilder.setAll(table.properties());
    }
    icebergDataWriter = writerBuilder.build();
    activeIcebergWriters.inc();
    LOG.info(
        "Opened {} writer for table '{}', partition {}. Writing to path: {}",
        fileFormat,
        table.name(),
        partitionKey,
        absoluteFilename);
  }

  private static void setParquetProperties(
      FileWriterBuilder<DataWriter<Record>, ?> builder, Map<String, String> properties) {
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      // Skip Variant shredding settings so ParquetFormatModel does not parse the buffer size
      // eagerly or buffer rows before opening the file.
      if (TableProperties.PARQUET_SHRED_VARIANTS.equals(key)
          || TableProperties.PARQUET_VARIANT_BUFFER_SIZE.equals(key)) {
        continue;
      }
      builder.set(key, entry.getValue());
    }
  }

  public void write(Record record) {

    icebergDataWriter.write(record);
  }

  public void close() throws IOException {
    IOException closeError = null;
    try {
      icebergDataWriter.close();
    } catch (IOException e) {
      closeError =
          new IOException(
              String.format(
                  "Failed to close %s writer for table %s, path: %s",
                  fileFormat, table.name(), absoluteFilename),
              e);
    } finally {
      activeIcebergWriters.dec();
    }

    if (closeError != null) {
      throw closeError;
    }

    DataFile dataFile = icebergDataWriter.toDataFile();
    LOG.info(
        "Closed {} writer for table '{}' ({} records, {} bytes), path: {}",
        fileFormat,
        table.name(),
        dataFile.recordCount(),
        dataFile.fileSizeInBytes(),
        absoluteFilename);
    dataFilesWritten.inc();
  }

  public long bytesWritten() {
    return icebergDataWriter.length();
  }

  public DataFile getDataFile() {
    return icebergDataWriter.toDataFile();
  }

  public String path() {
    return absoluteFilename;
  }
}
