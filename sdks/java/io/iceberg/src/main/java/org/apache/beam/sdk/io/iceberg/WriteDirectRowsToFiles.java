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

import com.google.common.base.Preconditions;
import com.google.common.collect.Iterables;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.checkerframework.checker.nullness.qual.Nullable;

class WriteDirectRowsToFiles
    extends PTransform<PCollection<KV<String, Row>>, PCollection<FileWriteResult>> {

  private final DynamicDestinations dynamicDestinations;
  private final IcebergCatalogConfig catalogConfig;
  private final String filePrefix;
  private final long maxBytesPerFile;
  private final @Nullable Map<String, String> writeProperties;
  private final @Nullable PCollectionView<Map<String, SerializableTableSpec>> metadataView;
  private final @Nullable String branch;

  WriteDirectRowsToFiles(
      IcebergCatalogConfig catalogConfig,
      DynamicDestinations dynamicDestinations,
      String filePrefix,
      long maxBytesPerFile,
      @Nullable Map<String, String> writeProperties,
      @Nullable PCollectionView<Map<String, SerializableTableSpec>> metadataView) {
    this(
        catalogConfig,
        dynamicDestinations,
        filePrefix,
        maxBytesPerFile,
        writeProperties,
        metadataView,
        null);
  }

  WriteDirectRowsToFiles(
      IcebergCatalogConfig catalogConfig,
      DynamicDestinations dynamicDestinations,
      String filePrefix,
      long maxBytesPerFile,
      @Nullable Map<String, String> writeProperties,
      @Nullable PCollectionView<Map<String, SerializableTableSpec>> metadataView,
      @Nullable String branch) {
    this.catalogConfig = catalogConfig;
    this.dynamicDestinations = dynamicDestinations;
    this.filePrefix = filePrefix;
    this.maxBytesPerFile = maxBytesPerFile;
    this.writeProperties = writeProperties;
    this.metadataView = metadataView;
    this.branch = branch;
  }

  @Override
  public PCollection<FileWriteResult> expand(PCollection<KV<String, Row>> input) {
    ParDo.SingleOutput<KV<String, Row>, FileWriteResult> parDo =
        ParDo.of(
            new WriteDirectRowsToFilesDoFn(
                catalogConfig,
                dynamicDestinations,
                maxBytesPerFile,
                filePrefix,
                writeProperties,
                metadataView,
                branch));
    if (metadataView != null) {
      parDo = parDo.withSideInputs(metadataView);
    }
    return input.apply(parDo);
  }

  private static class WriteDirectRowsToFilesDoFn extends DoFn<KV<String, Row>, FileWriteResult> {

    private final DynamicDestinations dynamicDestinations;
    private final IcebergCatalogConfig catalogConfig;
    private final String filePrefix;
    private final long maxFileSize;
    private final @Nullable Map<String, String> writeProperties;
    private final @Nullable PCollectionView<Map<String, SerializableTableSpec>> metadataView;
    private final @Nullable String branch;
    private transient @Nullable RecordWriterManager recordWriterManager;

    WriteDirectRowsToFilesDoFn(
        IcebergCatalogConfig catalogConfig,
        DynamicDestinations dynamicDestinations,
        long maxFileSize,
        String filePrefix,
        @Nullable Map<String, String> writeProperties) {
      this(
          catalogConfig, dynamicDestinations, maxFileSize, filePrefix, writeProperties, null, null);
    }

    WriteDirectRowsToFilesDoFn(
        IcebergCatalogConfig catalogConfig,
        DynamicDestinations dynamicDestinations,
        long maxFileSize,
        String filePrefix,
        @Nullable Map<String, String> writeProperties,
        @Nullable PCollectionView<Map<String, SerializableTableSpec>> metadataView,
        @Nullable String branch) {
      this.catalogConfig = catalogConfig;
      this.dynamicDestinations = dynamicDestinations;
      this.filePrefix = filePrefix;
      this.maxFileSize = maxFileSize;
      this.writeProperties = writeProperties;
      this.metadataView = metadataView;
      this.branch = branch;
      this.recordWriterManager = null;
    }

    @StartBundle
    public void startBundle() {
      recordWriterManager =
          new RecordWriterManager(
              catalogConfig,
              filePrefix,
              maxFileSize,
              Integer.MAX_VALUE,
              writeProperties,
              null,
              branch);
    }

    @ProcessElement
    public void processElement(
        ProcessContext context,
        @Element KV<String, Row> element,
        BoundedWindow window,
        PaneInfo paneInfo)
        throws Exception {
      String tableIdentifier = element.getKey();
      IcebergDestination destination = dynamicDestinations.instantiateDestination(tableIdentifier);
      WindowedValue<IcebergDestination> windowedDestination =
          WindowedValues.of(destination, window.maxTimestamp(), window, paneInfo);
      Map<String, SerializableTableSpec> sideInputs =
          metadataView != null ? context.sideInput(metadataView) : null;
      Preconditions.checkNotNull(recordWriterManager)
          .write(windowedDestination, element.getValue(), sideInputs);
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) throws Exception {
      if (recordWriterManager == null) {
        return;
      }
      recordWriterManager.close();

      for (Map.Entry<WindowedValue<IcebergDestination>, List<SerializableDataFile>>
          destinationAndFiles :
              Preconditions.checkNotNull(recordWriterManager)
                  .getSerializableDataFiles()
                  .entrySet()) {
        WindowedValue<IcebergDestination> windowedDestination = destinationAndFiles.getKey();

        for (SerializableDataFile dataFile : destinationAndFiles.getValue()) {
          context.output(
              FileWriteResult.builder()
                  .setSerializableDataFile(dataFile)
                  .setTableIdentifier(windowedDestination.getValue().getTableIdentifier())
                  .build(),
              windowedDestination.getTimestamp(),
              Iterables.getFirst(windowedDestination.getWindows(), null));
        }
      }
      recordWriterManager = null;
    }
  }
}
