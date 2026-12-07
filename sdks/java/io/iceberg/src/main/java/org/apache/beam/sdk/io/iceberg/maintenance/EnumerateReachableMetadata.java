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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TableCache;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PInput;
import org.apache.beam.sdk.values.POutput;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Walks the metadata of snapshots in parallel: reads each snapshot's manifest list and emits the
 * metadata files it reaches, plus one {@link ManifestDescriptor} per distinct manifest for {@link
 * ReadManifests}.
 *
 * <p>The input is produced by an operation's planning step, which loads current table metadata,
 * selects the snapshots to walk, and describes each with {@link SnapshotDescriptor#describe}. For
 * each snapshot, this transform emits:
 *
 * <ul>
 *   <li>a {@link FileInfo} for the snapshot's manifest list, if it has one;
 *   <li>a {@link FileInfo} for each of the snapshot's statistics files;
 *   <li>the snapshot's manifests, which are deduplicated across all snapshots before being emitted
 *       once each, as a {@link ManifestDescriptor} and as a {@link FileInfo}.
 * </ul>
 *
 * <p>Every output takes its reachable flag from the snapshot, except that a manifest referenced by
 * both reachable and candidate snapshots is emitted once, as reachable: its files are reachable, so
 * it is read only as part of the reachable state. Manifests of candidate snapshots carry the
 * snapshot's carried partition spec, so they can be read after the spec is removed from metadata.
 *
 * <p>Snapshots are redistributed before their manifest lists are read, so the snapshots of one
 * table are read on several workers. Consecutive snapshots share most of their manifests;
 * deduplication uses {@link Combine#perKey}, so runners collapse most duplicates before the
 * shuffle.
 *
 * <p>Tables with format version 4 or later are rejected ({@link
 * MaintenanceChecks#checkFormatVersionSupported}, run on the worker's cached table, so planners
 * must also run it on current metadata). A manifest list that cannot be read fails the pipeline, so
 * the reachable state is never silently incomplete. So does a candidate snapshot that does not
 * carry the spec of one of its manifests.
 *
 * <p>Metrics: {@code manifestListsRead} counts manifest lists read (legacy format v1 snapshots
 * without one are not counted), {@code manifestReferences} counts manifests listed by all
 * snapshots, and {@code distinctManifests} counts manifests after deduplication. All are attempted
 * values.
 */
class EnumerateReachableMetadata
    extends PTransform<PCollection<SnapshotDescriptor>, EnumerateReachableMetadata.Result> {

  static final String MANIFEST_LISTS_READ = "manifestListsRead";
  static final String MANIFEST_REFERENCES = "manifestReferences";
  static final String DISTINCT_MANIFESTS = "distinctManifests";

  private static final TupleTag<FileInfo> FILES = new TupleTag<FileInfo>() {};
  private static final TupleTag<KV<KV<String, String>, ManifestDescriptor>> MANIFESTS =
      new TupleTag<KV<KV<String, String>, ManifestDescriptor>>() {};

  private final IcebergCatalogConfig catalogConfig;

  private EnumerateReachableMetadata(IcebergCatalogConfig catalogConfig) {
    this.catalogConfig = catalogConfig;
  }

  /** Creates a transform that loads tables from {@code catalogConfig}. */
  static EnumerateReachableMetadata of(IcebergCatalogConfig catalogConfig) {
    return new EnumerateReachableMetadata(catalogConfig);
  }

  @Override
  public Result expand(PCollection<SnapshotDescriptor> snapshots) {
    Coder<FileInfo> fileInfoCoder;
    Coder<ManifestDescriptor> manifestCoder;
    try {
      fileInfoCoder = snapshots.getPipeline().getSchemaRegistry().getSchemaCoder(FileInfo.class);
      manifestCoder =
          snapshots.getPipeline().getSchemaRegistry().getSchemaCoder(ManifestDescriptor.class);
    } catch (NoSuchSchemaException e) {
      throw new IllegalStateException("Maintenance types must have schemas", e);
    }

    PCollectionTuple read =
        snapshots
            .apply("Redistribute", Redistribute.arbitrarily())
            .apply(
                "ReadManifestLists",
                ParDo.of(new ReadManifestListFn(catalogConfig))
                    .withOutputTags(FILES, TupleTagList.of(MANIFESTS)));
    PCollection<FileInfo> snapshotFiles = read.get(FILES).setCoder(fileInfoCoder);

    PCollection<ManifestDescriptor> manifests =
        read.get(MANIFESTS)
            .setCoder(
                KvCoder.of(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()), manifestCoder))
            .apply("DistinctManifests", Combine.perKey(new DistinctManifests()))
            .apply("DropKeys", Values.create())
            .setCoder(manifestCoder);

    PCollection<FileInfo> manifestFiles =
        manifests.apply("ManifestFiles", ParDo.of(new ManifestFileFn())).setCoder(fileInfoCoder);

    PCollection<FileInfo> files =
        PCollectionList.of(snapshotFiles)
            .and(manifestFiles)
            .apply("FlattenFiles", Flatten.pCollections())
            .setCoder(fileInfoCoder);
    return new Result(snapshots.getPipeline(), files, manifests);
  }

  /** The outputs of {@link EnumerateReachableMetadata}. */
  static final class Result implements POutput {
    private static final TupleTag<FileInfo> FILES_TAG = new TupleTag<FileInfo>() {};
    private static final TupleTag<ManifestDescriptor> MANIFESTS_TAG =
        new TupleTag<ManifestDescriptor>() {};

    private final Pipeline pipeline;
    private final PCollection<FileInfo> files;
    private final PCollection<ManifestDescriptor> manifests;

    private Result(
        Pipeline pipeline, PCollection<FileInfo> files, PCollection<ManifestDescriptor> manifests) {
      this.pipeline = pipeline;
      this.files = files;
      this.manifests = manifests;
    }

    /** The manifest lists, statistics files and distinct manifests that were reached. */
    PCollection<FileInfo> files() {
      return files;
    }

    /** One descriptor per distinct manifest, to read with {@link ReadManifests}. */
    PCollection<ManifestDescriptor> manifests() {
      return manifests;
    }

    @Override
    public Pipeline getPipeline() {
      return pipeline;
    }

    @Override
    public Map<TupleTag<?>, PValue> expand() {
      return ImmutableMap.of(FILES_TAG, files, MANIFESTS_TAG, manifests);
    }

    @Override
    public void finishSpecifyingOutput(
        String transformName, PInput input, PTransform<?, ?> transform) {}
  }

  /** Reads one snapshot's manifest list. */
  private static class ReadManifestListFn extends DoFn<SnapshotDescriptor, FileInfo> {
    private final IcebergCatalogConfig catalogConfig;
    private final Counter manifestListsRead =
        Metrics.counter(EnumerateReachableMetadata.class, MANIFEST_LISTS_READ);
    private final Counter manifestReferences =
        Metrics.counter(EnumerateReachableMetadata.class, MANIFEST_REFERENCES);

    ReadManifestListFn(IcebergCatalogConfig catalogConfig) {
      this.catalogConfig = catalogConfig;
    }

    @ProcessElement
    public void processElement(@Element SnapshotDescriptor descriptor, MultiOutputReceiver output) {
      String tableIdentifier = descriptor.getTableIdentifier();
      boolean reachable = descriptor.getReachable();
      Table table = TableCache.get(catalogConfig, tableIdentifier);
      MaintenanceChecks.checkFormatVersionSupported(table, "read manifest lists");

      Snapshot snapshot = descriptor.snapshot();
      String manifestList = snapshot.manifestListLocation();
      if (manifestList != null) {
        output
            .get(FILES)
            .output(
                FileInfo.of(manifestList, FileCategory.MANIFEST_LIST, reachable, tableIdentifier));
        manifestListsRead.inc();
      }
      for (String statisticsPath : descriptor.getStatisticsPaths()) {
        output
            .get(FILES)
            .output(
                FileInfo.of(statisticsPath, FileCategory.STATISTICS, reachable, tableIdentifier));
      }

      // Reads the manifest list (or, for legacy v1 snapshots, uses the embedded manifest
      // locations). Failures propagate, so reachable state is never silently incomplete.
      for (ManifestFile manifest : snapshot.allManifests(table.io())) {
        ManifestDescriptor manifestDescriptor =
            ManifestDescriptor.from(tableIdentifier, manifest, reachable);
        if (!reachable) {
          // Candidates are read with the spec they were written with, never with current metadata,
          // whose spec ID may have been reused. The JSON is passed through without re-encoding.
          int specId = manifest.partitionSpecId();
          String specJson =
              checkStateNotNull(
                  descriptor.getCarriedSpecJson().get(specId),
                  "Candidate snapshot %s of table %s does not carry partition spec %s of manifest %s",
                  descriptor.getSnapshotId(),
                  tableIdentifier,
                  specId,
                  manifest.path());
          String schemaJson = checkStateNotNull(descriptor.getCarriedSchemaJson().get(specId));
          manifestDescriptor =
              manifestDescriptor.withPartitionSpecJson(specId, specJson, schemaJson);
        }
        output
            .get(MANIFESTS)
            .output(KV.of(KV.of(tableIdentifier, manifest.path()), manifestDescriptor));
        manifestReferences.inc();
      }
    }
  }

  /** Emits a {@link FileInfo} for each distinct manifest. */
  private static class ManifestFileFn extends DoFn<ManifestDescriptor, FileInfo> {
    private final Counter distinctManifests =
        Metrics.counter(EnumerateReachableMetadata.class, DISTINCT_MANIFESTS);

    @ProcessElement
    public void processElement(
        @Element ManifestDescriptor manifest, OutputReceiver<FileInfo> output) {
      output.output(
          FileInfo.of(
              manifest.getPath(),
              FileCategory.MANIFEST,
              manifest.getReachable(),
              manifest.getTableIdentifier()));
      distinctManifests.inc();
    }
  }

  /**
   * Chooses one descriptor among the references to the same manifest: a reachable one if any
   * reference is reachable, and otherwise a candidate one.
   *
   * <p>The accumulator holds a single descriptor, so its size is constant and runners can combine
   * references before the shuffle. Among references with the same reachable flag, which one is kept
   * is arbitrary; they describe the same manifest file, so this does not affect what is read.
   */
  static class DistinctManifests
      extends CombineFn<ManifestDescriptor, DistinctManifests.Accumulator, ManifestDescriptor> {

    @Override
    public Accumulator createAccumulator() {
      return new Accumulator();
    }

    @Override
    public Accumulator addInput(Accumulator accumulator, ManifestDescriptor manifest) {
      accumulator.offer(manifest);
      return accumulator;
    }

    @Override
    public Accumulator mergeAccumulators(Iterable<Accumulator> accumulators) {
      Accumulator merged = new Accumulator();
      for (Accumulator accumulator : accumulators) {
        ManifestDescriptor chosen = accumulator.chosen;
        if (chosen != null) {
          merged.offer(chosen);
        }
      }
      return merged;
    }

    @Override
    public ManifestDescriptor extractOutput(Accumulator accumulator) {
      return checkStateNotNull(accumulator.chosen, "No references were combined for a manifest");
    }

    @Override
    public Coder<Accumulator> getAccumulatorCoder(
        CoderRegistry registry, Coder<ManifestDescriptor> inputCoder) {
      return new AccumulatorCoder(inputCoder);
    }

    @Override
    public Coder<ManifestDescriptor> getDefaultOutputCoder(
        CoderRegistry registry, Coder<ManifestDescriptor> inputCoder) {
      return inputCoder;
    }

    /** The mutable accumulator of {@link DistinctManifests}. */
    static final class Accumulator {
      @Nullable ManifestDescriptor chosen;

      /** Keeps {@code manifest} unless a reachable descriptor is already held. */
      void offer(ManifestDescriptor manifest) {
        ManifestDescriptor current = chosen;
        if (current == null || (!current.getReachable() && manifest.getReachable())) {
          chosen = manifest;
        }
      }
    }

    private static class AccumulatorCoder extends CustomCoder<Accumulator> {
      private final Coder<@Nullable ManifestDescriptor> chosenCoder;

      AccumulatorCoder(Coder<ManifestDescriptor> manifestCoder) {
        this.chosenCoder = NullableCoder.of(manifestCoder);
      }

      @Override
      public void encode(Accumulator accumulator, OutputStream outStream) throws IOException {
        chosenCoder.encode(accumulator.chosen, outStream);
      }

      @Override
      public Accumulator decode(InputStream inStream) throws IOException {
        Accumulator accumulator = new Accumulator();
        accumulator.chosen = chosenCoder.decode(inStream);
        return accumulator;
      }
    }
  }
}
