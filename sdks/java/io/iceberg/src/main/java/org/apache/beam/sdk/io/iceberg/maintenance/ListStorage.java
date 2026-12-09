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
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.annotations.VisibleForTesting;
import java.util.Map;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TableCache;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.util.FileSystemWalker;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Lists the files under table locations that were last modified before a cutoff, in parallel, and
 * emits each as a deletion candidate: a {@link FileInfo} that is not reachable, with category
 * {@link FileCategory#UNKNOWN}.
 *
 * <p>This is the candidate side of an orphan-file cleanup, and matches Iceberg's Spark {@code
 * DeleteOrphanFiles} action. Listing uses Iceberg's {@link FileSystemWalker}, which skips hidden
 * files and directories (names starting with {@code _} or {@code .}) except partition directories
 * of partition fields whose names start with {@code _} or {@code .}.
 *
 * <p>Listing with a Hadoop {@code FileSystem} (the default) has two tiers. Each table's location is
 * first listed to a shallow depth; directories that remain are redistributed and listed on other
 * workers, so the subtrees of a large table are listed in parallel. A subtree deeper than the
 * worker-tier limit fails the pipeline rather than being listed incompletely. Listing with the
 * table's {@code FileIO} prefix operations ({@link ListingDescriptor#getUsePrefixListing()}) lists
 * each location with a single paginated prefix listing, which is never distributed.
 *
 * <p>Locations are emitted as listed, without normalizing schemes or authorities; comparing them
 * with table metadata is up to the consumer. With a Hadoop {@code FileSystem}, a location that
 * cannot be listed fails the pipeline. With prefix listing, a prefix with no files gives an empty
 * listing, as object stores do not distinguish a missing prefix from an empty one.
 *
 * <p>The Hadoop {@code FileSystem} is configured from the catalog's {@link
 * IcebergCatalogConfig#getHadoopConfiguration() configuration properties}, not from the catalog's
 * {@code FileIO}; credentials only available to the {@code FileIO} (such as vended credentials)
 * require prefix listing.
 *
 * <p>Metrics: {@code filesListed} counts emitted files, {@code filesSkippedTooNew} counts files
 * modified at or after the cutoff, and {@code directoriesDistributed} counts directories listed by
 * the worker tier. All are attempted values.
 */
class ListStorage extends PTransform<PCollection<ListingDescriptor>, PCollection<FileInfo>> {

  static final String FILES_LISTED = "filesListed";
  static final String FILES_SKIPPED_TOO_NEW = "filesSkippedTooNew";
  static final String DIRECTORIES_DISTRIBUTED = "directoriesDistributed";

  /** The depth to which a table's location is listed before its subdirectories are distributed. */
  static final int TOP_LEVEL_MAX_DEPTH = 3;

  /** A directory with more direct subdirectories than this has its subdirectories distributed. */
  static final int TOP_LEVEL_MAX_DIRECT_SUBDIRECTORIES = 10;

  /** The maximum depth below a distributed directory. */
  static final int SUBDIRECTORY_MAX_DEPTH = 2000;

  private static final TupleTag<FileInfo> FILES = new TupleTag<FileInfo>() {};
  private static final TupleTag<ListingDescriptor> SUBDIRECTORIES =
      new TupleTag<ListingDescriptor>() {};

  private final IcebergCatalogConfig catalogConfig;
  private final int topLevelMaxDepth;
  private final int topLevelMaxDirectSubdirectories;
  private final int subdirectoryMaxDepth;

  private ListStorage(
      IcebergCatalogConfig catalogConfig,
      int topLevelMaxDepth,
      int topLevelMaxDirectSubdirectories,
      int subdirectoryMaxDepth) {
    this.catalogConfig = catalogConfig;
    this.topLevelMaxDepth = topLevelMaxDepth;
    this.topLevelMaxDirectSubdirectories = topLevelMaxDirectSubdirectories;
    this.subdirectoryMaxDepth = subdirectoryMaxDepth;
  }

  /** Creates a transform that loads tables from {@code catalogConfig}. */
  static ListStorage of(IcebergCatalogConfig catalogConfig) {
    return new ListStorage(
        catalogConfig,
        TOP_LEVEL_MAX_DEPTH,
        TOP_LEVEL_MAX_DIRECT_SUBDIRECTORIES,
        SUBDIRECTORY_MAX_DEPTH);
  }

  /** Returns a copy of this transform with different listing limits, for tests. */
  @VisibleForTesting
  ListStorage withLimits(
      int topLevelMaxDepth, int topLevelMaxDirectSubdirectories, int subdirectoryMaxDepth) {
    checkArgument(topLevelMaxDepth > 0, "Top-level depth must be positive");
    checkArgument(topLevelMaxDirectSubdirectories >= 0, "Subdirectory limit must not be negative");
    checkArgument(subdirectoryMaxDepth > 0, "Subdirectory depth must be positive");
    return new ListStorage(
        catalogConfig, topLevelMaxDepth, topLevelMaxDirectSubdirectories, subdirectoryMaxDepth);
  }

  @Override
  public PCollection<FileInfo> expand(PCollection<ListingDescriptor> locations) {
    Coder<FileInfo> fileInfoCoder;
    Coder<ListingDescriptor> listingCoder;
    try {
      fileInfoCoder = locations.getPipeline().getSchemaRegistry().getSchemaCoder(FileInfo.class);
      listingCoder =
          locations.getPipeline().getSchemaRegistry().getSchemaCoder(ListingDescriptor.class);
    } catch (NoSuchSchemaException e) {
      throw new IllegalStateException("Maintenance types must have schemas", e);
    }

    PCollectionTuple topLevel =
        locations.apply(
            "ListTopLevel",
            ParDo.of(
                    new ListTopLevelFn(
                        catalogConfig, topLevelMaxDepth, topLevelMaxDirectSubdirectories))
                .withOutputTags(FILES, TupleTagList.of(SUBDIRECTORIES)));

    PCollection<FileInfo> subdirectoryFiles =
        topLevel
            .get(SUBDIRECTORIES)
            .setCoder(listingCoder)
            .apply("Redistribute", Redistribute.arbitrarily())
            .apply(
                "ListSubdirectories",
                ParDo.of(new ListSubdirectoryFn(catalogConfig, subdirectoryMaxDepth)))
            .setCoder(fileInfoCoder);

    return PCollectionList.of(topLevel.get(FILES).setCoder(fileInfoCoder))
        .and(subdirectoryFiles)
        .apply("Flatten", Flatten.pCollections())
        .setCoder(fileInfoCoder);
  }

  /** Common state for listing: the catalog, a Hadoop configuration, and metrics. */
  private abstract static class ListFn extends DoFn<ListingDescriptor, FileInfo> {
    private final IcebergCatalogConfig catalogConfig;
    private transient @Nullable Configuration hadoopConf;
    private final Counter filesListed = Metrics.counter(ListStorage.class, FILES_LISTED);
    private final Counter filesSkippedTooNew =
        Metrics.counter(ListStorage.class, FILES_SKIPPED_TOO_NEW);

    ListFn(IcebergCatalogConfig catalogConfig) {
      this.catalogConfig = catalogConfig;
    }

    @Setup
    public void setup() {
      hadoopConf = catalogConfig.getHadoopConfiguration();
    }

    Table table(ListingDescriptor descriptor) {
      return TableCache.get(catalogConfig, descriptor.getTableIdentifier());
    }

    Configuration hadoopConf() {
      return checkStateNotNull(hadoopConf, "setup() was not called");
    }

    /** Returns whether a file modified at {@code modifiedMillis} is old enough to list. */
    boolean isOldEnough(ListingDescriptor descriptor, long modifiedMillis) {
      if (modifiedMillis < descriptor.getOlderThanMillis()) {
        return true;
      }
      filesSkippedTooNew.inc();
      return false;
    }

    FileInfo listed(ListingDescriptor descriptor, String location) {
      filesListed.inc();
      return FileInfo.of(location, FileCategory.UNKNOWN, false, descriptor.getTableIdentifier());
    }
  }

  /** Lists a table's location, emitting files and the subdirectories left to distribute. */
  private static class ListTopLevelFn extends ListFn {
    private final int maxDepth;
    private final int maxDirectSubdirectories;
    private final Counter directoriesDistributed =
        Metrics.counter(ListStorage.class, DIRECTORIES_DISTRIBUTED);

    ListTopLevelFn(IcebergCatalogConfig catalogConfig, int maxDepth, int maxDirectSubdirectories) {
      super(catalogConfig);
      this.maxDepth = maxDepth;
      this.maxDirectSubdirectories = maxDirectSubdirectories;
    }

    @ProcessElement
    public void processElement(@Element ListingDescriptor descriptor, MultiOutputReceiver output) {
      Table table = table(descriptor);
      Map<Integer, PartitionSpec> specs = table.specs();

      if (descriptor.getUsePrefixListing()) {
        FileIO io = table.io();
        checkArgument(
            io instanceof SupportsPrefixOperations,
            "Cannot use prefix listing for table %s: FileIO %s does not support prefix operations",
            descriptor.getTableIdentifier(),
            io.getClass().getName());
        FileSystemWalker.listDirRecursivelyWithFileIO(
            (SupportsPrefixOperations) io,
            descriptor.getLocation(),
            specs,
            file -> isOldEnough(descriptor, file.createdAtMillis()),
            location -> output.get(FILES).output(listed(descriptor, location)));
        return;
      }

      FileSystemWalker.listDirRecursivelyWithHadoop(
          descriptor.getLocation(),
          specs,
          status -> isOldEnough(descriptor, status.getModificationTime()),
          hadoopConf(),
          maxDepth,
          maxDirectSubdirectories,
          directory -> {
            output.get(SUBDIRECTORIES).output(descriptor.forSubdirectory(directory));
            directoriesDistributed.inc();
          },
          location -> output.get(FILES).output(listed(descriptor, location)));
    }
  }

  /** Lists a distributed subdirectory completely, failing if it is deeper than the limit. */
  private static class ListSubdirectoryFn extends ListFn {
    private final int maxDepth;

    ListSubdirectoryFn(IcebergCatalogConfig catalogConfig, int maxDepth) {
      super(catalogConfig);
      this.maxDepth = maxDepth;
    }

    @ProcessElement
    public void processElement(
        @Element ListingDescriptor descriptor, OutputReceiver<FileInfo> output) {
      // With no limit on direct subdirectories, a remaining directory means the depth limit was
      // reached. Fail on the first one rather than listing the rest of the subtree.
      FileSystemWalker.listDirRecursivelyWithHadoop(
          descriptor.getLocation(),
          table(descriptor).specs(),
          status -> isOldEnough(descriptor, status.getModificationTime()),
          hadoopConf(),
          maxDepth,
          Integer.MAX_VALUE,
          tooDeep -> {
            throw new IllegalStateException(
                String.format(
                    "Cannot list %s of table %s: directory %s is deeper than the maximum depth"
                        + " of %s",
                    descriptor.getLocation(),
                    descriptor.getTableIdentifier(),
                    tooDeep,
                    maxDepth));
          },
          location -> output.output(listed(descriptor, location)));
    }
  }
}
