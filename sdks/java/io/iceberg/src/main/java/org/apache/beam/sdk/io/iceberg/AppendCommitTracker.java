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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.hash.Hashing;
import com.google.common.util.concurrent.UncheckedExecutionException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.util.SnapshotUtil;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Tracks already-committed Iceberg data files across retries whose file-path sets may differ
 * (identical, subset, superset, or partially overlapping sets).
 *
 * <p>Every tracked snapshot records its whole-snapshot commit digest under {@link
 * #COMMIT_DIGEST_KEY} (64 bytes in {@code metadata.json}). Identical retries short-circuit
 * immediately via digest matching with zero manifest I/O. For non-identical retries, sorted 32-bit
 * SHA-256 path prefixes are cached in a process-wide {@code HASH_CACHE} keyed by immutable snapshot
 * identity—seeded on commit via {@link #cacheCommittedSnapshot} and populated on cache miss from
 * snapshot manifests up to {@link #MAX_MANIFEST_LOOKBACK_SNAPSHOTS} tracked snapshots per search.
 *
 * <p>A 32-bit hash match never causes a file to be skipped on its own: every 32-bit hash match is
 * verified against exact paths read from the snapshot's added data manifests.
 */
final class AppendCommitTracker {
  @VisibleForTesting static final String COMMIT_DIGEST_KEY = "beam.append-files-commit-digest";
  @VisibleForTesting static final int MAX_MANIFEST_LOOKBACK_SNAPSHOTS = 128;

  private static final AppendCommitTracker APPEND_FILES_TRACKER =
      new AppendCommitTracker(COMMIT_DIGEST_KEY, MAX_MANIFEST_LOOKBACK_SNAPSHOTS);

  private static final long MAX_CACHE_WEIGHT_BYTES = 32L * 1024 * 1024; // 32 MiB

  /** Process-wide cache of sorted 32-bit added data-file path hashes per snapshot. */
  private static final Cache<SnapshotCacheKey, int[]> HASH_CACHE =
      CacheBuilder.newBuilder()
          .maximumWeight(MAX_CACHE_WEIGHT_BYTES)
          .weigher(
              (SnapshotCacheKey key, int[] hashes) ->
                  (int) Math.min(Integer.MAX_VALUE, 128L + (long) hashes.length * Integer.BYTES))
          .expireAfterAccess(1, TimeUnit.HOURS)
          .build();

  private final String commitDigestKey;
  private final int maxManifestLookbackSnapshots;

  /** Returns the standard tracker configured for {@link AppendFilesToTables}. */
  static AppendCommitTracker create() {
    return APPEND_FILES_TRACKER;
  }

  @VisibleForTesting
  AppendCommitTracker(String commitDigestKey, int maxManifestLookbackSnapshots) {
    checkArgument(!commitDigestKey.isEmpty(), "commitDigestKey must not be empty");
    checkArgument(
        maxManifestLookbackSnapshots >= 0, "maxManifestLookbackSnapshots must be non-negative");
    this.commitDigestKey = commitDigestKey;
    this.maxManifestLookbackSnapshots = maxManifestLookbackSnapshots;
  }

  /** Returns the snapshot-summary property key used to record the pending-commit digest. */
  String commitDigestKey() {
    return commitDigestKey;
  }

  /** Encodes {@code pending} into snapshot summary properties using this tracker's digest key. */
  Map<String, String> summaryPropertiesFor(PendingCommitPaths pending) {
    return ImmutableMap.of(commitDigestKey, pending.digest);
  }

  /**
   * Seeds the process-wide hash cache for a snapshot just committed by this worker so subsequent
   * searches on this worker avoid object-storage manifest reads.
   */
  void cacheCommittedSnapshot(Table table, Snapshot snapshot, PendingCommitPaths committed) {
    HASH_CACHE.put(SnapshotCacheKey.of(table, snapshot), committed.sortedHashes);
  }

  /**
   * Searches {@code table}'s current branch ancestry for any paths in {@code pending} that are
   * already committed.
   */
  SearchResult findAlreadyCommitted(Table table, PendingCommitPaths pending) {
    return search(table, SnapshotUtil.currentAncestors(table), pending, SnapshotCursor.EMPTY_TABLE);
  }

  /**
   * Searches {@code ancestors} (newest to oldest) for any paths in {@code pending} that are already
   * committed, stopping before {@code after} (exclusive — {@code after} and older snapshots are
   * assumed already searched).
   */
  SearchResult findAlreadyCommittedAfter(
      Table table, Iterable<Snapshot> ancestors, PendingCommitPaths pending, SnapshotCursor after) {
    return search(table, ancestors, pending, after);
  }

  private SearchResult search(
      Table table, Iterable<Snapshot> ancestors, PendingCommitPaths pending, SnapshotCursor after) {
    Set<String> committedPaths = new HashSet<>();
    @Nullable Long headSnapshotId = null;
    int manifestLookbacksChecked = 0;

    for (Snapshot snapshot : ancestors) {
      long snapshotId = snapshot.snapshotId();
      if (headSnapshotId == null) {
        headSnapshotId = snapshotId;
      }
      if (after.isAt(snapshotId)) {
        return new SearchResult(committedPaths, SnapshotCursor.of(headSnapshotId));
      }

      @Nullable Map<String, String> summary = snapshot.summary();
      @Nullable String snapshotDigest = summary != null ? summary.get(commitDigestKey) : null;
      if (snapshotDigest == null) {
        continue;
      }
      if (pending.digest.equals(snapshotDigest)) {
        // Exact whole-snapshot digest match: every pending path is already committed.
        return new SearchResult(pending.filePaths, after);
      }

      if (manifestLookbacksChecked >= maxManifestLookbackSnapshots) {
        continue;
      }
      manifestLookbacksChecked++;

      SnapshotCacheKey cacheKey = SnapshotCacheKey.of(table, snapshot);
      int[] snapshotHashes = filePathHashesFor(table, cacheKey, snapshot);
      if (!intersectsSorted(snapshotHashes, pending.sortedHashes)) {
        continue;
      }

      FileIO io = fileIO(table);
      try (CloseableIterable<String> paths =
          readFilePaths(table, io, manifestsWithAddedFiles(snapshot, io))) {
        for (String path : paths) {
          if (pending.filePaths.contains(path)) {
            committedPaths.add(path);
            if (committedPaths.size() == pending.filePaths.size()) {
              return new SearchResult(committedPaths, after);
            }
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to read file paths for snapshot " + snapshotId, e);
      }
    }

    return new SearchResult(committedPaths, SnapshotCursor.of(headSnapshotId));
  }

  private static int[] filePathHashesFor(
      Table table, SnapshotCacheKey cacheKey, Snapshot snapshot) {
    // Load through Cache.get() so concurrent worker threads do not stampede object storage.
    try {
      return HASH_CACHE.get(cacheKey, () -> readFilePathHashes(table, snapshot));
    } catch (ExecutionException | UncheckedExecutionException e) {
      if (e.getCause() instanceof RuntimeException) {
        throw (RuntimeException) e.getCause();
      }
      throw new RuntimeException(
          "Failed to load added data file hashes for snapshot " + snapshot.snapshotId(), e);
    }
  }

  /**
   * Streams added data file paths for {@code snapshot} and returns their sorted 32-bit hashes.
   *
   * <p>Uses {@link ManifestFiles#readPaths} on non-merged manifests (which projects only {@code
   * file_path} and drops column stats). When {@code MergeAppend} merged older manifests into this
   * snapshot's manifest ({@link ManifestFile#hasExistingFiles}), falls back to {@link
   * Snapshot#addedDataFiles(FileIO)} so {@code EXISTING} entries from earlier snapshots do not
   * bloat the cache.
   */
  // SnapshotChanges.builderFor(Table) passes raw table.io() without table.encryption(), so
  // snapshot.addedDataFiles(io) is needed to read ADDED-only entries on merged manifests via
  // EncryptingFileIO.
  @SuppressWarnings("deprecation")
  private static int[] readFilePathHashes(Table table, Snapshot snapshot) {
    FileIO io = fileIO(table);
    List<ManifestFile> manifests = manifestsWithAddedFiles(snapshot, io);

    IntStream.Builder hashes = IntStream.builder();
    if (manifests.stream().anyMatch(ManifestFile::hasExistingFiles)) {
      for (DataFile dataFile : snapshot.addedDataFiles(io)) {
        hashes.add(hash32(dataFile.location()));
      }
    } else {
      try (CloseableIterable<String> paths = readFilePaths(table, io, manifests)) {
        for (String path : paths) {
          hashes.add(hash32(path));
        }
      } catch (IOException e) {
        throw new UncheckedIOException(
            "Failed to read file paths for snapshot " + snapshot.snapshotId(), e);
      }
    }
    return hashes.build().sorted().toArray();
  }

  private static List<ManifestFile> manifestsWithAddedFiles(Snapshot snapshot, FileIO io) {
    long snapshotId = snapshot.snapshotId();
    return snapshot.dataManifests(io).stream()
        .filter(
            manifest ->
                Objects.equals(manifest.snapshotId(), snapshotId) && manifest.hasAddedFiles())
        .collect(Collectors.toList());
  }

  private static CloseableIterable<String> readFilePaths(
      Table table, FileIO io, List<ManifestFile> manifests) {
    return CloseableIterable.concat(
        Iterables.transform(
            manifests, manifest -> ManifestFiles.readPaths(manifest, io, table.specs())));
  }

  /**
   * Returns a {@link FileIO} capable of decrypting manifest lists and manifests on encrypted
   * Iceberg tables (wrapping {@code table.io()} with {@code table.encryption()} when present).
   */
  private static FileIO fileIO(Table table) {
    FileIO io = table.io();
    @Nullable EncryptionManager encryption = table.encryption();
    return encryption != null ? EncryptingFileIO.combine(io, encryption) : io;
  }

  private static int hash32(String path) {
    return Hashing.sha256().hashString(path, StandardCharsets.UTF_8).asInt();
  }

  @VisibleForTesting
  static int[] sortedHashes(Set<String> paths) {
    int[] hashes = new int[paths.size()];
    int i = 0;
    for (String path : paths) {
      hashes[i++] = hash32(path);
    }
    Arrays.sort(hashes);
    return hashes;
  }

  /** Returns {@code true} iff two sorted {@code int[]} arrays share at least one element. */
  @VisibleForTesting
  static boolean intersectsSorted(int[] a, int[] b) {
    int i = 0;
    int j = 0;
    while (i < a.length && j < b.length) {
      if (a[i] == b[j]) {
        return true;
      } else if (a[i] < b[j]) {
        i++;
      } else {
        j++;
      }
    }
    return false;
  }

  @VisibleForTesting
  static void invalidateCache() {
    HASH_CACHE.invalidateAll();
  }

  @VisibleForTesting
  static long cacheSize() {
    return HASH_CACHE.size();
  }

  @VisibleForTesting
  static int @Nullable [] cachedHashes(Table table, Snapshot snapshot) {
    return HASH_CACHE.getIfPresent(SnapshotCacheKey.of(table, snapshot));
  }

  /**
   * Immutable set of file paths to be committed, along with its precomputed commit digest and
   * sorted 32-bit path hashes.
   */
  static final class PendingCommitPaths {
    private final String digest;
    private final ImmutableSet<String> filePaths;
    private final int[] sortedHashes;

    private PendingCommitPaths(String digest, ImmutableSet<String> filePaths, int[] sortedHashes) {
      this.digest = digest;
      this.filePaths = filePaths;
      this.sortedHashes = sortedHashes;
    }

    /**
     * Precomputes the deterministic commit digest and sorted 32-bit path hashes for {@code
     * filePaths}.
     *
     * @throws IllegalArgumentException if {@code filePaths} is empty
     */
    static PendingCommitPaths of(Collection<String> filePaths) {
      ImmutableSet<String> paths = ImmutableSet.copyOf(filePaths);
      checkArgument(!paths.isEmpty(), "filePaths must not be empty");
      String digest = IdempotentCommits.digestForPaths(paths);
      int[] sortedHashes = sortedHashes(paths);
      return new PendingCommitPaths(digest, paths, sortedHashes);
    }

    String digest() {
      return digest;
    }
  }

  /**
   * Immutable result of searching snapshot ancestry for already-committed file paths, paired with
   * the updated {@link SnapshotCursor} for subsequent incremental searches.
   */
  static final class SearchResult {
    private final Set<String> committedPaths;
    private final SnapshotCursor searchedThrough;

    private SearchResult(Set<String> committedPaths, SnapshotCursor searchedThrough) {
      this.committedPaths = Collections.unmodifiableSet(committedPaths);
      this.searchedThrough = searchedThrough;
    }

    Set<String> committedPaths() {
      return committedPaths;
    }

    /**
     * Returns an inclusive {@link SnapshotCursor} marking the newest snapshot already searched
     * (along with all older ancestors). Advances to the newest snapshot visited only when the
     * search reached the prior cursor or the ancestry root; preserves the prior cursor on early
     * exit so unvisited snapshots are not skipped by a subsequent incremental search.
     */
    SnapshotCursor searchedThrough() {
      return searchedThrough;
    }
  }

  /**
   * Opaque position in a table's snapshot ancestry inclusively marking the newest snapshot already
   * searched (or an empty table), used as an exclusive stop boundary for {@link
   * #findAlreadyCommittedAfter}.
   */
  static final class SnapshotCursor {
    static final SnapshotCursor EMPTY_TABLE = new SnapshotCursor(null);

    private final @Nullable Long snapshotId;

    private SnapshotCursor(@Nullable Long snapshotId) {
      this.snapshotId = snapshotId;
    }

    private static SnapshotCursor of(@Nullable Long snapshotId) {
      return snapshotId == null ? EMPTY_TABLE : new SnapshotCursor(snapshotId);
    }

    private boolean isAt(long snapshotId) {
      return this.snapshotId != null && this.snapshotId == snapshotId;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SnapshotCursor)) {
        return false;
      }
      SnapshotCursor that = (SnapshotCursor) o;
      return Objects.equals(snapshotId, that.snapshotId);
    }

    @Override
    public int hashCode() {
      return Objects.hashCode(snapshotId);
    }

    @Override
    public String toString() {
      return "SnapshotCursor{snapshotId=" + snapshotId + "}";
    }
  }

  /**
   * Composite key for the process-wide snapshot hash cache: {@code tableLocation} isolates tables
   * across catalogs and namespaces, {@code snapshotId} identifies the snapshot within the table,
   * {@code manifestListLocation} guards against dropped-and-recreated tables reusing a snapshot ID,
   * and {@code timestampMillis} disambiguates snapshots when {@code manifestListLocation} is null
   * (such as v1 or in-memory tables).
   */
  private static final class SnapshotCacheKey {
    private final String tableLocation;
    private final long snapshotId;
    private final String manifestListLocation;
    private final long timestampMillis;

    private SnapshotCacheKey(
        String tableLocation, long snapshotId, String manifestListLocation, long timestampMillis) {
      this.tableLocation = tableLocation;
      this.snapshotId = snapshotId;
      this.manifestListLocation = manifestListLocation;
      this.timestampMillis = timestampMillis;
    }

    static SnapshotCacheKey of(Table table, Snapshot snapshot) {
      return new SnapshotCacheKey(
          String.valueOf(table.location()),
          snapshot.snapshotId(),
          String.valueOf(snapshot.manifestListLocation()),
          snapshot.timestampMillis());
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SnapshotCacheKey)) {
        return false;
      }
      SnapshotCacheKey that = (SnapshotCacheKey) o;
      return snapshotId == that.snapshotId
          && timestampMillis == that.timestampMillis
          && tableLocation.equals(that.tableLocation)
          && manifestListLocation.equals(that.manifestListLocation);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableLocation, snapshotId, manifestListLocation, timestampMillis);
    }
  }
}
