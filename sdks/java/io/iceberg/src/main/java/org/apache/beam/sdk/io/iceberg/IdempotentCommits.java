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
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.util.SnapshotUtil;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Helpers for making Iceberg snapshot commits idempotent across retries and overlapping workers.
 *
 * <p>Checks run inside Iceberg's commit loop via {@link SnapshotUpdate#validateWith}, after every
 * metadata refresh, so a retry or a concurrent worker cannot slip past a stale pre-commit check.
 */
@Internal
public final class IdempotentCommits {
  private IdempotentCommits() {}

  /**
   * Hashes an unordered collection of file paths into a stable SHA-256 hex digest. Paths are
   * deduplicated, sorted, and UTF-8 byte-length-prefixed so iteration order, duplicates, and path
   * boundaries cannot affect the digest.
   *
   * @throws IllegalArgumentException if {@code paths} is empty
   */
  public static String digestForPaths(Collection<String> paths) {
    checkArgument(!paths.isEmpty(), "paths must not be empty");
    Set<String> sortedUnique = new TreeSet<>(paths);

    Hasher hasher = Hashing.sha256().newHasher();
    for (String path : sortedUnique) {
      byte[] bytes = path.getBytes(StandardCharsets.UTF_8);
      hasher.putInt(bytes.length).putBytes(bytes);
    }
    return hasher.hash().toString();
  }

  /**
   * Commits {@code update} if {@code shouldCommit} returns {@code true} for the refreshed snapshot
   * ancestry on the commit attempt.
   *
   * <p>Iceberg may invoke {@code shouldCommit} multiple times across optimistic-concurrency retries
   * ({@code CommitFailedException}), so callers must keep {@code shouldCommit} side-effect-free or
   * reset any captured state at the start of every invocation.
   *
   * @return {@code true} if the commit landed, or {@code false} if {@code shouldCommit} rejected
   *     it. Any other {@link ValidationException} thrown by Iceberg itself is rethrown.
   */
  public static boolean commitIf(
      SnapshotUpdate<?> update, Predicate<Iterable<Snapshot>> shouldCommit) {
    AtomicBoolean rejected = new AtomicBoolean(false);
    update.validateWith(
        ancestors -> {
          // Reset before each attempt so an earlier attempt cannot leak into a CAS retry
          // that fails with an unrelated Iceberg ValidationException.
          rejected.set(false);
          boolean valid = shouldCommit.test(ancestors);
          rejected.set(!valid);
          return valid;
        });
    try {
      update.commit();
      return true;
    } catch (ValidationException e) {
      if (rejected.get()) {
        return false;
      }
      throw e;
    }
  }

  /**
   * Loads the snapshot whose summary has {@code key=value}, so a concurrent writer advancing {@code
   * currentSnapshot()} does not get returned instead.
   *
   * <p>Inspects the already-refreshed current ancestry first to avoid an extra catalog round-trip,
   * refreshes once if needed, and falls back to all table snapshots (picking the newest matching
   * snapshot by timestamp) in case a concurrent rollback detached the snapshot before lookup.
   *
   * @throws IllegalStateException if no matching snapshot exists after refresh
   */
  public static Snapshot loadSnapshotWithProperty(Table table, String key, String value) {
    @Nullable Snapshot snapshot =
        findSnapshotWithProperty(SnapshotUtil.currentAncestors(table), key, value);
    if (snapshot != null) {
      return snapshot;
    }
    table.refresh();
    snapshot = findSnapshotWithProperty(SnapshotUtil.currentAncestors(table), key, value);
    if (snapshot != null) {
      return snapshot;
    }
    // Fall back to all snapshots (including non-ancestors) so a concurrent rollback right after
    // our commit does not fail and force an unnecessary retry of an already-committed batch.
    Iterable<Snapshot> allSnapshots = table.snapshots();
    if (allSnapshots != null) {
      @Nullable Snapshot matched = null;
      for (Snapshot candidate : allSnapshots) {
        if (hasProperty(candidate, key, value)) {
          if (matched == null || candidate.timestampMillis() >= matched.timestampMillis()) {
            matched = candidate;
          }
        }
      }
      if (matched != null) {
        return matched;
      }
    }
    throw new IllegalStateException(
        String.format(
            "Could not find just-committed snapshot (%s=%s) in table '%s' after refresh.",
            key, value, table.name()));
  }

  /**
   * Returns the first snapshot in {@code ancestors} whose summary has {@code key=value}, or {@code
   * null} if none matches.
   */
  @VisibleForTesting
  static @Nullable Snapshot findSnapshotWithProperty(
      Iterable<Snapshot> ancestors, String key, String value) {
    for (Snapshot snapshot : ancestors) {
      if (hasProperty(snapshot, key, value)) {
        return snapshot;
      }
    }
    return null;
  }

  private static boolean hasProperty(Snapshot snapshot, String key, String value) {
    @Nullable Map<String, String> summary = snapshot.summary();
    return summary != null && value.equals(summary.get(key));
  }
}
