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

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.util.SnapshotUtil;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Helpers for making Iceberg snapshot commits idempotent across retries and overlapping workers.
 *
 * <p>Checks run inside Iceberg's commit loop via {@link SnapshotUpdate#validateWith}, after every
 * metadata refresh, so a retry or a concurrent worker cannot slip past a stale pre-commit check.
 */
@Internal
public final class IdempotentCommits {
  private static final Logger LOG = LoggerFactory.getLogger(IdempotentCommits.class);

  private IdempotentCommits() {}

  /**
   * Hashes an unordered set of file paths into a stable SHA-256 commit ID. Paths are sorted and
   * length-prefixed so iteration order and path boundaries cannot cause collisions.
   */
  public static String commitIdForPaths(Collection<String> paths) {
    List<String> sorted = new ArrayList<>(paths);
    Collections.sort(sorted);

    Hasher hasher = Hashing.sha256().newHasher();
    for (String path : sorted) {
      byte[] bytes = path.getBytes(StandardCharsets.UTF_8);
      hasher.putInt(bytes.length).putBytes(bytes);
    }
    return hasher.hash().toString();
  }

  /**
   * Returns the newest snapshot in {@code table}'s ancestry whose summary has {@code key=value}, or
   * {@code null} if none matches.
   */
  public static @Nullable Snapshot findSnapshotWithProperty(Table table, String key, String value) {
    return findSnapshotWithProperty(SnapshotUtil.currentAncestors(table), key, value);
  }

  private static @Nullable Snapshot findSnapshotWithProperty(
      Iterable<Snapshot> ancestors, String key, String value) {
    for (Snapshot snapshot : ancestors) {
      Map<String, String> summary = snapshot.summary();
      if (summary != null && value.equals(summary.get(key))) {
        return snapshot;
      }
    }
    return null;
  }

  /**
   * Sets {@code key=commitId} on the snapshot summary and commits only if no ancestor snapshot
   * already carries it. Returns {@code true} if the commit landed, or {@code false} if a matching
   * snapshot already existed.
   */
  public static boolean commitIfAbsent(SnapshotUpdate<?> update, String key, String commitId) {
    update.set(key, commitId);
    return commitValidated(
        update, ancestors -> findSnapshotWithProperty(ancestors, key, commitId) == null);
  }

  /**
   * Commits {@code update}, running {@code validator} against the refreshed snapshot ancestry on
   * every commit attempt.
   *
   * <p>Returns {@code false} only when {@code validator} rejects the commit. Any other {@link
   * ValidationException} from Iceberg itself is rethrown.
   */
  public static boolean commitValidated(
      SnapshotUpdate<?> update, Predicate<Iterable<Snapshot>> validator) {
    AtomicBoolean rejected = new AtomicBoolean(false);
    update.validateWith(
        baseSnapshots -> {
          boolean valid = validator.test(baseSnapshots);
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
   * Looks up the snapshot this commit just created by its summary property {@code key=value}, so a
   * concurrent writer advancing {@code currentSnapshot()} does not get returned instead. Refreshes
   * once if needed, then falls back to {@code table.currentSnapshot()}.
   */
  public static Snapshot findCommittedSnapshot(Table table, String key, String value) {
    @Nullable Snapshot snapshot = findSnapshotWithProperty(table, key, value);
    if (snapshot != null) {
      return snapshot;
    }
    table.refresh();
    snapshot = findSnapshotWithProperty(table, key, value);
    if (snapshot != null) {
      return snapshot;
    }
    LOG.warn(
        "Could not find just-committed snapshot ({}={}) in table '{}' ancestry after refresh; "
            + "falling back to currentSnapshot().",
        key,
        value,
        table.name());
    return Preconditions.checkStateNotNull(
        table.currentSnapshot(),
        "Table '%s' has no current snapshot after commit (%s=%s)",
        table.name(),
        key,
        value);
  }
}
