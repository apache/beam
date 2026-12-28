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

import com.google.auto.value.AutoValue;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldNumber;

/**
 * An encodable description of a directory to list for files that may be orphans, used to distribute
 * storage listing across workers.
 *
 * <p>The planning step of an orphan-file cleanup creates one descriptor per table, for the table's
 * location. Listing that location may produce further descriptors, one per subdirectory, which are
 * listed on other workers. Every descriptor carries the same cutoff, resolved once by the caller,
 * so all workers apply the same cutoff.
 *
 * <p>Use {@link #of} to create instances.
 */
@DefaultSchema(AutoValueSchema.class)
@AutoValue
@Internal
public abstract class ListingDescriptor {

  /** The identifier of the table whose location is listed. */
  @SchemaFieldNumber("0")
  public abstract String getTableIdentifier();

  /** The directory to list, without a trailing {@code /}. */
  @SchemaFieldNumber("1")
  public abstract String getLocation();

  /**
   * The cutoff, in milliseconds since the epoch. Only files last modified strictly before it are
   * listed.
   */
  @SchemaFieldNumber("2")
  public abstract long getOlderThanMillis();

  /**
   * Whether to list with the table's {@code FileIO} prefix operations instead of a Hadoop {@code
   * FileSystem}.
   */
  @SchemaFieldNumber("3")
  public abstract boolean getUsePrefixListing();

  /**
   * Creates a descriptor for listing {@code location}.
   *
   * <p>Trailing {@code /} characters are removed from {@code location}. With prefix listing, the
   * location should use the same form as the locations the table's {@code FileIO} lists (for
   * example {@code file:/tmp/table} rather than {@code file:///tmp/table} for {@code
   * HadoopFileIO}), because hidden paths are recognized relative to it.
   */
  public static ListingDescriptor of(
      String tableIdentifier, String location, long olderThanMillis, boolean usePrefixListing) {
    return builder()
        .setTableIdentifier(tableIdentifier)
        .setLocation(withoutTrailingSlashes(location))
        .setOlderThanMillis(olderThanMillis)
        .setUsePrefixListing(usePrefixListing)
        .build();
  }

  /** Returns a descriptor for listing {@code directory} with this descriptor's table and cutoff. */
  ListingDescriptor forSubdirectory(String directory) {
    return toBuilder().setLocation(withoutTrailingSlashes(directory)).build();
  }

  private static String withoutTrailingSlashes(String location) {
    int end = location.length();
    while (end > 1 && location.charAt(end - 1) == '/') {
      end--;
    }
    return location.substring(0, end);
  }

  static Builder builder() {
    return new AutoValue_ListingDescriptor.Builder();
  }

  abstract Builder toBuilder();

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setTableIdentifier(String tableIdentifier);

    abstract Builder setLocation(String location);

    abstract Builder setOlderThanMillis(long olderThanMillis);

    abstract Builder setUsePrefixListing(boolean usePrefixListing);

    abstract ListingDescriptor build();
  }
}
