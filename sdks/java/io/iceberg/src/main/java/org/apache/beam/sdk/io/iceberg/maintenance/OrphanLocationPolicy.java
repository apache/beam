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
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.google.common.base.Ascii;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Matches the files of an orphan file cleanup: decides which listed files no file of table metadata
 * refers to, comparing locations by their path, within one table, and then by scheme and authority.
 *
 * <p>Each location is parsed as a Hadoop {@link Path}. Files are keyed by the path of the location
 * as {@link Path} normalizes it: repeated and trailing slashes and dot segments are removed, and
 * percent signs are kept literally, so {@code a%20b} and {@code a b} differ. Paths are compared
 * case-sensitively. A listed file therefore meets the referenced files with the same path, whatever
 * their scheme or authority. Schemes and authorities are compared ignoring case, after mapping them
 * through the equal schemes and equal authorities, so that, for example, {@code s3a://bucket/x} and
 * {@code s3://bucket/x} are the same file. {@code s3a} and {@code s3n} are equal to {@code s3} by
 * default.
 *
 * <p>For each listed file, the referenced files with the same path decide:
 *
 * <ul>
 *   <li>With none, the listed file is an orphan and is deleted.
 *   <li>If any of them matches its scheme and authority, it is kept. A referenced location without
 *       a scheme or authority matches any.
 *   <li>Otherwise, the {@link PrefixMismatchMode} decides: {@link PrefixMismatchMode#DELETE DELETE}
 *       deletes it, {@link PrefixMismatchMode#IGNORE IGNORE} keeps it, and {@link
 *       PrefixMismatchMode#ERROR ERROR} keeps it and reports each conflicting pair of referenced
 *       and listed schemes or authorities, as {@code (referenced, listed)}. Only {@code ERROR}
 *       reports conflicts ({@link #reportsConflicts()}), so a policy in that mode must be applied
 *       with {@link SetDifference#withConflicts}.
 * </ul>
 *
 * <p>The accumulator holds the distinct schemes and authorities of the referenced files with the
 * path, which are few, and the distinct listed files, which are usually one.
 *
 * <p>This matches Iceberg's Spark {@code DeleteOrphanFiles} action, which normalizes locations with
 * Iceberg's {@code FileURI}, with three differences, each of which only keeps more files or rejects
 * a configuration: any matching referenced file protects a listed file (Spark judges each pair
 * separately, so a referenced file under another authority can report a conflict for, or delete, a
 * file that another referenced file matches); schemes and authorities are mapped ignoring case; and
 * equal-scheme and equal-authority mappings that could not make their values equal are rejected.
 */
class OrphanLocationPolicy extends SetDifference.Policy<OrphanLocationPolicy.Accumulator> {

  /** The schemes that are equal by default, as in Spark's action. */
  static final ImmutableMap<String, String> DEFAULT_EQUAL_SCHEMES =
      ImmutableMap.of("s3n,s3a", "s3");

  private static final Splitter COMMA_SPLITTER = Splitter.on(',').trimResults().omitEmptyStrings();

  private final PrefixMismatchMode prefixMismatchMode;
  private final ImmutableMap<String, String> equalSchemes;
  private final ImmutableMap<String, String> equalAuthorities;

  private OrphanLocationPolicy(
      PrefixMismatchMode prefixMismatchMode,
      ImmutableMap<String, String> equalSchemes,
      ImmutableMap<String, String> equalAuthorities) {
    this.prefixMismatchMode = prefixMismatchMode;
    this.equalSchemes = equalSchemes;
    this.equalAuthorities = equalAuthorities;
  }

  /**
   * Creates a policy.
   *
   * @param prefixMismatchMode what to do with a candidate whose path is reachable only under other
   *     schemes or authorities
   * @param equalSchemes schemes to treat as equal, added to {@link #DEFAULT_EQUAL_SCHEMES}; each
   *     key may list several schemes separated by commas (for example {@code "s3a,s3n" -> "s3"})
   * @param equalAuthorities authorities to treat as equal, in the same form
   * @throws IllegalArgumentException if a map is invalid ({@link #flatten}), or if a scheme or
   *     authority is mapped to a value that is itself mapped to another value: each is mapped only
   *     once, so such chains would not make the values equal
   */
  static OrphanLocationPolicy of(
      PrefixMismatchMode prefixMismatchMode,
      Map<String, String> equalSchemes,
      Map<String, String> equalAuthorities) {
    checkArgumentNotNull(prefixMismatchMode, "prefixMismatchMode must not be null");
    Map<String, String> schemes = new HashMap<>(flatten(DEFAULT_EQUAL_SCHEMES));
    schemes.putAll(flatten(equalSchemes));
    ImmutableMap<String, String> mergedSchemes = ImmutableMap.copyOf(schemes);
    ImmutableMap<String, String> authorities = flatten(equalAuthorities);
    checkMappedOnce(mergedSchemes, "Equal schemes (including the default s3a,s3n -> s3)");
    checkMappedOnce(authorities, "Equal authorities");
    return new OrphanLocationPolicy(prefixMismatchMode, mergedSchemes, authorities);
  }

  /**
   * Checks that every target of {@code map} is mapped to itself or not at all. A scheme or
   * authority is mapped once, so with {@code a -> b} and {@code b -> c}, {@code a} becomes {@code
   * b} and {@code b} becomes {@code c}, and the two never match.
   */
  private static void checkMappedOnce(Map<String, String> map, String description) {
    for (Map.Entry<String, String> entry : map.entrySet()) {
      @Nullable String next = map.get(entry.getValue());
      checkArgument(
          next == null || next.equals(entry.getValue()),
          "%s map %s to %s, but %s is mapped to %s. Each value is mapped only once, so map every"
              + " equal value directly to the same final value.",
          description,
          entry.getKey(),
          entry.getValue(),
          entry.getValue(),
          next);
    }
  }

  /**
   * Splits keys that list several values separated by commas, as Spark's action does, and
   * lowercases keys and values, since schemes and authorities are compared ignoring case.
   *
   * @throws IllegalArgumentException if a key or value is null or blank, or if one split key is
   *     mapped to two different values
   */
  static ImmutableMap<String, String> flatten(Map<String, String> map) {
    checkArgumentNotNull(map, "map must not be null");
    Map<String, String> flattened = new HashMap<>();
    for (Map.Entry<String, String> entry : map.entrySet()) {
      String keys = checkArgumentNotNull(entry.getKey(), "Keys must not be null: %s", map);
      String value =
          lowercase(
              checkArgumentNotNull(entry.getValue(), "Values must not be null: %s", map).trim());
      checkArgument(!value.isEmpty(), "Values must not be blank: %s", map);
      boolean anyKey = false;
      for (String key : COMMA_SPLITTER.split(lowercase(keys))) {
        anyKey = true;
        @Nullable String previous = flattened.put(key, value);
        checkArgument(
            previous == null || previous.equals(value),
            "%s is mapped to both %s and %s",
            key,
            previous,
            value);
      }
      checkArgument(anyKey, "Keys must not be blank: %s", map);
    }
    return ImmutableMap.copyOf(flattened);
  }

  /**
   * Lowercases ASCII letters only. Schemes and authorities are ASCII in practice, and unlike {@link
   * String#toLowerCase}, this cannot turn two values that compare equal ignoring case into values
   * that do not.
   */
  private static String lowercase(String value) {
    return Ascii.toLowerCase(value);
  }

  /**
   * Returns the scheme and authority of {@code location}, lowercased and mapped through the equal
   * schemes and equal authorities.
   */
  Prefix prefix(String location) {
    URI uri = new Path(location).toUri();
    return new Prefix(
        map(uri.getScheme(), equalSchemes), map(uri.getAuthority(), equalAuthorities));
  }

  private static @Nullable String map(@Nullable String component, Map<String, String> equal) {
    if (component == null) {
      return null;
    }
    String lowercased = lowercase(component);
    return equal.getOrDefault(lowercased, lowercased);
  }

  /** Returns the normalized path of the location, the key within its table. */
  @Override
  String key(FileInfo file) {
    // Hadoop's Path rejects locations without a hierarchical path, which fails the pipeline rather
    // than deleting anything; the fallback to the location itself is only defensive.
    @Nullable String path = new Path(file.getPath()).toUri().getPath();
    return path == null ? file.getPath() : path;
  }

  @Override
  boolean reportsConflicts() {
    return prefixMismatchMode == PrefixMismatchMode.ERROR;
  }

  @Override
  public Accumulator createAccumulator() {
    return new Accumulator();
  }

  @Override
  public Accumulator addInput(Accumulator accumulator, FileInfo file) {
    if (file.getReachable()) {
      accumulator.reachable.add(prefix(file.getPath()));
    } else {
      accumulator.candidates.putIfAbsent(file.getPath(), file);
    }
    return accumulator;
  }

  @Override
  public Accumulator mergeAccumulators(Iterable<Accumulator> accumulators) {
    Accumulator merged = new Accumulator();
    for (Accumulator accumulator : accumulators) {
      merged.reachable.addAll(accumulator.reachable);
      for (Map.Entry<String, FileInfo> candidate : accumulator.candidates.entrySet()) {
        merged.candidates.putIfAbsent(candidate.getKey(), candidate.getValue());
      }
    }
    return merged;
  }

  @Override
  public SetDifference.Decision extractOutput(Accumulator accumulator) {
    if (accumulator.reachable.isEmpty()) {
      // Nothing refers to the path, so every listed file with it is an orphan.
      return new SetDifference.Decision(
          new ArrayList<>(accumulator.candidates.values()), !accumulator.candidates.isEmpty());
    }
    List<FileInfo> toDelete = new ArrayList<>();
    Set<String> conflicts = new TreeSet<>();
    for (FileInfo candidate : accumulator.candidates.values()) {
      Prefix listed = prefix(candidate.getPath());
      if (anyMatches(accumulator.reachable, listed)) {
        continue;
      } else if (prefixMismatchMode == PrefixMismatchMode.DELETE) {
        toDelete.add(candidate);
      } else if (prefixMismatchMode == PrefixMismatchMode.ERROR) {
        for (Prefix reachable : accumulator.reachable) {
          if (!Prefix.componentMatches(reachable.scheme, listed.scheme)) {
            conflicts.add(pair(reachable.scheme, listed.scheme));
          }
          if (!Prefix.componentMatches(reachable.authority, listed.authority)) {
            conflicts.add(pair(reachable.authority, listed.authority));
          }
        }
      }
    }
    return new SetDifference.Decision(
        toDelete, !accumulator.candidates.isEmpty(), new ArrayList<>(conflicts));
  }

  private static boolean anyMatches(Set<Prefix> reachable, Prefix listed) {
    for (Prefix prefix : reachable) {
      if (prefix.matches(listed)) {
        return true;
      }
    }
    return false;
  }

  /** Renders a conflict as Iceberg's {@code Pair} renders, as in Spark's error message. */
  private static String pair(@Nullable String reachable, @Nullable String listed) {
    return "(" + reachable + ", " + listed + ")";
  }

  @Override
  public Coder<Accumulator> getAccumulatorCoder(
      CoderRegistry registry, Coder<FileInfo> inputCoder) {
    return new AccumulatorCoder(inputCoder);
  }

  @Override
  public String toString() {
    return "OrphanLocationPolicy(" + prefixMismatchMode + ")";
  }

  /** The scheme and authority of a normalized location. */
  static final class Prefix {
    final @Nullable String scheme;
    final @Nullable String authority;

    Prefix(@Nullable String scheme, @Nullable String authority) {
      this.scheme = scheme;
      this.authority = authority;
    }

    /** Whether a reachable file with this prefix matches a listed file with {@code listed}. */
    boolean matches(Prefix listed) {
      return componentMatches(scheme, listed.scheme)
          && componentMatches(authority, listed.authority);
    }

    /**
     * Whether a referenced component matches a listed one: a missing or empty referenced component
     * matches any, and the comparison ignores case.
     */
    static boolean componentMatches(@Nullable String reachable, @Nullable String listed) {
      return reachable == null || reachable.isEmpty() || reachable.equalsIgnoreCase(listed);
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (!(other instanceof Prefix)) {
        return false;
      }
      Prefix that = (Prefix) other;
      return Objects.equals(scheme, that.scheme) && Objects.equals(authority, that.authority);
    }

    @Override
    public int hashCode() {
      return Objects.hash(scheme, authority);
    }
  }

  /** The mutable accumulator of {@link OrphanLocationPolicy}. */
  static final class Accumulator {
    /** The distinct prefixes of the reachable files. */
    final Set<Prefix> reachable = new HashSet<>();

    /** The distinct candidates, by location. */
    final Map<String, FileInfo> candidates = new TreeMap<>();
  }

  private static class AccumulatorCoder extends CustomCoder<Accumulator> {
    private static final Coder<@Nullable String> COMPONENT_CODER =
        NullableCoder.of(StringUtf8Coder.of());

    private final Coder<FileInfo> fileInfoCoder;

    AccumulatorCoder(Coder<FileInfo> fileInfoCoder) {
      this.fileInfoCoder = fileInfoCoder;
    }

    @Override
    public void encode(Accumulator accumulator, OutputStream outStream) throws IOException {
      VarIntCoder.of().encode(accumulator.reachable.size(), outStream);
      for (Prefix prefix : accumulator.reachable) {
        COMPONENT_CODER.encode(prefix.scheme, outStream);
        COMPONENT_CODER.encode(prefix.authority, outStream);
      }
      VarIntCoder.of().encode(accumulator.candidates.size(), outStream);
      for (FileInfo candidate : accumulator.candidates.values()) {
        fileInfoCoder.encode(candidate, outStream);
      }
    }

    @Override
    public Accumulator decode(InputStream inStream) throws IOException {
      Accumulator accumulator = new Accumulator();
      int reachable = VarIntCoder.of().decode(inStream);
      for (int i = 0; i < reachable; i++) {
        @Nullable String scheme = COMPONENT_CODER.decode(inStream);
        @Nullable String authority = COMPONENT_CODER.decode(inStream);
        accumulator.reachable.add(new Prefix(scheme, authority));
      }
      int candidates = VarIntCoder.of().decode(inStream);
      for (int i = 0; i < candidates; i++) {
        FileInfo candidate = fileInfoCoder.decode(inStream);
        accumulator.candidates.put(candidate.getPath(), candidate);
      }
      return accumulator;
    }
  }
}
