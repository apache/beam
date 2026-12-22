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
package org.apache.beam.gradle.rust

import groovy.json.JsonException
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.process.ExecOperations
import org.gradle.process.ExecResult
import org.gradle.process.ExecSpec

/**
 * Member crates of the Cargo workspace, their doctestable targets, and their feature-gated library
 * targets.
 *
 * <p>Tasks load this metadata at execution time from {@code cargo metadata --no-deps
 * --format-version 1} so Java-only builds can configure {@code :sdks:rust} without a Rust
 * toolchain installed.
 */
@CompileStatic
class CargoWorkspace {

  /** Target kinds that {@code cargo test --doc} runs, matching Cargo's {@code Target::doctestable()}. */
  private static final Set<String> DOCTESTABLE_TARGET_KINDS =
      Collections.unmodifiableSet(['lib', 'rlib', 'proc-macro'] as Set<String>)

  /** Target kinds that {@code cargo clippy --lib} checks, matching Cargo's {@code Target::is_lib()}. */
  private static final Set<String> LIBRARY_TARGET_KINDS =
      Collections.unmodifiableSet(['lib', 'rlib', 'dylib', 'cdylib', 'staticlib', 'proc-macro'] as Set<String>)

  /** The directory of each member crate, by package name. */
  final Map<String, File> crateDir
  /** Member package names in sorted order. */
  final List<String> packages
  /** Member packages that have at least one target with doctests enabled. */
  private final Set<String> doctestPackages
  /** Member packages that have a library target and at least one Cargo feature. */
  private final Set<String> featureLibPackages

  @PackageScope
  CargoWorkspace(
      Map<String, File> crateDirs,
      Collection<String> doctestPkgs,
      Collection<String> featureLibPkgs = Collections.emptyList()) {
    List<String> sortedNames = crateDirs.keySet().toList().sort()
    Map<String, File> orderedDirs = new LinkedHashMap<>()
    sortedNames.each { String name -> orderedDirs[name] = crateDirs[name] }
    crateDir = Collections.unmodifiableMap(orderedDirs)
    packages = Collections.unmodifiableList(sortedNames)
    doctestPackages = Collections.unmodifiableSet(new LinkedHashSet<String>(doctestPkgs))
    featureLibPackages = Collections.unmodifiableSet(new LinkedHashSet<String>(featureLibPkgs))
  }

  /** Returns whether {@code pkg} has a target that accepts {@code cargo test --doc}. */
  boolean hasDoctests(String pkg) {
    return pkg in doctestPackages
  }

  /** Returns whether at least one workspace crate outside {@code excluded} accepts {@code cargo test --doc}. */
  boolean hasAnyDoctests(Collection<String> excluded) {
    return doctestPackages.any { String pkg -> !(pkg in excluded) }
  }

  /** Returns whether {@code pkg} is a library crate with at least one Cargo feature. */
  boolean hasFeatureLibrary(String pkg) {
    return pkg in featureLibPackages
  }

  /** Returns sorted library crates outside {@code excluded} that define at least one Cargo feature. */
  List<String> featureLibraryPackages(Collection<String> excluded) {
    return packages.findAll { String pkg -> (pkg in featureLibPackages) && !(pkg in excluded) }
  }

  /** Runs {@code cargo metadata --no-deps --format-version 1} in {@code rustDir} and parses it. */
  @PackageScope
  static CargoWorkspace load(ExecOperations execOps, File rustDir, Map<String, String> env) {
    ByteArrayOutputStream stdoutBuf = new ByteArrayOutputStream()
    ByteArrayOutputStream stderrBuf = new ByteArrayOutputStream()
    ExecResult result = execOps.exec({ ExecSpec spec ->
      spec.workingDir(rustDir)
      spec.environment(env)
      spec.commandLine('cargo', 'metadata', '--no-deps', '--format-version', '1')
      spec.standardOutput = stdoutBuf
      spec.errorOutput = stderrBuf
      spec.ignoreExitValue = true
    } as Action<ExecSpec>)
    if (result.exitValue != 0) {
      String err = stderrBuf.toString('UTF-8').trim()
      throw new GradleException(
          "cargo metadata failed with exit code ${result.exitValue}" +
              (err ? ": ${err}" : ''))
    }
    return fromMetadataJson(stdoutBuf.toString('UTF-8'))
  }

  private static Map<?, ?> parseRootObject(String rawJson) {
    if (rawJson == null || rawJson.trim().isEmpty()) {
      throw new GradleException('Failed to parse cargo metadata JSON: empty output')
    }
    Object parsed
    try {
      parsed = new JsonSlurper().parseText(rawJson)
    } catch (JsonException | IllegalArgumentException e) {
      throw new GradleException('Failed to parse cargo metadata JSON', e)
    }
    if (!(parsed instanceof Map)) {
      throw new GradleException('Unexpected cargo metadata JSON: expected a JSON object')
    }
    return (Map<?, ?>) parsed
  }

  private static List<String> asStringList(Object raw) {
    if (!(raw instanceof List)) {
      return Collections.emptyList()
    }
    return ((List<?>) raw)
        .findAll { Object item -> item != null }
        .collect { Object item -> item.toString() }
  }

  private static boolean isDoctestableTarget(Object rawTarget) {
    if (!(rawTarget instanceof Map)) {
      return false
    }
    Map<?, ?> target = (Map<?, ?>) rawTarget
    if (Boolean.TRUE != target['doctest']) {
      return false
    }
    return asStringList(target['kind']).any { String kind -> kind in DOCTESTABLE_TARGET_KINDS }
  }

  private static boolean isLibraryTarget(Object rawTarget) {
    if (!(rawTarget instanceof Map)) {
      return false
    }
    Map<?, ?> target = (Map<?, ?>) rawTarget
    return asStringList(target['kind']).any { String kind -> kind in LIBRARY_TARGET_KINDS }
  }

  private static boolean hasFeatures(Map<?, ?> pkg) {
    Object rawFeatures = pkg['features']
    return (rawFeatures instanceof Map) && !((Map<?, ?>) rawFeatures).isEmpty()
  }

  /** Parses {@code cargo metadata --no-deps --format-version 1} JSON into a {@link CargoWorkspace}. */
  static CargoWorkspace fromMetadataJson(String rawJson) {
    Map<?, ?> root = parseRootObject(rawJson)
    Set<String> memberIds = root['workspace_members'] instanceof List
        ? new LinkedHashSet<String>(asStringList(root['workspace_members']))
        : null
    List<?> rawPackages = root['packages'] instanceof List
        ? (List<?>) root['packages']
        : Collections.emptyList()
    Map<String, File> dirs = new LinkedHashMap<>()
    Set<String> doctests = new LinkedHashSet<>()
    Set<String> featureLibs = new LinkedHashSet<>()
    rawPackages.each { Object entry ->
      if (!(entry instanceof Map)) {
        return
      }
      Map<?, ?> pkg = (Map<?, ?>) entry
      String id = pkg['id']?.toString()
      if (memberIds != null && (id == null || !memberIds.contains(id))) {
        return
      }
      String name = pkg['name']?.toString()
      String manifestPath = pkg['manifest_path']?.toString()
      if (!name || !manifestPath) {
        return
      }
      File dir = new File(manifestPath).parentFile
      if (dir == null) {
        return
      }
      dirs[name] = dir
      List<?> targets = pkg['targets'] instanceof List
          ? (List<?>) pkg['targets']
          : Collections.emptyList()
      if (targets.any { Object t -> isDoctestableTarget(t) }) {
        doctests.add(name)
      }
      if (hasFeatures(pkg) && targets.any { Object t -> isLibraryTarget(t) }) {
        featureLibs.add(name)
      }
    }
    return new CargoWorkspace(dirs, doctests, featureLibs)
  }
}
