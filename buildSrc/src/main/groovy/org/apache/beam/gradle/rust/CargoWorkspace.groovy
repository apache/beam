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
 * Member crates of the Cargo workspace and which crates have targets with doctests enabled.
 *
 * <p>Tasks load this metadata at execution time from {@code cargo metadata --no-deps
 * --format-version 1} so Java-only builds can configure {@code :sdks:rust} without a Rust
 * toolchain installed.
 */
@CompileStatic
class CargoWorkspace {

  /** The directory of each member crate, by package name. */
  final Map<String, File> crateDir
  /** Member package names in sorted order. */
  final List<String> packages
  /** Member packages that have at least one target with doctests enabled. */
  private final Set<String> doctestPackages

  @PackageScope
  CargoWorkspace(Map<String, File> crateDirs, Collection<String> doctestPkgs) {
    List<String> sortedNames = crateDirs.keySet().toList().sort()
    Map<String, File> orderedDirs = new LinkedHashMap<>()
    sortedNames.each { String name -> orderedDirs[name] = crateDirs[name] }
    crateDir = Collections.unmodifiableMap(orderedDirs)
    packages = Collections.unmodifiableList(sortedNames)
    doctestPackages = Collections.unmodifiableSet(new LinkedHashSet<String>(doctestPkgs))
  }

  /** Returns whether {@code pkg} has a target that accepts {@code cargo test --doc}. */
  boolean hasDoctests(String pkg) {
    return pkg in doctestPackages
  }

  /** Returns whether at least one workspace crate outside {@code excluded} accepts {@code cargo test --doc}. */
  boolean hasAnyDoctests(Collection<String> excluded) {
    return doctestPackages.any { String pkg -> !(pkg in excluded) }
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

  /** Parses {@code cargo metadata --no-deps --format-version 1} JSON into a {@link CargoWorkspace}. */
  static CargoWorkspace fromMetadataJson(String rawJson) {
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
    Map<?, ?> root = (Map<?, ?>) parsed
    Set<String> memberIds = null
    if (root['workspace_members'] instanceof List) {
      memberIds = ((List<?>) root['workspace_members'])
          .findAll { Object id -> id != null }
          .collect { Object id -> id.toString() } as Set<String>
    }
    List<?> rawPackages = root['packages'] instanceof List
        ? (List<?>) root['packages']
        : Collections.emptyList()
    Map<String, File> dirs = new LinkedHashMap<>()
    Set<String> doctests = new LinkedHashSet<>()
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
      boolean hasDoc = targets.any { Object t ->
        t instanceof Map && Boolean.TRUE == ((Map<?, ?>) t)['doctest']
      }
      if (hasDoc) {
        doctests.add(name)
      }
    }
    return new CargoWorkspace(dirs, doctests)
  }
}
