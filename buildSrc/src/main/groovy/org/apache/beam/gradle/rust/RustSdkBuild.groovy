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

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import java.util.regex.Pattern
import javax.inject.Inject
import org.gradle.api.Action
import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.Project
import org.gradle.api.file.ConfigurableFileTree
import org.gradle.api.provider.Provider
import org.gradle.api.services.BuildService
import org.gradle.api.services.BuildServiceParameters
import org.gradle.api.services.BuildServiceSpec
import org.gradle.api.tasks.Exec
import org.gradle.api.tasks.TaskProvider
import org.gradle.process.ExecOperations
import org.gradle.process.ExecSpec

/** The settings that the task groups of the Rust SDK build share. */
@CompileStatic
class RustSdkBuild {

  /** Serializes tasks that invoke Cargo against the shared target directory. */
  abstract static class RustCargoLockService implements BuildService<BuildServiceParameters.None> {}

  /** Base task that runs Cargo commands with injected {@link ExecOperations}. */
  abstract static class CargoExecTask extends DefaultTask {
    @Inject
    abstract ExecOperations getExecOps()

    void execCargo(File workingDir, Map<String, String> env, List<String> cmd) {
      execOps.exec({ ExecSpec spec ->
        spec.workingDir(workingDir)
        spec.environment(env)
        spec.commandLine(cmd)
      } as Action<ExecSpec>)
    }
  }

  final Project project
  private final RustSdkExtension extension
  final BeamVersions versions
  /** Limits concurrent Cargo commands on the shared target directory to one. */
  final Provider<RustCargoLockService> cargoLock
  /** The root of the Cargo workspace. */
  final File rustDir
  final CargoWorkspace workspace

  /** The crate of {@code -Ppkg=<crate>}, or null for the workspace. */
  final String selectedPkg
  /** Whether {@code -PonlyFeatures} was passed without {@code -Ppkg}. */
  final boolean onlyFeaturesWithoutPkg
  final List<String> workspaceScope = ['--workspace']
  final List<String> featureScope
  /** The cargo arguments that select the crate of {@code -Ppkg}, or the workspace. */
  final List<String> cargoScope
  /** The arguments of {@code -PtestArgs="<args>"}, which go to the test binary after {@code --}. */
  final List<String> testArgs
  /** Optional {@code cargo-nextest} filterset expression of {@code -PnextestFilter="<expr>"}. */
  final String nextestFilter
  /** With {@code --continue}, Cargo and nextest run all matching tests and report all failures. */
  final List<String> noFailFast

  @PackageScope
  RustSdkBuild(Project project, RustSdkExtension extension) {
    this.project = project
    this.extension = extension
    versions = new BeamVersions(project)
    cargoLock = project.gradle.sharedServices.registerIfAbsent(
        "rustCargoLock_${project.path.replace(':', '_')}".toString(),
        RustCargoLockService.class,
        { BuildServiceSpec<BuildServiceParameters.None> spec ->
          spec.maxParallelUsages.set(1)
        } as Action<BuildServiceSpec<BuildServiceParameters.None>>)
    rustDir = new File(project.rootDir, 'sdks/rust')

    Object rawPkg = project.hasProperty('pkg')
        ? project.property('pkg')
        : (project.hasProperty('package') ? project.property('package') : null)
    selectedPkg = rawPkg != null ? rawPkg.toString().trim() : null
    boolean hasOnlyFeatures = project.hasProperty('onlyFeatures')
    String onlyFeatures = hasOnlyFeatures ? (project.property('onlyFeatures')?.toString() ?: '').trim() : null
    onlyFeaturesWithoutPkg = hasOnlyFeatures && selectedPkg == null
    featureScope = (selectedPkg != null && hasOnlyFeatures)
        ? (onlyFeatures.isEmpty()
            ? ['--no-default-features']
            : ['--no-default-features', '--features', onlyFeatures])
        : new ArrayList<String>()
    cargoScope = (selectedPkg != null ? ['-p', selectedPkg] : workspaceScope) + featureScope
    testArgs = project.findProperty('testArgs')?.toString()?.tokenize() ?: new ArrayList<String>()
    String rawFilter = project.findProperty('nextestFilter')?.toString()?.trim()
    nextestFilter = rawFilter ? rawFilter : null
    noFailFast = project.gradle.startParameter.continueOnFailure
        ? ['--no-fail-fast'] : new ArrayList<String>()

    ConfigurableFileTree memberTomls = project.fileTree(rustDir)
    memberTomls.include('**/Cargo.toml')
    memberTomls.exclude('Cargo.toml', 'target/**', 'container/**', 'build/**', 'examples/build/**')
    workspace = new CargoWorkspace(memberTomls.files)
  }

  /** Checks {@code -Ppkg} and {@code -PonlyFeatures} at task execution time. */
  void validateScope() {
    if (onlyFeaturesWithoutPkg) {
      throw new GradleException("'-PonlyFeatures' requires '-Ppkg=<crate>'")
    }
    if (selectedPkg != null) {
      if (selectedPkg.isEmpty()) {
        throw new GradleException("Empty Rust workspace package in '-Ppkg'. " +
            "Available packages: ${workspace.packages.join(', ')}")
      }
      if (!workspace.crateDir.containsKey(selectedPkg)) {
        throw new GradleException("Unknown Rust workspace package '${selectedPkg}'. " +
            "Available packages: ${workspace.packages.join(', ')}")
      }
    }
  }

  /** Registers an Exec task that runs {@code cargo <args>} in the workspace root. */
  TaskProvider<Exec> cargoTask(
      String name, String taskGroup, String text, List<String> args, boolean usesCargoLock = true) {
    Map<String, String> env = versions.cargoEnv()
    return project.tasks.register(name, Exec) { Exec task ->
      task.group = taskGroup
      task.description = text
      task.workingDir(rustDir)
      task.environment(env)
      task.commandLine(['cargo'] + args)
      // Cargo owns incremental rebuild checks and target/state tracking.
      task.outputs.upToDateWhen { false }
      if (usesCargoLock) {
        task.usesService(cargoLock)
      }
    }
  }

  /** Returns configured benchmark crate names in sorted order. */
  List<String> benchmarkPackages() {
    return extension.benchmarkPackages.get().toList().sort()
  }

  /** Returns {@code --exclude <pkg>} flags for every configured benchmark crate in sorted order. */
  List<String> benchmarkExcludes() {
    return benchmarkPackages().collectMany { String pkg -> ['--exclude', pkg] }
  }

  /** A file in the build directory of the project. */
  File buildFile(String path) {
    return new File(project.layout.buildDirectory.get().asFile, path)
  }

  /** Returns whether {@code osName} identifies Windows (excluding Darwin). */
  static boolean isWindowsOs(String osName) {
    String lowerOs = (osName ?: '').toLowerCase(Locale.ROOT)
    return !lowerOs.contains('darwin') && lowerOs.contains('win')
  }

  /** Resolves {@code path} against {@code baseDir} unless it is already absolute. */
  @PackageScope
  static File resolveFile(File baseDir, String path) {
    File f = new File(path)
    return f.isAbsolute() ? f : new File(baseDir, path)
  }

  /** Returns the matching key and value for {@code name} in {@code env}, case-insensitively on Windows. */
  static Map.Entry<String, String> lookupEnvEntry(Map<String, String> env, String name, boolean isWindows) {
    if (!isWindows) {
      return env.containsKey(name) ? new AbstractMap.SimpleImmutableEntry<>(name, env[name]) : null
    }
    for (Map.Entry<String, String> entry : env.entrySet()) {
      if (entry.key != null && entry.key.equalsIgnoreCase(name)) {
        return entry
      }
    }
    return null
  }

  /** Returns the value of {@code name} from {@code env}, matching case-insensitively on Windows. */
  static String lookupEnv(Map<String, String> env, String name, boolean isWindows) {
    return lookupEnvEntry(env, name, isWindows)?.value
  }

  /**
   * Returns whether {@code cargo-<subcommand>} is installed in {@code CARGO_HOME/bin} or on
   * {@code PATH}, matching Cargo's subcommand search order.
   */
  static boolean isCargoSubcommandAvailable(
      String subcommand,
      File rustDir,
      Map<String, String> env = System.getenv(),
      String osName = System.getProperty('os.name') ?: '',
      String userHome = System.getProperty('user.home') ?: '') {
    boolean isWindows = isWindowsOs(osName)
    String exeName = isWindows ? "cargo-${subcommand}.exe" : "cargo-${subcommand}"
    List<File> searchDirs = []

    String cargoHomeRaw = lookupEnv(env, 'CARGO_HOME', isWindows)
    if (cargoHomeRaw) {
      searchDirs.add(new File(resolveFile(rustDir, cargoHomeRaw), 'bin'))
    } else {
      String home = isWindows
          ? (lookupEnv(env, 'USERPROFILE', true) ?: (userHome ?: lookupEnv(env, 'HOME', true)))
          : (lookupEnv(env, 'HOME', false) ?: (userHome ?: lookupEnv(env, 'USERPROFILE', false)))
      if (home) {
        searchDirs.add(new File(new File(home, '.cargo'), 'bin'))
      }
    }

    String rawPath = lookupEnv(env, 'PATH', isWindows)
    if (rawPath) {
      String pathSep = isWindows ? ';' : ':'
      rawPath.split(Pattern.quote(pathSep)).each { String entry ->
        String cleaned = entry.trim()
        if (isWindows && cleaned.length() >= 2 && cleaned.startsWith('"') && cleaned.endsWith('"')) {
          cleaned = cleaned.substring(1, cleaned.length() - 1)
        }
        if (!cleaned.isEmpty()) {
          searchDirs.add(resolveFile(rustDir, cleaned))
        }
      }
    }

    return searchDirs.any { File dir ->
      File candidate = new File(dir, exeName)
      return candidate.isFile() && candidate.canExecute()
    }
  }

  /** Builds the environment map for Rust test commands, preserving {@code JAVA_HOME}. */
  static Map<String, String> testEnvironment(
      BeamVersions versions,
      Map<String, String> parentEnv = System.getenv(),
      String javaHomeProp = System.getProperty('java.home'),
      boolean isWindows = isWindowsOs(System.getProperty('os.name'))) {
    Map<String, String> env = new LinkedHashMap<>(versions.cargoEnv())
    String javaHome = lookupEnv(parentEnv, 'JAVA_HOME', isWindows) ?: javaHomeProp
    if (javaHome) {
      env.put('JAVA_HOME', javaHome)
    }
    return env
  }
}
