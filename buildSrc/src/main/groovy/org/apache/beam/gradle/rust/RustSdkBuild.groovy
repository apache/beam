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
import javax.inject.Inject
import org.gradle.api.Action
import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.Project
import org.gradle.api.provider.Provider
import org.gradle.api.provider.ProviderFactory
import org.gradle.api.services.BuildService
import org.gradle.api.services.BuildServiceParameters
import org.gradle.api.services.BuildServiceSpec
import org.gradle.api.tasks.Exec
import org.gradle.api.tasks.TaskProvider
import org.gradle.process.ExecOperations
import org.gradle.process.ExecResult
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
  final ProviderFactory providers
  final Map<String, String> parentEnv
  final boolean windowsOs
  private final RustSdkExtension extension
  final BeamVersions versions
  /** Limits concurrent Cargo commands on the shared target directory to one. */
  final Provider<RustCargoLockService> cargoLock
  /** The root of the Cargo workspace. */
  final File rustDir
  private CargoWorkspace cachedWorkspace

  /** The crate of {@code -Ppkg=<crate>}, or null for the workspace. */
  final String selectedPkg
  /** True when the caller passes {@code -PonlyFeatures} without {@code -Ppkg}. */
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
  RustSdkBuild(
      Project project,
      RustSdkExtension extension,
      CargoWorkspace preloadedWorkspace = null,
      ProviderFactory providers = project.providers,
      Map<String, String> parentEnv = System.getenv(),
      boolean windowsOs = isWindowsOs(System.getProperty('os.name'))) {
    this.project = project
    this.providers = providers
    this.parentEnv = parentEnv
    this.windowsOs = windowsOs
    this.extension = extension
    this.cachedWorkspace = preloadedWorkspace
    versions = new BeamVersions(project, providers)
    cargoLock = project.gradle.sharedServices.registerIfAbsent(
        "rustCargoLock_${project.path.replace(':', '_')}".toString(),
        RustCargoLockService.class,
        { BuildServiceSpec<BuildServiceParameters.None> spec ->
          spec.maxParallelUsages.set(1)
        } as Action<BuildServiceSpec<BuildServiceParameters.None>>)
    rustDir = new File(project.rootDir, 'sdks/rust')

    Provider<String> pkgProp = providers.gradleProperty('pkg')
    Provider<String> packageProp = providers.gradleProperty('package')
    String rawPkg = pkgProp.isPresent() ? pkgProp.get() : packageProp.orNull
    selectedPkg = rawPkg != null ? rawPkg.trim() : null

    Provider<String> onlyFeaturesProp = providers.gradleProperty('onlyFeatures')
    boolean hasOnlyFeatures = onlyFeaturesProp.isPresent()
    String onlyFeatures = hasOnlyFeatures ? onlyFeaturesProp.get().trim() : null
    onlyFeaturesWithoutPkg = hasOnlyFeatures && selectedPkg == null
    featureScope = (selectedPkg != null && hasOnlyFeatures)
        ? (onlyFeatures.isEmpty()
            ? ['--no-default-features']
            : ['--no-default-features', '--features', onlyFeatures])
        : new ArrayList<String>()
    cargoScope = (selectedPkg != null ? ['-p', selectedPkg] : workspaceScope) + featureScope
    testArgs = providers.gradleProperty('testArgs').orNull?.tokenize() ?: new ArrayList<String>()
    String rawFilter = providers.gradleProperty('nextestFilter').orNull?.trim()
    nextestFilter = rawFilter ? rawFilter : null
    noFailFast = project.gradle.startParameter.continueOnFailure
        ? ['--no-fail-fast'] : new ArrayList<String>()
  }

  /**
   * Loads and caches workspace metadata from {@code cargo metadata --no-deps --format-version 1}.
   */
  synchronized CargoWorkspace workspace(ExecOperations execOps) {
    if (cachedWorkspace == null) {
      cachedWorkspace = CargoWorkspace.load(execOps, rustDir, versions.cargoEnv())
    }
    return cachedWorkspace
  }

  /** Checks {@code -Ppkg} and {@code -PonlyFeatures} at task execution time. */
  void validateScope(ExecOperations execOps) {
    if (onlyFeaturesWithoutPkg) {
      throw new GradleException("'-PonlyFeatures' requires '-Ppkg=<crate>'")
    }
    if (selectedPkg != null) {
      CargoWorkspace ws = workspace(execOps)
      if (selectedPkg.isEmpty()) {
        throw new GradleException("Empty Rust workspace package in '-Ppkg'. " +
            "Available packages: ${ws.packages.join(', ')}")
      }
      if (!ws.crateDir.containsKey(selectedPkg)) {
        throw new GradleException("Unknown Rust workspace package '${selectedPkg}'. " +
            "Available packages: ${ws.packages.join(', ')}")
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
      // Always invoke Cargo so Cargo owns incremental rebuild checks and target state.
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

  /** Returns whether {@code cargo <subcommand> --version} exits with status 0 in {@code rustDir}. */
  static boolean isCargoSubcommandAvailable(
      ExecOperations execOps, String subcommand, File rustDir, Map<String, String> env) {
    ByteArrayOutputStream output = new ByteArrayOutputStream()
    ExecResult result = execOps.exec({ ExecSpec spec ->
      spec.workingDir(rustDir)
      spec.environment(env)
      spec.commandLine('cargo', subcommand, '--version')
      spec.standardOutput = output
      spec.errorOutput = output
      spec.ignoreExitValue = true
    } as Action<ExecSpec>)
    return result.exitValue == 0
  }

  /**
   * Builds the environment map for Rust test commands.
   *
   * <p>Keeps {@code JAVA_HOME} from the parent environment when set so the active JVM does not
   * change. Falls back to Gradle's {@code java.home} only when {@code JAVA_HOME} is unset, so Rust
   * tests that launch Java expansion services can find {@code java}.
   */
  static Map<String, String> testEnvironment(
      BeamVersions versions,
      Map<String, String> parentEnv = System.getenv(),
      String javaHomeProp = System.getProperty('java.home'),
      boolean isWindows = isWindowsOs(System.getProperty('os.name'))) {
    Map<String, String> env = new LinkedHashMap<>(versions.cargoEnv())
    String javaHome = lookupEnv(parentEnv, 'JAVA_HOME', isWindows)?.trim() ?: javaHomeProp?.trim()
    if (javaHome) {
      env.put('JAVA_HOME', javaHome)
    }
    return env
  }
}
