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
package org.apache.beam.gradle.rust.workspace

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import java.util.function.Supplier
import org.apache.beam.gradle.rust.CargoWorkspace
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.GradleException
import org.gradle.api.Task
import org.gradle.api.provider.Provider

/**
 * The test tasks: {@code testWorkspace}, {@code testDoctests}, and {@code test}.
 *
 * <p>{@code testWorkspace} runs workspace tests with {@code cargo-nextest} when installed, falling
 * back to {@code cargo test --tests}. {@code testDoctests} runs {@code cargo test --doc}.
 */
@CompileStatic
class RustTestTasks {

  /** Clean, format, lint, and build tasks that must finish before running tests in the same invocation. */
  private static final List<String> PRE_TEST_TASKS = [
    'clean',
    'cleanWorkspace',
    'cleanSdk',
    'fmt',
    'fmtCheck',
    'clippyFix',
    'clippy',
    'rustdocCheck',
    'checkFeatures',
    'clippyLintReport',
    'buildWorkspace',
  ]

  /** Standard libtest flags that {@code cargo nextest run} accepts after {@code --}. */
  private static final Set<String> NEXTEST_COMPATIBLE_FLAGS =
      Collections.unmodifiableSet(
          ['--nocapture', '--exact', '--ignored', '--include-ignored', '--skip'] as Set)

  static void register(RustSdkBuild build) {
    registerTestWorkspace(build)
    registerTestDoctests(build)
    registerTest(build)
  }

  private static Integer parsePositiveIntOrNull(String raw) {
    if (!raw.matches(/\d+/)) {
      return null
    }
    try {
      int value = Integer.parseInt(raw)
      return value >= 1 ? value : null
    } catch (NumberFormatException ignored) {
      return null
    }
  }

  /** Parses {@code -PtestConcurrency}, returning null when unset and rejecting non-positive values. */
  @PackageScope
  static Integer parseTestConcurrency(Object rawProp) {
    if (rawProp == null) {
      return null
    }
    String raw = rawProp.toString().trim()
    Integer concurrency = parsePositiveIntOrNull(raw)
    if (concurrency == null) {
      throw new GradleException(
          "Invalid -PtestConcurrency='${raw}': expected a positive integer")
    }
    return concurrency
  }

  /** Parses {@code -PtestRunner}, accepting {@code auto} (default), {@code nextest}, or {@code cargo}. */
  @PackageScope
  static String parseTestRunner(Object rawProp) {
    if (rawProp == null) {
      return 'auto'
    }
    String mode = rawProp.toString().trim().toLowerCase(Locale.ROOT)
    if (!(mode in ['auto', 'nextest', 'cargo'])) {
      throw new GradleException(
          "Invalid -PtestRunner='${rawProp}': expected 'auto', 'nextest', or 'cargo'")
    }
    return mode
  }

  /** Returns {@code -PtestArgs} flags that {@code cargo nextest run --} does not emulate. */
  @PackageScope
  static List<String> incompatibleNextestTestArgs(List<String> testArgs) {
    return testArgs.findAll { String arg ->
      arg.startsWith('-') && !(arg in NEXTEST_COMPATIBLE_FLAGS) && !arg.startsWith('--skip=')
    }
  }

  /** Returns whether the {@code CI} environment variable marks a CI build. */
  @PackageScope
  static boolean isCiEnv(
      Map<String, String> env = System.getenv(),
      boolean isWindows = RustSdkBuild.isWindowsOs(System.getProperty('os.name'))) {
    String raw = RustSdkBuild.lookupEnv(env, 'CI', isWindows)?.trim()
    return raw && !raw.equalsIgnoreCase('false') && raw != '0'
  }

  /** Returns the JUnit XML path written by {@code cargo nextest run --profile ci}. */
  @PackageScope
  static File ciJunitReportFile(
      File rustDir,
      Map<String, String> env = System.getenv(),
      boolean isWindows = RustSdkBuild.isWindowsOs(System.getProperty('os.name'))) {
    String rawTargetDir = RustSdkBuild.lookupEnv(env, 'CARGO_TARGET_DIR', isWindows)?.trim()
    File targetDir
    if (rawTargetDir) {
      File candidate = new File(rawTargetDir)
      targetDir = candidate.isAbsolute() ? candidate : new File(rustDir, rawTargetDir)
    } else {
      targetDir = new File(rustDir, 'target')
    }
    return new File(targetDir, 'nextest/ci/junit.xml')
  }

  /** Decides whether to run {@code cargo-nextest} or fall back to {@code cargo test}. */
  @PackageScope
  static boolean shouldUseNextest(
      String runnerMode, boolean nextestAvailable, String nextestFilter, List<String> testArgs) {
    if (runnerMode == 'cargo') {
      if (nextestFilter != null) {
        throw new GradleException(
            '-PnextestFilter requires cargo-nextest (cannot combine with -PtestRunner=cargo)')
      }
      return false
    }
    List<String> incompatibleArgs = incompatibleNextestTestArgs(testArgs)
    if (runnerMode == 'nextest') {
      if (!nextestAvailable) {
        throw new GradleException(
            'cargo-nextest requested with -PtestRunner=nextest, ' +
                'but `cargo nextest --version` failed')
      }
      if (!incompatibleArgs.isEmpty()) {
        throw new GradleException(
            "Unsupported -PtestArgs flag(s) for cargo-nextest: ${incompatibleArgs.join(', ')}. " +
                'Use -PtestRunner=cargo for libtest flags that cargo-nextest does not emulate.')
      }
      return true
    }
    if (nextestFilter != null) {
      if (!nextestAvailable) {
        throw new GradleException(
            '-PnextestFilter requires cargo-nextest, ' +
                'but `cargo nextest --version` failed')
      }
      if (!incompatibleArgs.isEmpty()) {
        throw new GradleException(
            "Unsupported -PtestArgs flag(s) for cargo-nextest with -PnextestFilter: " +
                "${incompatibleArgs.join(', ')}. Remove -PnextestFilter or drop the unsupported flag(s).")
      }
      return true
    }
    return nextestAvailable && incompatibleArgs.isEmpty()
  }

  private static List<String> withCargoTestThreads(List<String> testArgs, Integer testConcurrency) {
    List<String> trailing = new ArrayList<>(testArgs)
    if (testConcurrency != null &&
        !trailing.any { String arg -> arg == '--test-threads' || arg.startsWith('--test-threads=') }) {
      trailing.add("--test-threads=${testConcurrency}".toString())
    }
    return trailing
  }

  /** Builds the {@code cargo nextest run} or {@code cargo test --tests} command for {@code testWorkspace}. */
  @PackageScope
  static List<String> buildTestCommand(
      boolean useNextest,
      boolean useCiProfile,
      String selectedPkg,
      List<String> workspaceScope,
      List<String> benchmarkExcludes,
      List<String> featureScope,
      String nextestFilter,
      List<String> noFailFast,
      Integer testConcurrency,
      List<String> testArgs) {
    List<String> scope = selectedPkg != null
        ? (['-p', selectedPkg] + featureScope)
        : (workspaceScope + benchmarkExcludes)
    if (useNextest) {
      List<String> cmd = ['cargo', 'nextest', 'run']
      if (useCiProfile) {
        // CI profile enables JUnit XML output and sets fail-fast = false.
        cmd.addAll(['--profile', 'ci'])
      }
      cmd.addAll(scope)
      if (nextestFilter != null) {
        cmd.addAll(['-E', nextestFilter])
      }
      // Succeed when a selected crate (for example apache-beam-model) has no unit or integration tests.
      cmd.add('--no-tests=pass')
      cmd.addAll(noFailFast)
      if (testConcurrency != null) {
        cmd.add("--test-threads=${testConcurrency}".toString())
      }
      if (!testArgs.isEmpty()) {
        cmd.add('--')
        cmd.addAll(testArgs)
      }
      return cmd
    }
    // Use --tests because testDoctests runs documentation tests separately.
    List<String> cmd = ['cargo', 'test'] + scope + ['--tests'] + noFailFast
    List<String> trailing = withCargoTestThreads(testArgs, testConcurrency)
    if (!trailing.isEmpty()) {
      cmd.add('--')
      cmd.addAll(trailing)
    }
    return cmd
  }

  /** Builds the {@code cargo test --doc} command for {@code testDoctests}. */
  @PackageScope
  static List<String> buildDoctestCommand(
      String selectedPkg,
      List<String> workspaceScope,
      List<String> benchmarkExcludes,
      List<String> featureScope,
      List<String> noFailFast,
      Integer testConcurrency,
      List<String> testArgs) {
    List<String> scope = selectedPkg != null
        ? (['-p', selectedPkg] + featureScope)
        : (workspaceScope + benchmarkExcludes)
    List<String> cmd = ['cargo', 'test', '--doc'] + scope + noFailFast
    List<String> trailing = withCargoTestThreads(testArgs, testConcurrency)
    if (!trailing.isEmpty()) {
      cmd.add('--')
      cmd.addAll(trailing)
    }
    return cmd
  }

  /** Returns whether {@code testDoctests} should run, loading workspace metadata only when needed. */
  @PackageScope
  static boolean shouldRunDoctests(
      String nextestFilter,
      String selectedPkg,
      boolean onlyFeaturesWithoutPkg,
      Object rawTestConcurrency,
      Supplier<CargoWorkspace> workspaceSupplier,
      Collection<String> benchmarkPackages) {
    boolean invalidConcurrency = rawTestConcurrency != null &&
        parsePositiveIntOrNull(rawTestConcurrency.toString().trim()) == null
    if (onlyFeaturesWithoutPkg || invalidConcurrency) {
      // Run doLast on invalid options so task execution reports the error.
      return true
    }
    if (selectedPkg == null && nextestFilter != null) {
      return false
    }
    CargoWorkspace workspace = workspaceSupplier.get()
    if (selectedPkg != null && !workspace.crateDir.containsKey(selectedPkg)) {
      // Run doLast on invalid packages so validateScope reports the error.
      return true
    }
    if (nextestFilter != null) {
      return false
    }
    if (selectedPkg != null) {
      return workspace.hasDoctests(selectedPkg)
    }
    return workspace.hasAnyDoctests(benchmarkPackages)
  }

  /** Registers {@code testWorkspace} to run unit and integration tests with nextest or cargo test. */
  private static void registerTestWorkspace(RustSdkBuild build) {
    Provider<String> testConcurrencyProp = build.providers.gradleProperty('testConcurrency')
    Provider<String> testRunnerProp = build.providers.gradleProperty('testRunner')
    build.project.tasks.register('testWorkspace', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Run Rust unit and integration tests with cargo-nextest (falls back to cargo test)'
      task.usesService(build.cargoLock)
      task.mustRunAfter(PRE_TEST_TASKS)
      task.outputs.upToDateWhen { false }
      task.doLast {
        boolean ciEnv = isCiEnv(build.parentEnv, build.windowsOs)
        if (ciEnv) {
          // Delete any stale JUnit report before validation so early failures never publish an earlier run.
          ciJunitReportFile(build.rustDir, build.parentEnv, build.windowsOs).delete()
        }
        build.validateScope(task.execOps)
        Integer testConcurrency = parseTestConcurrency(testConcurrencyProp.orNull)
        String runnerMode = parseTestRunner(testRunnerProp.orNull)
        Map<String, String> procEnv = RustSdkBuild.testEnvironment(
            build.versions, build.parentEnv, System.getProperty('java.home'), build.windowsOs)
        boolean nextestAvailable = runnerMode != 'cargo' &&
            RustSdkBuild.isCargoSubcommandAvailable(task.execOps, 'nextest', build.rustDir, procEnv)
        boolean useNextest = shouldUseNextest(runnerMode, nextestAvailable, build.nextestFilter, build.testArgs)
        if (!useNextest && runnerMode == 'auto') {
          if (!nextestAvailable) {
            task.logger.lifecycle(
                'cargo-nextest not found; falling back to cargo test ' +
                    '(install cargo-nextest for parallel cross-crate test execution)')
          } else {
            List<String> unsupported = incompatibleNextestTestArgs(build.testArgs)
            task.logger.lifecycle(
                "Falling back to cargo test because -PtestArgs contains flag(s) not supported by " +
                    "cargo-nextest: ${unsupported.join(', ')}")
          }
        }
        boolean useCiProfile = useNextest && ciEnv && new File(build.rustDir, '.config/nextest.toml').isFile()
        List<String> cmd = buildTestCommand(
            useNextest,
            useCiProfile,
            build.selectedPkg,
            build.workspaceScope,
            build.benchmarkExcludes(),
            build.featureScope,
            build.nextestFilter,
            build.noFailFast,
            testConcurrency,
            build.testArgs)
        task.execCargo(build.rustDir, procEnv, cmd)
      }
    }
  }

  /** Registers {@code testDoctests} to run {@code cargo test --doc} when matching crates have doctests. */
  private static void registerTestDoctests(RustSdkBuild build) {
    Provider<String> testConcurrencyProp = build.providers.gradleProperty('testConcurrency')
    build.project.tasks.register('testDoctests', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Run Rust documentation tests (cargo test --doc)'
      task.usesService(build.cargoLock)
      task.mustRunAfter(PRE_TEST_TASKS)
      task.mustRunAfter('testWorkspace')
      task.onlyIf {
        shouldRunDoctests(
            build.nextestFilter,
            build.selectedPkg,
            build.onlyFeaturesWithoutPkg,
            testConcurrencyProp.orNull,
            { build.workspace(task.execOps) } as Supplier<CargoWorkspace>,
            build.benchmarkPackages())
      }
      task.outputs.upToDateWhen { false }
      task.doLast {
        build.validateScope(task.execOps)
        Integer testConcurrency = parseTestConcurrency(testConcurrencyProp.orNull)
        List<String> cmd = buildDoctestCommand(
            build.selectedPkg,
            build.workspaceScope,
            build.benchmarkExcludes(),
            build.featureScope,
            build.noFailFast,
            testConcurrency,
            build.testArgs)
        Map<String, String> procEnv = RustSdkBuild.testEnvironment(
            build.versions, build.parentEnv, System.getProperty('java.home'), build.windowsOs)
        task.execCargo(build.rustDir, procEnv, cmd)
      }
    }
  }

  /** Registers the {@code test} lifecycle task that runs {@code testWorkspace} and {@code testDoctests}. */
  private static void registerTest(RustSdkBuild build) {
    build.project.tasks.register('test') { Task task ->
      task.group = 'Verification'
      task.description = 'Run tests (workspace or -Ppkg=<crate>; -PnextestFilter=<expr> for nextest filtersets; ' +
          '-PtestArgs=<args> after --; -PtestConcurrency=<n>; -PtestRunner=auto|nextest|cargo; --continue)'
      task.dependsOn('testWorkspace', 'testDoctests')
    }
  }
}
