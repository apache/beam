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
import org.apache.beam.gradle.rust.CargoWorkspace
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.GradleException
import org.gradle.api.Task

/**
 * The test tasks: {@code testWorkspace}, {@code testDoctests}, and {@code test}.
 *
 * <p>{@code testWorkspace} runs workspace tests with {@code cargo-nextest} when installed, falling
 * back to {@code cargo test --tests}. {@code testDoctests} runs {@code cargo test --doc}.
 */
@CompileStatic
class RustTestTasks {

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

  /** Standard libtest flags emulated by {@code cargo nextest run} after {@code --}. */
  private static final Set<String> NEXTEST_COMPATIBLE_FLAGS =
      Collections.unmodifiableSet(['--nocapture', '--exact', '--ignored', '--include-ignored', '--skip'] as Set)

  static void register(RustSdkBuild build) {
    registerTestWorkspace(build)
    registerTestDoctests(build)
    registerTest(build)
  }

  /** Parses {@code -PtestConcurrency}, returning null when unset and rejecting non-positive values. */
  @PackageScope
  static Integer parseTestConcurrency(Object rawProp) {
    if (rawProp == null) {
      return null
    }
    String raw = rawProp.toString().trim()
    int concurrency
    try {
      concurrency = Integer.parseInt(raw)
    } catch (NumberFormatException e) {
      throw new GradleException(
          "Invalid -PtestConcurrency='${raw}': expected a positive integer", e)
    }
    if (concurrency < 1) {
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

  /** Returns whether every {@code -PtestArgs} token is accepted by {@code cargo nextest run --}. */
  @PackageScope
  static boolean areTestArgsNextestCompatible(List<String> testArgs) {
    return testArgs.every { String arg ->
      !arg.startsWith('-') || arg in NEXTEST_COMPATIBLE_FLAGS || arg.startsWith('--skip=')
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
    if (runnerMode == 'nextest') {
      if (!nextestAvailable) {
        throw new GradleException(
            'cargo-nextest requested with -PtestRunner=nextest, ' +
                'but cargo-nextest was not found on PATH or in CARGO_HOME/bin')
      }
      return true
    }
    if (nextestFilter != null) {
      if (!nextestAvailable) {
        throw new GradleException(
            '-PnextestFilter requires cargo-nextest, ' +
                'but cargo-nextest was not found on PATH or in CARGO_HOME/bin')
      }
      return true
    }
    return nextestAvailable && areTestArgsNextestCompatible(testArgs)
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
        cmd.addAll(['--profile', 'ci'])
      }
      cmd.addAll(scope)
      if (nextestFilter != null) {
        cmd.addAll(['-E', nextestFilter])
      }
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

  /** Returns whether {@code testDoctests} should run for the selected scope and options. */
  static boolean shouldRunDoctests(
      String nextestFilter,
      String selectedPkg,
      boolean onlyFeaturesWithoutPkg,
      CargoWorkspace workspace,
      Collection<String> benchmarkPackages) {
    if (onlyFeaturesWithoutPkg || (selectedPkg != null && !workspace.crateDir.containsKey(selectedPkg))) {
      // Run doLast on invalid options or packages so validateScope reports the error.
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

  private static void registerTestWorkspace(RustSdkBuild build) {
    build.project.tasks.register('testWorkspace', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Run Rust unit and integration tests with cargo-nextest (falls back to cargo test)'
      task.usesService(build.cargoLock)
      task.mustRunAfter(PRE_TEST_TASKS)
      task.outputs.upToDateWhen { false }
      task.doLast {
        build.validateScope()
        Integer testConcurrency = parseTestConcurrency(build.project.findProperty('testConcurrency'))
        String runnerMode = parseTestRunner(build.project.findProperty('testRunner'))
        boolean nextestAvailable = RustSdkBuild.isCargoSubcommandAvailable('nextest', build.rustDir)
        boolean useNextest = shouldUseNextest(runnerMode, nextestAvailable, build.nextestFilter, build.testArgs)
        if (!useNextest && runnerMode == 'auto' && !nextestAvailable) {
          task.logger.lifecycle(
              'cargo-nextest not found; falling back to cargo test ' +
                  '(install cargo-nextest for parallel cross-crate test execution)')
        }
        boolean useCiProfile = useNextest && isCiEnv() && new File(build.rustDir, '.config/nextest.toml').isFile()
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
        task.execCargo(build.rustDir, RustSdkBuild.testEnvironment(build.versions), cmd)
      }
    }
  }

  private static void registerTestDoctests(RustSdkBuild build) {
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
            build.workspace,
            build.benchmarkPackages())
      }
      task.outputs.upToDateWhen { false }
      task.doLast {
        build.validateScope()
        Integer testConcurrency = parseTestConcurrency(build.project.findProperty('testConcurrency'))
        List<String> cmd = buildDoctestCommand(
            build.selectedPkg,
            build.workspaceScope,
            build.benchmarkExcludes(),
            build.featureScope,
            build.noFailFast,
            testConcurrency,
            build.testArgs)
        task.execCargo(build.rustDir, RustSdkBuild.testEnvironment(build.versions), cmd)
      }
    }
  }

  private static void registerTest(RustSdkBuild build) {
    build.project.tasks.register('test') { Task task ->
      task.group = 'Verification'
      task.description = 'Run tests (workspace or -Ppkg=<crate>; -PnextestFilter=<expr> for nextest filtersets; ' +
          '-PtestArgs=<args> after --; -PtestConcurrency=<n>; -PtestRunner=auto|nextest|cargo; --continue)'
      task.dependsOn('testWorkspace', 'testDoctests')
      task.doFirst { build.validateScope() }
    }
  }
}
