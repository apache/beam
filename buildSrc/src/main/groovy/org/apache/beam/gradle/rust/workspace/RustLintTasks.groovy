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

import groovy.json.JsonException
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import java.util.function.Supplier
import org.apache.beam.gradle.rust.CargoWorkspace
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.api.logging.Logger
import org.gradle.api.provider.Provider
import org.gradle.api.tasks.Exec
import org.gradle.process.ExecResult
import org.gradle.process.ExecSpec

/** The build, format, lint and clean tasks. */
@CompileStatic
class RustLintTasks {

  /** Clippy lint groups expand to individual lint codes in rustc JSON, so counting them reports 0. */
  private static final Set<String> CLIPPY_LINT_GROUPS = Collections.unmodifiableSet([
    'all',
    'cargo',
    'complexity',
    'correctness',
    'nursery',
    'pedantic',
    'perf',
    'restriction',
    'style',
    'suspicious',
  ] as Set<String>)

  /**
   * Lints allowed in Pass 2 ({@code --tests --benches}) targets.
   *
   * <p>{@code clippy.toml} exempts {@code unwrap_used}, {@code expect_used}, and {@code panic}
   * inside {@code #[test]} functions and {@code #[cfg(test)]} blocks, but shared helpers under
   * {@code tests/} and {@code harness = false} benchmarks fall outside those attributes. Pass 2
   * also relaxes {@code missing_panics_doc}, test cast lints, and {@code allow_attributes} (for
   * shared {@code tests/common/} re-exports; {@code allow_attributes_without_reason} still requires
   * a reason).
   */
  private static final List<String> TEST_CLIPPY_ALLOWS = [
    'unwrap_used',
    'expect_used',
    'panic',
    'missing_panics_doc',
    'allow_attributes',
    'cast_sign_loss',
    'cast_possible_truncation',
    'cast_possible_wrap',
  ].collectMany { String lint -> ['-A', "clippy::${lint}".toString()] }

  static void register(RustSdkBuild build) {
    registerBuildWorkspace(build)
    registerFmt(build)
    registerClippy(build)
    registerRustdocCheck(build)
    registerCheckFeatures(build)
    registerClippyExtras(build)
    registerCleanTasks(build)
  }

  /** Builds the {@code cargo build} command line for {@code buildWorkspace}. */
  @PackageScope
  static List<String> buildWorkspaceCommand(List<String> cargoScope) {
    return ['cargo', 'build'] + cargoScope
  }

  /** Registers {@code buildWorkspace} to compile workspace crates (or one crate with {@code -Ppkg}). */
  private static void registerBuildWorkspace(RustSdkBuild build) {
    Map<String, String> env = build.versions.cargoEnv()
    List<String> cmd = buildWorkspaceCommand(build.cargoScope)
    build.project.tasks.register('buildWorkspace', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Build'
      task.description = 'Compile all crates in the Rust workspace (or one crate with -Ppkg=<crate>)'
      task.usesService(build.cargoLock)
      task.mustRunAfter(
          'clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy',
          'rustdocCheck', 'checkFeatures', 'clippyLintReport')
      // Always invoke Cargo so Cargo owns incremental rebuild checks and target state.
      task.outputs.upToDateWhen { false }
      task.doLast {
        build.validateScope(task.execOps)
        task.execCargo(build.rustDir, env, cmd)
      }
    }
  }

  /** Registers {@code fmt} and {@code fmtCheck} without the Cargo build lock. */
  private static void registerFmt(RustSdkBuild build) {
    build.cargoTask('fmt', 'Verification', 'Format all Rust code (cargo fmt)', ['fmt'], false).configure { Exec task ->
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'clippyFix')
    }
    build.cargoTask('fmtCheck', 'Verification', 'Check formatting (cargo fmt --check)',
        ['fmt', '--check'], false).configure { Exec task ->
          task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix')
        }
  }

  /**
   * Builds two {@code cargo clippy} commands so production and test targets use distinct lint rules.
   *
   * <p>Pass 1 checks {@code --lib --bins --examples} with strict workspace lints. Pass 2 checks
   * {@code --tests --benches} and adds {@link #TEST_CLIPPY_ALLOWS} after {@code --}.
   */
  @PackageScope
  static List<List<String>> clippyPassCommands(
      List<String> workspaceScope, List<String> extraFlags, List<String> rustcArgs) {
    // Pass 1: production targets must satisfy every configured workspace lint.
    List<String> pass1 = ['cargo', 'clippy'] + workspaceScope +
        ['--lib', '--bins', '--examples'] + extraFlags +
        (rustcArgs.isEmpty() ? new ArrayList<String>() : ['--'] + rustcArgs)
    // Pass 2: test and benchmark targets apply TEST_CLIPPY_ALLOWS.
    List<String> pass2 = ['cargo', 'clippy'] + workspaceScope +
        ['--tests', '--benches'] + extraFlags + ['--'] + rustcArgs + TEST_CLIPPY_ALLOWS
    return [pass1, pass2]
  }

  /** Registers {@code clippy} to check all workspace targets with {@code -D warnings}. */
  private static void registerClippy(RustSdkBuild build) {
    Map<String, String> env = build.versions.cargoEnv()
    build.project.tasks.register('clippy', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Run clippy on all targets (-D warnings)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'fmtCheck', 'clippyFix')
      task.outputs.upToDateWhen { false }
      task.doLast {
        clippyPassCommands(build.workspaceScope, new ArrayList<String>(), ['-D', 'warnings']).each { List<String> cmd ->
          task.execCargo(build.rustDir, env, cmd)
        }
      }
    }
  }

  /**
   * Builds the environment map for {@code cargo doc}, appending {@code -D warnings}.
   *
   * <p>Honors Cargo's {@code CARGO_ENCODED_RUSTDOCFLAGS} precedence and preserves the inherited
   * environment key casing on Windows so {@code ExecSpec.environment} overwrites the exact entry.
   * When neither {@code CARGO_ENCODED_RUSTDOCFLAGS} nor {@code RUSTDOCFLAGS} is set, setting
   * {@code RUSTDOCFLAGS} supersedes Cargo's lower-precedence {@code CARGO_BUILD_RUSTDOCFLAGS} and
   * {@code [build] rustdocflags} settings.
   */
  @PackageScope
  static Map<String, String> rustdocEnvironment(
      Map<String, String> baseEnv,
      Map<String, String> parentEnv = System.getenv(),
      boolean isWindows = RustSdkBuild.isWindowsOs(System.getProperty('os.name'))) {
    Map<String, String> env = new LinkedHashMap<>(baseEnv)
    Map.Entry<String, String> encodedEntry =
        RustSdkBuild.lookupEnvEntry(parentEnv, 'CARGO_ENCODED_RUSTDOCFLAGS', isWindows)
    if (encodedEntry != null) {
      String existing = encodedEntry.value ?: ''
      String updated = existing.isEmpty()
          ? "-D\u001fwarnings"
          : "${existing}\u001f-D\u001fwarnings".toString()
      env.put(encodedEntry.key, updated)
      return env
    }
    Map.Entry<String, String> flagsEntry =
        RustSdkBuild.lookupEnvEntry(parentEnv, 'RUSTDOCFLAGS', isWindows)
    String key = flagsEntry != null ? flagsEntry.key : 'RUSTDOCFLAGS'
    String trimmed = flagsEntry?.value != null ? flagsEntry.value.trim() : ''
    env.put(key, trimmed.isEmpty() ? '-D warnings' : "${trimmed} -D warnings".toString())
    return env
  }

  /** Builds the {@code cargo doc --no-deps} command line for {@code rustdocCheck}. */
  @PackageScope
  static List<String> rustdocCommand(List<String> workspaceScope) {
    return ['cargo', 'doc'] + workspaceScope + ['--no-deps']
  }

  /** Registers {@code rustdocCheck} to build workspace docs with warnings denied. */
  private static void registerRustdocCheck(RustSdkBuild build) {
    Map<String, String> env = rustdocEnvironment(build.versions.cargoEnv(), build.parentEnv, build.windowsOs)
    List<String> cmd = rustdocCommand(build.workspaceScope)
    build.project.tasks.register('rustdocCheck', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Check rustdoc builds without warnings (cargo doc --no-deps)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'fmtCheck', 'clippyFix', 'clippy')
      task.outputs.upToDateWhen { false }
      task.doLast {
        task.execCargo(build.rustDir, env, cmd)
      }
    }
  }

  /** Builds per-crate {@code cargo clippy --lib --no-default-features} commands for {@code checkFeatures}. */
  @PackageScope
  static List<List<String>> checkFeaturesCommands(Collection<String> packages) {
    return packages.collect { String pkg ->
      ['cargo', 'clippy', '--lib', '-p', pkg, '--no-default-features', '--', '-D', 'warnings']
    }
  }

  /** Returns whether {@code checkFeatures} has any non-benchmark feature-gated library crates to check. */
  @PackageScope
  static boolean shouldRunCheckFeatures(
      Supplier<CargoWorkspace> workspaceSupplier, Collection<String> benchmarkPackages) {
    return !workspaceSupplier.get().featureLibraryPackages(benchmarkPackages).isEmpty()
  }

  /** Registers {@code checkFeatures} to lint feature-gated library crates with {@code --no-default-features}. */
  private static void registerCheckFeatures(RustSdkBuild build) {
    Map<String, String> env = build.versions.cargoEnv()
    build.project.tasks.register('checkFeatures', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Check feature-gated library crates with --no-default-features (-D warnings)'
      task.usesService(build.cargoLock)
      task.mustRunAfter(
          'clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'fmtCheck', 'clippyFix', 'clippy', 'rustdocCheck')
      task.outputs.upToDateWhen { false }
      task.onlyIf {
        shouldRunCheckFeatures(
            { build.workspace(task.execOps) } as Supplier<CargoWorkspace>,
            build.benchmarkPackages())
      }
      task.doLast {
        List<String> pkgs = build.workspace(task.execOps).featureLibraryPackages(build.benchmarkPackages())
        checkFeaturesCommands(pkgs).each { List<String> cmd ->
          task.execCargo(build.rustDir, env, cmd)
        }
      }
    }
  }

  /** Registers {@code clippyFix} (auto-fix) and {@code clippyLintReport} (candidate lint counts). */
  private static void registerClippyExtras(RustSdkBuild build) {
    Map<String, String> env = build.versions.cargoEnv()
    build.project.tasks.register('clippyFix', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Apply machine-applicable lint fixes to all targets (cargo clippy --fix)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk')
      task.outputs.upToDateWhen { false }
      task.doLast {
        // Allow applying suggestions on modified working trees and archive checkouts without VCS.
        List<String> fixFlags = ['--fix', '--allow-dirty', '--allow-staged', '--allow-no-vcs']
        clippyPassCommands(build.workspaceScope, fixFlags, new ArrayList<String>()).each { List<String> cmd ->
          task.execCargo(build.rustDir, env, cmd)
        }
      }
    }

    File report = build.buildFile('reports/clippy-lints.txt')
    Provider<String> clippyLintsProp = build.providers.gradleProperty('clippyLints')
    build.project.tasks.register('clippyLintReport', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Count warnings of candidate clippy lints on all targets ' +
          '(-PclippyLints=match_bool,expect_used,...); writes build/reports/clippy-lints.txt'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy')
      task.outputs.file(report)
      task.outputs.upToDateWhen { false }
      task.doLast {
        report.delete()
        List<String> lints = parseClippyLints(clippyLintsProp.orNull)
        List<String> lintFlags = lints.collectMany { String l -> ['-W', "clippy::${l}".toString()] }
        // --all-targets covers lib/bins/tests/benches, --keep-going scans every crate, and
        // --message-format=json emits structured diagnostics for exact span deduplication.
        List<String> cmd = ['cargo', 'clippy'] + build.workspaceScope +
            ['--all-targets', '--keep-going', '--message-format=json', '--'] + lintFlags
        ByteArrayOutputStream stdoutBuf = new ByteArrayOutputStream()
        ByteArrayOutputStream stderrBuf = new ByteArrayOutputStream()
        ExecResult result = task.execOps.exec({ ExecSpec spec ->
          spec.workingDir(build.rustDir)
          spec.environment(env)
          spec.commandLine(cmd)
          spec.standardOutput = stdoutBuf
          spec.errorOutput = stderrBuf
          spec.ignoreExitValue = true
        } as Action<ExecSpec>)
        writeClippyLintReport(
            task.logger,
            lints,
            stdoutBuf.toString('UTF-8'),
            stderrBuf.toString('UTF-8'),
            result.exitValue,
            report)
      }
    }
  }

  /** Parses {@code -PclippyLints}, rejecting empty input and Clippy lint group names. */
  @PackageScope
  static List<String> parseClippyLints(Object rawProp) {
    List<String> lints = (rawProp ?: '')
        .toString()
        .split(/[,\s]+/)
        .collect { String l -> l.trim().replaceFirst(/^clippy::/, '').replace('-', '_') }
        .findAll { String l -> !l.isEmpty() }
        .unique()
    if (lints.isEmpty()) {
      throw new GradleException(
          'Set -PclippyLints=<lint>,<lint> (individual clippy lint names, with or without the clippy:: prefix).')
    }
    List<String> groups = lints.findAll { String l -> l in CLIPPY_LINT_GROUPS }
    if (!groups.isEmpty()) {
      throw new GradleException(
          "Clippy lint group(s) not supported in -PclippyLints: ${groups.join(', ')}. " +
              'Pass individual clippy lint names instead.')
    }
    return lints
  }

  private static Map<?, ?> parseJsonMap(JsonSlurper slurper, String line) {
    try {
      Object parsed = slurper.parseText(line)
      return parsed instanceof Map ? (Map<?, ?>) parsed : null
    } catch (JsonException ignored) {
      return null
    }
  }

  private static Map<?, ?> asMap(Object value) {
    return value instanceof Map ? (Map<?, ?>) value : null
  }

  private static List<?> asList(Object value) {
    return value instanceof List ? (List<?>) value : null
  }

  private static class CompilerDiagnostic {
    final String packageId
    final Map<?, ?> message

    CompilerDiagnostic(String packageId, Map<?, ?> message) {
      this.packageId = packageId
      this.message = message
    }
  }

  /** Parses clippy JSON output, rejects invalid lint names or build errors, and writes the report. */
  @PackageScope
  static void writeClippyLintReport(
      Logger logger, List<String> lints, String rawJson, String stderrText, int exitValue, File report) {
    JsonSlurper slurper = new JsonSlurper()
    List<CompilerDiagnostic> diagnostics = []
    rawJson.readLines().each { String line ->
      String trimmed = line.trim()
      if (trimmed.startsWith('{')) {
        Map<?, ?> parsed = parseJsonMap(slurper, trimmed)
        Map<?, ?> message = parsed != null && parsed['reason'] == 'compiler-message'
            ? asMap(parsed['message'])
            : null
        if (message != null) {
          diagnostics.add(new CompilerDiagnostic(parsed['package_id']?.toString(), message))
        }
      }
    }

    List<Map<?, ?>> invalidLintMessages = diagnostics
        .collect { CompilerDiagnostic d -> d.message }
        .findAll { Map<?, ?> m ->
          String code = asMap(m['code'])?.get('code')?.toString()
          List<?> spans = asList(m['spans'])
          code in ['unknown_lints', 'renamed_and_removed_lints'] && (spans == null || spans.isEmpty())
        }
    if (!invalidLintMessages.isEmpty()) {
      List<String> invalidLintRendered = invalidLintMessages
          .collect { Map<?, ?> m -> m['rendered']?.toString() }
          .findAll { String r -> r != null && !r.isEmpty() }
          .unique()
      if (!invalidLintRendered.isEmpty()) {
        logger.error(invalidLintRendered.join(''))
      }
      throw new GradleException('Unknown or renamed clippy lint in -PclippyLints')
    }
    if (exitValue != 0) {
      List<String> errorRendered = diagnostics
          .collect { CompilerDiagnostic d -> d.message }
          .findAll { Map<?, ?> m -> m['level']?.toString()?.startsWith('error') }
          .collect { Map<?, ?> m -> m['rendered']?.toString() }
          .findAll { String r -> r != null && !r.isEmpty() }
          .unique()
      if (!errorRendered.isEmpty()) {
        logger.error(errorRendered.join(''))
      } else if (!stderrText.isEmpty()) {
        logger.error(stderrText)
      }
      throw new GradleException("cargo clippy failed with exit code ${exitValue}")
    }

    Map<String, Set<String>> counts = new LinkedHashMap<>()
    lints.each { String lint -> counts[lint] = new LinkedHashSet<>() }
    diagnostics.each { CompilerDiagnostic d ->
      Map<?, ?> m = d.message
      if (m['level'] != 'warning') {
        return
      }
      String code = asMap(m['code'])?.get('code')?.toString()
      if (code == null || !code.startsWith('clippy::')) {
        return
      }
      Set<String> locations = counts[code.substring('clippy::'.length())]
      if (locations == null) {
        return
      }
      List<?> spans = asList(m['spans'])
      Map<?, ?> primary = spans?.collect { Object s -> asMap(s) }
          ?.find { Map<?, ?> s -> s != null && Boolean.TRUE == s['is_primary'] }
      String at
      if (primary != null) {
        String file = primary['file_name']?.toString() ?: '<unknown>'
        Object lineStart = primary['line_start']
        Object colStart = primary['column_start']
        at = lineStart != null
            ? (colStart != null ? "${file}:${lineStart}:${colStart}" : "${file}:${lineStart}")
            : file
      } else {
        at = "${d.packageId ?: '<unknown>'}: ${m['message'] ?: '<no message>'}".toString()
      }
      locations.add(at)
    }

    List<String> summaryLines = counts.collect { String lint, Set<String> at ->
      "${lint}: ${at.size()}".toString()
    }
    List<String> detailSections = counts.collect { String lint, Set<String> at ->
      List<String> sorted = new ArrayList<>(at)
      Collections.sort(sorted)
      List<String> section = ["## ${lint}".toString()]
      section.addAll(sorted)
      section.join('\n')
    }
    report.parentFile?.mkdirs()
    report.setText(
        summaryLines.join('\n') + '\n\n' + detailSections.join('\n\n') + '\n',
        'UTF-8')
    counts.each { String lint, Set<String> at -> logger.lifecycle("${lint}: ${at.size()}") }
    logger.lifecycle("Report: ${report}")
  }

  /** Builds {@code cargo clean -p <pkg>...} arguments for workspace member crates. */
  @PackageScope
  static List<String> cleanWorkspaceArgs(Collection<String> packages) {
    if (packages.isEmpty()) {
      throw new GradleException('cleanWorkspace requires at least one workspace package')
    }
    return ['clean'] + packages.collectMany { String pkg -> ['-p', pkg] }
  }

  /** Guards {@code cleanWorkspace} so an empty package list never runs a full {@code cargo clean}. */
  @PackageScope
  static boolean shouldRunCleanWorkspace(Collection<String> packages) {
    return !packages.isEmpty()
  }

  /** Registers {@code cleanWorkspace} (member crates only) and {@code cleanSdk} (full target dir). */
  private static void registerCleanTasks(RustSdkBuild build) {
    Map<String, String> env = build.versions.cargoEnv()
    build.project.tasks.register('cleanWorkspace', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Build'
      task.description = 'Remove compiled workspace crate artifacts while keeping dependency caches'
      task.usesService(build.cargoLock)
      task.outputs.upToDateWhen { false }
      task.onlyIf { shouldRunCleanWorkspace(build.workspace(task.execOps).packages) }
      task.doLast {
        List<String> packages = build.workspace(task.execOps).packages
        if (shouldRunCleanWorkspace(packages)) {
          task.execCargo(build.rustDir, env, ['cargo'] + cleanWorkspaceArgs(packages))
        }
      }
    }
    build.cargoTask('cleanSdk', 'Build', 'Remove the cargo target directory', ['clean']).configure { Exec task ->
      task.mustRunAfter('cleanWorkspace')
    }
  }
}
