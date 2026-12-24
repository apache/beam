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
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.api.logging.Logger
import org.gradle.api.tasks.Exec
import org.gradle.process.ExecResult
import org.gradle.process.ExecSpec

/** The build, format, lint and clean tasks. */
@CompileStatic
class RustLintTasks {

  /** Clippy lint groups expand to individual lint codes in rustc JSON and cannot be counted directly. */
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
   * The lints allowed in {@code --tests --benches} targets. {@code clippy.toml} separately exempts
   * {@code unwrap_used}, {@code expect_used}, and {@code panic} in {@code #[cfg(test)]}.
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

  private static void registerBuildWorkspace(RustSdkBuild build) {
    build.cargoTask('buildWorkspace', 'Build',
        'Compile all crates in the Rust workspace (or one crate with -Ppkg=<crate>)',
        ['build'] + build.cargoScope).configure { Exec task ->
          task.mustRunAfter(
              'clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy',
              'rustdocCheck', 'checkFeatures', 'clippyLintReport')
          task.doFirst { build.validateScope() }
        }
  }

  private static void registerFmt(RustSdkBuild build) {
    build.cargoTask('fmt', 'Verification', 'Format all Rust code (cargo fmt)', ['fmt'], false).configure { Exec task ->
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'clippyFix')
    }
    build.cargoTask('fmtCheck', 'Verification', 'Check formatting (cargo fmt --check)',
        ['fmt', '--check'], false).configure { Exec task ->
          task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix')
        }
  }

  @PackageScope
  static List<List<String>> clippyPassCommands(
      List<String> workspaceScope, List<String> extraFlags, List<String> rustcArgs) {
    List<String> pass1 = ['cargo', 'clippy'] + workspaceScope +
        ['--lib', '--bins', '--examples'] + extraFlags +
        (rustcArgs.isEmpty() ? new ArrayList<String>() : ['--'] + rustcArgs)
    List<String> pass2 = ['cargo', 'clippy'] + workspaceScope +
        ['--tests', '--benches'] + extraFlags + ['--'] + rustcArgs + TEST_CLIPPY_ALLOWS
    return [pass1, pass2]
  }

  private static void registerClippy(RustSdkBuild build) {
    build.project.tasks.register('clippy', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Run clippy on all targets (-D warnings)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'fmtCheck', 'clippyFix')
      task.outputs.upToDateWhen { false }
      task.doLast {
        Map<String, String> env = build.versions.cargoEnv()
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

  @PackageScope
  static List<String> rustdocCommand(List<String> workspaceScope) {
    return ['cargo', 'doc'] + workspaceScope + ['--no-deps']
  }

  private static void registerRustdocCheck(RustSdkBuild build) {
    build.project.tasks.register('rustdocCheck', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Check rustdoc builds without warnings (cargo doc --no-deps)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'fmtCheck', 'clippyFix', 'clippy')
      task.outputs.upToDateWhen { false }
      task.doLast {
        Map<String, String> env = rustdocEnvironment(build.versions.cargoEnv())
        task.execCargo(build.rustDir, env, rustdocCommand(build.workspaceScope))
      }
    }
  }

  @PackageScope
  static List<List<String>> checkFeaturesCommands(Collection<String> packages) {
    return packages.collect { String pkg ->
      ['cargo', 'clippy', '--lib', '-p', pkg, '--no-default-features', '--', '-D', 'warnings']
    }
  }

  private static void registerCheckFeatures(RustSdkBuild build) {
    build.project.tasks.register('checkFeatures', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Check feature-gated library crates with --no-default-features (-D warnings)'
      task.usesService(build.cargoLock)
      task.mustRunAfter(
          'clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'fmtCheck', 'clippyFix', 'clippy', 'rustdocCheck')
      task.outputs.upToDateWhen { false }
      task.onlyIf { !build.workspace.featureLibraryPackages(build.benchmarkPackages()).isEmpty() }
      task.doLast {
        Map<String, String> env = build.versions.cargoEnv()
        List<String> pkgs = build.workspace.featureLibraryPackages(build.benchmarkPackages())
        checkFeaturesCommands(pkgs).each { List<String> cmd ->
          task.execCargo(build.rustDir, env, cmd)
        }
      }
    }
  }

  private static void registerClippyExtras(RustSdkBuild build) {
    build.project.tasks.register('clippyFix', RustSdkBuild.CargoExecTask) { RustSdkBuild.CargoExecTask task ->
      task.group = 'Verification'
      task.description = 'Apply machine-applicable lint fixes to all targets (cargo clippy --fix)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk')
      task.outputs.upToDateWhen { false }
      task.doLast {
        Map<String, String> env = build.versions.cargoEnv()
        List<String> fixFlags = ['--fix', '--allow-dirty', '--allow-staged', '--allow-no-vcs']
        clippyPassCommands(build.workspaceScope, fixFlags, new ArrayList<String>()).each { List<String> cmd ->
          task.execCargo(build.rustDir, env, cmd)
        }
      }
    }

    File report = build.buildFile('reports/clippy-lints.txt')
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
        List<String> lints = parseClippyLints(build.project.findProperty('clippyLints'))
        List<String> lintFlags = lints.collectMany { String l -> ['-W', "clippy::${l}".toString()] }
        List<String> cmd = ['cargo', 'clippy'] + build.workspaceScope +
            ['--all-targets', '--keep-going', '--message-format=json', '--'] + lintFlags
        ByteArrayOutputStream stdoutBuf = new ByteArrayOutputStream()
        ByteArrayOutputStream stderrBuf = new ByteArrayOutputStream()
        ExecResult result = task.execOps.exec({ ExecSpec spec ->
          spec.workingDir(build.rustDir)
          spec.environment(build.versions.cargoEnv())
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

  /** Parses and normalizes {@code -PclippyLints}, failing when no lint name is given. */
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

  @PackageScope
  static void writeClippyLintReport(
      Logger logger, List<String> lints, String rawJson, String stderrText, int exitValue, File report) {
    JsonSlurper slurper = new JsonSlurper()
    List<Map<?, ?>> compilerMessages = []
    rawJson.readLines().each { String line ->
      String trimmed = line.trim()
      if (trimmed.startsWith('{')) {
        Map<?, ?> parsed = parseJsonMap(slurper, trimmed)
        Map<?, ?> message = parsed != null && parsed['reason'] == 'compiler-message'
            ? asMap(parsed['message'])
            : null
        if (message != null) {
          compilerMessages.add(message)
        }
      }
    }

    List<String> invalidLintRendered = compilerMessages
        .findAll { Map<?, ?> m ->
          String code = asMap(m['code'])?.get('code')?.toString()
          List<?> spans = asList(m['spans'])
          code in ['unknown_lints', 'renamed_and_removed_lints'] && (spans == null || spans.isEmpty())
        }
        .collect { Map<?, ?> m -> m['rendered']?.toString() }
        .findAll { String r -> r != null && !r.isEmpty() }
        .unique()
    if (!invalidLintRendered.isEmpty()) {
      logger.error(invalidLintRendered.join(''))
      throw new GradleException('Unknown or renamed clippy lint in -PclippyLints')
    }
    if (exitValue != 0) {
      List<String> errorRendered = compilerMessages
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
    compilerMessages.each { Map<?, ?> m ->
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
      String file = primary?.get('file_name')?.toString() ?: '<unknown>'
      Object lineStart = primary?.get('line_start')
      Object colStart = primary?.get('column_start')
      String at = lineStart != null
          ? (colStart != null ? "${file}:${lineStart}:${colStart}" : "${file}:${lineStart}")
          : file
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

  @PackageScope
  static List<String> cleanWorkspaceArgs(Collection<String> packages) {
    return ['clean'] + packages.collectMany { String pkg -> ['-p', pkg] }
  }

  @PackageScope
  static boolean shouldRunCleanWorkspace(Collection<String> packages) {
    return !packages.isEmpty()
  }

  private static void registerCleanTasks(RustSdkBuild build) {
    List<String> packages = build.workspace.packages
    build.cargoTask('cleanWorkspace', 'Build',
        'Remove compiled workspace crate artifacts while keeping dependency caches',
        cleanWorkspaceArgs(packages)).configure { Exec task ->
          task.onlyIf { shouldRunCleanWorkspace(packages) }
        }
    build.cargoTask('cleanSdk', 'Build', 'Remove the cargo target directory', ['clean']).configure { Exec task ->
      task.mustRunAfter('cleanWorkspace')
    }
  }
}
