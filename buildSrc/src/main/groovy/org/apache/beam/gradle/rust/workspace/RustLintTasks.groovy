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
import groovy.transform.CompileDynamic
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.api.Task
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.logging.Logger
import org.gradle.api.provider.ListProperty
import org.gradle.api.provider.MapProperty
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Exec
import org.gradle.api.tasks.PathSensitivity
import org.gradle.workers.WorkAction
import org.gradle.workers.WorkParameters

/** The build, format, lint and clean tasks. */
@CompileStatic
class RustLintTasks {

  /** Parameters for {@link ExecCheckWorkAction}. */
  static interface ExecCheckWorkParams extends WorkParameters {
    Property<File> getWorkingDir()
    ListProperty<String> getCommands()
    ListProperty<String> getLabels()
    MapProperty<String, String> getEnvironment()
    RegularFileProperty getStampFile()
    Property<Boolean> getStreamLive()
  }

  /** Runs one or more check commands sequentially through Gradle's worker executor and writes a stamp file. */
  abstract static class ExecCheckWorkAction implements WorkAction<ExecCheckWorkParams> {
    @Override
    void execute() {
      ExecCheckWorkParams p = parameters
      List<String> encodedCommands = p.commands.get()
      List<String> labels = p.labels.get()
      boolean stream = p.streamLive.get()
      File stamp = p.stampFile.asFile.orNull
      for (int i = 0; i < encodedCommands.size(); i++) {
        List<String> cmd = encodedCommands[i].split('\u0000', -1).toList()
        StringBuilder captured = new StringBuilder()
        int exit = RustSdkBuild.runProcess(cmd, p.workingDir.get(), p.environment.get(), true, { String line ->
          if (stream) {
            System.out.println(line)
          } else {
            captured.append(line).append('\n')
          }
        })
        if (exit != 0) {
          if (!stream && captured.length() > 0) {
            System.err.print(captured.toString())
          }
          if (stamp != null) {
            stamp.delete()
          }
          throw new GradleException("${labels[i]} failed with exit code ${exit}")
        }
      }
      if (stamp != null) {
        RustSdkBuild.writeStamp(stamp)
      }
    }
  }

  /** The lints that test and benchmark code can break. clippy.toml exempts {@code #[cfg(test)]}. */
  private static final List<String> TEST_CLIPPY_ALLOWS = [
    'unwrap_used',
    'expect_used',
    'panic',
    'missing_panics_doc',
  ].collectMany { String lint -> ['-A', "clippy::${lint}".toString()] }

  static void register(RustSdkBuild build) {
    registerBuildWorkspace(build)
    registerFmt(build)
    registerClippy(build)
    registerClippyExtras(build)
    registerCleanTasks(build)
  }

  private static void submitExecCheck(
      RustSdkBuild build, List<List<String>> commands, List<String> labels, File stampFile, boolean streamLive) {
    Map<String, String> env = build.versions.cargoEnv()
    build.workerExecutor.noIsolation().submit(ExecCheckWorkAction.class, { ExecCheckWorkParams p ->
      p.workingDir.set(build.rustDir)
      p.commands.set(commands.collect { List<String> cmd -> cmd.join('\u0000') })
      p.labels.set(labels)
      p.environment.set(env)
      if (stampFile != null) {
        p.stampFile.set(stampFile)
      }
      p.streamLive.set(streamLive)
    } as Action<ExecCheckWorkParams>)
  }

  private static void registerBuildWorkspace(RustSdkBuild build) {
    build.cargoTask('buildWorkspace', 'Build',
        'Compile all crates in the Rust workspace (or one crate with -Ppkg=<crate>)',
        ['build'] + build.cargoScope).configure { Exec task ->
          task.usesService(build.cargoLock)
          task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy', 'clippyLintReport')
          // Cargo tracks incremental build outputs across target-dir, build-dir, and cargo clean.
          task.outputs.upToDateWhen { false }
        }
  }

  private static void registerFmt(RustSdkBuild build) {
    build.cargoTask('fmt', 'Verification', 'Format all Rust code (cargo fmt)', ['fmt'])
    build.project.tasks.register('fmtCheck') { Task task ->
      task.group = 'Verification'
      task.description = 'Check formatting (cargo fmt --check)'
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix')
      String rustupToolchain = System.getenv('RUSTUP_TOOLCHAIN')
      String rustfmt = System.getenv('RUSTFMT')
      task.inputs.property('rustupToolchain', rustupToolchain == null ? '<unset>' : rustupToolchain)
      task.inputs.property('rustfmt', rustfmt == null ? '<unset>' : rustfmt)
      task.inputs.files(new File(build.rustDir, 'rustfmt.toml'), new File(build.rustDir, 'Cargo.toml'))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.libAndTestInputs(build.workspace.topoOrder))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      File stampFile = build.buildFile('test-results/cargo/fmtCheck.txt')
      task.outputs.file(stampFile)
      task.outputs.cacheIf { rustfmt == null }
      task.doLast {
        stampFile.delete()
        submitExecCheck(build, [['cargo', 'fmt', '--check']], ['cargo fmt --check'], stampFile, false)
      }
    }
  }

  private static List<List<String>> clippyPassCommands(
      RustSdkBuild build, List<String> extraFlags, List<String> rustcArgs) {
    List<String> pass1 = ['cargo', 'clippy'] + build.workspaceScope +
        ['--lib', '--bins', '--examples'] + extraFlags +
        (rustcArgs.isEmpty() ? new ArrayList<String>() : ['--'] + rustcArgs)
    List<String> pass2 = ['cargo', 'clippy'] + build.workspaceScope +
        ['--tests', '--benches'] + extraFlags + ['--'] + rustcArgs + TEST_CLIPPY_ALLOWS
    return [pass1, pass2]
  }

  private static void registerClippy(RustSdkBuild build) {
    build.project.tasks.register('clippy') { Task task ->
      task.group = 'Verification'
      task.description = 'Run clippy on all targets (-D warnings)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix')
      build.registerCommonCargoInputs(task)
      task.inputs.files(new File(build.rustDir, 'clippy.toml')).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.libAndTestInputs(build.workspace.topoOrder))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      File stampFile = build.buildFile('test-results/cargo/clippy.txt')
      task.outputs.file(stampFile)
      registerClippyConfInputs(task, build.rustDir, System.getenv('CLIPPY_CONF_DIR'), build.hasUncacheableCargoConfig())
      task.doLast {
        stampFile.delete()
        submitExecCheck(
            build,
            clippyPassCommands(build, new ArrayList<String>(), ['-D', 'warnings']),
            ['cargo clippy (--lib --bins --examples)', 'cargo clippy (--tests --benches)'],
            stampFile,
            true)
      }
    }
  }

  private static void registerClippyExtras(RustSdkBuild build) {
    build.project.tasks.register('clippyFix') { Task task ->
      task.group = 'Verification'
      task.description = 'Apply the machine-applicable lint fixes to all targets (cargo clippy --fix)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt')
      task.doLast {
        List<String> fixFlags = ['--fix', '--allow-dirty', '--allow-staged', '--allow-no-vcs']
        submitExecCheck(
            build,
            clippyPassCommands(build, fixFlags, new ArrayList<String>()),
            ['cargo clippy --fix (--lib --bins --examples)', 'cargo clippy --fix (--tests --benches)'],
            null,
            true)
      }
    }

    File report = build.buildFile('reports/clippy-lints.txt')
    build.project.tasks.register('clippyLintReport') { Task task ->
      task.group = 'Verification'
      task.description = 'Count the warnings of candidate clippy lints on all targets ' +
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
        StringBuilder stdout = new StringBuilder()
        StringBuffer err = new StringBuffer()
        int exitValue = RustSdkBuild.runProcess(
            cmd,
            build.rustDir,
            build.versions.cargoEnv(),
            false,
            { String line -> stdout.append(line).append('\n') },
            { String line -> err.append(line).append('\n') })
        writeClippyLintReport(task.logger, lints, stdout.toString(), err.toString(), exitValue, report)
      }
    }
  }

  /** Registers {@code CLIPPY_CONF_DIR} inputs and disables build caching when uncacheable configs are active. */
  @PackageScope
  static void registerClippyConfInputs(
      Task task, File rustDir, String clippyConfDir, boolean hasUncacheableCargoConfig) {
    task.inputs.property('clippyConfDir', clippyConfDir == null ? '<unset>' : clippyConfDir)
    if (clippyConfDir != null && !clippyConfDir.isEmpty()) {
      File confDir = RustSdkBuild.resolveFile(rustDir, clippyConfDir)
      List<File> externalClippyConfigs = ['clippy.toml', '.clippy.toml']
          .collect { String name -> new File(confDir, name) }
          .findAll { File f -> f.isFile() }
      task.inputs.files(externalClippyConfigs).withPathSensitivity(PathSensitivity.ABSOLUTE)
    }
    task.outputs.cacheIf { !hasUncacheableCargoConfig && clippyConfDir == null }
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
    return lints
  }

  private static Object parseJsonLine(JsonSlurper slurper, String line) {
    try {
      return slurper.parseText(line)
    } catch (JsonException ignored) {
      return null
    }
  }

  @CompileDynamic
  @PackageScope
  static void writeClippyLintReport(
      Logger logger, List<String> lints, String rawJson, String stderrText, int exitValue, File report) {
    JsonSlurper slurper = new JsonSlurper()
    List<Object> messages = rawJson.readLines()
        .collect { String line -> line.trim() }
        .findAll { String line -> line.startsWith('{') }
        .collect { String line -> parseJsonLine(slurper, line) }
        .findAll { def msg -> msg != null && msg.reason == 'compiler-message' }
    List<String> invalidLintRendered = messages
        .findAll { def msg ->
          msg.message?.code?.code in ['unknown_lints', 'renamed_and_removed_lints'] &&
              (!(msg.message?.spans instanceof List) || msg.message.spans.isEmpty())
        }
        .collect { def msg -> msg.message?.rendered?.toString() }
        .findAll { String r -> r != null && !r.isEmpty() }
        .unique()
    if (!invalidLintRendered.isEmpty()) {
      System.err.print(invalidLintRendered.join(''))
      throw new GradleException('Unknown or renamed clippy lint in -PclippyLints')
    }
    if (exitValue != 0) {
      List<String> errorRendered = messages
          .findAll { def msg -> msg.message?.level?.toString()?.startsWith('error') }
          .collect { def msg -> msg.message?.rendered?.toString() }
          .findAll { String r -> r != null && !r.isEmpty() }
          .unique()
      if (!errorRendered.isEmpty()) {
        System.err.print(errorRendered.join(''))
      } else if (!stderrText.isEmpty()) {
        System.err.print(stderrText)
      }
      throw new GradleException("cargo clippy failed with exit code ${exitValue}")
    }
    List<Map<String, String>> hits = messages
        .findAll { def msg ->
          msg.message?.level == 'warning' && msg.message?.code?.code?.toString()?.startsWith('clippy::')
        }
        .collect { def msg ->
          def span = msg.message.spans?.find { it.is_primary } ?: [:]
          String file = span.file_name ?: '<unknown>'
          String at = span.line_start != null
              ? (span.column_start != null
                  ? "${file}:${span.line_start}:${span.column_start}"
                  : "${file}:${span.line_start}")
              : file
          [
            lint: msg.message.code.code.toString().replaceFirst(/^clippy::/, ''),
            at  : at,
          ]
        }
        .unique()
    Map<String, List<String>> counts = new LinkedHashMap<>()
    lints.each { String lint ->
      counts[lint] = hits.findAll { Map<String, String> h -> h.lint == lint }
          .collect { Map<String, String> h -> h.at }
    }
    report.parentFile.mkdirs()
    report.setText(
        counts.collect { String lint, List<String> at -> "${lint}: ${at.size()}" }.join('\n') +
            '\n\n' +
            counts.collect { String lint, List<String> at -> (["## ${lint}"] + at.sort()).join('\n') }.join('\n\n') +
            '\n',
        'UTF-8')
    counts.each { String lint, List<String> at -> logger.lifecycle("${lint}: ${at.size()}") }
    logger.lifecycle("Report: ${report}")
  }

  private static void registerCleanTasks(RustSdkBuild build) {
    build.cargoTask('cleanWorkspace', 'Build',
        'Remove compiled workspace crate artifacts while keeping dependency caches',
        ['clean', '--workspace']).configure { Exec task ->
          task.usesService(build.cargoLock)
          task.doFirst { build.workspaceTestManifest.delete() }
        }
    build.cargoTask('cleanSdk', 'Build', 'Remove the cargo target directory', ['clean']).configure { Exec task ->
      task.usesService(build.cargoLock)
      task.mustRunAfter('cleanWorkspace')
      task.doFirst { build.workspaceTestManifest.delete() }
    }
  }
}
