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
import org.apache.beam.gradle.rust.CargoWorkspace
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.api.Task
import org.gradle.api.file.RegularFileProperty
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
        ProcessBuilder pb = new ProcessBuilder(cmd)
        pb.directory(p.workingDir.get())
        pb.redirectErrorStream(true)
        pb.environment().putAll(p.environment.get())
        Process proc = pb.start()
        proc.outputStream.close()
        StringBuilder captured = new StringBuilder()
        int exit
        try {
          proc.inputStream.eachLine('UTF-8') { String line ->
            if (stream) {
              System.out.println(line)
            } else {
              captured.append(line).append('\n')
            }
          }
          exit = proc.waitFor()
        } finally {
          RustSdkBuild.destroyProcessTree(proc)
        }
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

  private static void registerBuildWorkspace(RustSdkBuild build) {
    build.cargoTask('buildWorkspace', 'Build',
        'Compile all crates in the Rust workspace (or one crate with -Ppkg=<crate>)',
        ['build'] + build.cargoScope).configure { Exec task ->
          String pkg = build.selectedPkg
          CargoWorkspace workspace = build.workspace
          task.usesService(build.cargoLock)
          task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy', 'clippyLintReport')
          task.inputs.property('beamSdkVersion', build.versions.sdkVersion)
          task.inputs.property('beamReleaseVersion', build.versions.releaseVersion)
          task.inputs.property('beamVersion', build.versions.beamVersion)
          task.inputs.property('cargoScope', build.cargoScope)
          task.inputs.property('cargoTargetDir', build.cargoTargetDir().canonicalPath)
          task.inputs.property('cargoBuildDir', build.cargoBuildDir().canonicalPath)
          task.inputs.files(build.workspaceRootFiles).withPathSensitivity(PathSensitivity.RELATIVE)
          task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
          task.inputs.files(build.project.provider {
            if (pkg != null && workspace.crateClosure.containsKey(pkg)) {
              List<Object> inputs = []
              workspace.crateClosure[pkg].each { String dep -> inputs.addAll(workspace.libInputFiles(dep)) }
              inputs.addAll(build.testInputFiles(pkg))
              return inputs
            }
            return build.libAndTestInputs(build.workspace.topoOrder)
          }).withPathSensitivity(PathSensitivity.RELATIVE)
          String featureKey = build.onlyFeatures != null
              ? (build.onlyFeatures.trim().isEmpty() ? 'none' : "only-${build.onlyFeatures}")
              : 'default'
          String buildKey = pkg != null
              ? "${pkg}-${featureKey}".replaceAll('[^a-zA-Z0-9_-]', '_')
              : 'workspace'
          File stampFile = build.buildFile("test-results/cargo/build-${buildKey}.txt")
          task.outputs.file(stampFile)
          // Cargo decides what to compile; Gradle only skips the call when no input changed.
          task.outputs.upToDateWhen { build.cargoTargetDir().exists() && build.cargoBuildDir().exists() }
          task.doLast { RustSdkBuild.writeStamp(stampFile) }
        }
  }

  private static void registerFmt(RustSdkBuild build) {
    build.cargoTask('fmt', 'Verification', 'Format all Rust code (cargo fmt)', ['fmt'])
    build.project.tasks.register('fmtCheck') { Task task ->
      task.group = 'Verification'
      task.description = 'Verify formatting (cargo fmt --check)'
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix')
      task.inputs.files(new File(build.rustDir, 'rustfmt.toml'), new File(build.rustDir, 'Cargo.toml'))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.libAndTestInputs(build.workspace.topoOrder))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      File stampFile = build.buildFile('test-results/cargo/fmtCheck.txt')
      task.outputs.file(stampFile)
      task.outputs.cacheIf { true }
      task.doLast {
        stampFile.delete()
        build.workerExecutor.noIsolation().submit(ExecCheckWorkAction.class, { ExecCheckWorkParams p ->
          p.workingDir.set(build.rustDir)
          p.commands.set([['cargo', 'fmt', '--check'].join('\u0000')])
          p.labels.set(['cargo fmt --check'])
          p.environment.set(build.versions.cargoEnv())
          p.stampFile.set(stampFile)
          p.streamLive.set(false)
        } as Action<ExecCheckWorkParams>)
      }
    }
  }

  private static void registerClippy(RustSdkBuild build) {
    build.project.tasks.register('clippy') { Task task ->
      task.group = 'Verification'
      task.description = 'Run clippy on all targets (-D warnings)'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix')
      task.inputs.property('beamSdkVersion', build.versions.sdkVersion)
      task.inputs.property('beamReleaseVersion', build.versions.releaseVersion)
      task.inputs.property('beamVersion', build.versions.beamVersion)
      task.inputs.files(build.workspaceRootFiles + [new File(build.rustDir, 'clippy.toml')])
          .withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.project.provider { build.libAndTestInputs(build.workspace.topoOrder) })
          .withPathSensitivity(PathSensitivity.RELATIVE)
      File stampFile = build.buildFile('test-results/cargo/clippy.txt')
      task.outputs.file(stampFile)
      task.outputs.cacheIf { true }
      task.doLast {
        stampFile.delete()
        Map<String, String> env = build.versions.cargoEnv()
        List<String> pass1 = ['cargo', 'clippy'] + build.workspaceScope +
            ['--lib', '--bins', '--examples', '--', '-D', 'warnings']
        List<String> pass2 = ['cargo', 'clippy'] + build.workspaceScope +
            ['--tests', '--benches', '--', '-D', 'warnings'] + TEST_CLIPPY_ALLOWS
        build.workerExecutor.noIsolation().submit(ExecCheckWorkAction.class, { ExecCheckWorkParams p ->
          p.workingDir.set(build.rustDir)
          p.commands.set([pass1.join('\u0000'), pass2.join('\u0000')])
          p.labels.set([
            'cargo clippy (--lib --bins --examples)',
            'cargo clippy (--tests --benches)',
          ])
          p.environment.set(env)
          p.stampFile.set(stampFile)
          p.streamLive.set(true)
        } as Action<ExecCheckWorkParams>)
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
        Map<String, String> env = build.versions.cargoEnv()
        List<String> pass1 = ['cargo', 'clippy'] + build.workspaceScope +
            ['--lib', '--bins', '--examples'] + fixFlags
        List<String> pass2 = ['cargo', 'clippy'] + build.workspaceScope +
            ['--tests', '--benches'] + fixFlags + ['--'] + TEST_CLIPPY_ALLOWS
        build.workerExecutor.noIsolation().submit(ExecCheckWorkAction.class, { ExecCheckWorkParams p ->
          p.workingDir.set(build.rustDir)
          p.commands.set([pass1.join('\u0000'), pass2.join('\u0000')])
          p.labels.set([
            'cargo clippy --fix (--lib --bins --examples)',
            'cargo clippy --fix (--tests --benches)',
          ])
          p.environment.set(env)
          p.streamLive.set(true)
        } as Action<ExecCheckWorkParams>)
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
        List<String> lints = (build.project.findProperty('clippyLints') ?: '')
            .toString()
            .split(/[,\s]+/)
            .collect { String l -> l.trim().replaceFirst(/^clippy::/, '').replace('-', '_') }
            .findAll { String l -> !l.isEmpty() }
            .unique()
        if (lints.isEmpty()) {
          throw new GradleException(
              'Set -PclippyLints=<lint>,<lint> (individual clippy lint names, with or without the clippy:: prefix).')
        }
        List<String> lintFlags = lints.collectMany { String l -> ['-W', "clippy::${l}".toString()] }
        ProcessBuilder pb = new ProcessBuilder(
            ['cargo', 'clippy'] + build.workspaceScope +
            ['--all-targets', '--keep-going', '--message-format=json', '--'] + lintFlags)
        pb.directory(build.rustDir)
        pb.environment().putAll(build.versions.cargoEnv())
        Process proc = pb.start()
        proc.outputStream.close()
        StringBuffer err = new StringBuffer()
        Thread errThread = Thread.start {
          try {
            proc.errorStream.eachLine('UTF-8') { String line -> err.append(line).append('\n') }
          } catch (IOException ignored) {
            // Stream closed on process termination.
          }
        }
        String rawJson
        int exitValue
        try {
          rawJson = proc.inputStream.getText('UTF-8')
          exitValue = proc.waitFor()
        } finally {
          RustSdkBuild.destroyProcessTree(proc)
          errThread.join(5_000)
        }
        writeClippyLintReport(task, lints, rawJson, err.toString(), exitValue, report)
      }
    }
  }

  private static Object parseJsonLine(JsonSlurper slurper, String line) {
    try {
      return slurper.parseText(line)
    } catch (JsonException ignored) {
      return null
    }
  }

  @CompileDynamic
  private static void writeClippyLintReport(
      Task task, List<String> lints, String rawJson, String stderrText, int exitValue, File report) {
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
            at  : at.toString(),
          ]
        }
        .unique()
    Map<String, List<String>> counts = new LinkedHashMap<>()
    lints.each { String lint ->
      counts[lint] = hits.findAll { Map<String, String> h -> h.lint == lint }
          .collect { Map<String, String> h -> h.at }
    }
    report.parentFile.mkdirs()
    report.text = counts.collect { String lint, List<String> at -> "${lint}: ${at.size()}" }.join('\n') +
        '\n\n' +
        counts.collect { String lint, List<String> at -> (["## ${lint}"] + at.sort()).join('\n') }.join('\n\n') +
        '\n'
    counts.each { String lint, List<String> at -> task.logger.lifecycle("${lint}: ${at.size()}") }
    task.logger.lifecycle("Report: ${report}")
  }

  private static void registerCleanTasks(RustSdkBuild build) {
    build.cargoTask('cleanWorkspace', 'Build',
        'Remove compiled workspace crate artifacts while keeping dependency caches',
        ['clean', '--workspace']).configure { Exec task ->
          task.usesService(build.cargoLock)
          task.doLast { deleteBuildStamps(build) }
        }
    build.cargoTask('cleanSdk', 'Build', 'Remove the cargo target directory', ['clean']).configure { Exec task ->
      task.usesService(build.cargoLock)
      task.mustRunAfter('cleanWorkspace')
      task.doLast { deleteBuildStamps(build) }
    }
  }

  private static void deleteBuildStamps(RustSdkBuild build) {
    build.workspaceTestManifest.delete()
    File cargoResults = build.buildFile('test-results/cargo')
    cargoResults.listFiles()?.findAll { File f ->
      f.name.startsWith('build-') && f.name.endsWith('.txt')
    }?.each { File f -> f.delete() }
  }
}
