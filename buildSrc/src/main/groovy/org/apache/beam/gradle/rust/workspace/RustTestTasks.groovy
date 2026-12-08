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
import java.util.regex.Matcher
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.api.Task
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.logging.Logger
import org.gradle.api.provider.ListProperty
import org.gradle.api.provider.MapProperty
import org.gradle.api.provider.Property
import org.gradle.api.provider.Provider
import org.gradle.api.services.BuildService
import org.gradle.api.services.BuildServiceParameters
import org.gradle.api.services.BuildServiceSpec
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskProvider
import org.gradle.api.tasks.TaskState
import org.gradle.workers.WorkAction
import org.gradle.workers.WorkParameters

/**
 * The test tasks: {@code compileWorkspaceTests}, {@code testWorkspaceDoctests}, one cacheable
 * {@code test_<pkg>} task for each crate, {@code testSummary} and {@code test}.
 *
 * <p>The inputs of {@code test_<pkg>} are the sources and tests of the crate, and the library
 * sources of the workspace crates that it depends on. A change to a test of one crate does not
 * run the tests of the crates that depend on it.
 */
@CompileStatic
class RustTestTasks {

  /** Limits how many workspace test tasks execute in parallel. */
  abstract static class RustTestCoordinatorService implements BuildService<BuildServiceParameters.None> {}

  /** Parameters for {@link CrateTestWorkAction}. */
  static interface CrateTestWorkParams extends WorkParameters {
    Property<String> getPkg()
    Property<File> getRustDir()
    Property<File> getCrateDir()
    RegularFileProperty getManifestFile()
    RegularFileProperty getStampFile()
    Property<Boolean> getUseManifest()
    Property<Boolean> getContinueOnFailure()
    ListProperty<String> getFeatureScope()
    ListProperty<String> getTestArgs()
    MapProperty<String, String> getEnvironment()
  }

  /** Parameters for {@link DoctestWorkAction}. */
  static interface DoctestWorkParams extends WorkParameters {
    Property<File> getRustDir()
    RegularFileProperty getStampFile()
    ListProperty<String> getCommand()
    ListProperty<String> getTestArgs()
    MapProperty<String, String> getEnvironment()
  }

  /** Runs workspace doctests through Gradle's worker executor and writes their result and stamp. */
  abstract static class DoctestWorkAction implements WorkAction<DoctestWorkParams> {
    @Override
    void execute() {
      DoctestWorkParams p = parameters
      File stamp = p.stampFile.get().asFile
      File result = CrateTestWorkAction.resultFileOf(stamp)
      result.delete()
      List<String> testArgs = p.testArgs.get()

      synchronized (CrateTestWorkAction.PRINT_LOCK) {
        System.out.println('Running workspace doctests')
        System.out.flush()
      }
      StringBuilder combinedOut = new StringBuilder()
      int exit = CrateTestWorkAction.runCapturing(
          p.command.get(), p.rustDir.get(), p.environment.get(), combinedOut)
      boolean failedExit = exit != 0
      Counts counts = countResults(combinedOut.toString(), false)

      synchronized (CrateTestWorkAction.PRINT_LOCK) {
        if ((failedExit || requestsTestOutput(testArgs)) && combinedOut.length() > 0) {
          System.out.print(combinedOut.toString())
          if (!combinedOut.toString().endsWith('\n')) {
            System.out.println()
          }
        }
        System.out.println("Total for workspace doctests: ${counts.passed} passed; " +
            "${counts.failed} failed; ${counts.ignored} ignored; ${counts.filtered} filtered out")
        System.out.flush()
      }

      String line = "passed=${counts.passed} failed=${counts.failed} " +
          "ignored=${counts.ignored} filtered=${counts.filtered}"
      result.parentFile.mkdirs()
      result.text = "${line} status=${failedExit ? 'FAILED' : 'EXECUTED'}\n"
      if (failedExit) {
        stamp.delete()
        throw new GradleException('Workspace doctests failed')
      }
      RustSdkBuild.writeStamp(stamp, "${line}\n")
    }
  }

  /** Runs a crate's compiled test binaries (or {@code cargo test -p <pkg>}) and writes its result and stamp. */
  abstract static class CrateTestWorkAction implements WorkAction<CrateTestWorkParams> {
    @PackageScope static final Object PRINT_LOCK = new Object()

    @PackageScope
    static int runCapturing(List<String> cmd, File dir, Map<String, String> env, StringBuilder out) {
      ProcessBuilder pb = new ProcessBuilder(cmd)
      pb.directory(dir)
      pb.redirectErrorStream(true)
      pb.environment().putAll(env)
      Process proc = pb.start()
      proc.outputStream.close()
      try {
        String text = proc.inputStream.getText('UTF-8')
        int exit = proc.waitFor()
        out.append(text)
        return exit
      } finally {
        RustSdkBuild.destroyProcessTree(proc)
      }
    }

    @PackageScope
    static File resultFileOf(File stamp) {
      return new File(stamp.parentFile, "${stamp.name}.result")
    }

    @Override
    void execute() {
      CrateTestWorkParams p = parameters
      String pkg = p.pkg.get()
      File rustDir = p.rustDir.get()
      File crateDir = p.crateDir.get()
      List<String> testArgs = p.testArgs.get()
      boolean cont = p.continueOnFailure.get()
      List<String> noFailFast = cont ? ['--no-fail-fast'] : new ArrayList<String>()
      Map<String, String> cargoEnv = new LinkedHashMap<>(p.environment.get())
      Map<String, String> binEnv = new LinkedHashMap<>(cargoEnv)
      binEnv.put('CARGO_MANIFEST_DIR', crateDir.absolutePath)
      binEnv.put('CARGO_MANIFEST_PATH', new File(crateDir, 'Cargo.toml').absolutePath)
      binEnv.put('CARGO_PKG_NAME', pkg)
      if (System.getenv('CARGO') == null && !binEnv.containsKey('CARGO')) {
        binEnv.put('CARGO', 'cargo')
      }

      File stamp = p.stampFile.get().asFile
      File result = resultFileOf(stamp)
      result.delete()
      synchronized (PRINT_LOCK) {
        System.out.println("Running ${pkg}")
        System.out.flush()
      }

      StringBuilder combinedOut = new StringBuilder()
      boolean failedExit = false

      if (p.useManifest.get()) {
        List<String[]> binaries = []
        File mf = p.manifestFile.get().asFile
        mf.eachLine('UTF-8') { String line ->
          if (!line.isEmpty()) {
            String[] parts = line.split('\t', 3)
            if (parts.length == 3 && parts[0] == pkg) {
              binaries.add([parts[1], parts[2]] as String[])
            }
          }
        }
        for (String[] entry : binaries) {
          String targetName = entry[0]
          String bin = entry[1]
          if (combinedOut.length() > 0 && combinedOut.charAt(combinedOut.length() - 1) != (char) '\n') {
            combinedOut.append('\n')
          }
          combinedOut.append("Running ${targetName} (${bin})\n")
          int code = runCapturing([bin] + testArgs, crateDir, binEnv, combinedOut)
          if (code != 0) {
            if (combinedOut.length() > 0 && combinedOut.charAt(combinedOut.length() - 1) != (char) '\n') {
              combinedOut.append('\n')
            }
            combinedOut.append("Test binary ${targetName} exited with code ${code}\n")
            failedExit = true
            if (!cont) {
              break
            }
          }
        }
      } else {
        List<String> cargoCmd = ['cargo', 'test', '-p', pkg] + p.featureScope.get() + noFailFast +
            (testArgs.isEmpty() ? new ArrayList<String>() : ['--'] + testArgs)
        int code = runCapturing(cargoCmd, rustDir, cargoEnv, combinedOut)
        if (code != 0) {
          failedExit = true
        }
      }

      Counts counts = countResults(combinedOut.toString(), testArgs.isEmpty())
      synchronized (PRINT_LOCK) {
        if ((failedExit || requestsTestOutput(testArgs)) && combinedOut.length() > 0) {
          System.out.print(combinedOut.toString())
          if (!combinedOut.toString().endsWith('\n')) {
            System.out.println()
          }
        }
        System.out.println("Total for ${pkg}: ${counts.passed} passed; ${counts.failed} failed; " +
            "${counts.ignored} ignored; ${counts.filtered} filtered out")
        System.out.flush()
      }

      String line = "passed=${counts.passed} failed=${counts.failed} " +
          "ignored=${counts.ignored} filtered=${counts.filtered}"
      result.parentFile.mkdirs()
      result.text = "${line} status=${failedExit ? 'FAILED' : 'EXECUTED'}\n"
      if (failedExit) {
        stamp.delete()
        throw new GradleException("Tests failed for ${pkg}")
      }
      RustSdkBuild.writeStamp(stamp, "${line}\n")
    }
  }

  /** The test counts of one crate or doctest suite. */
  private static class Counts {
    int passed
    int failed
    int ignored
    int filtered
    String status
  }

  /** Returns whether the test arguments ask libtest to print output even on passing runs. */
  private static boolean requestsTestOutput(List<String> testArgs) {
    return testArgs.any { String arg ->
      arg in [
        '--nocapture',
        '--show-output',
        '--list',
        '--help',
        '-h',
        '--report-time',
        '--format',
        '--version',
        '-V',
      ] || arg.startsWith('--format=')
    }
  }

  static void register(RustSdkBuild build) {
    String rawConcurrency = build.project.findProperty('testConcurrency')?.toString()?.trim()
    int testConcurrency = 4
    if (rawConcurrency) {
      try {
        testConcurrency = Integer.parseInt(rawConcurrency)
      } catch (NumberFormatException e) {
        throw new GradleException(
            "Invalid -PtestConcurrency='${rawConcurrency}': expected a positive integer", e)
      }
      if (testConcurrency < 1) {
        throw new GradleException(
            "Invalid -PtestConcurrency='${rawConcurrency}': expected a positive integer")
      }
    }
    Provider<RustTestCoordinatorService> coordinator = build.project.gradle.sharedServices.registerIfAbsent(
        "rustTestCoordinator_${build.project.path.replace(':', '_')}".toString(),
        RustTestCoordinatorService.class,
        { BuildServiceSpec<BuildServiceParameters.None> spec ->
          spec.maxParallelUsages.set(testConcurrency)
        } as Action<BuildServiceSpec<BuildServiceParameters.None>>)
    String defaultThreads = build.selectedPkg == null && testConcurrency > 1
        ? Math.max(2, (int) Math.ceil(Runtime.runtime.availableProcessors() / (double) testConcurrency)).toString()
        : null

    registerCompileWorkspaceTests(build)
    File doctestStamp = doctestStampFile(build)
    TaskProvider<Task> doctestTask = registerTestWorkspaceDoctests(
        build, doctestStamp, coordinator, defaultThreads)

    Map<String, File> stampFiles = new LinkedHashMap<>()
    for (String pkg : build.workspace.topoOrder) {
      File stamp = stampFile(build, pkg)
      stampFiles[pkg] = stamp
      build.testTasks[pkg] = registerCrateTest(build, pkg, stamp, coordinator, defaultThreads)
    }
    registerSummary(build, stampFiles, doctestTask, doctestStamp, coordinator)
    registerTest(build)
  }

  private static void registerCompileWorkspaceTests(RustSdkBuild build) {
    File manifest = build.workspaceTestManifest
    build.project.tasks.register('compileWorkspaceTests') { Task task ->
      task.group = 'Verification'
      task.description = 'Compile all workspace test binaries in one Cargo pass'
      task.usesService(build.cargoLock)
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy', 'clippyLintReport',
          'buildWorkspace')
      task.inputs.property('beamSdkVersion', build.versions.sdkVersion)
      task.inputs.property('beamReleaseVersion', build.versions.releaseVersion)
      task.inputs.property('beamVersion', build.versions.beamVersion)
      task.inputs.property('cargoTargetDir', build.cargoTargetDir().canonicalPath)
      task.inputs.property('cargoBuildDir', build.cargoBuildDir().canonicalPath)
      task.inputs.files(build.workspaceRootFiles).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.libAndTestInputs(build.workspace.topoOrder))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      task.outputs.file(manifest)
      task.outputs.upToDateWhen {
        File targetDir = build.cargoTargetDir()
        File buildDir = build.cargoBuildDir()
        String targetPrefix = targetDir.canonicalPath + File.separator
        String buildPrefix = buildDir.canonicalPath + File.separator
        (targetDir.exists() || buildDir.exists()) &&
            manifest.isFile() &&
            manifest.readLines('UTF-8').every { String line ->
              if (line.isEmpty()) {
                return true
              }
              String[] parts = line.split('\t', 3)
              if (parts.length != 3) {
                return false
              }
              File exe = new File(parts[2])
              String canonical = exe.canonicalPath
              return exe.isFile() && (canonical.startsWith(targetPrefix) || canonical.startsWith(buildPrefix))
            }
      }
      task.doLast {
        ProcessBuilder pb = new ProcessBuilder(
            ['cargo', 'test'] + build.workspaceScope + ['--no-run', '--message-format=json'])
        pb.directory(build.rustDir)
        pb.environment().putAll(build.versions.cargoEnv())
        Process proc = pb.start()
        proc.outputStream.close()
        Thread errThread = Thread.start {
          try {
            proc.errorStream.eachLine('UTF-8') { String line -> System.err.println(line) }
          } catch (IOException ignored) {
            // Stream closed on process termination.
          }
        }
        JsonSlurper slurper = new JsonSlurper()
        List<String> entries = []
        StringBuilder diagnostics = new StringBuilder()
        boolean ok = false
        try {
          int exit
          try {
            proc.inputStream.eachLine('UTF-8') { String line ->
              String trimmed = line.trim()
              if (trimmed.startsWith('{')) {
                try {
                  collectManifestMessage(slurper.parseText(trimmed), build.workspace.dirToPkg, entries, diagnostics)
                } catch (JsonException ignored) {
                  // Skip non-JSON stdout lines from build scripts or proc-macros.
                }
              }
            }
            exit = proc.waitFor()
          } finally {
            RustSdkBuild.destroyProcessTree(proc)
            errThread.join(5_000)
          }
          if (exit != 0) {
            if (diagnostics.length() > 0) {
              System.err.print(diagnostics.toString())
            }
            throw new GradleException("cargo test --workspace --no-run failed with exit code ${exit}")
          }
          entries.sort()
          manifest.parentFile.mkdirs()
          manifest.setText(entries.isEmpty() ? '' : (entries.join('\n') + '\n'), 'UTF-8')
          ok = true
        } finally {
          if (!ok) {
            manifest.delete()
          }
        }
      }
    }
  }

  @CompileDynamic
  private static void collectManifestMessage(
      Object msg, Map<String, String> dirToPkg, List<String> entries, StringBuilder diagnostics) {
    if (msg.reason == 'compiler-message' && msg.message?.rendered) {
      if (msg.message.level?.toString()?.startsWith('error')) {
        diagnostics.append(msg.message.rendered)
      }
    } else if (msg.reason == 'compiler-artifact' && msg.executable != null && msg.manifest_path) {
      boolean isTestTarget = msg.target?.test == true &&
          (msg.profile?.test == true || (msg.target?.kind instanceof List && 'test' in msg.target.kind))
      if (isTestTarget) {
        String pkg = dirToPkg[new File(msg.manifest_path.toString()).parentFile.canonicalPath]
        if (pkg != null) {
          entries.add("${pkg}\t${msg.target.name}\t${msg.executable}".toString())
        }
      }
    }
  }

  private static File doctestStampFile(RustSdkBuild build) {
    return build.buildFile(
        "test-results/cargo/doctests/test-workspace${build.testArgs ? '-filtered' : ''}.txt")
  }

  private static TaskProvider<Task> registerTestWorkspaceDoctests(
      RustSdkBuild build,
      File stampFile,
      Provider<RustTestCoordinatorService> coordinator,
      String defaultThreads) {
    List<String> testArgs = build.testArgs
    return build.project.tasks.register('testWorkspaceDoctests') { Task task ->
      task.group = 'Verification'
      task.description = 'Run all workspace Rust doctests in one Cargo pass'
      task.usesService(coordinator)
      task.usesService(build.cargoLock)
      task.dependsOn('compileWorkspaceTests')
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy', 'clippyLintReport',
          'buildWorkspace')
      task.finalizedBy('testSummary')

      task.inputs.property('beamSdkVersion', build.versions.sdkVersion)
      task.inputs.property('beamReleaseVersion', build.versions.releaseVersion)
      task.inputs.property('beamVersion', build.versions.beamVersion)
      task.inputs.property('benchmarkPackages', build.project.provider {
        build.extension.benchmarkPackages.get().toList().sort()
      })
      task.inputs.property('testArgs', testArgs)
      task.inputs.files(build.workspaceRootFiles).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.project.provider {
        Set<String> closure = new LinkedHashSet<>()
        build.defaultPackages().each { String pkg ->
          closure.addAll(build.workspace.crateWorkspaceClosure[pkg] ?: Collections.<String>emptySet())
        }
        return build.libInputs(closure)
      }).withPathSensitivity(PathSensitivity.RELATIVE)

      task.outputs.file(stampFile)
      task.outputs.upToDateWhen {
        testArgs.isEmpty() && (!stampFile.isFile() || readStamp(stampFile) != null)
      }
      task.outputs.cacheIf { testArgs.isEmpty() }

      task.doLast {
        stampFile.delete()
        CrateTestWorkAction.resultFileOf(stampFile).delete()
        List<String> benchmarkExcludes = build.extension.benchmarkPackages.get()
            .toList()
            .sort()
            .collectMany { String pkg -> ['--exclude', pkg] }
        List<String> docCmd = ['cargo', 'test', '--doc'] + build.workspaceScope + benchmarkExcludes +
            build.noFailFast + (testArgs.isEmpty() ? new ArrayList<String>() : ['--'] + testArgs)
        Map<String, String> procEnv = baseTestEnv(build, defaultThreads)
        build.workerExecutor.noIsolation().submit(DoctestWorkAction.class, { DoctestWorkParams p ->
          p.rustDir.set(build.rustDir)
          p.stampFile.set(stampFile)
          p.command.set(docCmd)
          p.testArgs.set(testArgs)
          p.environment.set(procEnv)
        } as Action<DoctestWorkParams>)
      }
    }
  }

  private static Map<String, String> baseTestEnv(RustSdkBuild build, String defaultThreads) {
    Map<String, String> env = new LinkedHashMap<>(build.versions.cargoEnv())
    String javaHome = System.getenv('JAVA_HOME') ?: System.getProperty('java.home')
    if (javaHome != null) {
      env.put('JAVA_HOME', javaHome)
    }
    if (defaultThreads != null && System.getenv('RUST_TEST_THREADS') == null) {
      env.put('RUST_TEST_THREADS', defaultThreads)
    }
    return env
  }

  private static File stampFile(RustSdkBuild build, String pkg) {
    boolean manifestMode = build.selectedPkg == null
    boolean narrowFeatures = build.selectedPkg == pkg && build.onlyFeatures != null
    String featureKey = build.onlyFeatures != null && !build.onlyFeatures.trim().isEmpty()
        ? "only-${build.onlyFeatures.replaceAll('[^a-zA-Z0-9_-]', '_')}"
        : 'none'
    String featureSuffix = narrowFeatures ? "-features-${featureKey}" : ''
    String filterSuffix = build.testArgs ? '-filtered' : ''
    String modeSuffix = manifestMode ? '-workspace' : ''
    return build.buildFile("test-results/cargo/${pkg}/test${modeSuffix}${featureSuffix}${filterSuffix}.txt")
  }

  private static TaskProvider<Task> registerCrateTest(
      RustSdkBuild build,
      String pkg,
      File stampFile,
      Provider<RustTestCoordinatorService> coordinator,
      String defaultThreads) {
    List<String> testArgs = build.testArgs
    boolean manifestMode = build.selectedPkg == null
    boolean narrowFeatures = build.selectedPkg == pkg && build.onlyFeatures != null
    String testMode = manifestMode ? 'manifest' : 'pkg'
    List<String> featureScope = narrowFeatures ? build.featureScope : new ArrayList<String>()
    Set<String> closure = manifestMode
        ? build.workspace.crateWorkspaceClosure[pkg]
        : build.workspace.crateClosure[pkg]
    String activeFeaturesInput = manifestMode
        ? closure.toList().sort().collect { String dep ->
            List<String> active = (build.workspace.workspaceActiveFeatures[dep] ?: Collections.<String>emptySet())
                .toList().sort()
            return "${dep}=${active.join(',')}"
          }.join(';')
        : ''

    return build.project.tasks.register("test_${pkg}".toString()) { Task task ->
      task.group = 'Verification'
      task.description = manifestMode
          ? "Run compiled test binaries for ${pkg} (use :test -Ppkg=${pkg} or :testWorkspaceDoctests for doctests)"
          : "Run tests for ${pkg}"
      task.usesService(coordinator)
      task.finalizedBy('testSummary')
      task.mustRunAfter('clean', 'cleanWorkspace', 'cleanSdk', 'fmt', 'clippyFix', 'clippy', 'clippyLintReport',
          'buildWorkspace')
      if (manifestMode) {
        task.dependsOn('compileWorkspaceTests')
      } else {
        task.usesService(build.cargoLock)
        task.mustRunAfter('compileWorkspaceTests')
      }

      task.inputs.property('pkg', pkg)
      task.inputs.property('beamSdkVersion', build.versions.sdkVersion)
      task.inputs.property('beamReleaseVersion', build.versions.releaseVersion)
      task.inputs.property('beamVersion', build.versions.beamVersion)
      task.inputs.property('featureScope', featureScope)
      task.inputs.property('activeFeatures', activeFeaturesInput)
      task.inputs.property('testArgs', testArgs)
      task.inputs.property('testMode', testMode)
      task.inputs.files(build.workspaceRootFiles).withPathSensitivity(PathSensitivity.RELATIVE)
      if ('apache-beam-model' in closure) {
        task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      }
      closure.each { String dep ->
        task.inputs.files(build.workspace.libInputFiles(dep)).withPathSensitivity(PathSensitivity.RELATIVE)
      }
      task.inputs.files(build.testInputFiles(pkg)).withPathSensitivity(PathSensitivity.RELATIVE)

      task.outputs.file(stampFile)
      task.outputs.upToDateWhen {
        testArgs.isEmpty() && (!stampFile.isFile() || readStamp(stampFile) != null)
      }
      task.outputs.cacheIf { testArgs.isEmpty() }

      task.doLast {
        stampFile.delete()
        CrateTestWorkAction.resultFileOf(stampFile).delete()
        Map<String, String> procEnv = baseTestEnv(build, defaultThreads)
        boolean keepGoing = build.project.gradle.startParameter.continueOnFailure
        build.workerExecutor.noIsolation().submit(CrateTestWorkAction.class, { CrateTestWorkParams p ->
          p.pkg.set(pkg)
          p.rustDir.set(build.rustDir)
          p.crateDir.set(build.workspace.crateDir[pkg])
          p.manifestFile.set(build.workspaceTestManifest)
          p.stampFile.set(stampFile)
          p.useManifest.set(manifestMode)
          p.continueOnFailure.set(keepGoing)
          p.featureScope.set(featureScope)
          p.testArgs.set(testArgs)
          p.environment.set(procEnv)
        } as Action<CrateTestWorkParams>)
      }
    }
  }

  /** Adds the {@code test result:} lines of the cargo output. */
  private static Counts countResults(String output, boolean noFilter) {
    Counts total = new Counts()
    Matcher m = (output =~
        /test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; \d+ measured; (\d+) filtered out/)
    while (m.find()) {
      int filtered = m.group(4) as int
      // A test that runs its own binary with `--exact` prints a second line with a filter.
      if (noFilter && filtered > 0) {
        continue
      }
      total.passed += m.group(1) as int
      total.failed += m.group(2) as int
      total.ignored += m.group(3) as int
      total.filtered += filtered
    }
    return total
  }

  /** Reads the counts of a stamp file, or null if the file has none. */
  private static Counts readStamp(File stampFile) {
    if (!stampFile.isFile()) {
      return null
    }
    Matcher m = (stampFile.text =~ /passed=(\d+)\s+failed=(\d+)\s+ignored=(\d+)\s+filtered=(\d+)/)
    if (!m.find()) {
      return null
    }
    return new Counts(
        passed: m.group(1) as int,
        failed: m.group(2) as int,
        ignored: m.group(3) as int,
        filtered: m.group(4) as int)
  }

  private static Counts readResultFile(File resultFile) {
    Counts counts = readStamp(resultFile)
    if (counts == null) {
      return null
    }
    Matcher status = (resultFile.text =~ /status=(\w+)/)
    counts.status = status.find() ? status.group(1) : 'EXECUTED'
    return counts
  }

  private static void registerSummary(
      RustSdkBuild build,
      Map<String, File> stampFiles,
      TaskProvider<Task> doctestTask,
      File doctestStampFile,
      Provider<RustTestCoordinatorService> coordinator) {
    build.project.tasks.register('testSummary') { Task task ->
      task.group = 'Verification'
      task.description = 'Print the aggregated per-crate test summary'
      task.usesService(coordinator)
      task.mustRunAfter(build.testTasks.values())
      task.mustRunAfter(doctestTask)
      task.doLast {
        Map<String, Counts> rows = new LinkedHashMap<>()
        build.workspace.topoOrder.each { String pkg ->
          Counts counts = collectTaskRow(build.testTasks[pkg], stampFiles[pkg])
          if (counts != null) {
            rows[pkg] = counts
          }
        }
        Counts docCounts = collectTaskRow(doctestTask, doctestStampFile)
        if (docCounts != null) {
          rows['workspace doctests'] = docCounts
        }
        printSummary(task.logger, rows)
      }
    }
  }

  private static Counts collectTaskRow(TaskProvider<Task> tp, File stamp) {
    if (tp == null || stamp == null) {
      return null
    }
    TaskState state = tp.get().state
    if (state.upToDate) {
      Counts cached = readStamp(stamp)
      if (cached != null) {
        cached.status = state.skipMessage ?: 'UP-TO-DATE'
        return cached
      }
      return null
    }
    if (state.executed && !state.skipped) {
      Counts result = readResultFile(CrateTestWorkAction.resultFileOf(stamp))
      if (result == null) {
        return state.failure != null ? new Counts(status: 'FAILED') : null
      }
      if (state.failure != null) {
        result.status = 'FAILED'
      }
      return result
    }
    return null
  }

  private static void printSummary(Logger logger, Map<String, Counts> rows) {
    if (rows.isEmpty()) {
      return
    }
    int crateCount = (int) rows.keySet().count { String k -> k != 'workspace doctests' }
    int nameWidth = Math.max(28, rows.keySet().collect { String pkg -> pkg.length() }.max() + 2)
    String separator = '-' * (nameWidth + 46)
    String rowFormat = "%-${nameWidth}s %8d %8d %9d %10d"
    logger.lifecycle(separator)
    logger.lifecycle(String.format("%-${nameWidth}s %8s %8s %9s %10s   %s",
        'Crate', 'Passed', 'Failed', 'Ignored', 'Filtered', 'Status'))
    logger.lifecycle(separator)
    rows.each { String pkg, Counts c ->
      logger.lifecycle(String.format("${rowFormat}   %s", pkg, c.passed, c.failed, c.ignored, c.filtered, c.status))
    }
    logger.lifecycle(separator)
    boolean hasDoctests = rows.containsKey('workspace doctests')
    String totalLabel = crateCount > 0
        ? "Total (${crateCount} ${crateCount == 1 ? 'crate' : 'crates'}${hasDoctests ? ' + doctests' : ''})"
        : 'Total (doctests)'
    logger.lifecycle(String.format(rowFormat,
        totalLabel.toString(),
        rows.values().sum { Counts c -> c.passed },
        rows.values().sum { Counts c -> c.failed },
        rows.values().sum { Counts c -> c.ignored },
        rows.values().sum { Counts c -> c.filtered }))
    logger.lifecycle(separator)
  }

  private static void registerTest(RustSdkBuild build) {
    build.project.tasks.register('test') { Task task ->
      task.group = 'Verification'
      task.description = 'Run tests (the workspace, or one crate with -Ppkg=<crate>; ' +
          '-PtestArgs=<args> after --; -PtestConcurrency=<n> parallel crates; --continue runs every test binary)'
      task.finalizedBy('testSummary')
      String pkg = build.selectedPkg
      if (pkg == null) {
        task.dependsOn('compileWorkspaceTests', 'testWorkspaceDoctests')
        task.dependsOn(build.project.provider {
          build.defaultPackages().collect { String name -> build.testTasks[name] }
        })
      } else if (build.testTasks.containsKey(pkg)) {
        task.dependsOn(build.testTasks[pkg])
      } else {
        throw new GradleException("Unknown Rust workspace package '${pkg}'. " +
            "Available packages: ${build.workspace.topoOrder.join(', ')}")
      }
    }
  }
}
