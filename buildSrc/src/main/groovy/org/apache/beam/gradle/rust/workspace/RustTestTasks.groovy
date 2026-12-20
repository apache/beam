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
 * <p>A change to a crate's tests runs only that crate. A change to library sources runs only the
 * crates that depend on them. A change to any member Cargo.toml in workspace mode runs all crates.
 */
@CompileStatic
class RustTestTasks {

  private static final List<String> PRE_TEST_TASKS = [
    'clean',
    'cleanWorkspace',
    'cleanSdk',
    'fmt',
    'clippyFix',
    'clippy',
    'clippyLintReport',
    'buildWorkspace',
  ]

  /** Limits how many workspace test tasks execute in parallel. */
  abstract static class RustTestCoordinatorService implements BuildService<BuildServiceParameters.None> {}

  /** Parameters for {@link RustTestWorkAction}. */
  static interface RustTestWorkParams extends WorkParameters {
    Property<String> getLabel()
    Property<File> getWorkingDir()
    RegularFileProperty getManifestFile()
    RegularFileProperty getStampFile()
    Property<Boolean> getUseManifest()
    Property<Boolean> getContinueOnFailure()
    Property<Boolean> getSkipNestedFiltered()
    ListProperty<String> getCommand()
    ListProperty<String> getTestArgs()
    MapProperty<String, String> getEnvironment()
  }

  /** Runs compiled crate test binaries or a Cargo test command and writes the result and stamp files. */
  abstract static class RustTestWorkAction implements WorkAction<RustTestWorkParams> {
    private static final Object PRINT_LOCK = new Object()

    @PackageScope
    static File resultFileOf(File stamp) {
      return new File(stamp.parentFile, "${stamp.name}.result")
    }

    @PackageScope
    static void finishTestRun(
        String label,
        File stamp,
        List<String> testArgs,
        String output,
        boolean failedExit,
        boolean noFilter,
        String failureMessage) {
      Counts counts = countResults(output, noFilter)
      synchronized (PRINT_LOCK) {
        if ((failedExit || requestsTestOutput(testArgs)) && !output.isEmpty()) {
          System.out.print(output)
          if (!output.endsWith('\n')) {
            System.out.println()
          }
        }
        System.out.println("Total for ${label}: ${counts.passed} passed; " +
            "${counts.failed} failed; ${counts.ignored} ignored; ${counts.filtered} filtered out")
        System.out.flush()
      }
      String line = "passed=${counts.passed} failed=${counts.failed} " +
          "ignored=${counts.ignored} filtered=${counts.filtered}"
      File result = resultFileOf(stamp)
      result.parentFile.mkdirs()
      result.setText("${line} status=${failedExit ? 'FAILED' : 'EXECUTED'}\n", 'UTF-8')
      if (failedExit) {
        stamp.delete()
        throw new GradleException(failureMessage)
      }
      RustSdkBuild.writeStamp(stamp, "${line}\n")
    }

    @Override
    void execute() {
      RustTestWorkParams p = parameters
      String label = p.label.get()
      File workingDir = p.workingDir.get()
      List<String> testArgs = p.testArgs.get()
      File stamp = p.stampFile.get().asFile
      resultFileOf(stamp).delete()
      synchronized (PRINT_LOCK) {
        System.out.println("Running ${label}")
        System.out.flush()
      }

      StringBuilder combinedOut = new StringBuilder()
      boolean failedExit = false
      if (p.useManifest.get()) {
        failedExit = executeManifestBinaries(
            label,
            workingDir,
            p.manifestFile.get().asFile,
            testArgs,
            p.environment.get(),
            p.continueOnFailure.get(),
            combinedOut)
      } else {
        int code = RustSdkBuild.runProcess(
            p.command.get(), workingDir, p.environment.get(), true,
            { String line -> combinedOut.append(line).append('\n') })
        failedExit = code != 0
      }

      finishTestRun(label, stamp, testArgs, combinedOut.toString(), failedExit, p.skipNestedFiltered.get(),
          "Tests failed for ${label}")
    }

    @PackageScope
    static boolean executeManifestBinaries(
        String pkg,
        File crateDir,
        File manifestFile,
        List<String> testArgs,
        Map<String, String> baseEnv,
        boolean continueOnFailure,
        StringBuilder combinedOut) {
      Map<String, String> binEnv = new LinkedHashMap<>(baseEnv)
      // Compile-time env!("CARGO_BIN_EXE_*") and env!("CARGO_TARGET_TMPDIR") work in manifest mode;
      // runtime env lookups for those variables require -Ppkg=<crate>.
      binEnv.put('CARGO_MANIFEST_DIR', crateDir.absolutePath)
      binEnv.put('CARGO_MANIFEST_PATH', new File(crateDir, 'Cargo.toml').absolutePath)
      binEnv.put('CARGO_PKG_NAME', pkg)
      if (System.getenv('CARGO') == null && !binEnv.containsKey('CARGO')) {
        binEnv.put('CARGO', 'cargo')
      }

      List<String[]> binaries = []
      Set<String> libPaths = new LinkedHashSet<>()
      manifestFile.eachLine('UTF-8') { String line ->
        if (line.startsWith(LINK_PATH_PREFIX)) {
          String path = line.substring(LINK_PATH_PREFIX.length())
          if (!path.isEmpty()) {
            libPaths.add(path)
          }
        } else if (!line.isEmpty()) {
          String[] parts = line.split('\t', 3)
          if (parts.length == 3 && parts[0] == pkg) {
            binaries.add([parts[1], parts[2]] as String[])
          }
        }
      }
      if (!binaries.isEmpty()) {
        Set<String> searchDirs = new LinkedHashSet<>()
        for (String[] entry : binaries) {
          File parent = new File(entry[1]).parentFile
          if (parent != null) {
            searchDirs.add(parent.absolutePath)
            File profileDir = profileDirOf(parent)
            if (profileDir != null) {
              File depsDir = new File(profileDir, 'deps')
              if (depsDir.isDirectory()) {
                searchDirs.add(depsDir.absolutePath)
              }
              searchDirs.add(profileDir.absolutePath)
            }
          }
        }
        searchDirs.addAll(libPaths)
        prependLibraryPaths(binEnv, System.getProperty('os.name') ?: '', searchDirs)
      }

      boolean failedExit = false
      for (String[] entry : binaries) {
        String targetName = entry[0]
        String bin = entry[1]
        combinedOut.append("Running ${targetName} (${bin})\n")
        int code = RustSdkBuild.runProcess(
            [bin] + testArgs, crateDir, binEnv, true,
            { String line -> combinedOut.append(line).append('\n') })
        if (code != 0) {
          combinedOut.append("Test binary ${targetName} exited with code ${code}\n")
          failedExit = true
          if (!continueOnFailure) {
            break
          }
        }
      }
      return failedExit
    }
  }

  /** The test counts of one crate or doctest suite. */
  @PackageScope
  static class Counts {
    int passed
    int failed
    int ignored
    int filtered
    String status
  }

  /** Returns whether the test arguments ask libtest to print output even on passing runs. */
  @PackageScope
  static boolean requestsTestOutput(List<String> testArgs) {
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

  /** Parses {@code -PtestConcurrency}, defaulting to 4 when unset and rejecting non-positive or blank values. */
  @PackageScope
  static int parseTestConcurrency(Object rawProp) {
    if (rawProp == null) {
      return 4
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

  @PackageScope
  static final String LINK_PATH_PREFIX = '#LINK_PATH\t'

  /** Prepends native library search directories to the OS dynamic loader variable, matching {@code cargo test}. */
  @PackageScope
  static void prependLibraryPaths(
      Map<String, String> env,
      String osName,
      Collection<String> paths,
      Map<String, String> parentEnv = System.getenv()) {
    List<String> clean = paths.collect { String s -> s?.trim() }.findAll { String s -> s != null && !s.isEmpty() }.unique()
    if (clean.isEmpty()) {
      return
    }
    String lowerOs = osName.toLowerCase(Locale.ROOT)
    String key
    if (lowerOs.contains('mac') || lowerOs.contains('darwin')) {
      key = 'DYLD_FALLBACK_LIBRARY_PATH'
    } else if (RustSdkBuild.isWindowsOs(osName)) {
      key = env.keySet().find { String k -> k.equalsIgnoreCase('PATH') } ?:
          parentEnv.keySet().find { String k -> k.equalsIgnoreCase('PATH') } ?: 'PATH'
    } else {
      key = 'LD_LIBRARY_PATH'
    }
    String existing = env.containsKey(key) ? env[key] : parentEnv[key]
    List<String> combined = new ArrayList<>(clean)
    if (existing != null && !existing.isEmpty()) {
      combined.add(existing)
    } else if (key == 'DYLD_FALLBACK_LIBRARY_PATH') {
      String home = System.getProperty('user.home')
      if (home != null && !home.isEmpty()) {
        combined.add("${home}/lib".toString())
      }
      combined.add('/usr/local/lib')
      combined.add('/usr/lib')
    }
    env.put(key, combined.join(File.pathSeparator))
  }

  static void register(RustSdkBuild build) {
    int testConcurrency = parseTestConcurrency(build.project.findProperty('testConcurrency'))
    Provider<RustTestCoordinatorService> coordinator = build.project.gradle.sharedServices.registerIfAbsent(
        "rustTestCoordinator_${build.project.path.replace(':', '_')}".toString(),
        RustTestCoordinatorService.class,
        { BuildServiceSpec<BuildServiceParameters.None> spec ->
          spec.maxParallelUsages.set(testConcurrency)
        } as Action<BuildServiceSpec<BuildServiceParameters.None>>)
    String defaultThreads = build.manifestMode && testConcurrency > 1
        ? Math.max(2, (int) Math.ceil(Runtime.runtime.availableProcessors() / (double) testConcurrency)).toString()
        : null

    registerCompileWorkspaceTests(build)

    Map<String, File> stampFiles = new LinkedHashMap<>()
    for (String pkg : build.workspace.topoOrder) {
      File stamp = stampFile(build, pkg)
      stampFiles[pkg] = stamp
      build.testTasks[pkg] = registerCrateTest(build, pkg, stamp, coordinator, defaultThreads)
    }
    File doctestStamp = doctestStampFile(build)
    TaskProvider<Task> doctestTask = registerTestWorkspaceDoctests(build, doctestStamp, coordinator)
    registerSummary(build, stampFiles, doctestTask, doctestStamp)
    registerTest(build)
  }

  private static void registerCompileWorkspaceTests(RustSdkBuild build) {
    File manifest = build.workspaceTestManifest
    build.project.tasks.register('compileWorkspaceTests') { Task task ->
      task.group = 'Verification'
      task.description = 'Compile all workspace test binaries in one Cargo pass'
      task.usesService(build.cargoLock)
      task.mustRunAfter(PRE_TEST_TASKS)
      build.registerCommonCargoInputs(task, false)
      task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.libAndTestInputs(build.workspace.topoOrder))
          .withPathSensitivity(PathSensitivity.RELATIVE)
      task.outputs.file(manifest)
      task.outputs.upToDateWhen { isManifestUpToDate(manifest) }
      task.doLast {
        manifest.delete()
        Map<String, String> env = build.versions.cargoEnv()
        List<File> allowedLinkRoots = resolveCargoMetadataRoots(build.rustDir, env)
        List<String> rustcLibPaths = resolveRustcLibraryDirs(build.rustDir, env).collect { File dir ->
          RustSdkBuild.tryCanonicalPath(dir) ?: dir.absolutePath
        }.unique()
        // Compile all workspace crates (including benchmarkPackages) so direct test_<bench> tasks find binaries.
        List<String> compileCmd = compileWorkspaceTestsCommand(build.workspaceScope, build.noFailFast)
        JsonSlurper slurper = new JsonSlurper()
        List<String> entries = []
        Set<String> libPaths = new LinkedHashSet<>()
        StringBuilder diagnostics = new StringBuilder()
        boolean ok = false
        try {
          int exit = RustSdkBuild.runProcess(
              compileCmd,
              build.rustDir,
              env,
              false,
              { String line ->
                String trimmed = line.trim()
                if (trimmed.startsWith('{')) {
                  try {
                    collectManifestMessage(
                        slurper.parseText(trimmed),
                        build.workspace.dirToPkg,
                        build.rustDir,
                        entries,
                        diagnostics,
                        libPaths,
                        allowedLinkRoots)
                  } catch (JsonException ignored) {
                    // Skip non-JSON stdout lines from build scripts or proc-macros.
                  }
                }
              },
              { String line -> System.err.println(line) })
          if (exit != 0) {
            if (diagnostics.length() > 0) {
              System.err.print(diagnostics.toString())
            }
            throw new GradleException("cargo test --workspace --no-run failed with exit code ${exit}")
          }
          List<String> manifestLines = buildManifestLines(entries, libPaths, rustcLibPaths)
          manifest.parentFile.mkdirs()
          manifest.setText(manifestLines.isEmpty() ? '' : (manifestLines.join('\n') + '\n'), 'UTF-8')
          ok = true
        } finally {
          if (!ok) {
            manifest.delete()
          }
        }
      }
    }
  }

  @PackageScope
  static List<String> compileWorkspaceTestsCommand(List<String> workspaceScope, List<String> noFailFast) {
    return ['cargo', 'test'] + workspaceScope + ['--no-run', '--message-format=json'] + noFailFast
  }

  /** Orders test entries first, then sorted workspace link paths ahead of {@code rustc} sysroot dirs. */
  @PackageScope
  static List<String> buildManifestLines(
      Collection<String> entries, Collection<String> workspaceLibPaths, Collection<String> rustcLibPaths) {
    Set<String> orderedLibPaths = new LinkedHashSet<>(workspaceLibPaths.toList().sort())
    orderedLibPaths.addAll(rustcLibPaths)
    List<String> lines = []
    lines.addAll(entries.toList().unique().sort())
    lines.addAll(orderedLibPaths.collect { String path -> "${LINK_PATH_PREFIX}${path}".toString() })
    return lines
  }

  private static String captureStdoutQuietly(List<String> cmd, File rustDir, Map<String, String> env) {
    StringBuilder stdout = new StringBuilder()
    try {
      int exit = RustSdkBuild.runProcess(cmd, rustDir, env, false,
          { String line -> stdout.append(line).append('\n') })
      return exit == 0 ? stdout.toString() : ''
    } catch (IOException ignored) {
      return ''
    }
  }

  private static List<File> resolveCargoMetadataRoots(File rustDir, Map<String, String> env) {
    String stdout = captureStdoutQuietly(['cargo', 'metadata', '--no-deps', '--format-version', '1'], rustDir, env)
    return parseMetadataRoots(stdout, rustDir)
  }

  private static List<File> resolveRustcLibraryDirs(File rustDir, Map<String, String> env) {
    String rustc = [env['RUSTC'], System.getenv('RUSTC'), env['CARGO_BUILD_RUSTC'], System.getenv('CARGO_BUILD_RUSTC')]
        .find { String v -> v != null && !v.trim().isEmpty() }?.trim() ?: 'rustc'
    String stdout = captureStdoutQuietly([rustc, '--print', 'target-libdir', '--print', 'sysroot'], rustDir, env)
    return parseRustcLibraryDirs(stdout, rustDir)
  }

  /** Extracts existing {@code target-libdir} and sysroot library directories from {@code rustc --print}. */
  @PackageScope
  static List<File> parseRustcLibraryDirs(
      String stdout, File rustDir, boolean isWindows = RustSdkBuild.isWindowsOs(System.getProperty('os.name'))) {
    List<String> lines = (stdout ?: '').readLines().collect { String l -> l.trim() }.findAll { String l -> !l.isEmpty() }
    List<File> candidates = []
    if (lines.size() >= 1) {
      candidates.add(RustSdkBuild.resolveFile(rustDir, lines[0]))
    }
    if (lines.size() >= 2) {
      File sysrootDir = RustSdkBuild.resolveFile(rustDir, lines[1])
      candidates.add(new File(sysrootDir, 'lib'))
      if (isWindows) {
        candidates.add(new File(sysrootDir, 'bin'))
      }
    }
    return candidates.findAll { File d -> d.isDirectory() }
  }

  /** Extracts Cargo's resolved {@code target_directory} and {@code build_directory} from {@code cargo metadata}. */
  @PackageScope
  static List<File> parseMetadataRoots(String jsonText, File rustDir) {
    if (!jsonText) {
      return Collections.emptyList()
    }
    try {
      Object parsed = new JsonSlurper().parseText(jsonText)
      if (!(parsed instanceof Map)) {
        return Collections.emptyList()
      }
      Map<?, ?> map = (Map<?, ?>) parsed
      return ['target_directory', 'build_directory']
          .collect { String key -> map[key]?.toString()?.trim() }
          .findAll { String raw -> raw }
          .collect { String raw -> RustSdkBuild.resolveFile(rustDir, raw) }
    } catch (JsonException ignored) {
      return Collections.emptyList()
    }
  }

  /** Derives Cargo's {@code <profile>} directory from a {@code deps} or {@code build/.../out} directory. */
  @PackageScope
  static File profileDirOf(File dir) {
    if (dir == null) {
      return null
    }
    if (dir.name == 'deps') {
      return dir.parentFile
    }
    if (dir.name != 'out') {
      return null
    }
    // Derive <profile> from Cargo 1.98 (<profile>/build/<pkg>/<hash>/out) or classic (<profile>/build/<pkg-hash>/out).
    File depth2 = dir.parentFile?.parentFile
    File depth3 = depth2?.parentFile
    for (File candidateBuild : [depth3, depth2]) {
      if (candidateBuild != null && candidateBuild.name == 'build' && candidateBuild.parentFile != null) {
        return candidateBuild.parentFile
      }
    }
    return null
  }

  /** Checks that the manifest and every recorded test executable and {@code #LINK_PATH} directory exist. */
  @PackageScope
  static boolean isManifestUpToDate(File manifest) {
    if (manifest == null || !manifest.isFile()) {
      return false
    }
    return manifest.readLines('UTF-8').every { String line ->
      if (line.isEmpty()) {
        return true
      }
      if (line.startsWith(LINK_PATH_PREFIX)) {
        String path = line.substring(LINK_PATH_PREFIX.length())
        return !path.isEmpty() && new File(path).isDirectory()
      }
      String[] parts = line.split('\t', 3)
      return parts.length == 3 && !parts[0].isEmpty() && !parts[1].isEmpty() && new File(parts[2]).isFile()
    }
  }

  @CompileDynamic
  @PackageScope
  static void collectManifestMessage(
      Object msg,
      Map<String, String> dirToPkg,
      File rustDir,
      List<String> entries,
      StringBuilder diagnostics,
      Set<String> libPaths,
      Collection<File> allowedLinkRoots) {
    if (msg.reason == 'compiler-message' && msg.message?.rendered) {
      if (msg.message.level?.toString()?.startsWith('error')) {
        diagnostics.append(msg.message.rendered)
      }
    } else if (msg.reason == 'build-script-executed' && msg.linked_paths instanceof List) {
      // Cargo adds rustc-link-search paths to runtime library paths only when inside target/build roots (not framework=).
      Set<String> roots = new LinkedHashSet<>()
      for (File root : allowedLinkRoots) {
        String c = RustSdkBuild.tryCanonicalPath(root)
        if (c != null) {
          roots.add(c)
        }
      }
      if (msg.out_dir) {
        String outCanonical = RustSdkBuild.tryCanonicalPath(RustSdkBuild.resolveFile(rustDir, msg.out_dir.toString()))
        if (outCanonical != null) {
          roots.add(outCanonical)
          File profileDir = profileDirOf(new File(outCanonical))
          if (profileDir != null) {
            roots.add(profileDir.path)
          }
        }
      }
      if (!roots.isEmpty()) {
        for (Object rawPath : msg.linked_paths) {
          String raw = rawPath?.toString()?.trim()
          if (!raw || raw.startsWith('framework=')) {
            continue
          }
          String cleaned = raw.replaceFirst(/^(?:all|crate|dependency|native)=/, '').trim()
          File candidateDir = cleaned ? RustSdkBuild.resolveFile(rustDir, cleaned) : null
          String candidateCanonical = candidateDir?.isDirectory() ? RustSdkBuild.tryCanonicalPath(candidateDir) : null
          if (candidateCanonical != null && roots.any { String r -> RustSdkBuild.isInsideRoot(candidateCanonical, r) }) {
            libPaths.add(candidateCanonical)
          }
        }
      }
    } else if (msg.reason == 'compiler-artifact') {
      if (msg.target?.kind instanceof List &&
          ('dylib' in msg.target.kind || 'cdylib' in msg.target.kind) &&
          msg.filenames instanceof List) {
        for (Object rawFile : msg.filenames) {
          String trimmedFile = rawFile?.toString()?.trim()
          if (trimmedFile) {
            File parent = RustSdkBuild.resolveFile(rustDir, trimmedFile).parentFile
            if (parent != null && parent.isDirectory()) {
              libPaths.add(RustSdkBuild.tryCanonicalPath(parent) ?: parent.absolutePath)
            }
          }
        }
      }
      String rawExe = msg.executable?.toString()?.trim()
      if (rawExe && msg.manifest_path) {
        boolean isTestTarget = msg.target?.test == true &&
            (msg.profile?.test == true || (msg.target?.kind instanceof List && 'test' in msg.target.kind))
        if (isTestTarget) {
          String parentCanonical = RustSdkBuild.tryCanonicalPath(
              RustSdkBuild.resolveFile(rustDir, msg.manifest_path.toString()).parentFile)
          String pkg = parentCanonical != null ? dirToPkg[parentCanonical] : null
          if (pkg != null) {
            String exePath = RustSdkBuild.resolveFile(rustDir, rawExe).absolutePath
            entries.add("${pkg}\t${msg.target.name}\t${exePath}".toString())
          }
        }
      }
    }
  }

  private static File doctestStampFile(RustSdkBuild build) {
    return build.buildFile(
        "test-results/cargo/doctests/test-workspace${build.testArgs ? '-filtered' : ''}.txt")
  }

  private static void configureTestTask(
      Task task,
      RustSdkBuild build,
      File stampFile,
      Provider<RustTestCoordinatorService> coordinator) {
    List<String> testArgs = build.testArgs
    task.group = 'Verification'
    task.usesService(coordinator)
    task.finalizedBy('testSummary')
    task.mustRunAfter(PRE_TEST_TASKS)
    build.registerCommonCargoInputs(task)
    task.inputs.property('testArgs', testArgs)
    task.outputs.file(stampFile)
    task.outputs.upToDateWhen {
      testArgs.isEmpty() && (!stampFile.isFile() || readStamp(stampFile) != null)
    }
    task.outputs.cacheIf { testArgs.isEmpty() && !build.hasUncacheableCargoConfig() }
  }

  private static void submitTestWork(
      RustSdkBuild build,
      String label,
      File workingDir,
      File stampFile,
      boolean useManifest,
      boolean skipNestedFiltered,
      List<String> command,
      String defaultThreads) {
    stampFile.delete()
    RustTestWorkAction.resultFileOf(stampFile).delete()
    Map<String, String> procEnv = baseTestEnv(build, defaultThreads)
    boolean keepGoing = build.project.gradle.startParameter.continueOnFailure
    build.workerExecutor.noIsolation().submit(RustTestWorkAction.class, { RustTestWorkParams p ->
      p.label.set(label)
      p.workingDir.set(workingDir)
      if (useManifest) {
        p.manifestFile.set(build.workspaceTestManifest)
      }
      p.stampFile.set(stampFile)
      p.useManifest.set(useManifest)
      p.continueOnFailure.set(keepGoing)
      p.skipNestedFiltered.set(skipNestedFiltered)
      p.command.set(command)
      p.testArgs.set(build.testArgs)
      p.environment.set(procEnv)
    } as Action<RustTestWorkParams>)
  }

  private static TaskProvider<Task> registerTestWorkspaceDoctests(
      RustSdkBuild build,
      File stampFile,
      Provider<RustTestCoordinatorService> coordinator) {
    List<String> testArgs = build.testArgs
    return build.project.tasks.register('testWorkspaceDoctests') { Task task ->
      task.description = 'Run all workspace Rust doctests in one Cargo pass'
      configureTestTask(task, build, stampFile, coordinator)
      task.usesService(build.cargoLock)
      // Run after crate test tasks so cargo test --doc does not write to target/ while test binaries load from it.
      task.mustRunAfter(build.testTasks.values())
      task.mustRunAfter('compileWorkspaceTests')

      task.inputs.property('benchmarkPackages', build.project.provider {
        build.extension.benchmarkPackages.get().toList().sort()
      })
      task.inputs.files(build.workspace.memberTomlFiles).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.project.provider {
        Set<String> closure = build.defaultPackages().collectMany { String pkg ->
          build.workspace.crateClosure[pkg] ?: Collections.<String>emptySet()
        } as Set
        return build.libInputs(closure)
      }).withPathSensitivity(PathSensitivity.RELATIVE)

      task.doLast {
        List<String> benchmarkExcludes = build.extension.benchmarkPackages.get()
            .toList()
            .sort()
            .collectMany { String pkg -> ['--exclude', pkg] }
        List<String> docCmd = ['cargo', 'test', '--doc'] + build.workspaceScope + benchmarkExcludes +
            build.noFailFast + (testArgs.isEmpty() ? new ArrayList<String>() : ['--'] + testArgs)
        submitTestWork(build, 'workspace doctests', build.rustDir, stampFile, false, false, docCmd, null)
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
    boolean narrowFeatures = build.selectedPkg == pkg && build.onlyFeatures != null
    String featureKey = build.onlyFeatures != null && !build.onlyFeatures.trim().isEmpty()
        ? "only-${build.onlyFeatures.replaceAll('[^a-zA-Z0-9_-]', '_')}"
        : 'none'
    String featureSuffix = narrowFeatures ? "-features-${featureKey}" : ''
    String filterSuffix = build.testArgs ? '-filtered' : ''
    String modeSuffix = build.manifestMode ? '-workspace' : ''
    return build.buildFile("test-results/cargo/${pkg}/test${modeSuffix}${featureSuffix}${filterSuffix}.txt")
  }

  private static TaskProvider<Task> registerCrateTest(
      RustSdkBuild build,
      String pkg,
      File stampFile,
      Provider<RustTestCoordinatorService> coordinator,
      String defaultThreads) {
    List<String> testArgs = build.testArgs
    boolean manifestMode = build.manifestMode
    boolean narrowFeatures = build.selectedPkg == pkg && build.onlyFeatures != null
    List<String> featureScope = narrowFeatures ? build.featureScope : new ArrayList<String>()
    Set<String> closure = build.workspace.crateClosure[pkg]

    return build.project.tasks.register("test_${pkg}".toString()) { Task task ->
      task.description = manifestMode
          ? "Run compiled test binaries for ${pkg} (use :test -Ppkg=${pkg} or :testWorkspaceDoctests for doctests)"
          : "Run tests for ${pkg}"
      configureTestTask(task, build, stampFile, coordinator)
      if (manifestMode) {
        task.dependsOn('compileWorkspaceTests')
      } else {
        task.usesService(build.cargoLock)
        task.mustRunAfter('compileWorkspaceTests')
      }

      task.inputs.property('pkg', pkg)
      task.inputs.property('featureScope', featureScope)
      task.inputs.property('testMode', manifestMode ? 'manifest' : 'pkg')
      if (manifestMode) {
        task.inputs.files(build.workspace.memberTomlFiles).withPathSensitivity(PathSensitivity.RELATIVE)
      }
      if ('apache-beam-model' in closure) {
        task.inputs.files(build.modelProtoDirs).withPathSensitivity(PathSensitivity.RELATIVE)
      }
      task.inputs.files(build.libInputs(closure)).withPathSensitivity(PathSensitivity.RELATIVE)
      task.inputs.files(build.testInputFiles(pkg)).withPathSensitivity(PathSensitivity.RELATIVE)

      task.doLast {
        List<String> cargoCmd = manifestMode
            ? new ArrayList<String>()
            : (['cargo', 'test', '-p', pkg] + featureScope + build.noFailFast +
                (testArgs.isEmpty() ? new ArrayList<String>() : ['--'] + testArgs))
        submitTestWork(
            build,
            pkg,
            manifestMode ? build.workspace.crateDir[pkg] : build.rustDir,
            stampFile,
            manifestMode,
            testArgs.isEmpty(),
            cargoCmd,
            defaultThreads)
      }
    }
  }

  /** Adds the {@code test result:} lines of the cargo output. */
  @PackageScope
  static Counts countResults(String output, boolean noFilter) {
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
  @PackageScope
  static Counts readStamp(File stampFile) {
    if (!stampFile.isFile()) {
      return null
    }
    Matcher m = (stampFile.getText('UTF-8') =~ /passed=(\d+)\s+failed=(\d+)\s+ignored=(\d+)\s+filtered=(\d+)/)
    if (!m.find()) {
      return null
    }
    return new Counts(
        passed: m.group(1) as int,
        failed: m.group(2) as int,
        ignored: m.group(3) as int,
        filtered: m.group(4) as int)
  }

  @PackageScope
  static Counts readResultFile(File resultFile) {
    Counts counts = readStamp(resultFile)
    if (counts == null) {
      return null
    }
    Matcher status = (resultFile.getText('UTF-8') =~ /status=(\w+)/)
    counts.status = status.find() ? status.group(1) : 'EXECUTED'
    return counts
  }

  private static void registerSummary(
      RustSdkBuild build,
      Map<String, File> stampFiles,
      TaskProvider<Task> doctestTask,
      File doctestStampFile) {
    build.project.tasks.register('testSummary') { Task task ->
      task.group = 'Verification'
      task.description = 'Print the aggregated per-crate test summary'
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
        formatSummaryLines(rows).each { String line -> task.logger.lifecycle(line) }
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
      Counts result = readResultFile(RustTestWorkAction.resultFileOf(stamp))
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

  @PackageScope
  static List<String> formatSummaryLines(Map<String, Counts> rows) {
    if (rows.isEmpty()) {
      return []
    }
    int crateCount = (int) rows.keySet().count { String k -> k != 'workspace doctests' }
    boolean hasDoctests = rows.containsKey('workspace doctests')
    String totalLabel = crateCount > 0
        ? "Total (${crateCount} ${crateCount == 1 ? 'crate' : 'crates'}${hasDoctests ? ' + doctests' : ''})"
        : 'Total (doctests)'
    int maxLabelLen = Math.max(rows.keySet().collect { String pkg -> pkg.length() }.max(), totalLabel.length())
    int nameWidth = Math.max(28, maxLabelLen + 2)
    String separator = '-' * (nameWidth + 46)
    String rowFormat = "%-${nameWidth}s %8d %8d %9d %10d"
    List<String> lines = []
    lines.add(separator)
    lines.add(String.format(Locale.ROOT, "%-${nameWidth}s %8s %8s %9s %10s   %s",
        'Crate', 'Passed', 'Failed', 'Ignored', 'Filtered', 'Status'))
    lines.add(separator)
    rows.each { String pkg, Counts c ->
      lines.add(String.format(Locale.ROOT, "${rowFormat}   %s", pkg, c.passed, c.failed, c.ignored, c.filtered, c.status))
    }
    lines.add(separator)
    lines.add(String.format(Locale.ROOT, rowFormat,
        totalLabel,
        rows.values().sum { Counts c -> c.passed },
        rows.values().sum { Counts c -> c.failed },
        rows.values().sum { Counts c -> c.ignored },
        rows.values().sum { Counts c -> c.filtered }))
    lines.add(separator)
    return lines
  }

  private static void registerTest(RustSdkBuild build) {
    build.project.tasks.register('test') { Task task ->
      task.group = 'Verification'
      task.description = 'Run tests (the workspace, or one crate with -Ppkg=<crate>; ' +
          '-PtestArgs=<args> after --; -PtestConcurrency=<n> parallel crates; --continue runs every test binary)'
      task.finalizedBy('testSummary')
      String pkg = build.selectedPkg
      if (pkg == null) {
        if (build.manifestMode) {
          task.dependsOn('compileWorkspaceTests', 'testWorkspaceDoctests')
        }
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
