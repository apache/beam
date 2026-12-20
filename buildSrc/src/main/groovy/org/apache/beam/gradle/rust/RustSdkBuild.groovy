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
import java.nio.file.Path
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.function.Consumer
import java.util.function.Predicate
import java.util.regex.Pattern
import java.util.stream.Stream
import javax.inject.Inject
import org.gradle.api.Action
import org.gradle.api.Project
import org.gradle.api.Task
import org.gradle.api.file.ConfigurableFileTree
import org.gradle.api.provider.Provider
import org.gradle.api.services.BuildService
import org.gradle.api.services.BuildServiceParameters
import org.gradle.api.services.BuildServiceSpec
import org.gradle.api.tasks.Exec
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskProvider
import org.gradle.workers.WorkerExecutor

/** The settings that the task groups of the Rust SDK build share. */
@CompileStatic
class RustSdkBuild {

  /** Provides Gradle's {@link WorkerExecutor} to non-task classes. */
  abstract static class RustWorkerAccess {
    @Inject
    RustWorkerAccess() {}

    @Inject
    abstract WorkerExecutor getWorkerExecutor()
  }

  /** Serializes tasks that invoke Cargo against the shared target directory. */
  abstract static class RustCargoLockService implements BuildService<BuildServiceParameters.None> {}

  private static final List<String> CARGO_COMPILER_ENV_VARS = [
    'CARGO_BUILD_TARGET',
    'RUSTC',
    'CARGO_BUILD_RUSTC',
    'RUSTDOC',
    'CARGO_BUILD_RUSTDOC',
    'RUSTC_BOOTSTRAP',
    'RUSTFLAGS',
    'CARGO_ENCODED_RUSTFLAGS',
    'CARGO_BUILD_RUSTFLAGS',
    'RUSTDOCFLAGS',
    'CARGO_ENCODED_RUSTDOCFLAGS',
    'CARGO_BUILD_RUSTDOCFLAGS',
    'CARGO_BUILD_WARNINGS',
    'RUSTUP_TOOLCHAIN',
  ]

  private static final Pattern DYNAMIC_COMPILER_ENV_PATTERN =
      ~/^CARGO_(?:TARGET_.+|PROFILE_.+|UNSTABLE_.+)$/

  private static final Pattern CARGO_TARGET_RUNNER_ENV_PATTERN =
      ~/^CARGO_TARGET_.+_RUNNER$/

  private static final List<String> CARGO_LAYOUT_ENV_VARS = [
    'CARGO_TARGET_DIR',
    'CARGO_BUILD_TARGET_DIR',
    'CARGO_BUILD_BUILD_DIR',
    'CARGO_CACHE_HOME',
    'CARGO_HOME',
    'XDG_CACHE_HOME',
    'HOME',
    'USERPROFILE',
    'LOCALAPPDATA',
  ]

  final Project project
  final RustSdkExtension extension
  final BeamVersions versions
  /** Gradle worker executor for parallel task actions. */
  final WorkerExecutor workerExecutor
  /** Limits concurrent Cargo commands on the shared target directory to one. */
  final Provider<RustCargoLockService> cargoLock
  /** The root of the Cargo workspace. */
  final File rustDir
  final CargoWorkspace workspace

  /** The crate of {@code -Ppkg=<crate>}, or null for the workspace. */
  final String selectedPkg
  /** With {@code -Ppkg}, the only cargo features of {@code -PonlyFeatures=<list>}, or null. */
  final String onlyFeatures
  final List<String> workspaceScope = ['--workspace']
  final List<String> featureScope
  /** The cargo arguments that select the crate of {@code -Ppkg}, or the workspace. */
  final List<String> cargoScope
  /** The arguments of {@code -PtestArgs="<args>"}, which go to the test binary after {@code --}. */
  final List<String> testArgs
  /** With {@code --continue}, cargo runs each test binary and reports all failures. */
  final List<String> noFailFast

  final List<File> modelProtoDirs
  private final List<File> workspaceRootFiles
  private final List<File> cargoConfigFiles
  private final List<File> repoCargoConfigFiles
  private final List<File> externalCargoConfigFiles
  private final boolean cargoConfigHasInclude
  /** Whether workspace tests can execute compiled test binaries directly on the host. */
  final boolean manifestMode
  /** TSV manifest of compiled workspace test executables and library search paths. */
  final File workspaceTestManifest
  /** The {@code test_<pkg>} task of each crate. */
  final Map<String, TaskProvider<Task>> testTasks = new LinkedHashMap<>()

  RustSdkBuild(Project project, RustSdkExtension extension) {
    this.project = project
    this.extension = extension
    versions = new BeamVersions(project)
    workerExecutor = project.objects.newInstance(RustWorkerAccess).workerExecutor
    cargoLock = project.gradle.sharedServices.registerIfAbsent(
        "rustCargoLock_${project.path.replace(':', '_')}".toString(),
        RustCargoLockService.class,
        { BuildServiceSpec<BuildServiceParameters.None> spec ->
          spec.maxParallelUsages.set(1)
        } as Action<BuildServiceSpec<BuildServiceParameters.None>>)
    rustDir = new File(project.rootDir, 'sdks/rust')

    selectedPkg = (project.findProperty('pkg') ?: project.findProperty('package'))?.toString()
    onlyFeatures = project.findProperty('onlyFeatures')?.toString()
    featureScope = (selectedPkg != null && onlyFeatures != null)
        ? (onlyFeatures.trim().isEmpty()
            ? ['--no-default-features']
            : ['--no-default-features', '--features', onlyFeatures])
        : new ArrayList<String>()
    cargoScope = (selectedPkg != null ? ['-p', selectedPkg] : workspaceScope) + featureScope
    testArgs = project.findProperty('testArgs')?.toString()?.tokenize() ?: new ArrayList<String>()
    noFailFast = project.gradle.startParameter.continueOnFailure
        ? ['--no-fail-fast'] : new ArrayList<String>()

    ConfigurableFileTree memberTomls = project.fileTree(rustDir)
    memberTomls.include('**/Cargo.toml')
    memberTomls.exclude('Cargo.toml', 'target/**', 'container/**', 'build/**', 'examples/build/**')
    workspace = new CargoWorkspace(rustDir, memberTomls.files)

    modelProtoDirs = [
      'model/pipeline/src/main/proto',
      'model/fn-execution/src/main/proto',
      'model/job-management/src/main/proto',
    ].collect { String path -> new File(project.rootDir, path) }
    workspaceRootFiles = [
      new File(rustDir, 'Cargo.toml'),
      new File(rustDir, 'Cargo.lock'),
      new File(project.rootDir, 'gradle.properties'),
    ]
    Map<String, String> env = System.getenv()
    cargoConfigFiles = Collections.unmodifiableList(findCargoConfigFiles(rustDir, env))
    repoCargoConfigFiles = Collections.unmodifiableList(
        cargoConfigFiles.findAll { File f -> isUnderDir(f, project.rootDir) })
    externalCargoConfigFiles = Collections.unmodifiableList(
        cargoConfigFiles.findAll { File f -> !isUnderDir(f, project.rootDir) })
    cargoConfigHasInclude = hasCargoConfigInclude(cargoConfigFiles)
    manifestMode = canUseManifestMode(selectedPkg, env, cargoConfigFiles)
    workspaceTestManifest = buildFile('test-results/cargo/workspace-test-manifest.tsv')
  }

  /** Registers an Exec task that runs {@code cargo <args>} in the workspace root. */
  TaskProvider<Exec> cargoTask(String name, String taskGroup, String text, List<String> args) {
    Map<String, String> env = versions.cargoEnv()
    return project.tasks.register(name, Exec) { Exec task ->
      task.group = taskGroup
      task.description = text
      task.workingDir(rustDir)
      task.environment(env)
      task.commandLine(['cargo'] + args)
    }
  }

  /** Returns whether {@code osName} identifies Windows (excluding Darwin). */
  static boolean isWindowsOs(String osName) {
    String lowerOs = (osName ?: '').toLowerCase(Locale.ROOT)
    return !lowerOs.contains('darwin') && lowerOs.contains('win')
  }

  /** Resolves {@code path} against {@code baseDir} unless it is already absolute. */
  static File resolveFile(File baseDir, String path) {
    File f = new File(path)
    return f.isAbsolute() ? f : new File(baseDir, path)
  }

  /** Returns the canonical path of {@code file}, or null if resolution fails. */
  static String tryCanonicalPath(File file) {
    if (file == null) {
      return null
    }
    try {
      return file.canonicalPath
    } catch (IOException ignored) {
      return null
    }
  }

  /** Returns whether external Cargo configs or Cargo {@code include} directives disable Gradle caching. */
  boolean hasUncacheableCargoConfig() {
    return !externalCargoConfigFiles.isEmpty() || cargoConfigHasInclude
  }

  @PackageScope
  static boolean canUseManifestMode(
      String selectedPkg,
      Map<String, String> env,
      List<File> configFiles,
      boolean isWindows = isWindowsOs(System.getProperty('os.name'))) {
    if (selectedPkg != null) {
      return false
    }
    Map<String, String> lookup = normalizeEnvMap(env, isWindows)
    String buildTarget = lookup['CARGO_BUILD_TARGET']
    if (buildTarget != null && !buildTarget.trim().isEmpty()) {
      return false
    }
    if (lookup.any { String k, String v ->
      CARGO_TARGET_RUNNER_ENV_PATTERN.matcher(k).matches() && v != null && !v.trim().isEmpty()
    }) {
      return false
    }
    return !hasBlockingCargoConfig(configFiles)
  }

  @PackageScope
  static boolean hasCargoConfigInclude(List<File> configFiles) {
    return anyCargoConfigField(configFiles) { List<String> path ->
      !path.isEmpty() && path[0] == 'include'
    }
  }

  private static boolean hasBlockingCargoConfig(List<File> configFiles) {
    return anyCargoConfigField(configFiles) { List<String> path ->
      (!path.isEmpty() && path[0] == 'include') ||
          (path.size() == 2 && path[0] == 'build' && path[1] == 'target') ||
          (path.size() == 3 && path[0] == 'target' && path[2] == 'runner') ||
          (path.size() >= 2 && path[0] == 'env')
    }
  }

  private static boolean anyCargoConfigField(List<File> configFiles, Predicate<List<String>> match) {
    boolean found = false
    for (File cfg : configFiles) {
      if (cfg == null || !cfg.isFile()) {
        continue
      }
      CargoWorkspace.eachTomlField(cfg) { List<String> path, String rawVal ->
        if (!found && match.test(path)) {
          found = true
        }
      }
      if (found) {
        return true
      }
    }
    return false
  }

  /** Returns whether {@code candidateCanonical} equals or lies inside {@code rootCanonical}. */
  static boolean isInsideRoot(String candidateCanonical, String rootCanonical) {
    if (!candidateCanonical || !rootCanonical) {
      return false
    }
    String prefix = rootCanonical.endsWith(File.separator) ? rootCanonical : (rootCanonical + File.separator)
    return candidateCanonical == rootCanonical || candidateCanonical.startsWith(prefix)
  }

  /** Returns whether {@code file} lies inside {@code dir} after canonicalization. */
  @PackageScope
  static boolean isUnderDir(File file, File dir) {
    return isInsideRoot(file.canonicalPath, dir.canonicalPath)
  }

  /** Registers version, compiler env, workspace root, and Cargo config inputs shared by Cargo tasks. */
  void registerCommonCargoInputs(Task task, boolean cacheable = true) {
    Map<String, String> env = System.getenv()
    task.inputs.property('beamSdkVersion', versions.sdkVersion)
    task.inputs.property('beamReleaseVersion', versions.releaseVersion)
    task.inputs.property('beamVersion', versions.beamVersion)
    task.inputs.property('cargoCompilerEnv', formatCargoCompilerEnvInput(env))
    if (cacheable) {
      task.inputs.property('hostPlatform',
          normalizeHostPlatform(System.getProperty('os.name') ?: '', System.getProperty('os.arch') ?: ''))
      registerCargoConfigInputs(task, project.rootDir, repoCargoConfigFiles, externalCargoConfigFiles)
    } else {
      task.inputs.property('cargoLayoutEnv', formatCargoLayoutEnvInput(env))
      task.inputs.files(cargoConfigFiles).withPathSensitivity(PathSensitivity.ABSOLUTE)
    }
    if (cargoConfigHasInclude) {
      task.outputs.upToDateWhen { false }
    }
    task.inputs.files(workspaceRootFiles).withPathSensitivity(PathSensitivity.RELATIVE)
  }

  @PackageScope
  static void registerCargoConfigInputs(
      Task task, File rootDir, List<File> repoConfigs, List<File> externalConfigs) {
    Path rootPath = rootDir.canonicalFile.toPath()
    List<String> repoRelPaths = repoConfigs.collect { File f ->
      rootPath.relativize(f.canonicalFile.toPath()).toString().replace('\\', '/')
    }
    task.inputs.property('repoCargoConfigPaths', repoRelPaths)
    repoConfigs.eachWithIndex { File f, int idx ->
      task.inputs.file(f)
          .withPropertyName("repoCargoConfig.${idx}".toString())
          .withPathSensitivity(PathSensitivity.NONE)
    }
    task.inputs.files(externalConfigs).withPathSensitivity(PathSensitivity.ABSOLUTE)
  }

  /** Returns existing Cargo config files in precedence order (nearest ancestor first, then {@code CARGO_HOME}). */
  @PackageScope
  static List<File> findCargoConfigFiles(
      File rustDir,
      Map<String, String> env,
      String osName = System.getProperty('os.name') ?: '',
      String userHome = System.getProperty('user.home') ?: '') {
    boolean isWindows = isWindowsOs(osName)
    Map<String, String> lookup = normalizeEnvMap(env, isWindows)
    List<File> files = []
    Set<String> seen = new LinkedHashSet<>()
    Closure<Void> addIfExists = { File f ->
      if (f != null && f.isFile() && seen.add(f.canonicalPath)) {
        files.add(f)
      }
      return null
    }
    File dir = rustDir.canonicalFile
    while (dir != null) {
      addIfExists(new File(dir, '.cargo/config.toml'))
      addIfExists(new File(dir, '.cargo/config'))
      dir = dir.parentFile
    }
    String cargoHomeRaw = lookup['CARGO_HOME']
    File cargoHome = null
    if (cargoHomeRaw) {
      cargoHome = resolveFile(rustDir, cargoHomeRaw)
    } else {
      String home = isWindows
          ? (lookup['USERPROFILE'] ?: (userHome ?: lookup['HOME']))
          : (lookup['HOME'] ?: (userHome ?: lookup['USERPROFILE']))
      if (home) {
        cargoHome = new File(home, '.cargo')
      }
    }
    if (cargoHome != null) {
      addIfExists(new File(cargoHome, 'config.toml'))
      addIfExists(new File(cargoHome, 'config'))
    }
    return files
  }

  @PackageScope
  static String normalizeHostPlatform(String osName, String osArch) {
    String lowerOs = osName.toLowerCase(Locale.ROOT)
    String os = lowerOs.contains('mac') || lowerOs.contains('darwin') ? 'macos'
        : (lowerOs.contains('win') ? 'windows' : (lowerOs.contains('linux') ? 'linux' : lowerOs))
    String lowerArch = osArch.toLowerCase(Locale.ROOT)
    String arch = lowerArch in ['x86_64', 'amd64'] ? 'amd64'
        : (lowerArch in ['aarch64', 'arm64'] ? 'aarch64' : lowerArch)
    return "${os}-${arch}"
  }

  @PackageScope
  static String formatCargoCompilerEnvInput(
      Map<String, String> env, boolean isWindows = isWindowsOs(System.getProperty('os.name'))) {
    Map<String, String> lookup = normalizeEnvMap(env, isWindows)
    List<String> lines = formatEnvEntries(lookup, CARGO_COMPILER_ENV_VARS)
    lookup.keySet()
        .findAll { String k ->
          !(k in CARGO_COMPILER_ENV_VARS) &&
              !(k in CARGO_LAYOUT_ENV_VARS) &&
              DYNAMIC_COMPILER_ENV_PATTERN.matcher(k).matches()
        }
        .toList()
        .sort()
        .each { String k -> lines.add("${k}=${lookup[k]}".toString()) }
    return lines.join('\n')
  }

  @PackageScope
  static String formatCargoLayoutEnvInput(
      Map<String, String> env, boolean isWindows = isWindowsOs(System.getProperty('os.name'))) {
    return formatEnvEntries(normalizeEnvMap(env, isWindows), CARGO_LAYOUT_ENV_VARS).join('\n')
  }

  private static List<String> formatEnvEntries(Map<String, String> lookup, List<String> keys) {
    return keys.collect { String k ->
      "${k}=${lookup[k] == null ? '<unset>' : lookup[k]}".toString()
    }
  }

  private static Map<String, String> normalizeEnvMap(Map<String, String> env, boolean isWindows) {
    if (!isWindows) {
      return env
    }
    Map<String, String> normalized = new LinkedHashMap<>()
    env.each { String k, String v -> normalized[k.toUpperCase(Locale.ROOT)] = v }
    return normalized
  }

  /** The crates of the default {@code test}: all but the benchmark crates. */
  List<String> defaultPackages() {
    List<String> benchmarks = extension.benchmarkPackages.get()
    return workspace.topoOrder.findAll { String pkg -> !(pkg in benchmarks) }
  }

  /** The test, bench and example files of a crate, without the Python suites in them. */
  List<ConfigurableFileTree> testInputFiles(String pkg) {
    return workspace.testInputDirs(pkg).collect { File dir ->
      ConfigurableFileTree tree = project.fileTree(dir)
      tree.exclude('python/**', '**/__pycache__/**', '**/.pytest_cache/**')
      return tree
    }
  }

  /** The library inputs of these crates. */
  List<File> libInputs(Collection<String> packages) {
    return packages.collectMany { String pkg -> workspace.libInputFiles(pkg) }
  }

  /** The library and test inputs of these crates. */
  List<Object> libAndTestInputs(Collection<String> packages) {
    return packages.collectMany { String pkg ->
      List<Object> out = new ArrayList<Object>(workspace.libInputFiles(pkg))
      out.addAll(testInputFiles(pkg))
      return out
    }
  }

  /** A file in the build directory of the project. */
  File buildFile(String path) {
    return new File(project.layout.buildDirectory.get().asFile, path)
  }

  /** Runs a subprocess in {@code dir}, streaming stdout/stderr lines and cleaning up its process tree. */
  static int runProcess(
      List<String> cmd,
      File dir,
      Map<String, String> env,
      boolean mergeStderr,
      Consumer<String> onStdoutLine,
      Consumer<String> onStderrLine = null) {
    ProcessBuilder pb = new ProcessBuilder(cmd)
    pb.directory(dir)
    pb.redirectErrorStream(mergeStderr)
    if (env != null && !env.isEmpty()) {
      pb.environment().putAll(env)
    }
    Process proc = pb.start()
    Thread errThread = null
    try {
      proc.outputStream.close()
      if (!mergeStderr) {
        errThread = Thread.startDaemon {
          try {
            proc.errorStream.eachLine('UTF-8') { String line -> onStderrLine?.accept(line) }
          } catch (IOException ignored) {
            // The OS closes the stream when the process exits.
          }
        }
      }
      proc.inputStream.eachLine('UTF-8') { String line -> onStdoutLine?.accept(line) }
      return proc.waitFor()
    } finally {
      destroyProcessTree(proc)
      joinQuietly(errThread, 5_000)
    }
  }

  /** Stops a subprocess and all of its descendant processes and waits briefly for exit. */
  @PackageScope
  static void destroyProcessTree(Process proc) {
    if (proc == null) {
      return
    }
    boolean procAlive = proc.alive
    Set<ProcessHandle> descendants = new LinkedHashSet<>()
    collectDescendants(proc, descendants)
    if (procAlive) {
      proc.destroyForcibly()
      collectDescendants(proc, descendants)
    } else if (descendants.isEmpty()) {
      return
    }
    descendants.each { ProcessHandle h -> h.destroyForcibly() }
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
    boolean interrupted = Thread.interrupted()
    try {
      long left = deadlineNanos - System.nanoTime()
      if (left > 0) {
        proc.waitFor(left, TimeUnit.NANOSECONDS)
      }
      for (ProcessHandle h : descendants) {
        left = deadlineNanos - System.nanoTime()
        if (!h.alive || left <= 0) {
          continue
        }
        try {
          h.onExit().get(left, TimeUnit.NANOSECONDS)
        } catch (TimeoutException | ExecutionException ignored) {
          // Stop waiting once the shared teardown budget expires.
        }
      }
    } catch (InterruptedException ignored) {
      interrupted = true
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt()
      }
    }
  }

  private static void collectDescendants(Process proc, Set<ProcessHandle> out) {
    proc.descendants().withCloseable { Stream<ProcessHandle> stream ->
      stream.forEach { ProcessHandle h -> out.add(h) }
    }
  }

  private static void joinQuietly(Thread thread, long timeoutMs) {
    if (thread == null) {
      return
    }
    try {
      thread.join(timeoutMs)
    } catch (InterruptedException ignored) {
      Thread.currentThread().interrupt()
    }
  }

  /** Writes the stamp file that marks a task with no other output as done. */
  static void writeStamp(File stampFile, String text = 'ok\n') {
    stampFile.parentFile.mkdirs()
    stampFile.setText(text, 'UTF-8')
  }
}
