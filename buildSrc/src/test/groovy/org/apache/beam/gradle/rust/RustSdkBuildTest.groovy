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

import static org.junit.Assert.assertEquals
import static org.junit.Assert.assertFalse
import static org.junit.Assert.assertNull
import static org.junit.Assert.assertSame
import static org.junit.Assert.assertThrows
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import java.nio.charset.StandardCharsets
import org.apache.beam.gradle.rust.workspace.RustLintTasks
import org.apache.beam.gradle.rust.workspace.RustTestTasks
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.api.Project
import org.gradle.api.Task
import org.gradle.api.internal.TaskInternal
import org.gradle.api.provider.Provider
import org.gradle.api.provider.ProviderFactory
import org.gradle.api.services.BuildServiceRegistration
import org.gradle.api.tasks.Exec
import org.gradle.process.ExecOperations
import org.gradle.process.ExecResult
import org.gradle.process.ExecSpec
import org.gradle.process.JavaExecSpec
import org.gradle.testfixtures.ProjectBuilder
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustSdkBuildTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  private static class FakeExecOps implements ExecOperations {
    final int exitValue
    final String stdout
    int invocations = 0
    List<String> capturedCmd
    File capturedWorkingDir
    Map<String, Object> capturedEnv = new LinkedHashMap<>()
    boolean capturedIgnoreExitValue

    FakeExecOps(int exitValue, String stdout = '') {
      this.exitValue = exitValue
      this.stdout = stdout
    }

    @Override
    ExecResult exec(Action<? super ExecSpec> action) {
      invocations++
      OutputStream stdoutStream = null
      ExecSpec spec = [
        workingDir        : { Object dir -> capturedWorkingDir = dir instanceof File ? dir : new File(dir.toString()); null },
        environment       : { Map<String, ?> env -> capturedEnv.putAll(env); null },
        commandLine       : { Object... args ->
          capturedCmd = args.collectMany { Object a ->
            a instanceof Object[]
                ? ((Object[]) a).collect { it.toString() }
                : (a instanceof Iterable ? ((Iterable<?>) a).collect { it.toString() } : [a.toString()])
          }
          null
        },
        setStandardOutput : { OutputStream out -> stdoutStream = out; null },
        setErrorOutput    : { OutputStream err -> null },
        setIgnoreExitValue: { boolean ignore -> capturedIgnoreExitValue = ignore; null },
      ] as ExecSpec
      action.execute(spec)
      if (stdoutStream != null && stdout) {
        stdoutStream.write(stdout.getBytes(StandardCharsets.UTF_8))
      }
      int code = exitValue
      return [
        getExitValue        : { code },
        assertNormalExitValue: { null },
        rethrowFailure      : { null },
      ] as ExecResult
    }

    @Override
    ExecResult javaexec(Action<? super JavaExecSpec> action) {
      throw new UnsupportedOperationException('javaexec not used')
    }
  }

  private static ProviderFactory gradleProperties(
      Project project, Map<String, String> gradleProps = [:], boolean includeSdkVersion = true) {
    Map<String, String> allProps = new LinkedHashMap<>()
    if (includeSdkVersion) {
      allProps['sdk_version'] = '1.2.3.dev'
    }
    allProps.putAll(gradleProps)
    return [
      gradleProperty: { String name ->
        project.provider { allProps.containsKey(name) ? allProps[name] : null } as Provider<String>
      },
    ] as ProviderFactory
  }

  private RustSdkBuild createWorkspaceBuild(
      File repo,
      Map<String, String> props,
      CargoWorkspace ws,
      List<String> benchmarks = [],
      Map<String, String> env = [:],
      boolean isWindows = false) {
    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    RustSdkExtension ext = project.extensions.create('rustSdk', RustSdkExtension)
    ext.benchmarkPackages.set(benchmarks)
    RustSdkBuild build = new RustSdkBuild(project, ext, ws, gradleProperties(project, props), env, isWindows)
    RustLintTasks.register(build)
    RustTestTasks.register(build)
    return build
  }

  @Test
  void isWindowsOsDistinguishesWindowsFromDarwinAndLinux() {
    assertTrue(RustSdkBuild.isWindowsOs('Windows 11'))
    assertTrue(RustSdkBuild.isWindowsOs('Windows Server 2022'))
    assertFalse(RustSdkBuild.isWindowsOs('Darwin'))
    assertFalse(RustSdkBuild.isWindowsOs('Mac OS X'))
    assertFalse(RustSdkBuild.isWindowsOs('Linux'))
    assertFalse(RustSdkBuild.isWindowsOs(null))
  }

  @Test
  void isCargoSubcommandAvailableChecksCargoVersionExitCode() {
    File rustDir = tempDir.newFolder('rust-subcmd')
    FakeExecOps installed = new FakeExecOps(0)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable(installed, 'nextest', rustDir, ['EXISTING_ENV': 'keep']))
    assertEquals(['cargo', 'nextest', '--version'], installed.capturedCmd)
    assertEquals(rustDir, installed.capturedWorkingDir)
    assertEquals(['EXISTING_ENV': 'keep'], installed.capturedEnv)
    assertTrue(installed.capturedIgnoreExitValue)

    FakeExecOps missing = new FakeExecOps(101)
    assertFalse(RustSdkBuild.isCargoSubcommandAvailable(missing, 'nextest', rustDir, [:]))
  }

  @Test
  void workspaceLoadsMetadataLazilyAndCachesResult() {
    File repo = tempDir.newFolder('lazy-ws-repo')
    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    RustSdkExtension ext = project.extensions.create('rustSdk', RustSdkExtension)
    ext.benchmarkPackages.convention([])

    RustSdkBuild build = new RustSdkBuild(project, ext, null, gradleProperties(project))
    String json = '{"packages":[{"id":"a","name":"crate-a","manifest_path":"/ws/a/Cargo.toml",' +
        '"targets":[{"kind":["lib"],"doctest":true}]}],"workspace_members":["a"]}'
    FakeExecOps execOps = new FakeExecOps(0, json)

    CargoWorkspace first = build.workspace(execOps)
    CargoWorkspace second = build.workspace(execOps)
    assertSame(first, second)
    assertEquals(1, execOps.invocations)
    assertEquals(['crate-a'], first.packages)
  }

  @Test
  void constructorParsesPropertiesFeatureScopeTestArgsAndContinueOnFailure() {
    File repo1 = tempDir.newFolder('prop-repo-1')
    Project p1 = ProjectBuilder.builder().withProjectDir(repo1).build()
    p1.gradle.startParameter.continueOnFailure = true
    RustSdkExtension ext1 = p1.extensions.create('rustSdk', RustSdkExtension)
    ext1.benchmarkPackages.set(['bench-z', 'bench-a'])

    RustSdkBuild b1 = new RustSdkBuild(p1, ext1, null, gradleProperties(p1, [
      'pkg'          : 'apache-beam-core',
      'onlyFeatures' : '  ',
      'nextestFilter': '   ',
      'testArgs'     : 'coder_test --nocapture',
    ]))
    assertEquals('apache-beam-core', b1.selectedPkg)
    assertEquals(['--no-default-features'], b1.featureScope)
    assertEquals(['-p', 'apache-beam-core', '--no-default-features'], b1.cargoScope)
    assertEquals(['coder_test', '--nocapture'], b1.testArgs)
    assertEquals(['--no-fail-fast'], b1.noFailFast)
    assertNull(b1.nextestFilter)
    assertEquals(['bench-a', 'bench-z'], b1.benchmarkPackages())
    assertEquals(['--exclude', 'bench-a', '--exclude', 'bench-z'], b1.benchmarkExcludes())

    File repo2 = tempDir.newFolder('prop-repo-2')
    Project p2 = ProjectBuilder.builder().withProjectDir(repo2).build()
    RustSdkExtension ext2 = p2.extensions.create('rustSdk', RustSdkExtension)
    ext2.benchmarkPackages.convention([])

    RustSdkBuild b2 = new RustSdkBuild(p2, ext2, null, gradleProperties(p2, [
      'package'      : 'apache-beam-core',
      'onlyFeatures' : 'feat-a,feat-b',
      'nextestFilter': ' rdeps(apache-beam-core) ',
    ]))
    assertEquals(['--no-default-features', '--features', 'feat-a,feat-b'], b2.featureScope)
    assertEquals([], b2.testArgs)
    assertEquals([], b2.noFailFast)
    assertEquals('rdeps(apache-beam-core)', b2.nextestFilter)
  }

  @Test
  void testEnvironmentMergesVersionsOverridesAndJavaHome() {
    File repo = tempDir.newFolder('env-repo')
    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    project.version = '1.2.3-SNAPSHOT'
    BeamVersions versions = new BeamVersions(project, gradleProperties(project))

    Map<String, String> fromFallback = RustSdkBuild.testEnvironment(versions, [:], '/opt/jdk-21', false)
    assertEquals('1.2.3.dev', fromFallback['BEAM_SDK_VERSION'])
    assertEquals('1.2.3', fromFallback['BEAM_RELEASE_VERSION'])
    assertEquals('1.2.3-SNAPSHOT', fromFallback['BEAM_VERSION'])
    assertEquals('/opt/jdk-21', fromFallback['JAVA_HOME'])

    Map<String, String> fromParent = RustSdkBuild.testEnvironment(
        versions, ['JAVA_HOME': '/env/jdk'], '/opt/jdk-21', false)
    assertEquals('/env/jdk', fromParent['JAVA_HOME'])

    Map<String, String> fromBlankParent = RustSdkBuild.testEnvironment(
        versions, ['JAVA_HOME': '   '], ' /opt/jdk-21 ', false)
    assertEquals('/opt/jdk-21', fromBlankParent['JAVA_HOME'])

    Map<String, String> fromBlankBoth = RustSdkBuild.testEnvironment(
        versions, ['JAVA_HOME': '   '], '   ', false)
    assertFalse(fromBlankBoth.containsKey('JAVA_HOME'))

    Map<String, String> fromWindows = RustSdkBuild.testEnvironment(
        versions, ['Java_Home': 'C:\\jdk'], 'C:\\fallback', true)
    assertEquals('C:\\jdk', fromWindows['JAVA_HOME'])

    BeamVersions overridden = new BeamVersions(project, gradleProperties(project, [
      'ver'               : '3.0.0-RC1',
      'beamReleaseVersion': '3.0.0',
    ]))
    assertEquals('3.0.0-RC1', overridden.beamVersion)
    assertEquals('3.0.0', overridden.releaseVersion)

    assertThrows(IllegalStateException) {
      new BeamVersions(project, gradleProperties(project, [:], false))
    }
  }

  @Test
  void testTaskGuardsDeferScopeValidationToExecutionTime() {
    File repoRoot = tempDir.newFolder('test-guards-root')
    CargoWorkspace ws = new CargoWorkspace(
        [
          'crate-lib'  : new File(repoRoot, 'sdks/rust/crate-lib'),
          'crate-nodoc': new File(repoRoot, 'sdks/rust/crate-nodoc'),
          'crate-bin'  : new File(repoRoot, 'sdks/rust/crate-bin'),
        ],
        ['crate-lib'])

    // Unrelated -Ppackage (used by Java tasks) must configure cleanly and fail only at execution time.
    RustSdkBuild unknownPkg = createWorkspaceBuild(
        tempDir.newFolder('unknown-pkg'), ['package': 'org.apache.beam.sdk'], ws)
    ['testWorkspace', 'testDoctests', 'buildWorkspace'].each { String taskName ->
      Task task = unknownPkg.project.tasks.named(taskName).get()
      GradleException ex = assertThrows(GradleException) {
        task.actions.each { it.execute(task) }
      }
      assertTrue(ex.message.contains("Unknown Rust workspace package 'org.apache.beam.sdk'"))
    }

    // Empty or whitespace -Ppkg must not fall through to -Ppackage and must fail at execution time.
    [
      ['pkg': '', 'package': 'crate-lib'],
      ['pkg': '   '],
      ['pkg': '', 'onlyFeatures': 'foo'],
    ].eachWithIndex { Map<String, String> props, int idx ->
      RustSdkBuild emptyPkg = createWorkspaceBuild(tempDir.newFolder("empty-pkg-${idx}"), props, ws)
      assertEquals('', emptyPkg.selectedPkg)
      ['testWorkspace', 'testDoctests', 'buildWorkspace'].each { String taskName ->
        Task task = emptyPkg.project.tasks.named(taskName).get()
        GradleException ex = assertThrows(GradleException) {
          task.actions.each { it.execute(task) }
        }
        assertTrue(ex.message.contains("Empty Rust workspace package in '-Ppkg'"))
      }
    }

    // -PonlyFeatures (empty or non-empty) without -Ppkg configures cleanly and fails at execution time.
    [['onlyFeatures': 'foo'], ['onlyFeatures': '']].eachWithIndex { Map<String, String> props, int idx ->
      RustSdkBuild onlyFeaturesOnly = createWorkspaceBuild(
          tempDir.newFolder("only-features-${idx}"), props, ws, ['crate-lib'])
      assertTrue(onlyFeaturesOnly.onlyFeaturesWithoutPkg)
      ['testWorkspace', 'testDoctests', 'buildWorkspace'].each { String taskName ->
        Task task = onlyFeaturesOnly.project.tasks.named(taskName).get()
        GradleException ex = assertThrows(GradleException) {
          task.actions.each { it.execute(task) }
        }
        assertTrue(ex.message.contains("'-PonlyFeatures' requires '-Ppkg=<crate>'"))
      }
    }
  }

  @Test
  void testWorkspaceDeletesStaleCiJunitReportBeforeEarlyValidationFailures() {
    File repoDefault = tempDir.newFolder('stale-junit-default')
    CargoWorkspace ws = new CargoWorkspace(['crate-lib': new File(repoDefault, 'sdks/rust/crate-lib')], ['crate-lib'])

    // Invalid -PonlyFeatures fails in validateScope after stale junit.xml is deleted under CI=true.
    File staleDefault = new File(repoDefault, 'sdks/rust/target/nextest/ci/junit.xml')
    staleDefault.parentFile.mkdirs()
    staleDefault.setText('<testsuites/>', 'UTF-8')
    RustSdkBuild badScope = createWorkspaceBuild(repoDefault, ['onlyFeatures': 'foo'], ws, [], ['CI': 'true'])
    Task badScopeTask = badScope.project.tasks.named('testWorkspace').get()
    assertThrows(GradleException) { badScopeTask.actions.each { it.execute(badScopeTask) } }
    assertFalse(staleDefault.exists())

    // Invalid -PtestConcurrency fails after stale junit.xml under CARGO_TARGET_DIR is deleted.
    File repoCustom = tempDir.newFolder('stale-junit-custom')
    File staleCustom = new File(repoCustom, 'sdks/rust/custom-target/nextest/ci/junit.xml')
    staleCustom.parentFile.mkdirs()
    staleCustom.setText('<testsuites/>', 'UTF-8')
    RustSdkBuild badConcurrency = createWorkspaceBuild(
        repoCustom, ['testConcurrency': '0'], ws, [], ['CI': 'true', 'CARGO_TARGET_DIR': 'custom-target'])
    Task badConcurrencyTask = badConcurrency.project.tasks.named('testWorkspace').get()
    assertThrows(GradleException) { badConcurrencyTask.actions.each { it.execute(badConcurrencyTask) } }
    assertFalse(staleCustom.exists())

    // Outside CI, stale junit.xml is left untouched.
    File repoLocal = tempDir.newFolder('stale-junit-local')
    File localReport = new File(repoLocal, 'sdks/rust/target/nextest/ci/junit.xml')
    localReport.parentFile.mkdirs()
    localReport.setText('<testsuites/>', 'UTF-8')
    RustSdkBuild localBuild = createWorkspaceBuild(repoLocal, ['testConcurrency': '0'], ws, [], ['CI': 'false'])
    Task localTask = localBuild.project.tasks.named('testWorkspace').get()
    assertThrows(GradleException) { localTask.actions.each { it.execute(localTask) } }
    assertTrue(localReport.exists())
  }

  @Test
  void taskRegistrationConfiguresCommandsDependenciesOrderingAndCargoLock() {
    File repo = tempDir.newFolder('lint-register-repo')
    CargoWorkspace ws = new CargoWorkspace(
        [
          'crate-a': new File(repo, 'sdks/rust/crate-a'),
          'crate-b': new File(repo, 'sdks/rust/crate-b'),
        ],
        ['crate-a', 'crate-b'])

    RustSdkBuild build = createWorkspaceBuild(repo, [:], ws)
    Project project = build.project
    // Register lifecycle 'clean' so mustRunAfter dependency resolution succeeds.
    project.tasks.register('clean')

    assertTrue(project.tasks.named('buildWorkspace').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('cleanWorkspace').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('clippy').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('clippyFix').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('clippyLintReport').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('rustdocCheck').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('checkFeatures').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('testWorkspace').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('testDoctests').get() instanceof RustSdkBuild.CargoExecTask)
    assertEquals(['fmtCheck', 'clippy', 'rustdocCheck', 'checkFeatures'], BeamRustPlugin.CHECK_TASKS)
    BeamRustPlugin.CHECK_TASKS.each { String name -> assertTrue(project.tasks.names.contains(name)) }

    assertEquals(['cargo', 'fmt'], ((Exec) project.tasks.named('fmt').get()).commandLine)
    assertEquals(['cargo', 'fmt', '--check'], ((Exec) project.tasks.named('fmtCheck').get()).commandLine)
    assertEquals(['cargo', 'clean'], ((Exec) project.tasks.named('cleanSdk').get()).commandLine)

    Task fmtTask = project.tasks.named('fmt').get()
    Set<String> fmtAfter = fmtTask.mustRunAfter.getDependencies(fmtTask).collect { Task t -> t.name } as Set
    assertTrue(fmtAfter.containsAll(['clippyFix', 'cleanWorkspace', 'cleanSdk']))

    Task clippyFixTask = project.tasks.named('clippyFix').get()
    Set<String> clippyFixAfter =
        clippyFixTask.mustRunAfter.getDependencies(clippyFixTask).collect { Task t -> t.name } as Set
    assertTrue(clippyFixAfter.containsAll(['cleanWorkspace', 'cleanSdk']))
    assertFalse(clippyFixAfter.contains('fmt'))

    Task clippyTask = project.tasks.named('clippy').get()
    Set<String> clippyAfter = clippyTask.mustRunAfter.getDependencies(clippyTask).collect { Task t -> t.name } as Set
    assertTrue(clippyAfter.containsAll(['fmt', 'fmtCheck', 'clippyFix', 'cleanWorkspace', 'cleanSdk']))

    Task rustdocTask = project.tasks.named('rustdocCheck').get()
    Set<String> rustdocAfter =
        rustdocTask.mustRunAfter.getDependencies(rustdocTask).collect { Task t -> t.name } as Set
    assertTrue(rustdocAfter.containsAll(['fmt', 'fmtCheck', 'clippyFix', 'clippy', 'cleanWorkspace', 'cleanSdk']))

    TaskInternal checkFeaturesTask = (TaskInternal) project.tasks.named('checkFeatures').get()
    Set<String> checkFeaturesAfter =
        checkFeaturesTask.mustRunAfter.getDependencies(checkFeaturesTask).collect { Task t -> t.name } as Set
    assertTrue(checkFeaturesAfter.containsAll(
        ['fmt', 'fmtCheck', 'clippyFix', 'clippy', 'rustdocCheck', 'cleanWorkspace', 'cleanSdk']))
    assertFalse(checkFeaturesTask.onlyIf.isSatisfiedBy(checkFeaturesTask))
    // No feature crates in ws: doLast runs no cargo commands without needing a real rustDir.
    checkFeaturesTask.actions.each { it.execute(checkFeaturesTask) }

    CargoWorkspace featWs = new CargoWorkspace(
        ['crate-feat': new File(repo, 'sdks/rust/crate-feat')],
        ['crate-feat'],
        ['crate-feat'])
    RustSdkBuild activeFeatBuild = createWorkspaceBuild(
        tempDir.newFolder('active-feat-repo'), [:], featWs, [])
    TaskInternal activeCheckFeatures =
        (TaskInternal) activeFeatBuild.project.tasks.named('checkFeatures').get()
    assertTrue(activeCheckFeatures.onlyIf.isSatisfiedBy(activeCheckFeatures))

    RustSdkBuild excludedFeatBuild = createWorkspaceBuild(
        tempDir.newFolder('excluded-feat-repo'), [:], featWs, ['crate-feat'])
    TaskInternal excludedCheckFeatures =
        (TaskInternal) excludedFeatBuild.project.tasks.named('checkFeatures').get()
    assertFalse(excludedCheckFeatures.onlyIf.isSatisfiedBy(excludedCheckFeatures))
    // Benchmark crates are excluded from checkFeatures, so doLast runs no cargo commands.
    excludedCheckFeatures.actions.each { it.execute(excludedCheckFeatures) }

    Task buildTask = project.tasks.named('buildWorkspace').get()
    Set<String> buildAfter = buildTask.mustRunAfter.getDependencies(buildTask).collect { Task t -> t.name } as Set
    assertTrue(buildAfter.containsAll(
        ['clippy', 'clippyFix', 'clippyLintReport', 'rustdocCheck', 'checkFeatures', 'fmt']))

    ['testWorkspace', 'testDoctests'].each { String name ->
      Task testTask = project.tasks.named(name).get()
      Set<String> testAfter = testTask.mustRunAfter.getDependencies(testTask).collect { Task t -> t.name } as Set
      assertTrue(testAfter.containsAll(['fmtCheck', 'clippy', 'rustdocCheck', 'checkFeatures', 'buildWorkspace']))
    }

    Task cleanSdkTask = project.tasks.named('cleanSdk').get()
    Set<String> cleanSdkAfter =
        cleanSdkTask.mustRunAfter.getDependencies(cleanSdkTask).collect { Task t -> t.name } as Set
    assertTrue(cleanSdkAfter.contains('cleanWorkspace'))

    Task testTask = project.tasks.named('test').get()
    Set<String> testDeps = testTask.taskDependencies.getDependencies(testTask).collect { Task t -> t.name } as Set
    assertEquals(['testWorkspace', 'testDoctests'] as Set, testDeps)

    Task testWorkspaceTask = project.tasks.named('testWorkspace').get()
    Set<String> testWorkspaceAfter =
        testWorkspaceTask.mustRunAfter.getDependencies(testWorkspaceTask).collect { Task t -> t.name } as Set
    assertTrue(testWorkspaceAfter.containsAll(['buildWorkspace', 'clippy', 'fmt', 'cleanWorkspace', 'cleanSdk']))

    Task testDoctestsTask = project.tasks.named('testDoctests').get()
    Set<String> testDoctestsAfter =
        testDoctestsTask.mustRunAfter.getDependencies(testDoctestsTask).collect { Task t -> t.name } as Set
    assertTrue(testDoctestsAfter.containsAll(['testWorkspace', 'buildWorkspace', 'clippy']))

    String lockName = "rustCargoLock_${project.path.replace(':', '_')}".toString()
    BuildServiceRegistration<?, ?> lockReg = project.gradle.sharedServices.registrations.named(lockName).get()
    assertEquals(Integer.valueOf(1), lockReg.maxParallelUsages.get())

    RustSdkBuild singlePkg = createWorkspaceBuild(
        tempDir.newFolder('lint-single-pkg'), ['pkg': 'crate-a', 'onlyFeatures': 'f1'], ws)
    assertEquals(
        ['-p', 'crate-a', '--no-default-features', '--features', 'f1'],
        singlePkg.cargoScope)
  }
}
