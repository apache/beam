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
import static org.junit.Assert.assertThrows
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import org.apache.beam.gradle.rust.workspace.RustLintTasks
import org.apache.beam.gradle.rust.workspace.RustTestTasks
import org.gradle.api.GradleException
import org.gradle.api.Project
import org.gradle.api.Task
import org.gradle.api.internal.TaskInternal
import org.gradle.api.services.BuildServiceRegistration
import org.gradle.api.tasks.Exec
import org.gradle.testfixtures.ProjectBuilder
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustSdkBuildTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  private File createExe(File dir, String relPath, boolean executable = true) {
    File f = new File(dir, relPath)
    f.parentFile.mkdirs()
    f.setText('#!/bin/sh\n', 'UTF-8')
    f.setExecutable(executable)
    return f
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
  void resolveFileHandlesRelativeAndAbsolutePaths() {
    File base = tempDir.newFolder('base')
    File abs = tempDir.newFolder('abs')
    assertEquals(new File(base, 'sub/file'), RustSdkBuild.resolveFile(base, 'sub/file'))
    assertEquals(abs, RustSdkBuild.resolveFile(base, abs.absolutePath))
  }

  @Test
  void isCargoSubcommandAvailableChecksCargoHomeAndPathCrossPlatform() {
    File rustDir = tempDir.newFolder('rust-ws')
    File pathDir = tempDir.newFolder('path-bin')
    File cargoHome = tempDir.newFolder('cargo-home')
    File homeDir = tempDir.newFolder('user-home')
    File winHome = tempDir.newFolder('win-home')
    File winDir = tempDir.newFolder('win-bin')

    // Missing executable returns false.
    assertFalse(RustSdkBuild.isCargoSubcommandAvailable('nextest', rustDir, ['PATH': pathDir.absolutePath], 'Linux', ''))

    // Non-executable file on Unix must not count as installed.
    File nonExec = createExe(pathDir, 'cargo-nextest', false)
    if (!RustSdkBuild.isWindowsOs(System.getProperty('os.name'))) {
      assertFalse(RustSdkBuild.isCargoSubcommandAvailable('nextest', rustDir, ['PATH': pathDir.absolutePath], 'Linux', ''))
    }
    assertTrue(nonExec.setExecutable(true))
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable('nextest', rustDir, ['PATH': pathDir.absolutePath], 'Linux', ''))

    // Relative PATH entry resolves against rustDir, matching Cargo workingDir.
    createExe(rustDir, 'tools/bin/cargo-nextest', true)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable('nextest', rustDir, ['PATH': 'tools/bin'], 'Linux', ''))

    // CARGO_HOME/bin (both absolute and relative to rustDir) is searched without PATH.
    createExe(cargoHome, 'bin/cargo-nextest', true)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable(
        'nextest', rustDir, ['CARGO_HOME': cargoHome.absolutePath], 'Linux', ''))

    createExe(rustDir, 'local-cargo/bin/cargo-nextest', true)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable(
        'nextest', rustDir, ['CARGO_HOME': 'local-cargo'], 'Linux', ''))

    // Default ~/.cargo/bin fallback uses HOME on Unix and USERPROFILE on Windows.
    createExe(homeDir, '.cargo/bin/cargo-nextest', true)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable(
        'nextest', rustDir, ['HOME': homeDir.absolutePath], 'Linux', ''))

    createExe(winHome, '.cargo/bin/cargo-nextest.exe', true)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable(
        'nextest', rustDir, ['USERPROFILE': winHome.absolutePath], 'Windows 11', ''))

    // Windows searches Path case-insensitively with quoted entries and .exe suffix.
    createExe(winDir, 'cargo-nextest.exe', true)
    assertTrue(RustSdkBuild.isCargoSubcommandAvailable(
        'nextest', rustDir, ['Path': "\"${winDir.absolutePath}\";C:\\Missing".toString()], 'Windows 11', ''))
    assertFalse(RustSdkBuild.isCargoSubcommandAvailable(
        'nextest', rustDir, ['Path': "\"${pathDir.absolutePath}\"".toString()], 'Windows 11', ''))
  }

  @Test
  void constructorParsesPropertiesFeatureScopeAndBenchmarkExcludes() {
    File repo = tempDir.newFolder('prop-repo')
    new File(repo, 'sdks/rust/beam/core').mkdirs()
    new File(repo, 'sdks/rust/beam/core/Cargo.toml').setText('[package]\nname = "apache-beam-core"\n', 'UTF-8')

    Project p1 = ProjectBuilder.builder().withProjectDir(repo).build()
    p1.extensions.extraProperties.set('sdk_version', '2.80.0.dev')
    p1.extensions.extraProperties.set('pkg', 'apache-beam-core')
    p1.extensions.extraProperties.set('onlyFeatures', '  ')
    p1.extensions.extraProperties.set('nextestFilter', '   ')
    RustSdkExtension ext1 = p1.extensions.create('rustSdk', RustSdkExtension)
    ext1.benchmarkPackages.set(['bench-z', 'bench-a'])

    RustSdkBuild b1 = new RustSdkBuild(p1, ext1)
    assertEquals('apache-beam-core', b1.selectedPkg)
    assertEquals(['--no-default-features'], b1.featureScope)
    assertEquals(['-p', 'apache-beam-core', '--no-default-features'], b1.cargoScope)
    assertNull(b1.nextestFilter)
    assertEquals(['bench-a', 'bench-z'], b1.benchmarkPackages())
    assertEquals(['--exclude', 'bench-a', '--exclude', 'bench-z'], b1.benchmarkExcludes())

    Project p2 = ProjectBuilder.builder().withProjectDir(repo).build()
    p2.extensions.extraProperties.set('sdk_version', '2.80.0.dev')
    p2.extensions.extraProperties.set('package', 'apache-beam-core')
    p2.extensions.extraProperties.set('onlyFeatures', 'feat-a,feat-b')
    p2.extensions.extraProperties.set('nextestFilter', ' rdeps(apache-beam-core) ')
    RustSdkExtension ext2 = p2.extensions.create('rustSdk', RustSdkExtension)
    ext2.benchmarkPackages.convention([])

    RustSdkBuild b2 = new RustSdkBuild(p2, ext2)
    assertEquals(['--no-default-features', '--features', 'feat-a,feat-b'], b2.featureScope)
    assertEquals('rdeps(apache-beam-core)', b2.nextestFilter)
  }

  @Test
  void testEnvironmentMergesVersionsAndJavaHome() {
    File repo = tempDir.newFolder('env-repo')
    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    project.version = '2.80.0-SNAPSHOT'
    project.extensions.extraProperties.set('sdk_version', '2.80.0.dev')
    BeamVersions versions = new BeamVersions(project)

    Map<String, String> fromFallback = RustSdkBuild.testEnvironment(versions, [:], '/opt/jdk-21', false)
    assertEquals('2.80.0.dev', fromFallback['BEAM_SDK_VERSION'])
    assertEquals('2.80.0', fromFallback['BEAM_RELEASE_VERSION'])
    assertEquals('2.80.0-SNAPSHOT', fromFallback['BEAM_VERSION'])
    assertEquals('/opt/jdk-21', fromFallback['JAVA_HOME'])

    Map<String, String> fromParent = RustSdkBuild.testEnvironment(
        versions, ['JAVA_HOME': '/env/jdk'], '/opt/jdk-21', false)
    assertEquals('/env/jdk', fromParent['JAVA_HOME'])

    Map<String, String> fromWindows = RustSdkBuild.testEnvironment(
        versions, ['Java_Home': 'C:\\jdk'], 'C:\\fallback', true)
    assertEquals('C:\\jdk', fromWindows['JAVA_HOME'])
  }

  private RustSdkBuild createWorkspaceBuild(File repo, Map<String, ?> props, List<String> benchmarks = []) {
    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    project.extensions.extraProperties.set('sdk_version', '2.80.0.dev')
    props.each { String k, Object v -> project.extensions.extraProperties.set(k, v) }
    RustSdkExtension ext = project.extensions.create('rustSdk', RustSdkExtension)
    ext.benchmarkPackages.set(benchmarks)
    RustSdkBuild build = new RustSdkBuild(project, ext)
    RustLintTasks.register(build)
    RustTestTasks.register(build)
    return build
  }

  private static boolean isDoctestsEnabled(RustSdkBuild build) {
    return RustTestTasks.shouldRunDoctests(
        build.nextestFilter,
        build.selectedPkg,
        build.onlyFeaturesWithoutPkg,
        build.workspace,
        build.benchmarkPackages())
  }

  @Test
  void testTaskGuardsSkipUnneededDoctestsAndDeferScopeValidation() {
    File repo = tempDir.newFolder('test-guards-repo')
    new File(repo, 'sdks/rust/crate-lib/src').mkdirs()
    new File(repo, 'sdks/rust/crate-lib/Cargo.toml').setText('[package]\nname = "crate-lib"\n', 'UTF-8')
    new File(repo, 'sdks/rust/crate-lib/src/lib.rs').setText('', 'UTF-8')

    new File(repo, 'sdks/rust/crate-nodoc/src').mkdirs()
    new File(repo, 'sdks/rust/crate-nodoc/Cargo.toml').setText(
        '[package]\nname = "crate-nodoc"\n[lib]\ndoctest = false\n', 'UTF-8')
    new File(repo, 'sdks/rust/crate-nodoc/src/lib.rs').setText('', 'UTF-8')

    new File(repo, 'sdks/rust/crate-bin/src').mkdirs()
    new File(repo, 'sdks/rust/crate-bin/Cargo.toml').setText('[package]\nname = "crate-bin"\n', 'UTF-8')
    new File(repo, 'sdks/rust/crate-bin/src/main.rs').setText('fn main() {}\n', 'UTF-8')

    // Unrelated -Ppackage (used by Java tasks) must configure cleanly and fail only at execution time.
    RustSdkBuild unknownPkg = createWorkspaceBuild(repo, ['package': 'org.apache.beam.sdk'])
    assertTrue(isDoctestsEnabled(unknownPkg))
    ['test', 'testWorkspace', 'testDoctests', 'buildWorkspace'].each { String taskName ->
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
    ].each { Map<String, String> props ->
      RustSdkBuild emptyPkg = createWorkspaceBuild(repo, props)
      assertEquals('', emptyPkg.selectedPkg)
      assertTrue(isDoctestsEnabled(emptyPkg))
      ['test', 'testWorkspace', 'testDoctests', 'buildWorkspace'].each { String taskName ->
        Task task = emptyPkg.project.tasks.named(taskName).get()
        GradleException ex = assertThrows(GradleException) {
          task.actions.each { it.execute(task) }
        }
        assertTrue(ex.message.contains("Empty Rust workspace package in '-Ppkg'"))
      }
    }

    // -PonlyFeatures (empty or non-empty) without -Ppkg configures cleanly and fails at execution time.
    [['onlyFeatures': 'foo'], ['onlyFeatures': '']].each { Map<String, String> props ->
      RustSdkBuild onlyFeaturesOnly = createWorkspaceBuild(repo, props, ['crate-lib'])
      assertTrue(onlyFeaturesOnly.onlyFeaturesWithoutPkg)
      assertTrue(isDoctestsEnabled(onlyFeaturesOnly))
      ['test', 'testWorkspace', 'testDoctests', 'buildWorkspace'].each { String taskName ->
        Task task = onlyFeaturesOnly.project.tasks.named(taskName).get()
        GradleException ex = assertThrows(GradleException) {
          task.actions.each { it.execute(task) }
        }
        assertTrue(ex.message.contains("'-PonlyFeatures' requires '-Ppkg=<crate>'"))
      }
    }

    // Invalid -Ppkg combined with -PnextestFilter keeps testDoctests enabled so validateScope fails.
    assertTrue(isDoctestsEnabled(
        createWorkspaceBuild(repo, ['pkg': 'typo', 'nextestFilter': 'package(=crate-lib)'])))
    assertTrue(isDoctestsEnabled(
        createWorkspaceBuild(repo, ['pkg': '', 'nextestFilter': 'package(=crate-lib)'])))

    assertTrue(isDoctestsEnabled(createWorkspaceBuild(repo, ['pkg': ' crate-lib '])))
    assertFalse(isDoctestsEnabled(createWorkspaceBuild(repo, ['pkg': 'crate-nodoc'])))
    assertFalse(isDoctestsEnabled(createWorkspaceBuild(repo, ['pkg': 'crate-bin'])))
    assertFalse(isDoctestsEnabled(createWorkspaceBuild(repo, ['nextestFilter': 'package(=crate-lib)'])))
    assertTrue(isDoctestsEnabled(createWorkspaceBuild(repo, [:], [])))
    assertFalse(isDoctestsEnabled(createWorkspaceBuild(repo, [:], ['crate-lib'])))
  }

  @Test
  void lintTaskRegistrationConfiguresCommandsOrderingAndCargoLock() {
    File repo = tempDir.newFolder('lint-register-repo')
    new File(repo, 'sdks/rust/crate-a/src').mkdirs()
    new File(repo, 'sdks/rust/crate-a/Cargo.toml').setText('[package]\nname = "crate-a"\n', 'UTF-8')
    new File(repo, 'sdks/rust/crate-b/src').mkdirs()
    new File(repo, 'sdks/rust/crate-b/Cargo.toml').setText('[package]\nname = "crate-b"\n', 'UTF-8')

    RustSdkBuild build = createWorkspaceBuild(repo, [:])
    Project project = build.project
    // Register lifecycle 'clean' so mustRunAfter dependency resolution succeeds.
    project.tasks.register('clean')

    assertEquals(['cargo', 'build', '--workspace'], ((Exec) project.tasks.named('buildWorkspace').get()).commandLine)
    assertEquals(['cargo', 'fmt'], ((Exec) project.tasks.named('fmt').get()).commandLine)
    assertEquals(['cargo', 'fmt', '--check'], ((Exec) project.tasks.named('fmtCheck').get()).commandLine)
    assertEquals(
        ['cargo', 'clean', '-p', 'crate-a', '-p', 'crate-b'],
        ((Exec) project.tasks.named('cleanWorkspace').get()).commandLine)
    assertEquals(['cargo', 'clean'], ((Exec) project.tasks.named('cleanSdk').get()).commandLine)

    assertTrue(project.tasks.named('clippy').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('clippyFix').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('clippyLintReport').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('rustdocCheck').get() instanceof RustSdkBuild.CargoExecTask)
    assertTrue(project.tasks.named('checkFeatures').get() instanceof RustSdkBuild.CargoExecTask)
    assertEquals(['fmtCheck', 'clippy', 'rustdocCheck', 'checkFeatures'], BeamRustPlugin.CHECK_TASKS)
    BeamRustPlugin.CHECK_TASKS.each { String name -> assertTrue(project.tasks.names.contains(name)) }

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

    Task checkFeaturesTask = project.tasks.named('checkFeatures').get()
    Set<String> checkFeaturesAfter =
        checkFeaturesTask.mustRunAfter.getDependencies(checkFeaturesTask).collect { Task t -> t.name } as Set
    assertTrue(checkFeaturesAfter.containsAll(
        ['fmt', 'fmtCheck', 'clippyFix', 'clippy', 'rustdocCheck', 'cleanWorkspace', 'cleanSdk']))
    assertFalse(((TaskInternal) checkFeaturesTask).onlyIf.isSatisfiedBy(checkFeaturesTask))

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

    String lockName = "rustCargoLock_${project.path.replace(':', '_')}".toString()
    BuildServiceRegistration<?, ?> lockReg = project.gradle.sharedServices.registrations.named(lockName).get()
    assertEquals(Integer.valueOf(1), lockReg.maxParallelUsages.get())

    File featRepo = tempDir.newFolder('lint-features-repo')
    new File(featRepo, 'sdks/rust/crate-feat/src').mkdirs()
    new File(featRepo, 'sdks/rust/crate-feat/src/lib.rs').setText('', 'UTF-8')
    new File(featRepo, 'sdks/rust/crate-feat/Cargo.toml').setText(
        '[package]\nname = "crate-feat"\n[features]\nextra = []\n', 'UTF-8')
    RustSdkBuild withFeat = createWorkspaceBuild(featRepo, [:])
    Task enabledCheckFeat = withFeat.project.tasks.named('checkFeatures').get()
    assertTrue(((TaskInternal) enabledCheckFeat).onlyIf.isSatisfiedBy(enabledCheckFeat))
    RustSdkBuild excludedFeat = createWorkspaceBuild(featRepo, [:], ['crate-feat'])
    Task skippedCheckFeat = excludedFeat.project.tasks.named('checkFeatures').get()
    assertFalse(((TaskInternal) skippedCheckFeat).onlyIf.isSatisfiedBy(skippedCheckFeat))

    RustSdkBuild singlePkg = createWorkspaceBuild(repo, ['pkg': 'crate-a', 'onlyFeatures': 'f1'])
    assertEquals(
        ['cargo', 'build', '-p', 'crate-a', '--no-default-features', '--features', 'f1'],
        ((Exec) singlePkg.project.tasks.named('buildWorkspace').get()).commandLine)
  }
}
