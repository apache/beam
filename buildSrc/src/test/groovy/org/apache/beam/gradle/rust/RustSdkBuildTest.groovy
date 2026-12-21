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
import org.apache.beam.gradle.rust.workspace.RustTestTasks
import org.gradle.api.GradleException
import org.gradle.api.Project
import org.gradle.api.Task
import org.gradle.api.internal.TaskInternal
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

  private Project createWorkspaceProject(File repo, Map<String, Object> props, List<String> benchmarks = []) {
    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    project.extensions.extraProperties.set('sdk_version', '2.80.0.dev')
    props.each { String k, Object v -> project.extensions.extraProperties.set(k, v) }
    RustSdkExtension ext = project.extensions.create('rustSdk', RustSdkExtension)
    ext.benchmarkPackages.set(benchmarks)
    RustSdkBuild build = new RustSdkBuild(project, ext)
    RustTestTasks.register(build)
    return project
  }

  private static boolean isDoctestsEnabled(Project project) {
    TaskInternal task = (TaskInternal) project.tasks.named('testDoctests').get()
    return task.onlyIf.isSatisfiedBy(task)
  }

  @Test
  void testTaskGuardsSkipUnneededDoctestsAndDeferPackageValidation() {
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
    Project unknownPkg = createWorkspaceProject(repo, ['package': 'org.apache.beam.sdk'])
    assertTrue(isDoctestsEnabled(unknownPkg))
    ['test', 'testWorkspace', 'testDoctests'].each { String taskName ->
      Task task = unknownPkg.tasks.named(taskName).get()
      GradleException ex = assertThrows(GradleException) {
        task.actions.each { it.execute(task) }
      }
      assertTrue(ex.message.contains("Unknown Rust workspace package 'org.apache.beam.sdk'"))
    }

    assertTrue(isDoctestsEnabled(createWorkspaceProject(repo, ['pkg': 'crate-lib'])))
    assertFalse(isDoctestsEnabled(createWorkspaceProject(repo, ['pkg': 'crate-nodoc'])))
    assertFalse(isDoctestsEnabled(createWorkspaceProject(repo, ['pkg': 'crate-bin'])))
    assertFalse(isDoctestsEnabled(createWorkspaceProject(repo, ['nextestFilter': 'package(=crate-lib)'])))
    assertTrue(isDoctestsEnabled(createWorkspaceProject(repo, [:], [])))
    assertFalse(isDoctestsEnabled(createWorkspaceProject(repo, [:], ['crate-lib'])))
  }
}
