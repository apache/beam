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
import static org.junit.Assert.assertNotEquals
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import java.nio.file.Files
import java.util.stream.Collectors
import org.gradle.api.Project
import org.gradle.api.Task
import org.gradle.testfixtures.ProjectBuilder
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustSdkBuildTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  private File writeFile(File dir, String relPath, String content) {
    File f = new File(dir, relPath)
    f.parentFile.mkdirs()
    f.setText(content, 'UTF-8')
    return f
  }

  @Test
  void findCargoConfigFilesOrdersAncestorsBeforeCargoHomeAndDeduplicates() {
    File repo = tempDir.newFolder('repo')
    File rustDir = new File(repo, 'sdks/rust')
    rustDir.mkdirs()
    File cargoHome = tempDir.newFolder('cargo-home')

    File wsToml = writeFile(rustDir, '.cargo/config.toml', '[build]\njobs = 4\n')
    File wsLegacy = writeFile(rustDir, '.cargo/config', '[build]\njobs = 2\n')
    File repoToml = writeFile(repo, '.cargo/config.toml', '[build]\njobs = 1\n')
    File homeToml = writeFile(cargoHome, 'config.toml', '[build]\njobs = 8\n')
    File homeLegacy = writeFile(cargoHome, 'config', '[build]\njobs = 16\n')

    List<File> found = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['CARGO_HOME': cargoHome.absolutePath], 'Linux', '')
    List<String> expectedPrefix = [wsToml, wsLegacy, repoToml].collect { File f -> f.canonicalPath }
    List<String> foundPaths = found.collect { File f -> f.canonicalPath }
    assertEquals(expectedPrefix, foundPaths.take(3))
    assertEquals([homeToml.canonicalPath, homeLegacy.canonicalPath], foundPaths.takeRight(2))

    // Pointing CARGO_HOME at an ancestor .cargo directory must not duplicate its config files.
    List<File> deduped = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['CARGO_HOME': new File(repo, '.cargo').absolutePath], 'Linux', '')
    List<String> dedupedPaths = deduped.collect { File f -> f.canonicalPath }
    assertEquals(dedupedPaths.unique(false), dedupedPaths)
    assertEquals(1, dedupedPaths.count { String p -> p == repoToml.canonicalPath })
  }

  @Test
  void findCargoConfigFilesResolvesRelativeCargoHomeAndOsHomeFallbacks() {
    File repo = tempDir.newFolder('repo-home')
    File rustDir = new File(repo, 'sdks/rust')
    rustDir.mkdirs()
    File relCargoHomeCfg = writeFile(rustDir, 'local-cargo/config.toml', '[build]\n')
    File unixHome = tempDir.newFolder('unix-home')
    File unixHomeCfg = writeFile(unixHome, '.cargo/config.toml', '[build]\n')
    File winHome = tempDir.newFolder('win-home')
    File winHomeCfg = writeFile(winHome, '.cargo/config.toml', '[build]\n')

    List<File> viaRel = RustSdkBuild.findCargoConfigFiles(rustDir, ['CARGO_HOME': 'local-cargo'], 'Linux', '')
    assertTrue(viaRel.any { File f -> f.canonicalPath == relCargoHomeCfg.canonicalPath })

    // Empty CARGO_HOME falls back to HOME on Linux.
    List<File> viaHome = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['CARGO_HOME': '', 'HOME': unixHome.absolutePath], 'Linux', '')
    assertTrue(viaHome.any { File f -> f.canonicalPath == unixHomeCfg.canonicalPath })

    // On Darwin (macOS), HOME takes precedence over USERPROFILE and user.home.
    List<File> viaDarwinHome = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['HOME': unixHome.absolutePath, 'USERPROFILE': winHome.absolutePath], 'Darwin', winHome.absolutePath)
    assertTrue(viaDarwinHome.any { File f -> f.canonicalPath == unixHomeCfg.canonicalPath })
    assertFalse(viaDarwinHome.any { File f -> f.canonicalPath == winHomeCfg.canonicalPath })

    // On Unix with HOME unset, user.home takes precedence over USERPROFILE.
    List<File> viaUnixProp = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['USERPROFILE': winHome.absolutePath], 'Darwin', unixHome.absolutePath)
    assertTrue(viaUnixProp.any { File f -> f.canonicalPath == unixHomeCfg.canonicalPath })

    // On Windows, USERPROFILE takes precedence over Git Bash / MSYS2 HOME.
    List<File> viaWin = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['HOME': unixHome.absolutePath, 'USERPROFILE': winHome.absolutePath], 'Windows 11', unixHome.absolutePath)
    assertTrue(viaWin.any { File f -> f.canonicalPath == winHomeCfg.canonicalPath })
    assertFalse(viaWin.any { File f -> f.canonicalPath == unixHomeCfg.canonicalPath })

    // On Windows with USERPROFILE unset, user.home takes precedence over HOME.
    List<File> viaWinProp = RustSdkBuild.findCargoConfigFiles(
        rustDir, ['HOME': unixHome.absolutePath], 'Windows 11', winHome.absolutePath)
    assertTrue(viaWinProp.any { File f -> f.canonicalPath == winHomeCfg.canonicalPath })
  }

  @Test
  void isUnderDirRespectsDirectoryBoundariesAndSymlinks() {
    File repo = tempDir.newFolder('beam')
    File sibling = tempDir.newFolder('beam-other')
    File inside = writeFile(repo, '.cargo/config.toml', '')
    File outside = writeFile(sibling, '.cargo/config.toml', '')

    assertTrue(RustSdkBuild.isUnderDir(repo, repo))
    assertTrue(RustSdkBuild.isUnderDir(inside, repo))
    assertFalse(RustSdkBuild.isUnderDir(outside, repo))
    assertFalse(RustSdkBuild.isInsideRoot('/etc/passwd', ''))
    assertFalse(RustSdkBuild.isInsideRoot(null, repo.canonicalPath))
    assertFalse(RustSdkBuild.isInsideRoot(inside.canonicalPath, null))
    File linkInsideRepo = new File(repo, 'escape-config.toml')
    boolean symlinkCreated = false
    try {
      Files.createSymbolicLink(linkInsideRepo.toPath(), outside.toPath())
      symlinkCreated = true
    } catch (IOException | UnsupportedOperationException ignored) {
      // Symlinks may require elevated privileges on Windows.
    }
    if (symlinkCreated) {
      assertFalse(RustSdkBuild.isUnderDir(linkInsideRepo, repo))
    }
  }

  @Test
  void registerCargoConfigInputsTracksRepoOrderAndExternalFiles() {
    File repo = tempDir.newFolder('cache-repo')
    File wsCfg = writeFile(repo, 'sdks/rust/.cargo/config.toml', '[build]\njobs = 4\n')
    File rootCfg = writeFile(repo, '.cargo/config.toml', '[build]\njobs = 2\n')
    File extDir = tempDir.newFolder('ext-cargo')
    File extCfg = writeFile(extDir, 'config.toml', '[build]\njobs = 8\n')

    Project project = ProjectBuilder.builder().withProjectDir(repo).build()
    Task task = project.tasks.create('dummyRustTask')
    RustSdkBuild.registerCargoConfigInputs(task, repo, [wsCfg, rootCfg], [extCfg])

    assertEquals(
        ['sdks/rust/.cargo/config.toml', '.cargo/config.toml'],
        task.inputs.properties['repoCargoConfigPaths'])
    Set<String> inputPaths = task.inputs.files.files.collect { File f -> f.canonicalPath } as Set
    assertEquals([wsCfg.canonicalPath, rootCfg.canonicalPath, extCfg.canonicalPath] as Set, inputPaths)
  }

  @Test
  void canUseManifestModeRequiresHostWorkspaceWithoutRunnerOrBlockingConfig() {
    File dir = tempDir.newFolder('cfg-block')
    File safeCfg = writeFile(dir, 'safe.toml', '''
      [build]
      jobs = 4
      target-dir = "custom"

      [target.x86_64-unknown-linux-gnu]
      linker = "mold"
    '''.stripIndent())
    File buildTargetCfg = writeFile(dir, 'target.toml', '[build]\ntarget = "aarch64-unknown-linux-gnu"\n')
    File dottedTargetCfg = writeFile(dir, 'dotted-target.toml', 'build.target = ["x86_64-unknown-linux-gnu"]\n')
    File runnerCfg = writeFile(dir, 'runner.toml', '[target.\'cfg(unix)\']\nrunner = ["valgrind", "-q"]\n')
    File envCfg = writeFile(dir, 'env.toml', '[env]\nMY_VAR = { value = "1", relative = true }\n')
    File includeListCfg = writeFile(dir, 'include-list.toml', 'include = ["extra.toml"]\n')
    File includeTableCfg = writeFile(dir, 'include-table.toml', '[[include]]\npath = "extra.toml"\noptional = true\n')

    assertTrue(RustSdkBuild.canUseManifestMode(null, [:], [], false))
    assertTrue(RustSdkBuild.canUseManifestMode(null, ['CARGO_BUILD_TARGET': '   '], [safeCfg], false))
    assertTrue(RustSdkBuild.canUseManifestMode(null, ['CARGO_TARGET_DIR': '/tmp/target'], [safeCfg], false))
    assertTrue(RustSdkBuild.canUseManifestMode(
        null, ['CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER': '   '], [safeCfg], false))

    assertFalse(RustSdkBuild.canUseManifestMode('apache-beam-core', [:], [], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, ['CARGO_BUILD_TARGET': 'aarch64-unknown-linux-gnu'], [], false))
    assertFalse(RustSdkBuild.canUseManifestMode(
        null, ['CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER': 'valgrind'], [], false))
    // Windows matches environment variable names case-insensitively; Unix is case-sensitive.
    assertTrue(RustSdkBuild.canUseManifestMode(null, ['cargo_build_target': 'x86_64-pc-windows-msvc'], [], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, ['cargo_build_target': 'x86_64-pc-windows-msvc'], [], true))
    assertTrue(RustSdkBuild.canUseManifestMode(
        null, ['Cargo_Target_X86_64_Pc_Windows_Msvc_Runner': 'run.exe'], [], false))
    assertFalse(RustSdkBuild.canUseManifestMode(
        null, ['Cargo_Target_X86_64_Pc_Windows_Msvc_Runner': 'run.exe'], [], true))

    assertFalse(RustSdkBuild.canUseManifestMode(null, [:], [safeCfg, buildTargetCfg], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, [:], [dottedTargetCfg], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, [:], [runnerCfg], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, [:], [envCfg], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, [:], [includeListCfg], false))
    assertFalse(RustSdkBuild.canUseManifestMode(null, [:], [includeTableCfg], false))

    assertFalse(RustSdkBuild.hasCargoConfigInclude([safeCfg, buildTargetCfg]))
    assertTrue(RustSdkBuild.hasCargoConfigInclude([includeListCfg]))
    assertTrue(RustSdkBuild.hasCargoConfigInclude([includeTableCfg]))

    File includeRepo = tempDir.newFolder('include-repo')
    writeFile(includeRepo, 'sdks/rust/Cargo.toml', '[workspace]\nmembers = []\n')
    writeFile(includeRepo, 'sdks/rust/.cargo/config.toml', 'include = ["extra.toml"]\n')
    Project includeProj = ProjectBuilder.builder().withProjectDir(includeRepo).build()
    includeProj.extensions.extraProperties.set('sdk_version', '2.80.0.dev')
    RustSdkBuild includeBuild = new RustSdkBuild(
        includeProj, includeProj.extensions.create('rustSdk', RustSdkExtension))
    assertTrue(includeBuild.hasUncacheableCargoConfig())
    assertFalse(includeBuild.manifestMode)
  }

  @Test
  void runProcessStreamsMergedAndSplitOutputAndReturnsExitCode() {
    File dir = tempDir.newFolder('run-proc')
    File javaBin = new File(
        System.getProperty('java.home'),
        RustSdkBuild.isWindowsOs(System.getProperty('os.name')) ? 'bin/java.exe' : 'bin/java')
    File helperSource = writeFile(dir, 'Emit.java', '''\
      public class Emit {
        public static void main(String[] args) throws Exception {
          if ("sleep".equals(args[0])) {
            System.out.println("STARTED");
            System.out.flush();
            Thread.sleep(60_000);
          }
          System.out.println("OUT=" + System.getenv("TEST_ENV_VAL"));
          System.err.println("ERR=line");
          System.exit(Integer.parseInt(args[0]));
        }
      }
      '''.stripIndent())

    List<String> stdoutLines = []
    List<String> stderrLines = Collections.synchronizedList([])
    int splitCode = RustSdkBuild.runProcess(
        [javaBin.absolutePath, helperSource.absolutePath, '7'],
        dir,
        ['TEST_ENV_VAL': 'hello'],
        false,
        { String line -> stdoutLines.add(line) },
        { String line -> stderrLines.add(line) })
    assertEquals(7, splitCode)
    assertEquals(['OUT=hello'], stdoutLines)
    assertTrue(stderrLines.contains('ERR=line'))
    assertFalse(stderrLines.contains('OUT=hello'))

    List<String> mergedLines = []
    int mergedCode = RustSdkBuild.runProcess(
        [javaBin.absolutePath, helperSource.absolutePath, '0'],
        dir,
        ['TEST_ENV_VAL': 'world'],
        true,
        { String line -> mergedLines.add(line) })
    assertEquals(0, mergedCode)
    assertTrue(mergedLines.contains('OUT=world'))
    assertTrue(mergedLines.contains('ERR=line'))

    boolean threw = false
    try {
      RustSdkBuild.runProcess(
          [javaBin.absolutePath, helperSource.absolutePath, 'sleep'],
          dir,
          [:],
          false,
          { String line -> throw new IllegalStateException("stop:${line}") })
    } catch (IllegalStateException e) {
      threw = e.message == 'stop:STARTED'
    }
    assertTrue(threw)
  }

  @Test
  void destroyProcessTreeStopsParentAndChildAndPreservesInterruptFlag() {
    File dir = tempDir.newFolder('proc-tree')
    File javaBin = new File(
        System.getProperty('java.home'),
        RustSdkBuild.isWindowsOs(System.getProperty('os.name')) ? 'bin/java.exe' : 'bin/java')
    File helperSource = writeFile(dir, 'SpawnChild.java', '''\
      import java.io.BufferedReader;
      import java.io.InputStreamReader;
      public class SpawnChild {
        public static void main(String[] args) throws Exception {
          if ("parent".equals(args[0])) {
            Process child = new ProcessBuilder(args[1], args[2], "child").start();
            try (BufferedReader r = new BufferedReader(new InputStreamReader(child.getInputStream()))) {
              r.readLine();
            }
            System.out.println("READY");
            System.out.flush();
          } else {
            System.out.println("CHILD_READY");
            System.out.flush();
          }
          Thread.sleep(60_000);
        }
      }
      '''.stripIndent())

    Process proc = new ProcessBuilder(
        javaBin.absolutePath, helperSource.absolutePath, 'parent', javaBin.absolutePath, helperSource.absolutePath)
        .directory(dir)
        .start()
    BufferedReader reader = new BufferedReader(new InputStreamReader(proc.inputStream, 'UTF-8'))
    try {
      assertEquals('READY', reader.readLine())
      List<ProcessHandle> descendants = proc.descendants().collect(Collectors.toList())
      assertTrue(proc.alive)
      assertFalse(descendants.isEmpty())

      Thread.currentThread().interrupt()
      RustSdkBuild.destroyProcessTree(proc)

      assertTrue(Thread.interrupted())
      assertFalse(proc.alive)
      descendants.each { ProcessHandle h -> assertFalse(h.alive) }
    } finally {
      Thread.interrupted()
      RustSdkBuild.destroyProcessTree(proc)
      reader.close()
    }
  }

  @Test
  void normalizeHostPlatformMapsOsAndArchNames() {
    assertEquals('linux-amd64', RustSdkBuild.normalizeHostPlatform('Linux', 'amd64'))
    assertEquals('linux-amd64', RustSdkBuild.normalizeHostPlatform('Linux', 'x86_64'))
    assertEquals('macos-aarch64', RustSdkBuild.normalizeHostPlatform('Mac OS X', 'aarch64'))
    assertEquals('macos-aarch64', RustSdkBuild.normalizeHostPlatform('Darwin', 'arm64'))
    assertEquals('windows-amd64', RustSdkBuild.normalizeHostPlatform('Windows 11', 'amd64'))
  }

  @Test
  void formatCargoEnvInputsDistinguishCompilerAndLayoutVariables() {
    String unsetLayout = RustSdkBuild.formatCargoLayoutEnvInput([:], false)
    String emptyTarget = RustSdkBuild.formatCargoLayoutEnvInput(['CARGO_TARGET_DIR': ''], false)
    String setTarget = RustSdkBuild.formatCargoLayoutEnvInput(['CARGO_TARGET_DIR': '/tmp/out'], false)
    String setBuildTargetDir = RustSdkBuild.formatCargoLayoutEnvInput(['CARGO_BUILD_TARGET_DIR': '/tmp/out'], false)
    String setBuildDir = RustSdkBuild.formatCargoLayoutEnvInput(
        ['CARGO_BUILD_BUILD_DIR': '{cargo-cache-home}/b'], false)
    String setCacheHome = RustSdkBuild.formatCargoLayoutEnvInput(
        ['CARGO_BUILD_BUILD_DIR': '{cargo-cache-home}/b', 'CARGO_CACHE_HOME': '/cache'], false)

    assertNotEquals(unsetLayout, emptyTarget)
    assertNotEquals(emptyTarget, setTarget)
    assertNotEquals(setTarget, setBuildTargetDir)
    assertNotEquals(setBuildDir, setCacheHome)
    assertTrue(unsetLayout.contains('CARGO_TARGET_DIR=<unset>'))
    assertTrue(emptyTarget.contains('CARGO_TARGET_DIR=\n'))

    String unsetCompiler = RustSdkBuild.formatCargoCompilerEnvInput([:], false)
    String rustc = RustSdkBuild.formatCargoCompilerEnvInput(['RUSTC': '/custom/rustc'], false)
    String bootstrap = RustSdkBuild.formatCargoCompilerEnvInput(['RUSTC_BOOTSTRAP': '1'], false)
    String rustflags = RustSdkBuild.formatCargoCompilerEnvInput(['RUSTFLAGS': '--cfg loom'], false)
    String rustdocflags = RustSdkBuild.formatCargoCompilerEnvInput(['RUSTDOCFLAGS': '-D warnings'], false)
    String encodedRustdocflags = RustSdkBuild.formatCargoCompilerEnvInput(
        ['CARGO_ENCODED_RUSTDOCFLAGS': '--cfg\u001fdoc'], false)
    String targetRustflags = RustSdkBuild.formatCargoCompilerEnvInput(
        ['CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS': '--cfg loom'], false)
    String profileOverride = RustSdkBuild.formatCargoCompilerEnvInput(
        ['CARGO_PROFILE_TEST_DEBUG_ASSERTIONS': 'false'], false)
    String unstableOverride = RustSdkBuild.formatCargoCompilerEnvInput(['CARGO_UNSTABLE_BUILD_STD': 'core'], false)
    String toolchain = RustSdkBuild.formatCargoCompilerEnvInput(['RUSTUP_TOOLCHAIN': 'nightly'], false)
    String buildTarget = RustSdkBuild.formatCargoCompilerEnvInput(
        ['CARGO_BUILD_TARGET': 'aarch64-unknown-linux-gnu'], false)
    String buildWarnings = RustSdkBuild.formatCargoCompilerEnvInput(['CARGO_BUILD_WARNINGS': 'deny'], false)
    // Layout-only CARGO_TARGET_DIR must not leak into remote-cacheable compiler env inputs.
    String withTargetDirOnly = RustSdkBuild.formatCargoCompilerEnvInput(['CARGO_TARGET_DIR': '/tmp/local-target'], false)
    // Mixed-case dynamic env vars match on Windows and are ignored on Unix.
    String winMixedCase = RustSdkBuild.formatCargoCompilerEnvInput(['cargo_profile_test_opt_level': '2'], true)
    String unixMixedCase = RustSdkBuild.formatCargoCompilerEnvInput(['cargo_profile_test_opt_level': '2'], false)

    assertNotEquals(unsetCompiler, rustc)
    assertNotEquals(unsetCompiler, bootstrap)
    assertNotEquals(unsetCompiler, rustflags)
    assertNotEquals(unsetCompiler, rustdocflags)
    assertNotEquals(unsetCompiler, encodedRustdocflags)
    assertNotEquals(unsetCompiler, targetRustflags)
    assertNotEquals(unsetCompiler, profileOverride)
    assertNotEquals(unsetCompiler, unstableOverride)
    assertNotEquals(unsetCompiler, toolchain)
    assertNotEquals(unsetCompiler, buildTarget)
    assertNotEquals(unsetCompiler, buildWarnings)
    assertEquals(unsetCompiler, withTargetDirOnly)
    assertEquals(unsetCompiler, unixMixedCase)
    assertNotEquals(unsetCompiler, winMixedCase)
  }
}
