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

import static org.junit.Assert.assertEquals
import static org.junit.Assert.assertFalse
import static org.junit.Assert.assertTrue
import static org.junit.Assert.fail

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import org.apache.beam.gradle.rust.RustSdkBuild
import org.gradle.api.GradleException
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustTestTasksTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  private File createFile(File root, String relPath) {
    File f = new File(root, relPath)
    f.parentFile.mkdirs()
    f.setText('', 'UTF-8')
    return f
  }

  private File createDir(File root, String relPath) {
    File d = new File(root, relPath)
    d.mkdirs()
    return d
  }

  private File createScript(File root, String name, String bodyUnix, String bodyWindows) {
    boolean isWindows = RustSdkBuild.isWindowsOs(System.getProperty('os.name'))
    File f = new File(root, isWindows ? "${name}.cmd" : "${name}.sh")
    f.parentFile.mkdirs()
    f.setText(isWindows ? bodyWindows : bodyUnix, 'UTF-8')
    if (!isWindows) {
      assertTrue(f.setExecutable(true))
    }
    return f
  }

  @Test
  void compileWorkspaceTestsCommandUsesNoFailFastUnderContinue() {
    List<String> normal = RustTestTasks.compileWorkspaceTestsCommand(['--workspace'], [])
    assertEquals(['cargo', 'test', '--workspace', '--no-run', '--message-format=json'], normal)

    List<String> cont = RustTestTasks.compileWorkspaceTestsCommand(['--workspace'], ['--no-fail-fast'])
    assertEquals(['cargo', 'test', '--workspace', '--no-run', '--message-format=json', '--no-fail-fast'], cont)
    assertFalse(cont.contains('--keep-going'))
  }

  @Test
  void executeManifestBinariesFiltersCrateInjectsEnvAndHonorsContinueOnFailure() {
    File ws = tempDir.newFolder('exec-manifest')
    File crateDir = createDir(ws, 'beam/core')
    File binDir = createDir(ws, 'target/debug/deps')
    File binFail = createScript(
        binDir,
        'bin_fail',
        '#!/bin/sh\necho "PKG=$CARGO_PKG_NAME DIR=$CARGO_MANIFEST_DIR ARG=$1"\nexit 1\n',
        '@echo off\r\necho PKG=%CARGO_PKG_NAME% DIR=%CARGO_MANIFEST_DIR% ARG=%1\r\nexit /b 1\r\n')
    File binPass = createScript(
        binDir,
        'bin_pass',
        '#!/bin/sh\necho "SECOND_RAN=$CARGO_MANIFEST_PATH"\nexit 0\n',
        '@echo off\r\necho SECOND_RAN=%CARGO_MANIFEST_PATH%\r\nexit /b 0\r\n')
    File otherBin = createScript(
        binDir,
        'bin_other',
        '#!/bin/sh\necho "OTHER_SHOULD_NOT_RUN"\nexit 1\n',
        '@echo off\r\necho OTHER_SHOULD_NOT_RUN\r\nexit /b 1\r\n')

    File manifest = new File(ws, 'workspace-test-manifest.tsv')
    manifest.setText([
      "apache-beam-core\tunit\t${binFail.absolutePath}",
      "apache-beam-core\tintegration\t${binPass.absolutePath}",
      "other-crate\tother\t${otherBin.absolutePath}",
    ].join('\n') + '\n', 'UTF-8')

    StringBuilder failFastOut = new StringBuilder()
    boolean failFastResult = RustTestTasks.RustTestWorkAction.executeManifestBinaries(
        'apache-beam-core', crateDir, manifest, ['--nocapture'], [:], false, failFastOut)
    assertTrue(failFastResult)
    assertTrue(failFastOut.toString().contains("PKG=apache-beam-core DIR=${crateDir.absolutePath} ARG=--nocapture"))
    assertFalse(failFastOut.toString().contains('SECOND_RAN='))
    assertFalse(failFastOut.toString().contains('OTHER_SHOULD_NOT_RUN'))

    StringBuilder continueOut = new StringBuilder()
    boolean continueResult = RustTestTasks.RustTestWorkAction.executeManifestBinaries(
        'apache-beam-core', crateDir, manifest, ['--nocapture'], [:], true, continueOut)
    assertTrue(continueResult)
    assertTrue(continueOut.toString().contains("SECOND_RAN=${new File(crateDir, 'Cargo.toml').absolutePath}"))
    assertFalse(continueOut.toString().contains('OTHER_SHOULD_NOT_RUN'))
  }

  @Test
  void parseMetadataRootsExtractsTargetAndBuildDirectories() {
    File rustDir = tempDir.newFolder('meta-ws')
    File absTarget = new File(rustDir, 'custom-target')
    String json = JsonOutput.toJson([target_directory: absTarget.absolutePath, build_directory: 'rel-build'])

    List<File> roots = RustTestTasks.parseMetadataRoots(json, rustDir)
    assertEquals([absTarget, new File(rustDir, 'rel-build')], roots)

    // Older Cargo metadata without build_directory returns only target_directory.
    assertEquals(
        [new File(rustDir, 'target')],
        RustTestTasks.parseMetadataRoots('{"target_directory": "target"}', rustDir))
    assertTrue(RustTestTasks.parseMetadataRoots('not-json', rustDir).isEmpty())
    assertTrue(RustTestTasks.parseMetadataRoots('[]', rustDir).isEmpty())
    assertTrue(RustTestTasks.parseMetadataRoots('', rustDir).isEmpty())
  }

  @Test
  void parseRustcLibraryDirsExtractsTargetLibdirAndSysroot() {
    File rustDir = tempDir.newFolder('rustc-ws')
    File targetLib = createDir(rustDir, 'toolchain/lib/rustlib/host/lib')
    File sysroot = createDir(rustDir, 'toolchain')
    File sysrootLib = createDir(sysroot, 'lib')
    File sysrootBin = createDir(sysroot, 'bin')
    String stdout = "${targetLib.absolutePath}\n${sysroot.absolutePath}\n"

    assertEquals([targetLib, sysrootLib], RustTestTasks.parseRustcLibraryDirs(stdout, rustDir, false))
    assertEquals([targetLib, sysrootLib, sysrootBin], RustTestTasks.parseRustcLibraryDirs(stdout, rustDir, true))
    assertTrue(RustTestTasks.parseRustcLibraryDirs("${new File(rustDir, 'missing')}\n", rustDir, false).isEmpty())
    assertTrue(RustTestTasks.parseRustcLibraryDirs('', rustDir, false).isEmpty())
  }

  @Test
  void buildManifestLinesOrdersWorkspaceLinkPathsAheadOfRustcSysrootDirs() {
    List<String> lines = RustTestTasks.buildManifestLines(
        ['b\tit\t/ws/b', 'a\tunit\t/ws/a', 'a\tunit\t/ws/a'],
        ['/z-workspace/out/lib', '/m-workspace/deps'],
        ['/a-toolchain/lib/rustlib/host/lib', '/a-toolchain/lib', '/m-workspace/deps'])

    assertEquals([
      'a\tunit\t/ws/a',
      'b\tit\t/ws/b',
      "${RustTestTasks.LINK_PATH_PREFIX}/m-workspace/deps".toString(),
      "${RustTestTasks.LINK_PATH_PREFIX}/z-workspace/out/lib".toString(),
      "${RustTestTasks.LINK_PATH_PREFIX}/a-toolchain/lib/rustlib/host/lib".toString(),
      "${RustTestTasks.LINK_PATH_PREFIX}/a-toolchain/lib".toString(),
    ], lines)
  }

  @Test
  void collectManifestMessageExtractsTestBinariesDiagnosticsAndLibraryPaths() {
    File rustDir = tempDir.newFolder('manifest-ws')
    File crateDir = createDir(rustDir, 'beam/core')
    File targetDir = createDir(rustDir, 'target')
    File libTestBin = createFile(rustDir, 'target/debug/deps/beam_core-111')
    File intTestBin = createFile(rustDir, 'target/debug/deps/integration-222')
    File normalBin = createFile(rustDir, 'target/debug/my-cli')
    File dylibFile = createFile(rustDir, 'target/debug/deps/libhelper.so')
    File cdylibFile = createFile(rustDir, 'target/debug/cdylibs/libext.so')
    File outDir = createDir(rustDir, 'target/debug/build/sys-123/out')
    File nativeDir = createDir(outDir, 'lib')
    File relNativeDir = createDir(outDir, 'rel-lib')
    File frameworkDir = createDir(outDir, 'frameworks')
    File externalDir = tempDir.newFolder('external-lib')

    Map<String, String> dirToPkg = [(crateDir.canonicalPath): 'apache-beam-core']
    List<String> entries = []
    StringBuilder diagnostics = new StringBuilder()
    Set<String> libPaths = new LinkedHashSet<>()
    JsonSlurper slurper = new JsonSlurper()

    List<Map<String, Object>> messages = [
      // Lib test binary with relative manifest_path and executable.
      [
        reason       : 'compiler-artifact',
        manifest_path: 'beam/core/Cargo.toml',
        target       : [name: 'beam_core', kind: ['lib'], test: true],
        profile      : [test: true],
        executable   : 'target/debug/deps/beam_core-111',
      ] as Map<String, Object>,
      // Integration test binary with absolute paths.
      [
        reason       : 'compiler-artifact',
        manifest_path: new File(crateDir, 'Cargo.toml').absolutePath,
        target       : [name: 'integration', kind: ['test'], test: true],
        profile      : [test: false],
        executable   : intTestBin.absolutePath,
      ] as Map<String, Object>,
      // Ignore non-test binaries (including CARGO_BIN_EXE_* with target.test=true, profile.test=false).
      [
        reason       : 'compiler-artifact',
        manifest_path: 'beam/core/Cargo.toml',
        target       : [name: 'my-cli', kind: ['bin'], test: true],
        profile      : [test: false],
        executable   : normalBin.absolutePath,
      ] as Map<String, Object>,
      // Ignore a blank executable.
      [
        reason       : 'compiler-artifact',
        manifest_path: 'beam/core/Cargo.toml',
        target       : [name: 'empty-exe', kind: ['test'], test: true],
        profile      : [test: true],
        executable   : '   ',
      ] as Map<String, Object>,
      // Add existing dylib and cdylib parent dirs (both absolute and relative) and skip blank or missing filenames.
      [
        reason   : 'compiler-artifact',
        target   : [name: 'helper', kind: ['dylib']],
        filenames: [dylibFile.absolutePath, '', new File(rustDir, 'missing/libghost.so').absolutePath],
      ] as Map<String, Object>,
      [
        reason   : 'compiler-artifact',
        target   : [name: 'ext', kind: ['cdylib']],
        filenames: ['target/debug/cdylibs/libext.so'],
      ] as Map<String, Object>,
      // Keep existing absolute and relative linked_paths inside targetDir; skip framework=, external, and missing.
      [
        reason      : 'build-script-executed',
        out_dir     : outDir.absolutePath,
        linked_paths: [
          "native=${nativeDir.absolutePath}".toString(),
          'all=target/debug/build/sys-123/out/rel-lib',
          "framework=${frameworkDir.absolutePath}".toString(),
          "all=${externalDir.absolutePath}".toString(),
          "native=${new File(outDir, 'does-not-exist').absolutePath}".toString(),
        ],
      ] as Map<String, Object>,
      // Capture error diagnostics and ignore warnings.
      [
        reason : 'compiler-message',
        message: [level: 'error', rendered: 'error[E0425]: missing\n'],
      ] as Map<String, Object>,
      [
        reason : 'compiler-message',
        message: [level: 'warning', rendered: 'warning: unused\n'],
      ] as Map<String, Object>,
    ]

    messages.each { Map<String, Object> m ->
      RustTestTasks.collectManifestMessage(
          slurper.parseText(JsonOutput.toJson(m)),
          dirToPkg,
          rustDir,
          entries,
          diagnostics,
          libPaths,
          [targetDir])
    }

    assertEquals([
      "apache-beam-core\tbeam_core\t${libTestBin.absolutePath}".toString(),
      "apache-beam-core\tintegration\t${intTestBin.absolutePath}".toString(),
    ], entries)
    assertEquals(
        [
          dylibFile.parentFile.canonicalPath,
          cdylibFile.parentFile.canonicalPath,
          nativeDir.canonicalPath,
          relNativeDir.canonicalPath,
        ] as Set,
        libPaths)
    assertEquals('error[E0425]: missing\n', diagnostics.toString())
  }

  @Test
  void collectManifestMessageDerivesBuildRootFromOutDirInNewAndClassicLayouts() {
    File rustDir = tempDir.newFolder('outdir-ws')
    // Cargo 1.98 layout with crate literally named "build": debug/build/build/<hash>/out.
    File outNew = createDir(rustDir, 'custom/debug/build/build/abc123/out')
    File siblingNew = createDir(rustDir, 'custom/debug/build/other/def456/out/lib')
    // Classic Cargo layout: debug/build/foo-hash/out.
    File outClassic = createDir(rustDir, 'classic/debug/build/foo-123/out')
    File siblingClassic = createDir(rustDir, 'classic/debug/build/bar-456/out/lib')

    Set<String> libPaths = new LinkedHashSet<>()
    JsonSlurper slurper = new JsonSlurper()

    [
      [reason: 'build-script-executed', out_dir: outNew.absolutePath, linked_paths: ["native=${siblingNew.absolutePath}"]],
      [reason: 'build-script-executed', out_dir: outClassic.absolutePath, linked_paths: ["native=${siblingClassic.absolutePath}"]],
    ].each { Map<String, Object> m ->
      RustTestTasks.collectManifestMessage(
          slurper.parseText(JsonOutput.toJson(m)),
          [:],
          rustDir,
          [],
          new StringBuilder(),
          libPaths,
          [])
    }

    assertEquals([siblingNew.canonicalPath, siblingClassic.canonicalPath] as Set, libPaths)
    assertEquals(new File(rustDir, 'custom/debug'), RustTestTasks.profileDirOf(outNew))
    assertEquals(new File(rustDir, 'classic/debug'), RustTestTasks.profileDirOf(outClassic))
    assertEquals(new File(rustDir, 'target/debug'), RustTestTasks.profileDirOf(new File(rustDir, 'target/debug/deps')))
    assertEquals(null, RustTestTasks.profileDirOf(new File(rustDir, 'unrelated')))
    // Non-out directory under an unrelated "build" ancestor must not match.
    assertEquals(null, RustTestTasks.profileDirOf(new File(rustDir, 'workspace/build/pkg/hash/not-out')))
  }

  @Test
  void isManifestUpToDateChecksManifestBinariesAndLinkPaths() {
    File dir = tempDir.newFolder('manifest-check')
    File manifest = new File(dir, 'workspace-test-manifest.tsv')
    File exe = createFile(dir, 'target/debug/deps/core-1')
    File linkDir = createDir(dir, 'target/debug/build/sys/out')

    assertFalse(RustTestTasks.isManifestUpToDate(null))
    assertFalse(RustTestTasks.isManifestUpToDate(manifest))

    manifest.setText(
        "apache-beam-core\tcore\t${exe.absolutePath}\n${RustTestTasks.LINK_PATH_PREFIX}${linkDir.absolutePath}\n",
        'UTF-8')
    assertTrue(RustTestTasks.isManifestUpToDate(manifest))

    // Deleting a link dir invalidates the manifest.
    assertTrue(linkDir.delete())
    assertFalse(RustTestTasks.isManifestUpToDate(manifest))
    assertTrue(linkDir.mkdirs())
    assertTrue(RustTestTasks.isManifestUpToDate(manifest))

    // Deleting a compiled test executable invalidates the manifest.
    assertTrue(exe.delete())
    assertFalse(RustTestTasks.isManifestUpToDate(manifest))
    exe.setText('', 'UTF-8')

    // Corrupt lines invalidate the manifest.
    manifest.setText("${RustTestTasks.LINK_PATH_PREFIX}\n", 'UTF-8')
    assertFalse(RustTestTasks.isManifestUpToDate(manifest))
    manifest.setText("apache-beam-core\tmissing-exe-col\n", 'UTF-8')
    assertFalse(RustTestTasks.isManifestUpToDate(manifest))
    manifest.setText("\tcore\t${exe.absolutePath}\n", 'UTF-8')
    assertFalse(RustTestTasks.isManifestUpToDate(manifest))
  }

  @Test
  void prependLibraryPathsHandlesLinuxMacOsAndWindows() {
    String sep = File.pathSeparator

    Map<String, String> linuxEnv = [:]
    RustTestTasks.prependLibraryPaths(linuxEnv, 'Linux', ['/a', '/b', '/a', ' '], ['LD_LIBRARY_PATH': '/sys'])
    assertEquals("/a${sep}/b${sep}/sys".toString(), linuxEnv['LD_LIBRARY_PATH'])

    Map<String, String> macDefaultEnv = [:]
    RustTestTasks.prependLibraryPaths(macDefaultEnv, 'Mac OS X', ['/a'], [:])
    assertTrue(macDefaultEnv['DYLD_FALLBACK_LIBRARY_PATH'].startsWith("/a${sep}".toString()))
    assertTrue(macDefaultEnv['DYLD_FALLBACK_LIBRARY_PATH'].endsWith("${sep}/usr/local/lib${sep}/usr/lib".toString()))

    Map<String, String> macExistingEnv = [:]
    RustTestTasks.prependLibraryPaths(macExistingEnv, 'Darwin', ['/a'], ['DYLD_FALLBACK_LIBRARY_PATH': '/custom'])
    assertEquals("/a${sep}/custom".toString(), macExistingEnv['DYLD_FALLBACK_LIBRARY_PATH'])

    Map<String, String> winEnv = [:]
    RustTestTasks.prependLibraryPaths(winEnv, 'Windows 11', ['C:\\deps'], ['Path': 'C:\\Windows'])
    assertEquals(['Path'] as Set, winEnv.keySet())
    assertEquals("C:\\deps${sep}C:\\Windows".toString(), winEnv['Path'])

    Map<String, String> emptyEnv = [:]
    RustTestTasks.prependLibraryPaths(emptyEnv, 'Linux', [' ', ''], [:])
    assertTrue(emptyEnv.isEmpty())
  }

  @Test
  void parseTestConcurrencyDefaultsAndRejectsInvalidValues() {
    assertEquals(4, RustTestTasks.parseTestConcurrency(null))
    assertEquals(1, RustTestTasks.parseTestConcurrency('1'))
    assertEquals(8, RustTestTasks.parseTestConcurrency(' 8 '))

    for (String bad : ['', '   ', '0', '-2', 'abc']) {
      try {
        RustTestTasks.parseTestConcurrency(bad)
        fail("Expected GradleException for '${bad}'")
      } catch (GradleException e) {
        assertTrue(e.message.contains('expected a positive integer'))
      }
    }
  }

  @Test
  void requestsTestOutputMatchesLibtestDisplayFlags() {
    for (String flag : [
      '--nocapture',
      '--show-output',
      '--list',
      '--help',
      '-h',
      '--report-time',
      '--format',
      '--format=json',
      '--version',
      '-V',
    ]) {
      assertTrue("Expected true for ${flag}", RustTestTasks.requestsTestOutput([flag]))
    }
    assertFalse(RustTestTasks.requestsTestOutput([]))
    assertFalse(RustTestTasks.requestsTestOutput(['my_test', '--exact']))
  }

  @Test
  void countResultsSumsRunsAndSkipsNestedFilteredOutputWhenUnfiltered() {
    String output = [
      'test result: ok. 5 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.01s',
      'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 0.00s',
      'test result: FAILED. 2 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.02s',
    ].join('\n')

    RustTestTasks.Counts unfiltered = RustTestTasks.countResults(output, true)
    assertEquals(7, unfiltered.passed)
    assertEquals(1, unfiltered.failed)
    assertEquals(1, unfiltered.ignored)
    assertEquals(0, unfiltered.filtered)

    RustTestTasks.Counts filtered = RustTestTasks.countResults(output, false)
    assertEquals(8, filtered.passed)
    assertEquals(1, filtered.failed)
    assertEquals(1, filtered.ignored)
    assertEquals(4, filtered.filtered)
  }

  @Test
  void finishTestRunRoundTripsStampAndResultFiles() {
    File dir = tempDir.newFolder('stamp-roundtrip')
    File stamp = new File(dir, 'test-workspace.txt')
    File result = RustTestTasks.RustTestWorkAction.resultFileOf(stamp)

    String okOut = 'test result: ok. 5 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.01s\n'
    RustTestTasks.RustTestWorkAction.finishTestRun('crate-a', stamp, [], okOut, false, true, 'failed')
    assertTrue(stamp.isFile())
    RustTestTasks.Counts parsedStamp = RustTestTasks.readStamp(stamp)
    assertEquals(5, parsedStamp.passed)
    assertEquals(0, parsedStamp.failed)
    assertEquals(1, parsedStamp.ignored)
    assertEquals(0, parsedStamp.filtered)

    RustTestTasks.Counts parsedResult = RustTestTasks.readResultFile(result)
    assertEquals(5, parsedResult.passed)
    assertEquals('EXECUTED', parsedResult.status)

    String failOut = 'test result: FAILED. 3 passed; 2 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.01s\n'
    try {
      RustTestTasks.RustTestWorkAction.finishTestRun('crate-a', stamp, ['foo'], failOut, true, false, 'crate-a failed')
      fail('Expected GradleException on failed test run')
    } catch (GradleException e) {
      assertEquals('crate-a failed', e.message)
    }
    assertFalse(stamp.exists())
    RustTestTasks.Counts failedResult = RustTestTasks.readResultFile(result)
    assertEquals(3, failedResult.passed)
    assertEquals(2, failedResult.failed)
    assertEquals(1, failedResult.filtered)
    assertEquals('FAILED', failedResult.status)
  }

  @Test
  void formatSummaryLinesIncludesDoctestsAndPluralization() {
    assertTrue(RustTestTasks.formatSummaryLines([:]).isEmpty())

    Map<String, RustTestTasks.Counts> single = [
      'apache-beam-core': new RustTestTasks.Counts(passed: 3, failed: 0, ignored: 1, filtered: 0, status: 'EXECUTED'),
    ]
    List<String> singleLines = RustTestTasks.formatSummaryLines(single)
    assertTrue(singleLines.any { String l -> l.contains('Total (1 crate)') })

    Map<String, RustTestTasks.Counts> multi = new LinkedHashMap<>()
    multi['apache-beam-core'] = new RustTestTasks.Counts(passed: 3, failed: 0, ignored: 1, filtered: 0, status: 'EXECUTED')
    multi['apache-beam-derive'] = new RustTestTasks.Counts(passed: 2, failed: 1, ignored: 0, filtered: 2, status: 'FAILED')
    multi['workspace doctests'] = new RustTestTasks.Counts(passed: 4, failed: 0, ignored: 0, filtered: 0, status: 'UP-TO-DATE')
    List<String> multiLines = RustTestTasks.formatSummaryLines(multi)
    assertTrue(multiLines.any { String l -> l.contains('Total (2 crates + doctests)') })
    assertTrue(multiLines.any { String l -> l.contains('   9        1         1          2') })

    Map<String, RustTestTasks.Counts> docOnly = [
      'workspace doctests': new RustTestTasks.Counts(passed: 4, failed: 0, ignored: 0, filtered: 0, status: 'EXECUTED'),
    ]
    List<String> docLines = RustTestTasks.formatSummaryLines(docOnly)
    assertTrue(docLines.any { String l -> l.contains('Total (doctests)') })
  }
}
