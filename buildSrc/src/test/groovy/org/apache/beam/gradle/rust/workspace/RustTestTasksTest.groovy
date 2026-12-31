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
import static org.junit.Assert.assertNull
import static org.junit.Assert.assertThrows
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import java.util.function.Supplier
import org.apache.beam.gradle.rust.CargoWorkspace
import org.gradle.api.GradleException
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustTestTasksTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  @Test
  void parseTestConcurrencyAcceptsPositiveAndRejectsInvalidValues() {
    assertNull(RustTestTasks.parseTestConcurrency(null))
    assertEquals(Integer.valueOf(1), RustTestTasks.parseTestConcurrency('1'))
    assertEquals(Integer.valueOf(8), RustTestTasks.parseTestConcurrency(' 8 '))

    for (String bad : ['', '   ', '0', '-2', '+2', 'abc', '999999999999']) {
      GradleException e = assertThrows(GradleException) {
        RustTestTasks.parseTestConcurrency(bad)
      }
      assertTrue(e.message.contains('expected a positive integer'))
    }
  }

  @Test
  void parseTestRunnerAcceptsValidModesAndRejectsInvalidValues() {
    assertEquals('auto', RustTestTasks.parseTestRunner(null))
    assertEquals('auto', RustTestTasks.parseTestRunner(' AUTO '))
    assertEquals('nextest', RustTestTasks.parseTestRunner('nextest'))
    assertEquals('cargo', RustTestTasks.parseTestRunner('Cargo'))

    for (String bad : ['', '   ', 'pytest']) {
      GradleException e = assertThrows(GradleException) {
        RustTestTasks.parseTestRunner(bad)
      }
      assertTrue(e.message.contains('-PtestRunner'))
    }
  }

  @Test
  void incompatibleNextestTestArgsSeparatesSupportedAndUnsupportedFlags() {
    assertEquals([], RustTestTasks.incompatibleNextestTestArgs([]))
    assertEquals([], RustTestTasks.incompatibleNextestTestArgs(
        [
          'my_test',
          '--exact',
          '--nocapture',
          '--ignored',
          '--include-ignored',
          '--skip',
          'slow',
          '--skip=flaky',
        ]))
    assertEquals(
        ['--no-capture', '--show-output', '--list'],
        RustTestTasks.incompatibleNextestTestArgs(
            ['my_test', '--nocapture', '--no-capture', '--show-output', '--list']))

    for (String unsupported : [
      '--no-capture',
      '--show-output',
      '--list',
      '--test-threads=1',
      '--format=json',
      '--quiet',
      '--report-time',
      '--help',
      '-h',
      '--version',
      '-V',
    ]) {
      assertEquals([unsupported], RustTestTasks.incompatibleNextestTestArgs([unsupported]))
    }
  }

  @Test
  void isCiEnvAndCiJunitReportFileHandleEnvAndTargetDir() {
    assertFalse(RustTestTasks.isCiEnv([:], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': ''], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': 'false'], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': 'FALSE'], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': '0'], false))
    assertTrue(RustTestTasks.isCiEnv(['CI': 'true'], false))
    assertTrue(RustTestTasks.isCiEnv(['CI': '1'], false))
    assertFalse(RustTestTasks.isCiEnv(['ci': 'true'], false))
    assertTrue(RustTestTasks.isCiEnv(['ci': 'true'], true))

    File rustDir = tempDir.newFolder('rust-ws')
    File absTarget = tempDir.newFolder('abs-target')
    assertEquals(
        new File(rustDir, 'target/nextest/ci/junit.xml'),
        RustTestTasks.ciJunitReportFile(rustDir, [:], false))
    assertEquals(
        new File(rustDir, 'custom-target/nextest/ci/junit.xml'),
        RustTestTasks.ciJunitReportFile(rustDir, ['CARGO_TARGET_DIR': 'custom-target'], false))
    assertEquals(
        new File(absTarget, 'nextest/ci/junit.xml'),
        RustTestTasks.ciJunitReportFile(rustDir, ['cargo_target_dir': absTarget.absolutePath], true))
  }

  @Test
  void shouldRunDoctestsUsesLazyWorkspaceAndChecksFastPaths() {
    CargoWorkspace ws = CargoWorkspace.fromMetadataJson('''
      {
        "packages": [
          {"id":"a","name":"crate-lib","manifest_path":"/ws/a/Cargo.toml","targets":[{"kind":["lib"],"doctest":true}]},
          {"id":"b","name":"crate-nodoc","manifest_path":"/ws/b/Cargo.toml","targets":[{"kind":["lib"],"doctest":false}]},
          {"id":"c","name":"crate-bin","manifest_path":"/ws/c/Cargo.toml","targets":[{"kind":["bin"],"doctest":false}]}
        ],
        "workspace_members": ["a", "b", "c"]
      }
    ''')
    Supplier<CargoWorkspace> failIfLoaded = {
      throw new AssertionError('should not invoke cargo metadata on fast path')
    } as Supplier<CargoWorkspace>
    Supplier<CargoWorkspace> loadWs = { ws } as Supplier<CargoWorkspace>

    // Fast paths avoid calling cargo metadata.
    assertTrue(RustTestTasks.shouldRunDoctests(null, null, true, null, failIfLoaded, ['crate-lib']))
    assertTrue(RustTestTasks.shouldRunDoctests('package(=crate-lib)', null, false, '0', failIfLoaded, []))
    assertTrue(RustTestTasks.shouldRunDoctests(null, 'crate-nodoc', false, 'abc', failIfLoaded, []))
    assertTrue(RustTestTasks.shouldRunDoctests(null, 'crate-nodoc', false, '999999999999', failIfLoaded, []))
    assertFalse(RustTestTasks.shouldRunDoctests('package(=crate-lib)', null, false, '4', failIfLoaded, []))

    // Unknown or empty package stays enabled so validateScope reports the error.
    assertTrue(RustTestTasks.shouldRunDoctests('package(=crate-lib)', 'typo', false, null, loadWs, []))
    assertTrue(RustTestTasks.shouldRunDoctests('package(=crate-lib)', '', false, null, loadWs, []))
    assertFalse(RustTestTasks.shouldRunDoctests('package(=crate-lib)', 'crate-lib', false, null, loadWs, []))

    assertTrue(RustTestTasks.shouldRunDoctests(null, 'crate-lib', false, '2', loadWs, []))
    assertFalse(RustTestTasks.shouldRunDoctests(null, 'crate-nodoc', false, '2', loadWs, []))
    assertFalse(RustTestTasks.shouldRunDoctests(null, 'crate-bin', false, null, loadWs, []))
    assertTrue(RustTestTasks.shouldRunDoctests(null, null, false, null, loadWs, []))
    assertFalse(RustTestTasks.shouldRunDoctests(null, null, false, null, loadWs, ['crate-lib']))
  }

  @Test
  void shouldUseNextestHandlesAllRunnerModesFiltersAndFallbacks() {
    assertTrue(RustTestTasks.shouldUseNextest('auto', true, null, []))
    assertTrue(RustTestTasks.shouldUseNextest('auto', true, null, ['coder_test', '--nocapture']))
    assertFalse(RustTestTasks.shouldUseNextest('auto', false, null, []))
    assertFalse(RustTestTasks.shouldUseNextest('auto', true, null, ['--list']))
    assertFalse(RustTestTasks.shouldUseNextest('auto', true, null, ['--show-output']))
    assertTrue(RustTestTasks.shouldUseNextest('auto', true, 'rdeps(apache-beam-core)', []))
    assertFalse(RustTestTasks.shouldUseNextest('cargo', true, null, []))
    assertTrue(RustTestTasks.shouldUseNextest('nextest', true, null, []))

    GradleException filterCargoEx = assertThrows(GradleException) {
      RustTestTasks.shouldUseNextest('cargo', true, 'package(apache-beam-core)', [])
    }
    assertTrue(filterCargoEx.message.contains('-PnextestFilter'))

    GradleException missingNextestEx = assertThrows(GradleException) {
      RustTestTasks.shouldUseNextest('nextest', false, null, [])
    }
    assertTrue(missingNextestEx.message.contains('cargo-nextest'))

    GradleException filterMissingEx = assertThrows(GradleException) {
      RustTestTasks.shouldUseNextest('auto', false, 'rdeps(apache-beam-core)', [])
    }
    assertTrue(filterMissingEx.message.contains('-PnextestFilter'))

    GradleException nextestBadArgsEx = assertThrows(GradleException) {
      RustTestTasks.shouldUseNextest('nextest', true, null, ['--show-output'])
    }
    assertTrue(nextestBadArgsEx.message.contains('--show-output'))
    assertTrue(nextestBadArgsEx.message.contains('-PtestRunner=cargo'))

    GradleException filterBadArgsEx = assertThrows(GradleException) {
      RustTestTasks.shouldUseNextest('auto', true, 'rdeps(apache-beam-core)', ['--list'])
    }
    assertTrue(filterBadArgsEx.message.contains('--list'))
    assertTrue(filterBadArgsEx.message.contains('-PnextestFilter'))
  }

  @Test
  void buildTestCommandCoversNextestCiProfileFiltersConcurrencyAndCargoFallback() {
    // Nextest workspace run in CI with benchmark excludes, filter, --continue, concurrency, and test args.
    assertEquals(
        [
          'cargo',
          'nextest',
          'run',
          '--profile',
          'ci',
          '--workspace',
          '--exclude',
          'bench-a',
          '-E',
          'rdeps(apache-beam-core)',
          '--no-tests=pass',
          '--no-fail-fast',
          '--test-threads=4',
          '--',
          '--nocapture',
        ],
        RustTestTasks.buildTestCommand(
            true,
            true,
            null,
            ['--workspace'],
            ['--exclude', 'bench-a'],
            [],
            'rdeps(apache-beam-core)',
            ['--no-fail-fast'],
            4,
            ['--nocapture']))

    // Nextest single-crate run with isolated features.
    assertEquals(
        [
          'cargo',
          'nextest',
          'run',
          '-p',
          'apache-beam-core',
          '--no-default-features',
          '--features',
          'foo',
          '--no-tests=pass',
        ],
        RustTestTasks.buildTestCommand(
            true,
            false,
            'apache-beam-core',
            ['--workspace'],
            ['--exclude', 'bench-a'],
            ['--no-default-features', '--features', 'foo'],
            null,
            [],
            null,
            []))

    // Cargo test fallback uses --tests and appends --test-threads after -- only when not already supplied.
    assertEquals(
        [
          'cargo',
          'test',
          '--workspace',
          '--exclude',
          'bench-a',
          '--tests',
          '--no-fail-fast',
          '--',
          '--show-output',
          '--test-threads=2',
        ],
        RustTestTasks.buildTestCommand(
            false,
            true,
            null,
            ['--workspace'],
            ['--exclude', 'bench-a'],
            [],
            null,
            ['--no-fail-fast'],
            2,
            ['--show-output']))

    assertEquals(
        [
          'cargo',
          'test',
          '-p',
          'apache-beam-core',
          '--tests',
          '--',
          '--test-threads=1',
        ],
        RustTestTasks.buildTestCommand(
            false,
            false,
            'apache-beam-core',
            ['--workspace'],
            [],
            [],
            null,
            [],
            4,
            ['--test-threads=1']))

    assertEquals(
        [
          'cargo',
          'test',
          '-p',
          'apache-beam-core',
          '--tests',
          '--',
          '--test-threads',
          '1',
        ],
        RustTestTasks.buildTestCommand(
            false,
            false,
            'apache-beam-core',
            ['--workspace'],
            [],
            [],
            null,
            [],
            4,
            ['--test-threads', '1']))
  }

  @Test
  void buildDoctestCommandCoversWorkspacePackageFeaturesConcurrencyAndArgs() {
    assertEquals(
        [
          'cargo',
          'test',
          '--doc',
          '--workspace',
          '--exclude',
          'bench-a',
          '--no-fail-fast',
          '--',
          '--nocapture',
          '--test-threads=2',
        ],
        RustTestTasks.buildDoctestCommand(
            null, ['--workspace'], ['--exclude', 'bench-a'], [], ['--no-fail-fast'], 2, ['--nocapture']))

    assertEquals(
        ['cargo', 'test', '--doc', '-p', 'apache-beam-core', '--no-default-features', '--', '--test-threads', '1'],
        RustTestTasks.buildDoctestCommand(
            'apache-beam-core',
            ['--workspace'],
            ['--exclude', 'bench-a'],
            ['--no-default-features'],
            [],
            4,
            ['--test-threads', '1']))
  }
}
