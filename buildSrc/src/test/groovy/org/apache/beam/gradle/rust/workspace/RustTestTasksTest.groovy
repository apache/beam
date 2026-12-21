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
import static org.junit.Assert.assertTrue
import static org.junit.Assert.fail

import groovy.transform.CompileStatic
import org.gradle.api.GradleException
import org.junit.Test

@CompileStatic
class RustTestTasksTest {

  @Test
  void parseTestConcurrencyAcceptsPositiveAndRejectsInvalidValues() {
    assertNull(RustTestTasks.parseTestConcurrency(null))
    assertEquals(Integer.valueOf(1), RustTestTasks.parseTestConcurrency('1'))
    assertEquals(Integer.valueOf(8), RustTestTasks.parseTestConcurrency(' 8 '))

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
  void parseTestRunnerAcceptsValidModesAndRejectsInvalidValues() {
    assertEquals('auto', RustTestTasks.parseTestRunner(null))
    assertEquals('auto', RustTestTasks.parseTestRunner(' AUTO '))
    assertEquals('nextest', RustTestTasks.parseTestRunner('nextest'))
    assertEquals('cargo', RustTestTasks.parseTestRunner('Cargo'))

    for (String bad : ['', '   ', 'pytest']) {
      try {
        RustTestTasks.parseTestRunner(bad)
        fail("Expected GradleException for '${bad}'")
      } catch (GradleException e) {
        assertTrue(e.message.contains('-PtestRunner'))
      }
    }
  }

  @Test
  void areTestArgsNextestCompatibleSeparatesEmulatedAndUnsupportedFlags() {
    assertTrue(RustTestTasks.areTestArgsNextestCompatible([]))
    assertTrue(RustTestTasks.areTestArgsNextestCompatible(
        ['my_test', '--exact', '--nocapture', '--ignored', '--include-ignored', '--skip', 'slow', '--skip=flaky']))

    for (String unsupported : [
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
      assertFalse("Expected false for ${unsupported}", RustTestTasks.areTestArgsNextestCompatible([unsupported]))
    }
  }

  @Test
  void isCiEnvHandlesTruthyFalsyAndWindowsCase() {
    assertFalse(RustTestTasks.isCiEnv([:], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': ''], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': 'false'], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': 'FALSE'], false))
    assertFalse(RustTestTasks.isCiEnv(['CI': '0'], false))
    assertTrue(RustTestTasks.isCiEnv(['CI': 'true'], false))
    assertTrue(RustTestTasks.isCiEnv(['CI': '1'], false))
    assertFalse(RustTestTasks.isCiEnv(['ci': 'true'], false))
    assertTrue(RustTestTasks.isCiEnv(['ci': 'true'], true))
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

    try {
      RustTestTasks.shouldUseNextest('cargo', true, 'package(apache-beam-core)', [])
      fail('Expected GradleException when combining -PnextestFilter with -PtestRunner=cargo')
    } catch (GradleException e) {
      assertTrue(e.message.contains('-PnextestFilter'))
    }

    try {
      RustTestTasks.shouldUseNextest('nextest', false, null, [])
      fail('Expected GradleException when -PtestRunner=nextest is requested without cargo-nextest')
    } catch (GradleException e) {
      assertTrue(e.message.contains('cargo-nextest'))
    }

    try {
      RustTestTasks.shouldUseNextest('auto', false, 'rdeps(apache-beam-core)', [])
      fail('Expected GradleException when -PnextestFilter is requested without cargo-nextest')
    } catch (GradleException e) {
      assertTrue(e.message.contains('-PnextestFilter'))
    }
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
