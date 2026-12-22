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

import groovy.transform.CompileStatic
import org.gradle.api.GradleException
import org.gradle.api.logging.Logger
import org.gradle.api.logging.Logging
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class RustLintTasksTest {

  private static final Logger LOG = Logging.getLogger(RustLintTasksTest)

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  @Test
  void parseClippyLintsNormalizesNamesAndRejectsEmptyInput() {
    assertEquals(
        ['match_bool', 'expect_used', 'unwrap_used'],
        RustLintTasks.parseClippyLints('clippy::match-bool, expect_used clippy::match_bool unwrap-used'))
    for (Object bad : [null, '', '   ', 'clippy::', ', ,']) {
      try {
        RustLintTasks.parseClippyLints(bad)
        fail("Expected GradleException for '${bad}'")
      } catch (GradleException e) {
        assertTrue(e.message.contains('-PclippyLints'))
      }
    }
    for (String group : ['pedantic', 'clippy::all', 'match_bool,clippy::nursery']) {
      try {
        RustLintTasks.parseClippyLints(group)
        fail("Expected GradleException for lint group '${group}'")
      } catch (GradleException e) {
        assertTrue(e.message.contains('lint group'))
      }
    }
  }

  @Test
  void writeClippyLintReportCountsClippyWarningsAndIgnoresOtherWarnings() {
    File report = new File(tempDir.root, 'reports/clippy-lints.txt')
    String rawJson = [
      'non-json stdout line',
      '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/b.rs","line_start":20,"column_start":5,"is_primary":true}]}}',
      // Count duplicate warnings at the same span only once.
      '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/b.rs","line_start":20,"column_start":5,"is_primary":true}]}}',
      '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":10,"is_primary":true}]}}',
      // Ignore non-clippy warnings and unrequested clippy lints.
      '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"dead_code"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":1,"column_start":1,"is_primary":true}]}}',
      '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"clippy::redundant_clone"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":2,"column_start":1,"is_primary":true}]}}',
      // Source-code unknown_lints with a span is a crate warning, not an invalid CLI flag.
      '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"unknown_lints"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":3,"column_start":1,"is_primary":true}],' +
          '"rendered":"warning: unknown lint in source\\n"}}',
    ].join('\n')

    RustLintTasks.writeClippyLintReport(
        LOG, ['match_bool', 'expect_used'], rawJson, '', 0, report)

    String expected = [
      'match_bool: 2',
      'expect_used: 0',
      '',
      '## match_bool',
      'src/a.rs:10',
      'src/b.rs:20:5',
      '',
      '## expect_used',
    ].join('\n') + '\n'
    assertEquals(expected, report.getText('UTF-8'))
  }

  @Test
  void writeClippyLintReportRejectsUnknownOrRenamedLints() {
    File report = new File(tempDir.root, 'reports/unknown.txt')
    for (String code : ['unknown_lints', 'renamed_and_removed_lints']) {
      String rawJson =
          '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"' + code + '"},' +
          '"spans":[],"rendered":"warning: invalid lint `clippy::bogus`\\n"}}'
      try {
        RustLintTasks.writeClippyLintReport(LOG, ['bogus'], rawJson, '', 0, report)
        fail("Expected GradleException for ${code}")
      } catch (GradleException e) {
        assertTrue(e.message.contains('Unknown or renamed clippy lint'))
        assertFalse(report.exists())
      }
    }
  }

  @Test
  void writeClippyLintReportFailsOnNonZeroExitWithJsonOrStderr() {
    File report = new File(tempDir.root, 'reports/failed.txt')
    String rawJson =
        '{"reason":"compiler-message","message":{"level":"error","rendered":"error: compile failed\\n"}}'

    try {
      RustLintTasks.writeClippyLintReport(LOG, ['match_bool'], rawJson, '', 101, report)
      fail('Expected GradleException on non-zero exit with JSON error')
    } catch (GradleException e) {
      assertTrue(e.message.contains('exit code 101'))
      assertFalse(report.exists())
    }

    try {
      RustLintTasks.writeClippyLintReport(LOG, ['match_bool'], '', 'cargo: fatal stderr\n', 1, report)
      fail('Expected GradleException on non-zero exit with stderr fallback')
    } catch (GradleException e) {
      assertTrue(e.message.contains('exit code 1'))
      assertFalse(report.exists())
    }
  }

  @Test
  void cleanWorkspaceHelpersBuildPackageFlagsAndGuardEmptyWorkspace() {
    assertEquals(['clean', '-p', 'crate-a', '-p', 'crate-b'], RustLintTasks.cleanWorkspaceArgs(['crate-a', 'crate-b']))
    assertEquals(['clean'], RustLintTasks.cleanWorkspaceArgs([]))
    assertTrue(RustLintTasks.shouldRunCleanWorkspace(['crate-a']))
    assertFalse(RustLintTasks.shouldRunCleanWorkspace([]))
  }

  @Test
  void clippyPassCommandsSplitProductionAndTestTargetsWithTestAllows() {
    List<List<String>> checkCmds = RustLintTasks.clippyPassCommands(['--workspace'], [], ['-D', 'warnings'])
    assertEquals(
        ['cargo', 'clippy', '--workspace', '--lib', '--bins', '--examples', '--', '-D', 'warnings'],
        checkCmds[0])
    assertEquals(
        [
          'cargo',
          'clippy',
          '--workspace',
          '--tests',
          '--benches',
          '--',
          '-D',
          'warnings',
          '-A',
          'clippy::unwrap_used',
          '-A',
          'clippy::expect_used',
          '-A',
          'clippy::panic',
          '-A',
          'clippy::missing_panics_doc',
          '-A',
          'clippy::allow_attributes',
          '-A',
          'clippy::cast_sign_loss',
          '-A',
          'clippy::cast_possible_truncation',
          '-A',
          'clippy::cast_possible_wrap',
        ],
        checkCmds[1])

    List<List<String>> fixCmds = RustLintTasks.clippyPassCommands(['--workspace'], ['--fix', '--allow-dirty'], [])
    assertEquals(
        ['cargo', 'clippy', '--workspace', '--lib', '--bins', '--examples', '--fix', '--allow-dirty'],
        fixCmds[0])
    assertTrue(fixCmds[1].contains('--fix'))
    assertTrue(fixCmds[1].contains('clippy::unwrap_used'))
    assertTrue(fixCmds[1].contains('clippy::allow_attributes'))
  }

  @Test
  void rustdocEnvironmentAppendsDenyWarningsAndPreservesExistingFlags() {
    Map<String, String> base = [BEAM_VERSION: '2.80.0-SNAPSHOT']
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', RUSTDOCFLAGS: '-D warnings'],
        RustLintTasks.rustdocEnvironment(base, [:], false))
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', RUSTDOCFLAGS: '-D warnings'],
        RustLintTasks.rustdocEnvironment(base, [RUSTDOCFLAGS: '   '], false))
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', RUSTDOCFLAGS: '--cfg docsrs -D warnings'],
        RustLintTasks.rustdocEnvironment(base, [RUSTDOCFLAGS: ' --cfg docsrs '], false))
    // Preserve exact Windows key casing so ExecSpec.environment overwrites the inherited entry.
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', rustdocflags: '--cfg win -D warnings'],
        RustLintTasks.rustdocEnvironment(base, [rustdocflags: '--cfg win'], true))
    // Honor Cargo's CARGO_ENCODED_RUSTDOCFLAGS precedence over RUSTDOCFLAGS.
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', CARGO_ENCODED_RUSTDOCFLAGS: "-D\u001fwarnings"],
        RustLintTasks.rustdocEnvironment(base, [CARGO_ENCODED_RUSTDOCFLAGS: '', RUSTDOCFLAGS: '--ignored'], false))
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', CARGO_ENCODED_RUSTDOCFLAGS: "--cfg\u001fdocsrs\u001f-D\u001fwarnings"],
        RustLintTasks.rustdocEnvironment(base, [CARGO_ENCODED_RUSTDOCFLAGS: "--cfg\u001fdocsrs"], false))
    assertEquals(
        [BEAM_VERSION: '2.80.0-SNAPSHOT', cargo_encoded_rustdocflags: "--cfg\u001fwin\u001f-D\u001fwarnings"],
        RustLintTasks.rustdocEnvironment(base, [cargo_encoded_rustdocflags: "--cfg\u001fwin"], true))
    assertEquals(['cargo', 'doc', '--workspace', '--no-deps'], RustLintTasks.rustdocCommand(['--workspace']))
  }

  @Test
  void checkFeaturesCommandsBuildPerCrateNoDefaultFeaturesClippyCalls() {
    assertEquals([], RustLintTasks.checkFeaturesCommands([]))
    assertEquals(
        [
          ['cargo', 'clippy', '--lib', '-p', 'crate-a', '--no-default-features', '--', '-D', 'warnings'],
          ['cargo', 'clippy', '--lib', '-p', 'crate-b', '--no-default-features', '--', '-D', 'warnings'],
        ],
        RustLintTasks.checkFeaturesCommands(['crate-a', 'crate-b']))
  }
}
