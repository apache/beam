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
import static org.junit.Assert.assertThrows
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import java.util.function.Supplier
import org.apache.beam.gradle.rust.CargoWorkspace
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
  void parseClippyLintsNormalizesNamesAndRejectsEmptyOrGroupInput() {
    assertEquals(
        ['match_bool', 'expect_used', 'unwrap_used'],
        RustLintTasks.parseClippyLints('clippy::match-bool, expect_used clippy::match_bool unwrap-used'))
    for (Object bad : [null, '', '   ', 'clippy::', ', ,']) {
      GradleException e = assertThrows(GradleException) {
        RustLintTasks.parseClippyLints(bad)
      }
      assertTrue(e.message.contains('-PclippyLints'))
    }
    for (String group : ['pedantic', 'clippy::all', 'match_bool,clippy::nursery']) {
      GradleException e = assertThrows(GradleException) {
        RustLintTasks.parseClippyLints(group)
      }
      assertTrue(e.message.contains('lint group'))
    }
  }

  @Test
  void writeClippyLintReportCountsClippyWarningsIncludingSpanlessAndIgnoresOtherMessages() {
    File report = new File(tempDir.root, 'reports/clippy-lints.txt')
    String rawJson = [
      'non-json stdout line',
      '{malformed json line',
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/b.rs","line_start":20,"column_start":5,"is_primary":true}]}}',
      // Count duplicate warnings at the same span only once.
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/b.rs","line_start":20,"column_start":5,"is_primary":true}]}}',
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":10,"is_primary":true}]}}',
      // Count spanless crate-level warnings per package_id and message rather than collapsing into one <unknown>.
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","message":"missing docs field",' +
          '"code":{"code":"clippy::cargo_common_metadata"},"spans":[]}}',
      '{"reason":"compiler-message","package_id":"pkg-b","message":{"level":"warning","message":"missing docs field",' +
          '"code":{"code":"clippy::cargo_common_metadata"},"spans":[]}}',
      // Ignore non-warning levels, non-clippy warnings, and unrequested clippy lints.
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"note","code":{"code":"clippy::match_bool"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":9,"column_start":1,"is_primary":true}]}}',
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","code":{"code":"dead_code"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":1,"column_start":1,"is_primary":true}]}}',
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","code":{"code":"clippy::redundant_clone"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":2,"column_start":1,"is_primary":true}]}}',
      // Source-code unknown_lints with a span is a crate warning, not an invalid CLI flag.
      '{"reason":"compiler-message","package_id":"pkg-a","message":{"level":"warning","code":{"code":"unknown_lints"},' +
          '"spans":[{"file_name":"src/a.rs","line_start":3,"column_start":1,"is_primary":true}],' +
          '"rendered":"warning: unknown lint in source\\n"}}',
    ].join('\n')

    RustLintTasks.writeClippyLintReport(
        LOG, ['match_bool', 'cargo_common_metadata', 'expect_used'], rawJson, '', 0, report)

    String expected = [
      'match_bool: 2',
      'cargo_common_metadata: 2',
      'expect_used: 0',
      '',
      '## match_bool',
      'src/a.rs:10',
      'src/b.rs:20:5',
      '',
      '## cargo_common_metadata',
      'pkg-a: missing docs field',
      'pkg-b: missing docs field',
      '',
      '## expect_used',
    ].join('\n') + '\n'
    assertEquals(expected, report.getText('UTF-8'))
  }

  @Test
  void writeClippyLintReportRejectsUnknownOrRenamedLintsEvenWithoutRenderedText() {
    File report = new File(tempDir.root, 'reports/unknown.txt')
    for (String code : ['unknown_lints', 'renamed_and_removed_lints']) {
      String rawJson =
          '{"reason":"compiler-message","message":{"level":"warning","code":{"code":"' + code + '"},"spans":[]}}'
      GradleException e = assertThrows(GradleException) {
        RustLintTasks.writeClippyLintReport(LOG, ['bogus'], rawJson, '', 0, report)
      }
      assertTrue(e.message.contains('Unknown or renamed clippy lint'))
      assertFalse(report.exists())
    }
  }

  @Test
  void writeClippyLintReportFailsOnNonZeroExitWithJsonOrStderr() {
    File report = new File(tempDir.root, 'reports/failed.txt')
    String rawJson =
        '{"reason":"compiler-message","message":{"level":"error","rendered":"error: compile failed\\n"}}'

    GradleException jsonEx = assertThrows(GradleException) {
      RustLintTasks.writeClippyLintReport(LOG, ['match_bool'], rawJson, '', 101, report)
    }
    assertTrue(jsonEx.message.contains('exit code 101'))
    assertFalse(report.exists())

    GradleException stderrEx = assertThrows(GradleException) {
      RustLintTasks.writeClippyLintReport(LOG, ['match_bool'], '', 'cargo: fatal stderr\n', 1, report)
    }
    assertTrue(stderrEx.message.contains('exit code 1'))
    assertFalse(report.exists())
  }

  @Test
  void cleanWorkspaceHelpersBuildPackageFlagsAndGuardEmptyWorkspace() {
    assertEquals(['cargo', 'build', '--workspace'], RustLintTasks.buildWorkspaceCommand(['--workspace']))
    assertEquals(
        ['cargo', 'build', '-p', 'crate-a', '--no-default-features'],
        RustLintTasks.buildWorkspaceCommand(['-p', 'crate-a', '--no-default-features']))
    assertEquals(['clean', '-p', 'crate-a', '-p', 'crate-b'], RustLintTasks.cleanWorkspaceArgs(['crate-a', 'crate-b']))
    assertThrows(GradleException) { RustLintTasks.cleanWorkspaceArgs([]) }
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
    assertEquals(
        [
          'cargo',
          'clippy',
          '--workspace',
          '--tests',
          '--benches',
          '--fix',
          '--allow-dirty',
          '--',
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
        fixCmds[1])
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
  void checkFeaturesCommandsAndGuardRespectFeatureLibrariesAndBenchmarks() {
    assertEquals([], RustLintTasks.checkFeaturesCommands([]))
    assertEquals(
        [
          ['cargo', 'clippy', '--lib', '-p', 'crate-a', '--no-default-features', '--', '-D', 'warnings'],
          ['cargo', 'clippy', '--lib', '-p', 'crate-b', '--no-default-features', '--', '-D', 'warnings'],
        ],
        RustLintTasks.checkFeaturesCommands(['crate-a', 'crate-b']))

    CargoWorkspace noFeatures = CargoWorkspace.fromMetadataJson(
        '{"packages":[{"id":"a","name":"crate-a","manifest_path":"/ws/a/Cargo.toml",' +
        '"features":{},"targets":[{"kind":["lib"],"doctest":true}]}],"workspace_members":["a"]}')
    CargoWorkspace withFeatures = CargoWorkspace.fromMetadataJson(
        '{"packages":[{"id":"f","name":"crate-feat","manifest_path":"/ws/f/Cargo.toml",' +
        '"features":{"extra":[]},"targets":[{"kind":["lib"],"doctest":true}]}],"workspace_members":["f"]}')

    assertFalse(RustLintTasks.shouldRunCheckFeatures({ noFeatures } as Supplier<CargoWorkspace>, []))
    assertTrue(RustLintTasks.shouldRunCheckFeatures({ withFeatures } as Supplier<CargoWorkspace>, []))
    assertFalse(RustLintTasks.shouldRunCheckFeatures({ withFeatures } as Supplier<CargoWorkspace>, ['crate-feat']))
  }
}
