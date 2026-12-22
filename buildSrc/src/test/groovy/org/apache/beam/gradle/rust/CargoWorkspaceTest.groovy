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
import static org.junit.Assert.assertThrows
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import java.nio.charset.StandardCharsets
import org.gradle.api.Action
import org.gradle.api.GradleException
import org.gradle.process.ExecOperations
import org.gradle.process.ExecResult
import org.gradle.process.ExecSpec
import org.gradle.process.JavaExecSpec
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class CargoWorkspaceTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  private static class FakeExecOps implements ExecOperations {
    final int exitValue
    final String stdout
    final String stderr
    List<String> capturedCmd
    File capturedWorkingDir
    Map<String, Object> capturedEnv = new LinkedHashMap<>()
    boolean capturedIgnoreExitValue

    FakeExecOps(int exitValue, String stdout, String stderr = '') {
      this.exitValue = exitValue
      this.stdout = stdout
      this.stderr = stderr
    }

    @Override
    ExecResult exec(Action<? super ExecSpec> action) {
      OutputStream stdoutStream = null
      OutputStream stderrStream = null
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
        setErrorOutput    : { OutputStream err -> stderrStream = err; null },
        setIgnoreExitValue: { boolean ignore -> capturedIgnoreExitValue = ignore; null },
      ] as ExecSpec
      action.execute(spec)
      if (stdoutStream != null && stdout) {
        stdoutStream.write(stdout.getBytes(StandardCharsets.UTF_8))
      }
      if (stderrStream != null && stderr) {
        stderrStream.write(stderr.getBytes(StandardCharsets.UTF_8))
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

  @Test
  void fromMetadataJsonDiscoversWorkspaceMembersAndDoctestableTargets() {
    String json = '''
      {
        "packages": [
          {
            "id": "path+file:///ws/bin-only#crate-bin@0.1.0",
            "name": "crate-bin",
            "manifest_path": "/ws/bin-only/Cargo.toml",
            "targets": [
              { "kind": ["bin"], "doctest": false }
            ]
          },
          {
            "id": "path+file:///ws/lib-disabled#crate-nodoc@0.1.0",
            "name": "crate-nodoc",
            "manifest_path": "/ws/lib-disabled/Cargo.toml",
            "targets": [
              { "kind": ["lib"], "doctest": false },
              { "kind": ["custom-build"], "doctest": false }
            ]
          },
          {
            "id": "path+file:///ws/lib-default#crate-lib@0.1.0",
            "name": "crate-lib",
            "manifest_path": "/ws/lib-default/Cargo.toml",
            "targets": [
              { "kind": ["lib"], "doctest": true },
              { "kind": ["test"], "doctest": false }
            ]
          },
          {
            "id": "path+file:///ws/macro#crate-macro@0.1.0",
            "name": "crate-macro",
            "manifest_path": "/ws/macro/Cargo.toml",
            "targets": [
              { "kind": ["proc-macro"], "doctest": true }
            ]
          },
          {
            "id": "path+file:///ws/ffi-cdylib#crate-cdylib@0.1.0",
            "name": "crate-cdylib",
            "manifest_path": "/ws/ffi-cdylib/Cargo.toml",
            "targets": [
              { "kind": ["cdylib", "staticlib", "dylib"], "doctest": true }
            ]
          },
          {
            "id": "path+file:///ws/ffi-hybrid#crate-hybrid@0.1.0",
            "name": "crate-hybrid",
            "manifest_path": "/ws/ffi-hybrid/Cargo.toml",
            "targets": [
              { "kind": ["cdylib", "rlib"], "doctest": true }
            ]
          },
          {
            "id": "path+file:///ws/example-lib#crate-example@0.1.0",
            "name": "crate-example",
            "manifest_path": "/ws/example-lib/Cargo.toml",
            "targets": [
              { "kind": ["example"], "crate_types": ["rlib"], "doctest": true }
            ]
          },
          {
            "id": "path+file:///ws/no-parent#crate-orphan@0.1.0",
            "name": "crate-orphan",
            "manifest_path": "Cargo.toml",
            "targets": [
              { "kind": ["lib"], "doctest": true }
            ]
          },
          {
            "id": "registry+https://example.com#external-dep@1.0.0",
            "name": "external-dep",
            "manifest_path": "/cargo/registry/external-dep/Cargo.toml",
            "targets": [
              { "kind": ["lib"], "doctest": true }
            ]
          }
        ],
        "workspace_members": [
          "path+file:///ws/bin-only#crate-bin@0.1.0",
          "path+file:///ws/lib-disabled#crate-nodoc@0.1.0",
          "path+file:///ws/lib-default#crate-lib@0.1.0",
          "path+file:///ws/macro#crate-macro@0.1.0",
          "path+file:///ws/ffi-cdylib#crate-cdylib@0.1.0",
          "path+file:///ws/ffi-hybrid#crate-hybrid@0.1.0",
          "path+file:///ws/example-lib#crate-example@0.1.0",
          "path+file:///ws/no-parent#crate-orphan@0.1.0"
        ]
      }
    '''

    CargoWorkspace ws = CargoWorkspace.fromMetadataJson(json)
    assertEquals(
        ['crate-bin', 'crate-cdylib', 'crate-example', 'crate-hybrid', 'crate-lib', 'crate-macro', 'crate-nodoc'],
        ws.packages)
    assertEquals(new File('/ws/lib-default'), ws.crateDir['crate-lib'])
    assertFalse(ws.crateDir.containsKey('external-dep'))
    assertFalse(ws.crateDir.containsKey('crate-orphan'))
    assertFalse(ws.hasDoctests('crate-orphan'))
    assertTrue(ws.hasDoctests('crate-lib'))
    assertTrue(ws.hasDoctests('crate-macro'))
    assertTrue(ws.hasDoctests('crate-hybrid'))
    assertFalse(ws.hasDoctests('crate-cdylib'))
    assertFalse(ws.hasDoctests('crate-example'))
    assertFalse(ws.hasDoctests('crate-nodoc'))
    assertFalse(ws.hasDoctests('crate-bin'))
    assertTrue(ws.hasAnyDoctests(['crate-macro', 'crate-hybrid']))
    assertFalse(ws.hasAnyDoctests(['crate-lib', 'crate-macro', 'crate-hybrid']))
  }

  @Test
  void fromMetadataJsonRejectsMalformedEmptyOrNonObjectInput() {
    assertThrows(GradleException) { CargoWorkspace.fromMetadataJson(null) }
    assertThrows(GradleException) { CargoWorkspace.fromMetadataJson('') }
    assertThrows(GradleException) { CargoWorkspace.fromMetadataJson('   ') }
    assertThrows(GradleException) { CargoWorkspace.fromMetadataJson('{not valid json') }
    assertThrows(GradleException) { CargoWorkspace.fromMetadataJson('[]') }
  }

  @Test
  void loadInvokesCargoMetadataAndFailsOnNonZeroExit() {
    File rustDir = tempDir.newFolder('rust-ws')
    String json = '{"packages":[{"id":"a","name":"crate-a","manifest_path":"/ws/a/Cargo.toml",' +
        '"targets":[{"kind":["lib"],"doctest":true}]}],"workspace_members":["a"]}'
    FakeExecOps okExec = new FakeExecOps(0, json)

    CargoWorkspace ws = CargoWorkspace.load(okExec, rustDir, ['BEAM_VERSION': '2.80.0'])
    assertEquals(['cargo', 'metadata', '--no-deps', '--format-version', '1'], okExec.capturedCmd)
    assertEquals(rustDir, okExec.capturedWorkingDir)
    assertEquals(['BEAM_VERSION': '2.80.0'], okExec.capturedEnv)
    assertTrue(okExec.capturedIgnoreExitValue)
    assertEquals(['crate-a'], ws.packages)
    assertTrue(ws.hasDoctests('crate-a'))

    FakeExecOps failExec = new FakeExecOps(101, '', 'error: failed to parse manifest')
    GradleException ex = assertThrows(GradleException) {
      CargoWorkspace.load(failExec, rustDir, [:])
    }
    assertTrue(ex.message.contains('exit code 101'))
    assertTrue(ex.message.contains('failed to parse manifest'))
  }

  @Test
  void fromMetadataJsonTracksFeatureGatedLibraryTargets() {
    String json = '''
      {
        "packages": [
          {
            "id": "a",
            "name": "crate-feat-lib",
            "manifest_path": "/ws/feat-lib/Cargo.toml",
            "features": { "default": ["extra"], "extra": [] },
            "targets": [
              { "kind": ["lib"], "doctest": true }
            ]
          },
          {
            "id": "b",
            "name": "crate-feat-nodoc",
            "manifest_path": "/ws/feat-nodoc/Cargo.toml",
            "features": { "serde": ["dep:serde"] },
            "targets": [
              { "kind": ["lib"], "doctest": false }
            ]
          },
          {
            "id": "c",
            "name": "crate-feat-cdylib",
            "manifest_path": "/ws/feat-cdylib/Cargo.toml",
            "features": { "ffi": [] },
            "targets": [
              { "kind": ["cdylib"], "doctest": true }
            ]
          },
          {
            "id": "d",
            "name": "crate-feat-macro",
            "manifest_path": "/ws/feat-macro/Cargo.toml",
            "features": { "derive": [] },
            "targets": [
              { "kind": ["proc-macro"], "doctest": true }
            ]
          },
          {
            "id": "e",
            "name": "crate-empty-features",
            "manifest_path": "/ws/empty-features/Cargo.toml",
            "features": {},
            "targets": [
              { "kind": ["lib"], "doctest": true }
            ]
          },
          {
            "id": "f",
            "name": "crate-missing-features",
            "manifest_path": "/ws/missing-features/Cargo.toml",
            "targets": [
              { "kind": ["lib"], "doctest": true }
            ]
          },
          {
            "id": "g",
            "name": "crate-feat-bin",
            "manifest_path": "/ws/feat-bin/Cargo.toml",
            "features": { "cli": [] },
            "targets": [
              { "kind": ["bin"], "doctest": false }
            ]
          },
          {
            "id": "h",
            "name": "crate-feat-example",
            "manifest_path": "/ws/feat-example/Cargo.toml",
            "features": { "demo": [] },
            "targets": [
              { "kind": ["example"], "crate_types": ["rlib"], "doctest": true }
            ]
          },
          {
            "id": "ext",
            "name": "external-feat-lib",
            "manifest_path": "/cargo/registry/external-feat-lib/Cargo.toml",
            "features": { "default": [] },
            "targets": [
              { "kind": ["lib"], "doctest": true }
            ]
          }
        ],
        "workspace_members": ["a", "b", "c", "d", "e", "f", "g", "h"]
      }
    '''

    CargoWorkspace ws = CargoWorkspace.fromMetadataJson(json)
    assertTrue(ws.hasFeatureLibrary('crate-feat-lib'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-nodoc'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-cdylib'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-macro'))
    assertFalse(ws.hasDoctests('crate-feat-nodoc'))
    assertFalse(ws.hasDoctests('crate-feat-cdylib'))
    assertFalse(ws.hasFeatureLibrary('crate-empty-features'))
    assertFalse(ws.hasFeatureLibrary('crate-missing-features'))
    assertFalse(ws.hasFeatureLibrary('crate-feat-bin'))
    assertFalse(ws.hasFeatureLibrary('crate-feat-example'))
    assertFalse(ws.hasFeatureLibrary('external-feat-lib'))
    assertEquals(
        ['crate-feat-cdylib', 'crate-feat-lib', 'crate-feat-macro', 'crate-feat-nodoc'],
        ws.featureLibraryPackages([]))
    assertEquals(
        ['crate-feat-cdylib', 'crate-feat-macro', 'crate-feat-nodoc'],
        ws.featureLibraryPackages(['crate-feat-lib']))
  }
}
