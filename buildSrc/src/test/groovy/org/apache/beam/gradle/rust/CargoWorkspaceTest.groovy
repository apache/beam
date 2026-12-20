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
import static org.junit.Assert.assertTrue

import groovy.transform.CompileStatic
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

@CompileStatic
class CargoWorkspaceTest {

  @Rule
  public TemporaryFolder tempDir = new TemporaryFolder()

  private File writeFile(File root, String relPath, String content) {
    File f = new File(root, relPath)
    f.parentFile.mkdirs()
    f.setText(content.stripIndent(), 'UTF-8')
    return f
  }

  @Test
  void discoversMembersComputesClosureAndOrdersBaseCratesFirst() {
    File root = tempDir.newFolder('ws-basic')
    writeFile(root, 'Cargo.toml', '''
      [workspace]
      members = ["base", "mid", "util", "app"]

      [workspace.dependencies]
      crate_base = { package = "crate-base", path = "base" }
      [workspace.dependencies.crate_util]
      path = "util"
    ''')
    File baseToml = writeFile(root, 'base/Cargo.toml', '''
      [package]
      name = "crate-base"
    ''')
    writeFile(root, 'base/src/lib.rs', '')
    writeFile(root, 'base/tests/it.rs', '')
    File midToml = writeFile(root, 'mid/Cargo.toml', '''
      [package]
      name = "crate-mid"

      [dependencies]
      crate_base = { workspace = true }
    ''')
    File utilToml = writeFile(root, 'util/Cargo.toml', '''
      [package]
      name = "crate-util"

      [dependencies]
      crate_base = { workspace = true }

      [dev-dependencies]
      crate_app = { package = "crate-app", path = "../app" }
    ''')
    File appToml = writeFile(root, 'app/Cargo.toml', '''
      [package]
      name = "crate-app"

      [dependencies]
      mid = { package = "crate-mid", path = "../mid" }

      [dev-dependencies]
      crate_util = { workspace = true }
    ''')

    CargoWorkspace ws = new CargoWorkspace(root, [appToml, baseToml, midToml, utilToml])

    assertEquals(new File(root, 'base'), ws.crateDir['crate-base'])
    assertEquals('crate-base', ws.dirToPkg[new File(root, 'base').canonicalPath])
    assertEquals([appToml, baseToml, midToml, utilToml].sort { File f -> f.absolutePath }, ws.memberTomlFiles)
    assertEquals(['crate-base'] as Set, ws.crateClosure['crate-base'])
    assertEquals(['crate-mid', 'crate-base'] as Set, ws.crateClosure['crate-mid'])
    assertEquals(['crate-app', 'crate-mid', 'crate-base', 'crate-util'] as Set, ws.crateClosure['crate-app'])
    assertTrue(ws.topoOrder.indexOf('crate-base') < ws.topoOrder.indexOf('crate-mid'))
    assertTrue(ws.topoOrder.indexOf('crate-base') < ws.topoOrder.indexOf('crate-util'))
    assertTrue(ws.topoOrder.indexOf('crate-mid') < ws.topoOrder.indexOf('crate-app'))
    assertEquals([new File(root, 'base/Cargo.toml'), new File(root, 'base/src')], ws.libInputFiles('crate-base'))
    assertEquals([new File(root, 'base/tests')], ws.testInputDirs('crate-base'))
    assertTrue(ws.libInputFiles('unknown').isEmpty())
    assertTrue(ws.testInputDirs('unknown').isEmpty())
  }

  @Test
  void followsOptionalBuildAndTargetDepsWithoutTransitiveDevDeps() {
    File root = tempDir.newFolder('ws-edges')
    writeFile(root, 'Cargo.toml', '''
      [workspace]
      members = ["opt", "gen", "unix", "middev", "mid", "app"]
    ''')
    File optToml = writeFile(root, 'opt/Cargo.toml', '[package]\nname = "crate-opt"\n')
    File genToml = writeFile(root, 'gen/Cargo.toml', '[package]\nname = "crate-gen"\n')
    File unixToml = writeFile(root, 'unix/Cargo.toml', '[package]\nname = "crate-unix"\n')
    File midDevToml = writeFile(root, 'middev/Cargo.toml', '[package]\nname = "crate-middev"\n')
    File midToml = writeFile(root, 'mid/Cargo.toml', '''
      [package]
      name = "crate-mid"

      [dependencies]
      opt = { package = "crate-opt", path = "../opt", optional = true }

      [build-dependencies]
      gen = { package = "crate-gen", path = "../gen" }

      [target.'cfg(unix)'.dependencies]
      unix = { package = "crate-unix", path = "../unix" }

      [dev-dependencies]
      middev = { package = "crate-middev", path = "../middev" }
    ''')
    File appToml = writeFile(root, 'app/Cargo.toml', '''
      [package]
      name = "crate-app"

      [dependencies]
      mid = { package = "crate-mid", path = "../mid" }
    ''')

    CargoWorkspace ws = new CargoWorkspace(root, [optToml, genToml, unixToml, midDevToml, midToml, appToml])

    assertEquals(
        ['crate-app', 'crate-mid', 'crate-opt', 'crate-gen', 'crate-unix'] as Set,
        ws.crateClosure['crate-app'])
    assertFalse(ws.crateClosure['crate-app'].contains('crate-middev'))
    assertTrue(ws.crateClosure['crate-mid'].contains('crate-middev'))
  }

  @Test
  void parsesSubtablesDottedKeysTargetSubtablesAndQuotedKeys() {
    File root = tempDir.newFolder('ws-toml-forms')
    writeFile(root, 'Cargo.toml', '''
      [workspace]
      members = ["a", "b", "c", "d", "e", "app"]

      [workspace.dependencies]
      dep_b.path = "b"
      outside = { path = "../non-member" }
    ''')
    File aToml = writeFile(root, 'a/Cargo.toml', '[package]\nname = "crate-a"\n')
    File bToml = writeFile(root, 'b/Cargo.toml', '[package]\nname = "crate-b"\n')
    File cToml = writeFile(root, 'c/Cargo.toml', '[package]\nname = "crate-c"\n')
    File dToml = writeFile(root, 'd/Cargo.toml', '[package]\nname = "crate-d"\n')
    File eToml = writeFile(root, 'e/Cargo.toml', '[package]\nname = "crate-e"\n')
    File appToml = writeFile(root, 'app/Cargo.toml', '''
      [package]
      name = 'crate-app'

      [dependencies]
      dep_b.workspace = true
      outside = { workspace = true }

      [dependencies.dep_a]
      path = "../a"

      [target.'cfg(target_os = "linux")'.dependencies.dep_c]
      path = "../c"

      [target."cfg(unix)".build-dependencies]
      "dep.d" = {
        features = ["f1", "f2"],
        path = "../d",
      }

      [target.'cfg(unix)'.dev-dependencies]
      "e\\"quoted\\\\" = { features = ["x", "y"], path = "../e" }
    ''')

    CargoWorkspace ws = new CargoWorkspace(root, [aToml, bToml, cToml, dToml, eToml, appToml])

    assertEquals(
        ['crate-app', 'crate-a', 'crate-b', 'crate-c', 'crate-d', 'crate-e'] as Set,
        ws.crateClosure['crate-app'])
  }

  @Test
  void ignoresCommentsMultilineStringsAndExternalDependencies() {
    File root = tempDir.newFolder('ws-ignore')
    writeFile(root, 'Cargo.toml', '''
      [workspace]
      members = ["a", "fake"]

      [workspace.dependencies]
      serde = { version = "1.0" }
      fake = { package = "crate-fake", path = "fake" }
    ''')
    File fakeToml = writeFile(root, 'fake/Cargo.toml', '[package]\nname = "crate-fake"\n')
    File aToml = writeFile(root, 'a/Cargo.toml', '''\
      [package]
      name = """
      crate-\\
      a"""
      description = """
      [dependencies]
      fake = { path = "../fake" }
      """
      notes = \'\'\'
      [dependencies]
      fake2 = { path = "../fake" }
      \'\'\'

      # [dependencies]
      # fake3 = { path = "../fake" }

      [dependencies]
      serde = { workspace = true } # comment with "fake"
      fake = { workspace = false, version = "1.0" }
      tokio = "1.0"
      ''')

    CargoWorkspace ws = new CargoWorkspace(root, [aToml, fakeToml])

    assertEquals(['crate-a'] as Set, ws.crateClosure['crate-a'])
  }

  @Test
  void breaksCyclicDevDependenciesDeterministicallyInTopoOrder() {
    File root = tempDir.newFolder('ws-cycle')
    writeFile(root, 'Cargo.toml', '''
      [workspace]
      members = ["core", "testing"]
    ''')
    File coreToml = writeFile(root, 'core/Cargo.toml', '''
      [package]
      name = "z-core"

      [dev-dependencies]
      a_testing = { package = "a-testing", path = "../testing" }
    ''')
    File testingToml = writeFile(root, 'testing/Cargo.toml', '''
      [package]
      name = "a-testing"

      [dependencies]
      z_core = { package = "z-core", path = "../core" }
    ''')

    CargoWorkspace ws = new CargoWorkspace(root, [coreToml, testingToml])

    // Library edge a-testing -> z-core orders z-core first despite alphabetical order and dev-dep cycle.
    assertEquals(['z-core', 'a-testing'], ws.topoOrder)
    assertEquals(['z-core', 'a-testing'] as Set, ws.crateClosure['z-core'])
    assertEquals(['a-testing', 'z-core'] as Set, ws.crateClosure['a-testing'])
  }
}
