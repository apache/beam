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
  void discoversMembersAndTracksDoctestableLibraryTargets() {
    File root = tempDir.newFolder('ws-members')
    File libDefaultToml = writeFile(root, 'lib-default/Cargo.toml', '[package]\nname = "crate-lib"\n')
    writeFile(root, 'lib-default/src/lib.rs', '')

    File libCustomPathToml = writeFile(root, 'lib-custom/Cargo.toml', '''
      [package]
      name = "crate-custom"

      [lib]
      path = "src/custom.rs"
    ''')

    File libDisabledToml = writeFile(root, 'lib-disabled/Cargo.toml', '''
      [package]
      name = "crate-nodoc"

      [lib]
      doctest = false
    ''')
    writeFile(root, 'lib-disabled/src/lib.rs', '')

    File binOnlyToml = writeFile(root, 'bin-only/Cargo.toml', '[package]\nname = "crate-bin"\n')
    writeFile(root, 'bin-only/src/main.rs', 'fn main() {}\n')

    File autolibOffToml = writeFile(root, 'autolib-off/Cargo.toml', '''
      [package]
      name = "crate-autolib-off"
      autolib = false
    ''')
    writeFile(root, 'autolib-off/src/lib.rs', '')

    File autolibOnToml = writeFile(root, 'autolib-on/Cargo.toml', '''
      [package]
      name = "crate-autolib-on"
      autolib = true
    ''')
    writeFile(root, 'autolib-on/src/lib.rs', '')

    File autolibDottedInlineToml = writeFile(root, 'autolib-dotted/Cargo.toml', '''
      package.name = "crate-autolib-dotted"
      package.autolib = false
    ''')
    writeFile(root, 'autolib-dotted/src/lib.rs', '')

    File autolibInlineToml = writeFile(root, 'autolib-inline/Cargo.toml', '''
      package = { name = "crate-autolib-inline", autolib = false }
    ''')
    writeFile(root, 'autolib-inline/src/lib.rs', '')

    File autolibExplicitToml = writeFile(root, 'autolib-explicit/Cargo.toml', '''
      [package]
      name = "crate-autolib-explicit"
      autolib = false

      [lib]
      path = "src/custom.rs"
    ''')

    File bomToml = writeFile(root, 'bom/Cargo.toml', '\uFEFF[package]\nname = "crate-bom"\n')
    writeFile(root, 'bom/src/lib.rs', '')

    CargoWorkspace ws = new CargoWorkspace([
      binOnlyToml,
      libDisabledToml,
      libCustomPathToml,
      libDefaultToml,
      autolibOffToml,
      autolibOnToml,
      autolibDottedInlineToml,
      autolibInlineToml,
      autolibExplicitToml,
      bomToml,
    ])

    assertEquals(new File(root, 'lib-default'), ws.crateDir['crate-lib'])
    assertEquals(
        [
          'crate-autolib-dotted',
          'crate-autolib-explicit',
          'crate-autolib-inline',
          'crate-autolib-off',
          'crate-autolib-on',
          'crate-bin',
          'crate-bom',
          'crate-custom',
          'crate-lib',
          'crate-nodoc',
        ],
        ws.packages)
    assertTrue(ws.hasDoctests('crate-lib'))
    assertTrue(ws.hasDoctests('crate-custom'))
    assertTrue(ws.hasDoctests('crate-autolib-explicit'))
    assertTrue(ws.hasDoctests('crate-autolib-on'))
    assertTrue(ws.hasDoctests('crate-bom'))
    assertFalse(ws.hasDoctests('crate-autolib-off'))
    assertFalse(ws.hasDoctests('crate-autolib-dotted'))
    assertFalse(ws.hasDoctests('crate-autolib-inline'))
    assertFalse(ws.hasDoctests('crate-nodoc'))
    assertFalse(ws.hasDoctests('crate-bin'))
    assertTrue(ws.hasAnyDoctests(['crate-custom', 'crate-autolib-explicit', 'crate-autolib-on', 'crate-bom']))
    assertFalse(ws.hasAnyDoctests(
        ['crate-lib', 'crate-custom', 'crate-autolib-explicit', 'crate-autolib-on', 'crate-bom']))
  }

  @Test
  void parsesQuotedDottedKeysInlineTablesAndIgnoresCommentsAndMultilineStrings() {
    File root = tempDir.newFolder('ws-toml-forms')
    File dottedToml = writeFile(root, 'dotted/Cargo.toml', '''
      "package" . 'name' = "crate-\\tdotted"
      "lib" . doctest = false
    ''')
    writeFile(root, 'dotted/src/lib.rs', '')

    File dottedPathToml = writeFile(root, 'dotted-path/Cargo.toml', '''
      package."name" = "crate-lib-path"
      lib.path = "src/custom.rs"
    ''')

    File quotedHeaderToml = writeFile(root, 'quoted-header/Cargo.toml', '''
      ["package"]
      "name" = "crate-quoted-header"

      ["lib"]
      "path" = "src/entry.rs"
    ''')

    File inlineEnabledToml = writeFile(root, 'inline-enabled/Cargo.toml', '''
      package = { name = "crate-inline-lib" }
      lib = { path = "src/a,b.rs" }
    ''')

    File pkgScopedLibToml = writeFile(root, 'pkg-scoped-lib/Cargo.toml', '''
      [package]
      name = "crate-pkg-scoped-lib"
      lib = { path = "src/not-a-lib.rs" }
    ''')

    File inlineDisabledTopToml = writeFile(root, 'inline-disabled-top/Cargo.toml', '''
      package = { name = "crate-inline-nodoc" }
      lib = { doctest = false }
    ''')
    writeFile(root, 'inline-disabled-top/src/lib.rs', '')

    File inlineEmptyLibToml = writeFile(root, 'inline-empty-lib/Cargo.toml', '''
      package = { name = "crate-empty-lib" }
      lib = {}

      [dependencies]
      nested = { a = { b = { c = "ignored" } } }

      [""]
      lib.doctest = false
    ''')

    File multiToml = writeFile(root, 'multi/Cargo.toml', '''\
      [package]
      name = """
      crate-\\
      multi"""
      description = """
      [lib]
      doctest = false
      """
      notes = \'\'\'
      [lib]
      doctest = false
      \'\'\'
      # [lib]
      # doctest = false
      ''')
    writeFile(root, 'multi/src/lib.rs', '')

    CargoWorkspace ws = new CargoWorkspace([
      dottedToml,
      dottedPathToml,
      quotedHeaderToml,
      inlineEnabledToml,
      pkgScopedLibToml,
      inlineDisabledTopToml,
      inlineEmptyLibToml,
      multiToml,
    ])

    assertEquals(
        [
          'crate-\tdotted',
          'crate-empty-lib',
          'crate-inline-lib',
          'crate-inline-nodoc',
          'crate-lib-path',
          'crate-multi',
          'crate-pkg-scoped-lib',
          'crate-quoted-header',
        ],
        ws.packages)
    assertFalse(ws.hasDoctests('crate-\tdotted'))
    assertTrue(ws.hasDoctests('crate-empty-lib'))
    assertTrue(ws.hasDoctests('crate-lib-path'))
    assertTrue(ws.hasDoctests('crate-quoted-header'))
    assertTrue(ws.hasDoctests('crate-inline-lib'))
    assertFalse(ws.hasDoctests('crate-pkg-scoped-lib'))
    assertFalse(ws.hasDoctests('crate-inline-nodoc'))
    assertTrue(ws.hasDoctests('crate-multi'))
  }
}
