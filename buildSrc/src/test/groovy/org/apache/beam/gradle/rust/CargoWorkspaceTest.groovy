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

  @Test
  void tracksFeatureGatedLibraryTargetsAcrossTomlForms() {
    File root = tempDir.newFolder('ws-features')
    File featTableToml = writeFile(root, 'feat-table/Cargo.toml', '''
      [package]
      name = "crate-feat-table"

      [features]
      default = ["extra"]
      extra = []
    ''')
    writeFile(root, 'feat-table/src/lib.rs', '')

    File featEmptySectionToml = writeFile(root, 'feat-empty-sec/Cargo.toml', '''
      [package]
      name = "crate-feat-empty-sec"

      [features]
    ''')
    writeFile(root, 'feat-empty-sec/src/lib.rs', '')

    File featInlineToml = writeFile(root, 'feat-inline/Cargo.toml', '''
      package = { name = "crate-feat-inline" }
      features = { derive = [] }
    ''')
    writeFile(root, 'feat-inline/src/lib.rs', '')

    File featInlineEmptyToml = writeFile(root, 'feat-inline-empty/Cargo.toml', '''
      package = { name = "crate-feat-inline-empty" }
      features = {}
    ''')
    writeFile(root, 'feat-inline-empty/src/lib.rs', '')

    File featCustomLibToml = writeFile(root, 'feat-custom-lib/Cargo.toml', '''
      [package]
      name = "crate-feat-custom-lib"
      autolib = false

      [lib]
      path = "src/custom.rs"

      [features]
      extra = []
    ''')
    File featDottedKeyToml = writeFile(root, 'feat-dotted-key/Cargo.toml', '''
      package.name = "crate-feat-dotted-key"
      features.gcs = []
    ''')
    writeFile(root, 'feat-dotted-key/src/lib.rs', '')

    File featBinOnlyToml = writeFile(root, 'feat-bin/Cargo.toml', '''
      [package]
      name = "crate-feat-bin"

      [features]
      cli = []
    ''')
    writeFile(root, 'feat-bin/src/main.rs', 'fn main() {}\n')

    File featAutolibOffToml = writeFile(root, 'feat-autolib-off/Cargo.toml', '''
      [package]
      name = "crate-feat-autolib-off"
      autolib = false

      [features]
      extra = []
    ''')
    writeFile(root, 'feat-autolib-off/src/lib.rs', '')

    File depFeatOnlyToml = writeFile(root, 'dep-feat/Cargo.toml', '''
      [package]
      name = "crate-dep-feat"
      features = { ignored = [] }

      [dependencies]
      serde = { version = "1", optional = false, features = ["derive"] }

      [dependencies.prost]
      version = "0.14"
      optional = false
      features = ["derive"]
    ''')
    writeFile(root, 'dep-feat/src/lib.rs', '')

    File optDepInlineToml = writeFile(root, 'opt-dep-inline/Cargo.toml', '''
      [package]
      name = "crate-opt-dep-inline"

      [dependencies]
      serde = { version = "1", optional = true }
    ''')
    writeFile(root, 'opt-dep-inline/src/lib.rs', '')

    File optDepSubtableToml = writeFile(root, 'opt-dep-subtable/Cargo.toml', '''
      [package]
      name = "crate-opt-dep-subtable"

      [target.'cfg(unix)'.dependencies.libc]
      version = "0.2"
      optional = true
    ''')
    writeFile(root, 'opt-dep-subtable/src/lib.rs', '')

    File optBuildDepToml = writeFile(root, 'opt-build-dep/Cargo.toml', '''
      package = { name = "crate-opt-build-dep" }
      build-dependencies = { cc = { version = "1", optional = true } }
    ''')
    writeFile(root, 'opt-build-dep/src/lib.rs', '')

    File featQuotedMultilineToml = writeFile(root, 'feat-quoted/Cargo.toml', '''
      [package]
      name = "crate-feat-quoted"

      [lib]
      doctest = false

      [features]
      "v1.0" = [
        "dep:foo",
      ]
    ''')
    writeFile(root, 'feat-quoted/src/lib.rs', '')

    CargoWorkspace ws = new CargoWorkspace([
      featTableToml,
      featEmptySectionToml,
      featInlineToml,
      featInlineEmptyToml,
      featCustomLibToml,
      featDottedKeyToml,
      featBinOnlyToml,
      featAutolibOffToml,
      depFeatOnlyToml,
      optDepInlineToml,
      optDepSubtableToml,
      optBuildDepToml,
      featQuotedMultilineToml,
    ])

    assertTrue(ws.hasFeatureLibrary('crate-feat-table'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-inline'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-custom-lib'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-dotted-key'))
    assertTrue(ws.hasFeatureLibrary('crate-opt-dep-inline'))
    assertTrue(ws.hasFeatureLibrary('crate-opt-dep-subtable'))
    assertTrue(ws.hasFeatureLibrary('crate-opt-build-dep'))
    assertTrue(ws.hasFeatureLibrary('crate-feat-quoted'))
    assertFalse(ws.hasDoctests('crate-feat-quoted'))
    assertFalse(ws.hasFeatureLibrary('crate-feat-empty-sec'))
    assertFalse(ws.hasFeatureLibrary('crate-feat-inline-empty'))
    assertFalse(ws.hasFeatureLibrary('crate-feat-bin'))
    assertFalse(ws.hasFeatureLibrary('crate-feat-autolib-off'))
    assertFalse(ws.hasFeatureLibrary('crate-dep-feat'))
    assertEquals(
        [
          'crate-feat-custom-lib',
          'crate-feat-dotted-key',
          'crate-feat-inline',
          'crate-feat-quoted',
          'crate-feat-table',
          'crate-opt-build-dep',
          'crate-opt-dep-inline',
          'crate-opt-dep-subtable',
        ],
        ws.featureLibraryPackages([]))
    assertEquals(
        [
          'crate-feat-custom-lib',
          'crate-feat-dotted-key',
          'crate-feat-inline',
          'crate-feat-quoted',
          'crate-opt-build-dep',
          'crate-opt-dep-inline',
          'crate-opt-dep-subtable',
        ],
        ws.featureLibraryPackages(['crate-feat-table']))
  }
}
