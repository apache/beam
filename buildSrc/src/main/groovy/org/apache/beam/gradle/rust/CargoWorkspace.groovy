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

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import java.util.function.BiConsumer

/**
 * The crates of the Cargo workspace and the workspace crates that each one depends on.
 *
 * <p>Gradle uses this model for task inputs, so that a change to one crate runs only the
 * tasks of the crates that depend on it.
 */
@CompileStatic
class CargoWorkspace {

  private static final Set<String> DEP_SECTION_KINDS =
      Collections.unmodifiableSet(['dependencies', 'build-dependencies', 'dev-dependencies'] as Set)

  private static final Map<Character, Character> TOML_ESCAPES = [
    ((char) '\\'): (char) '\\',
    ((char) '"') : (char) '"',
    ((char) 'n') : (char) '\n',
    ((char) 'r') : (char) '\r',
    ((char) 't') : (char) '\t',
    ((char) 'b') : (char) '\b',
    ((char) 'f') : (char) '\f',
  ].asImmutable()

  /** The directory of each crate, by package name. */
  final Map<String, File> crateDir = new LinkedHashMap<>()
  /** The package name of each crate directory, by canonical path. */
  final Map<String, String> dirToPkg = new LinkedHashMap<>()
  /** All member Cargo.toml files in sorted path order. */
  final List<File> memberTomlFiles
  /** The workspace crates that each crate can reach through workspace dependencies, itself included. */
  final Map<String, Set<String>> crateClosure = new LinkedHashMap<>()
  /** The crates, each one after the workspace crates that it depends on. */
  final List<String> topoOrder = []

  private final Map<String, String> workspaceDeps = [:]
  private final Map<String, Set<String>> crateLibDeps = [:]
  private final Map<String, Set<String>> crateDevDeps = [:]

  /**
   * @param rustDir the root directory of the Cargo workspace
   * @param memberTomls the Cargo.toml of each member crate
   */
  CargoWorkspace(File rustDir, Collection<File> memberTomls) {
    memberTomlFiles = Collections.unmodifiableList(
        memberTomls.toList().sort { File f -> f.absolutePath })
    memberTomlFiles.each { File toml -> readPackageName(toml) }
    readWorkspaceDeps(rustDir, new File(rustDir, 'Cargo.toml'))
    crateDir.each { String pkg, File dir -> readManifest(pkg, dir) }
    crateDir.keySet().each { String pkg -> crateClosure[pkg] = computeClosure(pkg) }
    Set<String> visited = new HashSet<>()
    crateDir.keySet().toList().sort().each { String pkg -> visitTopo(pkg, visited) }
  }

  /** The library inputs of a crate. They exclude tests, benches and examples. */
  List<File> libInputFiles(String pkg) {
    File dir = crateDir[pkg]
    if (dir == null) {
      return Collections.emptyList()
    }
    return [
      new File(dir, 'Cargo.toml'),
      new File(dir, 'build.rs'),
      new File(dir, 'src'),
      new File(dir, 'proto')
    ].findAll { File f -> f.exists() }
  }

  /** The test, bench and example directories of a crate. */
  List<File> testInputDirs(String pkg) {
    File dir = crateDir[pkg]
    if (dir == null) {
      return Collections.emptyList()
    }
    return ['tests', 'benches', 'examples'].collect { String sub -> new File(dir, sub) }
        .findAll { File f -> f.exists() }
  }

  private void readPackageName(File toml) {
    if (!toml.isFile()) {
      return
    }
    String foundPkg = null
    eachTomlField(toml) { List<String> path, String rawVal ->
      if (foundPkg == null && path.size() == 2 && path[0] == 'package' && path[1] == 'name') {
        foundPkg = parseQuotedScalar(rawVal)
      }
    }
    if (foundPkg != null) {
      File dir = toml.parentFile
      crateDir[foundPkg] = dir
      String canonical = RustSdkBuild.tryCanonicalPath(dir)
      if (canonical != null) {
        dirToPkg[canonical] = foundPkg
      }
    }
  }

  private void readWorkspaceDeps(File rustDir, File rootToml) {
    if (!rootToml.isFile()) {
      return
    }
    eachTomlField(rootToml) { List<String> path, String rawVal ->
      if (path.size() == 4 && path[0] == 'workspace' && path[1] == 'dependencies' &&
          !path[2].isEmpty() && path[3] == 'path') {
        String relPath = parseQuotedScalar(rawVal)
        if (relPath != null) {
          String pkg = pkgAtPath(rustDir, relPath)
          if (pkg != null) {
            workspaceDeps[path[2]] = pkg
          }
        }
      }
    }
  }

  private void readManifest(String pkg, File memberDir) {
    Set<String> libDeps = new LinkedHashSet<>()
    Set<String> devDeps = new LinkedHashSet<>()
    crateLibDeps[pkg] = libDeps
    crateDevDeps[pkg] = devDeps
    File manifest = new File(memberDir, 'Cargo.toml')
    if (!manifest.isFile()) {
      return
    }
    eachTomlField(manifest) { List<String> path, String rawVal ->
      String depKind = null
      String alias = null
      String field = null
      if (path.size() == 3 && path[0] in DEP_SECTION_KINDS) {
        depKind = path[0]
        alias = path[1]
        field = path[2]
      } else if (path.size() == 5 && path[0] == 'target' && !path[1].isEmpty() && path[2] in DEP_SECTION_KINDS) {
        depKind = path[2]
        alias = path[3]
        field = path[4]
      }
      if (depKind == null || alias.isEmpty()) {
        return
      }
      String target = null
      if (field == 'path') {
        String relPath = parseQuotedScalar(rawVal)
        if (relPath != null) {
          target = pkgAtPath(memberDir, relPath)
        }
      } else if (field == 'workspace' && rawVal == 'true') {
        target = workspaceDeps[alias]
      }
      if (target != null) {
        if (depKind == 'dev-dependencies') {
          devDeps.add(target)
        } else {
          libDeps.add(target)
        }
      }
    }
  }

  private String pkgAtPath(File baseDir, String rawPath) {
    String canonical = RustSdkBuild.tryCanonicalPath(RustSdkBuild.resolveFile(baseDir, rawPath))
    return canonical != null ? dirToPkg[canonical] : null
  }

  private Set<String> computeClosure(String rootPkg) {
    Set<String> closure = new LinkedHashSet<>([rootPkg])
    Deque<String> queue = new ArrayDeque<>()
    queue.addAll(crateLibDeps[rootPkg] ?: Collections.<String>emptySet())
    queue.addAll(crateDevDeps[rootPkg] ?: Collections.<String>emptySet())
    while (!queue.isEmpty()) {
      String dep = queue.removeFirst()
      if (closure.add(dep)) {
        queue.addAll(crateLibDeps[dep] ?: Collections.<String>emptySet())
      }
    }
    return closure
  }

  private void visitTopo(String pkg, Set<String> visited) {
    if (!visited.add(pkg)) {
      return
    }
    (crateLibDeps[pkg] ?: Collections.<String>emptySet()).toList().sort().each { String dep ->
      if (dep != pkg && crateDir.containsKey(dep)) {
        visitTopo(dep, visited)
      }
    }
    topoOrder.add(pkg)
  }

  /** Visits every TOML leaf entry as its unquoted key path and raw value, expanding inline tables. */
  @PackageScope
  static void eachTomlField(File tomlFile, BiConsumer<List<String>, String> consumer) {
    String content = tomlFile.getText('UTF-8')
    String section = ''
    StringBuilder pending = new StringBuilder()
    int depth = 0
    int len = content.length()
    int i = 0
    while (i <= len) {
      boolean atEnd = i == len
      if (!atEnd) {
        char c = content.charAt(i)
        if (c == (char) '"' || c == (char) '\'') {
          boolean isMulti = content.startsWith('"""', i) || content.startsWith("'''", i)
          int end = scanStringEnd(content, i)
          if (end < 0) {
            if (isMulti) {
              return
            }
            int nl = content.indexOf('\n', i)
            end = nl < 0 ? len : nl
          }
          pending.append(content, i, end)
          i = end
          continue
        }
        if (c == (char) '#') {
          int nl = content.indexOf('\n', i)
          i = nl < 0 ? len : nl
          continue
        }
        if (c == (char) '\r') {
          i++
          continue
        }
        if (c != (char) '\n') {
          if (c == (char) '[' || c == (char) '{') {
            depth++
          } else if (c == (char) ']' || c == (char) '}') {
            depth = Math.max(0, depth - 1)
          }
          pending.append(c)
          i++
          continue
        }
      }
      if (!atEnd && depth > 0) {
        if (pending.length() > 0 && pending.charAt(pending.length() - 1) != (char) ' ') {
          pending.append(' ')
        }
      } else if (depth == 0) {
        String trimmed = pending.toString().trim()
        pending.setLength(0)
        if (!trimmed.isEmpty()) {
          if (trimmed.startsWith('[') && trimmed.endsWith(']')) {
            section = trimmed.replaceAll(/^\[+|\]+$/, '').trim()
          } else {
            emitEntry(section, trimmed, consumer)
          }
        }
      }
      i++
    }
  }

  private static void emitEntry(String section, String entry, BiConsumer<List<String>, String> consumer) {
    String[] kv = splitKeyValue(entry)
    if (kv == null) {
      return
    }
    List<String> sectionParts = section.isEmpty() ? [] : splitTomlKeyPath(section)
    List<String> keyParts = splitTomlKeyPath(kv[0].trim())
    if (sectionParts == null || keyParts == null) {
      return
    }
    List<String> basePath = (sectionParts + keyParts).collect { String p -> unquoteTomlKey(p) }
    emitValue(basePath, kv[1].trim(), consumer)
  }

  private static void emitValue(List<String> basePath, String rawVal, BiConsumer<List<String>, String> consumer) {
    if (!rawVal.startsWith('{') || !rawVal.endsWith('}')) {
      consumer.accept(basePath, rawVal)
      return
    }
    String body = rawVal.substring(1, rawVal.length() - 1)
    int depth = 0
    int start = 0
    int i = 0
    while (i <= body.length()) {
      boolean atEnd = i == body.length()
      if (!atEnd) {
        char c = body.charAt(i)
        if (c == (char) '"' || c == (char) '\'') {
          int end = scanStringEnd(body, i)
          i = end < 0 ? body.length() : end
          continue
        }
        if (c == (char) '[' || c == (char) '{') {
          depth++
          i++
          continue
        }
        if (c == (char) ']' || c == (char) '}') {
          depth = Math.max(0, depth - 1)
          i++
          continue
        }
      }
      if (atEnd || (body.charAt(i) == (char) ',' && depth == 0)) {
        String seg = body.substring(start, i).trim()
        start = i + 1
        String[] kv = seg.isEmpty() ? null : splitKeyValue(seg)
        List<String> subKeys = kv != null ? splitTomlKeyPath(kv[0].trim()) : null
        if (subKeys != null) {
          List<String> fieldPath = new ArrayList<>(basePath)
          subKeys.each { String p -> fieldPath.add(unquoteTomlKey(p)) }
          emitValue(fieldPath, kv[1].trim(), consumer)
        }
      }
      i++
    }
  }

  /** Returns the index just past the TOML string starting at {@code start}, or -1 if unclosed. */
  private static int scanStringEnd(String s, int start) {
    int len = s.length()
    if (s.startsWith('"""', start) || s.startsWith("'''", start)) {
      String delim = s.substring(start, start + 3)
      char q = delim.charAt(0)
      int i = start + 3
      while (i < len) {
        if (q == (char) '"' && s.charAt(i) == (char) '\\' && i + 1 < len) {
          i += 2
        } else if (s.startsWith(delim, i)) {
          int extra = 0
          while (extra < 2 && i + 3 < len && s.charAt(i + 3) == q) {
            i++
            extra++
          }
          return i + 3
        } else {
          i++
        }
      }
      return -1
    }
    char q = s.charAt(start)
    int i = start + 1
    while (i < len) {
      char c = s.charAt(i)
      if (c == (char) '\n' || c == (char) '\r') {
        return -1
      }
      if (q == (char) '"' && c == (char) '\\' && i + 1 < len &&
          s.charAt(i + 1) != (char) '\n' && s.charAt(i + 1) != (char) '\r') {
        i += 2
      } else if (c == q) {
        return i + 1
      } else {
        i++
      }
    }
    return -1
  }

  /** Splits a dotted TOML key path outside quotes, or returns null on empty segment or unclosed quote. */
  private static List<String> splitTomlKeyPath(String path) {
    List<String> parts = []
    int start = 0
    int i = 0
    int len = path.length()
    while (i <= len) {
      boolean atEnd = i == len
      if (!atEnd) {
        char c = path.charAt(i)
        if (c == (char) '"' || c == (char) '\'') {
          int end = scanStringEnd(path, i)
          if (end < 0) {
            return null
          }
          i = end
          continue
        }
      }
      if (atEnd || path.charAt(i) == (char) '.') {
        String seg = path.substring(start, i).trim()
        if (seg.isEmpty()) {
          return null
        }
        parts.add(seg)
        start = i + 1
      }
      i++
    }
    return parts
  }

  /** Splits a TOML {@code key = value} entry on the first {@code =} outside quotes, or returns null. */
  private static String[] splitKeyValue(String entry) {
    int i = 0
    while (i < entry.length()) {
      char c = entry.charAt(i)
      if (c == (char) '"' || c == (char) '\'') {
        int end = scanStringEnd(entry, i)
        if (end < 0) {
          return null
        }
        i = end
      } else if (c == (char) '=') {
        return [entry.substring(0, i), entry.substring(i + 1)] as String[]
      } else {
        i++
      }
    }
    return null
  }

  private static String parseQuotedScalar(String raw) {
    String s = raw?.trim()
    if (!s || (s.charAt(0) != (char) '"' && s.charAt(0) != (char) '\'') || scanStringEnd(s, 0) != s.length()) {
      return null
    }
    int delimLen = (s.startsWith('"""') || s.startsWith("'''")) ? 3 : 1
    String inner = s.substring(delimLen, s.length() - delimLen)
    if (delimLen == 3) {
      inner = inner.replaceFirst(/^\r?\n/, '')
      if (s.charAt(0) == (char) '"') {
        inner = inner.replaceAll(/(?<!\\)((?:\\\\)*)\\[ \t]*\r?\n[ \t\r\n]*/, '$1')
      }
    }
    String decoded = s.charAt(0) == (char) '"' ? unescapeBasicString(inner) : inner
    return decoded.isEmpty() ? null : decoded
  }

  private static String unquoteTomlKey(String key) {
    String trimmed = key.trim()
    if (trimmed.length() >= 2 && (trimmed.startsWith('"') || trimmed.startsWith('\''))) {
      return parseQuotedScalar(trimmed) ?: ''
    }
    return trimmed
  }

  private static String unescapeBasicString(String raw) {
    if (raw.indexOf('\\') < 0) {
      return raw
    }
    StringBuilder out = new StringBuilder(raw.length())
    int i = 0
    while (i < raw.length()) {
      char c = raw.charAt(i)
      if (c == (char) '\\' && i + 1 < raw.length()) {
        Character mapped = TOML_ESCAPES[raw.charAt(i + 1)]
        if (mapped != null) {
          out.append(mapped.charValue())
        } else {
          out.append('\\').append(raw.charAt(i + 1))
        }
        i += 2
      } else {
        out.append(c)
        i++
      }
    }
    return out.toString()
  }
}
