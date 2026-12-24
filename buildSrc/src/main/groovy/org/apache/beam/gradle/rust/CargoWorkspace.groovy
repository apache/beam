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

/**
 * The member crates of the Cargo workspace, their doctestable library targets, and their
 * feature-gated library targets.
 *
 * <p>Parsed from Cargo.toml manifests without invoking {@code cargo} so Java-only builds can
 * configure {@code :sdks:rust} without a Rust toolchain installed.
 */
@CompileStatic
class CargoWorkspace {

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
  /** Member package names in sorted order. */
  final List<String> packages
  /** Member packages that have a library target with doctests enabled. */
  final Set<String> doctestPackages = new LinkedHashSet<>()
  /** Member packages that have a library target and at least one declared Cargo feature. */
  final Set<String> featureLibPackages = new LinkedHashSet<>()

  /**
   * @param memberTomls the Cargo.toml of each member crate
   */
  @PackageScope
  CargoWorkspace(Collection<File> memberTomls) {
    memberTomls.toList().sort { File f -> f.absolutePath }.each { File toml -> readMember(toml) }
    packages = Collections.unmodifiableList(crateDir.keySet().toList().sort())
  }

  /** Returns whether {@code pkg} has a library target that accepts {@code cargo test --doc}. */
  boolean hasDoctests(String pkg) {
    return pkg in doctestPackages
  }

  /** Returns whether at least one workspace crate outside {@code excluded} accepts {@code cargo test --doc}. */
  boolean hasAnyDoctests(Collection<String> excluded) {
    return doctestPackages.any { String pkg -> !(pkg in excluded) }
  }

  /** Returns whether {@code pkg} is a library crate with explicit {@code [features]} or optional dependencies. */
  boolean hasFeatureLibrary(String pkg) {
    return pkg in featureLibPackages
  }

  /** Returns sorted library crates outside {@code excluded} that define explicit or optional-dep features. */
  List<String> featureLibraryPackages(Collection<String> excluded) {
    return packages.findAll { String pkg -> (pkg in featureLibPackages) && !(pkg in excluded) }
  }

  private static class MemberState {
    String pkgName
    boolean hasLibTable
    boolean autolibDisabled
    boolean doctestDisabled
    boolean hasFeatures
  }

  private void readMember(File toml) {
    if (!toml.isFile()) {
      return
    }
    MemberState state = new MemberState()
    List<String> section = Collections.emptyList()
    StringBuilder pending = new StringBuilder()
    int depth = 0
    String content = toml.getText('UTF-8')
    if (content.startsWith('\uFEFF')) {
      content = content.substring(1)
    }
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
              break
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
            boolean isArrayTable = trimmed.startsWith('[[') && trimmed.endsWith(']]')
            String header = isArrayTable
                ? trimmed.substring(2, trimmed.length() - 2).trim()
                : trimmed.substring(1, trimmed.length() - 1).trim()
            List<String> parsedHeader = splitTomlKeyPath(header)
            section = parsedHeader.isEmpty() ? Collections.singletonList('') : parsedHeader
            if (!isArrayTable && section == ['lib']) {
              state.hasLibTable = true
            }
          } else {
            String[] kv = splitKeyValue(trimmed)
            if (kv != null) {
              List<String> keyPath = splitTomlKeyPath(kv[0])
              if (!keyPath.isEmpty()) {
                List<String> fullPath = new ArrayList<>(section.size() + keyPath.size())
                fullPath.addAll(section)
                fullPath.addAll(keyPath)
                applyEntry(fullPath, kv[1].trim(), state)
              }
            }
          }
        }
      }
      i++
    }
    if (state.pkgName != null) {
      File dir = toml.parentFile
      crateDir[state.pkgName] = dir
      boolean hasImplicitLib = !state.autolibDisabled && new File(dir, 'src/lib.rs').isFile()
      boolean hasLib = state.hasLibTable || hasImplicitLib
      if (hasLib && !state.doctestDisabled) {
        doctestPackages.add(state.pkgName)
      }
      if (hasLib && state.hasFeatures) {
        featureLibPackages.add(state.pkgName)
      }
    }
  }

  private static void applyEntry(List<String> fullPath, String val, MemberState state) {
    if (val.startsWith('{') && val.endsWith('}')) {
      if (fullPath == ['lib'] || (fullPath.size() == 2 && fullPath[0] == 'lib')) {
        state.hasLibTable = true
      }
      if (fullPath == ['features']) {
        if (!splitInlineTableEntries(val.substring(1, val.length() - 1)).isEmpty()) {
          state.hasFeatures = true
        }
        return
      }
      if (isDependencyTable(fullPath)) {
        for (String item : splitInlineTableEntries(val.substring(1, val.length() - 1))) {
          String[] innerKv = splitKeyValue(item)
          if (innerKv != null && splitTomlKeyPath(innerKv[0]) == ['optional'] && innerKv[1].trim() == 'true') {
            state.hasFeatures = true
          }
        }
        return
      }
      if (isDependencySection(fullPath)) {
        for (String item : splitInlineTableEntries(val.substring(1, val.length() - 1))) {
          String[] innerKv = splitKeyValue(item)
          if (innerKv != null) {
            List<String> subPath = splitTomlKeyPath(innerKv[0])
            if (!subPath.isEmpty()) {
              List<String> nestedPath = new ArrayList<>(fullPath.size() + subPath.size())
              nestedPath.addAll(fullPath)
              nestedPath.addAll(subPath)
              applyEntry(nestedPath, innerKv[1].trim(), state)
            }
          }
        }
        return
      }
      if (fullPath != ['package'] && fullPath != ['lib']) {
        return
      }
      for (String item : splitInlineTableEntries(val.substring(1, val.length() - 1))) {
        String[] innerKv = splitKeyValue(item)
        if (innerKv != null) {
          List<String> subPath = splitTomlKeyPath(innerKv[0])
          if (subPath.size() == 1) {
            List<String> nestedPath = [fullPath[0], subPath[0]]
            applyEntry(nestedPath, innerKv[1].trim(), state)
          }
        }
      }
      return
    }
    if (state.pkgName == null && fullPath == ['package', 'name']) {
      state.pkgName = parseQuotedScalar(val)
    } else if (fullPath == ['package', 'autolib'] && val == 'false') {
      state.autolibDisabled = true
    } else if (fullPath.size() == 2 && fullPath[0] == 'lib') {
      state.hasLibTable = true
      if (fullPath[1] == 'doctest' && val == 'false') {
        state.doctestDisabled = true
      }
    } else if (fullPath.size() >= 2 && fullPath[0] == 'features') {
      state.hasFeatures = true
    } else if (isDependencyOptionalKey(fullPath) && val == 'true') {
      state.hasFeatures = true
    }
  }

  private static boolean isOptionalDepSection(String section) {
    return section == 'dependencies' || section == 'build-dependencies'
  }

  private static boolean isDependencySection(List<String> fullPath) {
    return (fullPath.size() == 1 && isOptionalDepSection(fullPath[0])) ||
        (fullPath.size() == 3 && fullPath[0] == 'target' && isOptionalDepSection(fullPath[2]))
  }

  private static boolean isDependencyTable(List<String> fullPath) {
    return (fullPath.size() == 2 && isOptionalDepSection(fullPath[0])) ||
        (fullPath.size() == 4 && fullPath[0] == 'target' && isOptionalDepSection(fullPath[2]))
  }

  private static boolean isDependencyOptionalKey(List<String> fullPath) {
    return (fullPath.size() == 3 && isOptionalDepSection(fullPath[0]) && fullPath[2] == 'optional') ||
        (fullPath.size() == 5 && fullPath[0] == 'target' && isOptionalDepSection(fullPath[2]) &&
            fullPath[4] == 'optional')
  }

  /** Splits a TOML dotted key or table header path on '.' outside quotes, unquoting each segment. */
  private static List<String> splitTomlKeyPath(String raw) {
    List<String> parts = []
    int len = raw.length()
    int start = 0
    int i = 0
    while (i <= len) {
      char c = i < len ? raw.charAt(i) : (char) '.'
      if (i < len && (c == (char) '"' || c == (char) '\'')) {
        int end = scanStringEnd(raw, i)
        if (end < 0) {
          return Collections.emptyList()
        }
        i = end
        continue
      }
      if (c == (char) '.') {
        String seg = unquoteTomlKey(raw.substring(start, i))
        if (seg.isEmpty()) {
          return Collections.emptyList()
        }
        parts.add(seg)
        start = i + 1
      }
      i++
    }
    return parts
  }

  /** Splits comma-separated inline table entries at nesting depth 0 outside quotes. */
  private static List<String> splitInlineTableEntries(String inner) {
    List<String> items = []
    int len = inner.length()
    int depth = 0
    int start = 0
    int i = 0
    while (i <= len) {
      char c = i < len ? inner.charAt(i) : (char) ','
      if (i < len && (c == (char) '"' || c == (char) '\'')) {
        int end = scanStringEnd(inner, i)
        if (end < 0) {
          return Collections.emptyList()
        }
        i = end
        continue
      }
      if (i < len && (c == (char) '[' || c == (char) '{')) {
        depth++
      } else if (i < len && (c == (char) ']' || c == (char) '}')) {
        depth = Math.max(0, depth - 1)
      } else if (c == (char) ',' && depth == 0) {
        String item = inner.substring(start, i).trim()
        if (!item.isEmpty()) {
          items.add(item)
        }
        start = i + 1
      }
      i++
    }
    return items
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
