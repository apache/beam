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
import java.util.regex.Matcher

/**
 * The crates of the Cargo workspace and the workspace crates that each one depends on.
 *
 * <p>Gradle uses this model for task inputs, so that a change to one crate runs only the
 * tasks of the crates that depend on it.
 */
@CompileStatic
class CargoWorkspace {

  /** A dependency of a crate on a workspace crate. */
  static class Dep {
    String alias
    String targetPkg
    boolean optional
    boolean defaultFeatures
    List<String> features
  }

  /** An entry of {@code [workspace.dependencies]} that has a path. */
  private static class WorkspaceDep {
    String pkg
    boolean defaultFeatures
    List<String> features
  }

  /** One entry of a Cargo.toml: the section and the entry on one line. */
  private static class TomlEntry {
    String section
    String line
  }

  /** The directory of each crate, by package name. */
  final Map<String, File> crateDir = new LinkedHashMap<>()
  /** The package name of each crate directory, by canonical path. */
  final Map<String, String> dirToPkg = new LinkedHashMap<>()
  /** The workspace crates that each crate depends on under its own features, the crate included. */
  final Map<String, Set<String>> crateClosure = new LinkedHashMap<>()
  /** The workspace crates that each crate depends on under unified workspace features, the crate included. */
  final Map<String, Set<String>> crateWorkspaceClosure = new LinkedHashMap<>()
  /** The features active on each crate under unified workspace default resolution. */
  final Map<String, Set<String>> workspaceActiveFeatures = new LinkedHashMap<>()
  /** The crates, each one after the crates that it depends on. */
  final List<String> topoOrder = []

  private final Map<String, WorkspaceDep> workspaceDeps = [:]
  private final Map<String, Map<String, List<String>>> crateFeatures = [:]
  private final Map<String, List<Dep>> crateDeps = [:]
  private final Map<String, List<Dep>> crateBuildDeps = [:]
  private final Map<String, List<Dep>> crateDevDeps = [:]
  private final Map<String, Set<String>> crateOptionalDeps = [:]
  private final Map<String, Set<String>> crateExplicitDepSyntax = [:]
  private final Map<String, List<String>> crateTestRequiredFeatures = [:]

  /**
   * @param memberTomls the Cargo.toml of each member crate, in a stable order
   * @param selectedPkg the crate of {@code -Ppkg}, or null
   * @param onlyFeatures the features of {@code -PonlyFeatures} for that crate, or null
   */
  CargoWorkspace(File rustDir, Collection<File> memberTomls, String selectedPkg, String onlyFeatures) {
    memberTomls.each { File toml -> readPackageName(toml) }
    readWorkspaceDeps(new File(rustDir, 'Cargo.toml'))
    crateDir.each { String pkg, File dir -> readManifest(pkg, dir) }
    resolveWorkspaceFeatures()
    crateDir.keySet().each { String pkg ->
      String features = (selectedPkg == pkg && onlyFeatures != null) ? onlyFeatures : null
      crateClosure[pkg] = new ClosureResolver(this, pkg, features, null).resolve()
      crateWorkspaceClosure[pkg] = new ClosureResolver(this, pkg, null, workspaceActiveFeatures).resolve()
    }
    Set<String> visited = new HashSet<>()
    crateDir.keySet().toList().sort().each { String pkg -> visitTopo(pkg, visited) }
  }

  /** The library inputs of a crate. They exclude tests, benches and examples. */
  List<File> libInputFiles(String pkg) {
    File dir = crateDir[pkg]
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
    return ['tests', 'benches', 'examples'].collect { String sub -> new File(dir, sub) }
        .findAll { File f -> f.exists() }
  }

  /** Reads a Cargo.toml: removes comments and joins each multiline value into one line. */
  private static List<TomlEntry> parseToml(File tomlFile) {
    List<TomlEntry> entries = []
    String section = ''
    StringBuilder pending = new StringBuilder()
    int depth = 0
    for (String raw : tomlFile.readLines('UTF-8')) {
      String clean = raw.replaceAll(/#.*$/, '').trim()
      if (clean.isEmpty()) {
        continue
      }
      if (depth == 0 && clean.startsWith('[') && clean.endsWith(']')) {
        section = clean.replaceAll(/^\[+|\]+$/, '').trim()
        continue
      }
      if (pending.length() > 0) {
        pending.append(' ')
      }
      pending.append(clean)
      for (int i = 0; i < clean.length(); i++) {
        int c = clean.charAt(i)
        if ('[{'.indexOf(c) >= 0) {
          depth++
        } else if (']}'.indexOf(c) >= 0) {
          depth = Math.max(0, depth - 1)
        }
      }
      if (depth == 0) {
        entries.add(new TomlEntry(section: section, line: pending.toString()))
        pending.setLength(0)
      }
    }
    return entries
  }

  private static List<String> quotedStrings(String text) {
    List<String> list = []
    Matcher m = (text =~ /"([^"]+)"/)
    while (m.find()) {
      list.add(m.group(1))
    }
    return list
  }

  private static List<String> featureArray(String rhs) {
    Matcher m = (rhs =~ /features\s*=\s*\[([^\]]*)\]/)
    return m.find() ? quotedStrings(m.group(1)) : new ArrayList<String>()
  }

  private static String firstGroup(String text, String pattern) {
    Matcher m = (text =~ pattern)
    return m.find() ? m.group(1) : null
  }

  private void readWorkspaceDeps(File rootToml) {
    parseToml(rootToml).each { TomlEntry entry ->
      if (entry.section != 'workspace.dependencies' || !entry.line.contains('=')) {
        return
      }
      String[] kv = entry.line.split('=', 2)
      String alias = kv[0].trim()
      String rhs = kv[1].trim()
      String path = firstGroup(rhs, /path\s*=\s*"([^"]+)"/)
      if (path == null) {
        return
      }
      String memberPkg = dirToPkg[new File(rootToml.parentFile, path).canonicalPath]
      if (memberPkg == null) {
        return
      }
      workspaceDeps[alias] = new WorkspaceDep(
          pkg: memberPkg,
          defaultFeatures: !(rhs =~ /\bdefault-features\s*=\s*false\b/).find(),
          features: featureArray(rhs))
    }
  }

  private void readPackageName(File toml) {
    TomlEntry nameEntry = parseToml(toml).find { TomlEntry entry ->
      entry.section == 'package' && entry.line.startsWith('name')
    }
    String pkg = nameEntry == null ? null : firstGroup(nameEntry.line, /name\s*=\s*"([^"]+)"/)
    if (pkg != null) {
      crateDir[pkg] = toml.parentFile
      dirToPkg[toml.parentFile.canonicalPath] = pkg
    }
  }

  private void readManifest(String pkg, File dir) {
    crateFeatures[pkg] = [:]
    crateDeps[pkg] = []
    crateBuildDeps[pkg] = []
    crateDevDeps[pkg] = []
    crateOptionalDeps[pkg] = new LinkedHashSet<>()
    crateExplicitDepSyntax[pkg] = new LinkedHashSet<>()
    crateTestRequiredFeatures[pkg] = []
    parseToml(new File(dir, 'Cargo.toml')).each { TomlEntry entry ->
      String section = entry.section
      String line = entry.line
      if (section == 'features' && line.contains('=')) {
        String[] kv = line.split('=', 2)
        List<String> tokens = quotedStrings(kv[1])
        crateFeatures[pkg][kv[0].trim()] = tokens
        tokens.each { String t ->
          if (t.startsWith('dep:')) {
            crateExplicitDepSyntax[pkg].add(t.substring(4))
          }
        }
      } else if (isDepSection(section, 'dependencies')) {
        if (line.contains('=')) {
          String[] kv = line.split('=', 2)
          if ((kv[1] =~ /\boptional\s*=\s*true\b/).find()) {
            crateOptionalDeps[pkg].add(kv[0].trim())
          }
        }
        Dep dep = parseDep(dir, line)
        if (dep != null) {
          crateDeps[pkg].add(dep)
        }
      } else if (isDepSection(section, 'build-dependencies')) {
        Dep dep = parseDep(dir, line)
        if (dep != null) {
          crateBuildDeps[pkg].add(dep)
        }
      } else if (isDepSection(section, 'dev-dependencies')) {
        Dep dep = parseDep(dir, line)
        if (dep != null) {
          crateDevDeps[pkg].add(dep)
        }
      } else if ((section == 'test' || section == 'bench') && line.startsWith('required-features')) {
        crateTestRequiredFeatures[pkg].addAll(quotedStrings(line))
      }
    }
  }

  private static boolean isDepSection(String section, String kind) {
    return section == kind || (section.startsWith('target.') && section.endsWith(".${kind}"))
  }

  private Set<String> implicitOptionalFeaturesOf(String pkg) {
    Set<String> opt = new LinkedHashSet<>(crateOptionalDeps[pkg] ?: Collections.<String>emptySet())
    opt.removeAll(crateExplicitDepSyntax[pkg] ?: Collections.<String>emptySet())
    return opt
  }

  private boolean hasOptionalDepFeature(String pkg, String depAlias) {
    if (depAlias in implicitOptionalFeaturesOf(pkg)) {
      return true
    }
    return depAlias in (crateOptionalDeps[pkg] ?: Collections.<String>emptySet()) &&
        (crateFeatures[pkg]?.containsKey(depAlias) ?: false)
  }

  /**
   * Computes the target features active on each crate under unified workspace default resolution.
   * Build-dependencies unify separately on the host under Cargo resolver 3 and stay out of this set.
   */
  private void resolveWorkspaceFeatures() {
    new WorkspaceFeatureResolver(this).resolve()
  }

  private static class WorkspaceFeatureResolver {
    private final CargoWorkspace ws
    private final Set<String> activatedPkgs = new HashSet<>()
    private final Set<String> activatedEdges = new HashSet<>()
    private final Map<String, Set<Dep>> activeDeps = new LinkedHashMap<>()
    private final Map<String, Map<String, Set<String>>> weakFeatures = new LinkedHashMap<>()

    WorkspaceFeatureResolver(CargoWorkspace ws) {
      this.ws = ws
    }

    void resolve() {
      for (String pkg : ws.crateDir.keySet()) {
        ws.workspaceActiveFeatures[pkg] = new LinkedHashSet<>()
        activeDeps[pkg] = new LinkedHashSet<>()
        weakFeatures[pkg] = new LinkedHashMap<>()
      }
      for (String pkg : ws.crateDir.keySet()) {
        enableFeat(pkg, 'default')
        activatePkgDeps(pkg)
        for (Dep d : (ws.crateDevDeps[pkg] ?: new ArrayList<Dep>())) {
          if (!d.optional) {
            activateDep(pkg, d, false)
          }
        }
      }
    }

    private void ensurePkgMaps(String pkg) {
      ws.workspaceActiveFeatures.computeIfAbsent(pkg, { new LinkedHashSet<String>() })
      activeDeps.computeIfAbsent(pkg, { new LinkedHashSet<Dep>() })
      weakFeatures.computeIfAbsent(pkg, { new LinkedHashMap<String, Set<String>>() })
    }

    private void activatePkgDeps(String pkg) {
      if (!activatedPkgs.add(pkg)) {
        return
      }
      for (Dep d : (ws.crateDeps[pkg] ?: new ArrayList<Dep>())) {
        if (!d.optional) {
          activateDep(pkg, d, true)
        }
      }
    }

    private void activateDep(String fromPkg, Dep d, boolean normalDep) {
      ensurePkgMaps(fromPkg)
      ensurePkgMaps(d.targetPkg)
      activatePkgDeps(d.targetPkg)
      if (normalDep && activeDeps[fromPkg].add(d)) {
        Set<String> waiting = weakFeatures[fromPkg][d.alias]
        if (waiting != null) {
          for (String wf : new ArrayList<String>(waiting)) {
            enableFeat(d.targetPkg, wf)
          }
        }
      }
      String edgeKey = "${fromPkg}->${normalDep}:${d.alias}:${d.targetPkg}:${d.defaultFeatures}:${d.features.join(',')}"
      if (!activatedEdges.add(edgeKey)) {
        return
      }
      if (d.defaultFeatures) {
        enableFeat(d.targetPkg, 'default')
      }
      for (String f : d.features) {
        enableFeat(d.targetPkg, f)
      }
    }

    private void enableFeat(String pkg, String feat) {
      ensurePkgMaps(pkg)
      if (!ws.workspaceActiveFeatures[pkg].add(feat)) {
        return
      }
      List<Dep> deps = ws.crateDeps[pkg] ?: new ArrayList<Dep>()
      if (feat in ws.implicitOptionalFeaturesOf(pkg)) {
        for (Dep d : deps) {
          if (d.optional && d.alias == feat) {
            activateDep(pkg, d, true)
          }
        }
      }
      List<String> tokens = (ws.crateFeatures[pkg] ?: new HashMap<String, List<String>>())[feat]
      if (tokens == null) {
        return
      }
      for (String token : tokens) {
        if (token.startsWith('dep:')) {
          String depAlias = token.substring(4)
          for (Dep d : deps) {
            if (d.alias == depAlias) {
              activateDep(pkg, d, true)
            }
          }
        } else if (token.contains('/')) {
          String[] parts = token.split('/', 2)
          boolean weak = parts[0].endsWith('?')
          String depAlias = weak ? parts[0].substring(0, parts[0].length() - 1) : parts[0]
          if (!weak) {
            if (ws.hasOptionalDepFeature(pkg, depAlias)) {
              enableFeat(pkg, depAlias)
            }
            for (Dep d : deps) {
              if (d.alias == depAlias) {
                activateDep(pkg, d, true)
                enableFeat(d.targetPkg, parts[1])
              }
            }
          } else {
            weakFeatures[pkg].computeIfAbsent(depAlias, { new LinkedHashSet<String>() }).add(parts[1])
            for (Dep d : new ArrayList<Dep>(activeDeps[pkg])) {
              if (d.alias == depAlias) {
                enableFeat(d.targetPkg, parts[1])
              }
            }
          }
        } else {
          enableFeat(pkg, token)
        }
      }
    }
  }

  /** Returns the dependency of this line, or null if the target is not a workspace crate. */
  private Dep parseDep(File memberDir, String line) {
    if (!line.contains('=')) {
      return null
    }
    String[] kv = line.split('=', 2)
    String alias = kv[0].trim()
    String rhs = kv[1].trim()
    boolean fromWorkspace = (rhs =~ /\bworkspace\s*=\s*true\b/).find()
    String targetPkg = null
    String packageName = firstGroup(rhs, /package\s*=\s*"([^"]+)"/)
    String path = firstGroup(rhs, /path\s*=\s*"([^"]+)"/)
    if (packageName != null && crateDir.containsKey(packageName)) {
      targetPkg = packageName
    } else if (path != null) {
      targetPkg = dirToPkg[new File(memberDir, path).canonicalPath]
    } else if (fromWorkspace && workspaceDeps.containsKey(alias)) {
      targetPkg = workspaceDeps[alias].pkg
    }
    if (targetPkg == null || !crateDir.containsKey(targetPkg)) {
      return null
    }
    WorkspaceDep shared = fromWorkspace ? workspaceDeps[alias] : null
    String memberDefaultFeatures = firstGroup(rhs, /\bdefault-features\s*=\s*(true|false)\b/)
    boolean defaultFeatures = memberDefaultFeatures != null
        ? memberDefaultFeatures == 'true'
        : (shared == null || shared.defaultFeatures)
    return new Dep(
        alias: alias,
        targetPkg: targetPkg,
        optional: (rhs =~ /\boptional\s*=\s*true\b/).find(),
        defaultFeatures: defaultFeatures,
        features: (featureArray(rhs) + (shared == null ? new ArrayList<String>() : shared.features)).unique())
  }

  private void visitTopo(String pkg, Set<String> visited) {
    if (!visited.add(pkg)) {
      return
    }
    crateClosure[pkg].toList().sort().each { String dep ->
      if (dep != pkg && crateDir.containsKey(dep)) {
        visitTopo(dep, visited)
      }
    }
    topoOrder.add(pkg)
  }

  /** Finds the workspace crates that one crate depends on, with the cargo feature rules. */
  private static class ClosureResolver {
    private final CargoWorkspace ws
    private final String rootPkg
    private final String onlyFeatures
    private final Map<String, Set<String>> unifiedFeatures
    private final Set<String> activeCrates = new LinkedHashSet<>()
    private final Set<String> enabledFeatures = new LinkedHashSet<>()
    private final Set<String> activatedEdges = new LinkedHashSet<>()
    private final Map<String, Set<Dep>> activeDeps = new LinkedHashMap<>()
    private final Map<String, Map<String, Set<String>>> weakFeatures = new LinkedHashMap<>()

    ClosureResolver(
        CargoWorkspace ws, String rootPkg, String onlyFeatures, Map<String, Set<String>> unifiedFeatures) {
      this.ws = ws
      this.rootPkg = rootPkg
      this.onlyFeatures = onlyFeatures
      this.unifiedFeatures = unifiedFeatures
    }

    Set<String> resolve() {
      activateCrate(rootPkg)
      return activeCrates
    }

    private void activateCrate(String pkg) {
      if (!activeCrates.add(pkg)) {
        return
      }
      for (Dep d : (ws.crateDeps[pkg] ?: new ArrayList<Dep>())) {
        if (!d.optional) {
          activateEdge(pkg, d, true)
        }
      }
      for (Dep d : (ws.crateBuildDeps[pkg] ?: new ArrayList<Dep>())) {
        if (!d.optional) {
          activateEdge(pkg, d, false)
        }
      }
      if (unifiedFeatures != null) {
        for (String f : (unifiedFeatures[pkg] ?: Collections.<String>emptySet())) {
          enableFeature(pkg, f)
        }
      }
      if (pkg != rootPkg) {
        return
      }
      for (Dep d : (ws.crateDevDeps[pkg] ?: new ArrayList<Dep>())) {
        if (!d.optional) {
          activateEdge(pkg, d, false)
        }
      }
      if (onlyFeatures != null) {
        for (String raw : onlyFeatures.split(/[,\s]+/)) {
          String f = raw.trim()
          if (!f.isEmpty()) {
            enableFeature(pkg, f)
          }
        }
      } else {
        enableFeature(pkg, 'default')
        for (String f : (ws.crateTestRequiredFeatures[pkg] ?: new ArrayList<String>())) {
          enableFeature(pkg, f)
        }
      }
    }

    private void activateEdge(String fromPkg, Dep d, boolean normalDep) {
      if (normalDep) {
        Set<Dep> active = activeDeps.computeIfAbsent(fromPkg, { new LinkedHashSet<Dep>() })
        if (active.add(d)) {
          Set<String> waiting = weakFeatures[fromPkg]?.get(d.alias)
          if (waiting != null) {
            for (String wf : new ArrayList<String>(waiting)) {
              enableFeature(d.targetPkg, wf)
            }
          }
        }
      }
      String edgeKey = "${fromPkg}->${normalDep}:${d.alias}:${d.targetPkg}:${d.defaultFeatures}:${d.features.join(',')}"
      if (!activatedEdges.add(edgeKey)) {
        return
      }
      activateCrate(d.targetPkg)
      if (d.defaultFeatures) {
        enableFeature(d.targetPkg, 'default')
      }
      for (String f : d.features) {
        enableFeature(d.targetPkg, f)
      }
    }

    private void enableFeature(String pkg, String feature) {
      activateCrate(pkg)
      if (!enabledFeatures.add("${pkg}:${feature}".toString())) {
        return
      }
      List<Dep> normalDeps = ws.crateDeps[pkg] ?: new ArrayList<Dep>()
      if (feature in ws.implicitOptionalFeaturesOf(pkg)) {
        for (Dep d : normalDeps) {
          if (d.optional && d.alias == feature) {
            activateEdge(pkg, d, true)
          }
        }
      }
      List<String> tokens = (ws.crateFeatures[pkg] ?: new HashMap<String, List<String>>())[feature]
      if (tokens == null) {
        return
      }
      for (String token : tokens) {
        if (token.startsWith('dep:')) {
          String depAlias = token.substring(4)
          for (Dep d : normalDeps) {
            if (d.alias == depAlias) {
              activateEdge(pkg, d, true)
            }
          }
        } else if (token.contains('/')) {
          String[] parts = token.split('/', 2)
          boolean weak = parts[0].endsWith('?')
          String depAlias = weak ? parts[0].substring(0, parts[0].length() - 1) : parts[0]
          if (!weak) {
            if (ws.hasOptionalDepFeature(pkg, depAlias)) {
              enableFeature(pkg, depAlias)
            }
            for (Dep d : normalDeps) {
              if (d.alias == depAlias) {
                activateEdge(pkg, d, true)
                enableFeature(d.targetPkg, parts[1])
              }
            }
            for (Dep d : (ws.crateBuildDeps[pkg] ?: new ArrayList<Dep>())) {
              if (d.alias == depAlias) {
                activateEdge(pkg, d, false)
                enableFeature(d.targetPkg, parts[1])
              }
            }
          } else {
            weakFeatures.computeIfAbsent(pkg, { new LinkedHashMap<String, Set<String>>() })
                .computeIfAbsent(depAlias, { new LinkedHashSet<String>() })
                .add(parts[1])
            for (Dep d : new ArrayList<Dep>(activeDeps[pkg] ?: Collections.<Dep>emptySet())) {
              if (d.alias == depAlias) {
                enableFeature(d.targetPkg, parts[1])
              }
            }
          }
        } else {
          enableFeature(pkg, token)
        }
      }
    }
  }
}
