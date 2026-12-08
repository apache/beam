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
package org.apache.beam.sdk.schemas.transforms.providers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class StringCompilerTest {

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  public static final String SQUARE_SOURCE =
      "import java.util.function.Function;"
          + "public class Square implements Function<Integer, Integer> {"
          + "  public Integer apply(Integer x) { return x * x; }"
          + "}";

  public static final String ROW_IDENTITY_SOURCE =
      "import java.util.function.Function;\n"
          + "import org.apache.beam.sdk.values.Row;\n"
          + "public class RowIdentity implements Function<Row, Row> {\n"
          + "  public Row apply(Row row) { return row; }\n"
          + "}";

  @Test
  public void testGetClass() throws Exception {
    Class<?> clazz = StringCompiler.getClass("Square", SQUARE_SOURCE);
    assertTrue(Function.class.isAssignableFrom(clazz));
    assertEquals("Square", clazz.getSimpleName());
  }

  @Test
  public void testGetInstance() throws Exception {
    Function<Integer, Integer> square =
        (Function<Integer, Integer>) StringCompiler.getInstance("Square", SQUARE_SOURCE);
    assertEquals(4, (int) square.apply(2));
  }

  @Test
  public void testGuessExpressionType() throws Exception {
    assertEquals(
        double.class,
        StringCompiler.guessExpressionType(
            "a+b", ImmutableMap.of("a", int.class, "b", double.class)));
    assertEquals(
        double.class,
        StringCompiler.guessExpressionType(
            "a > 0 ? a : b", ImmutableMap.of("a", int.class, "b", double.class)));
    assertEquals(
        double.class,
        StringCompiler.guessExpressionType("a * Math.random()", ImmutableMap.of("a", int.class)));
    assertEquals(
        int.class,
        StringCompiler.guessExpressionType("(int) a", ImmutableMap.of("a", double.class)));
    assertEquals(
        long.class,
        StringCompiler.guessExpressionType(
            "a.getInt64(\"foo\")+b", ImmutableMap.of("a", Row.class, "b", int.class)));
  }

  @Test
  public void testBuildClasspathFromPathingJar() throws Exception {
    File folder = tmp.newFolder("pathing_test");
    File dep1 = new File(folder, "dep1.jar");
    File dep2 = new File(folder, "dep2.jar");
    try (JarOutputStream os1 = new JarOutputStream(new FileOutputStream(dep1), new Manifest());
        JarOutputStream os2 = new JarOutputStream(new FileOutputStream(dep2), new Manifest())) {}

    Manifest pathingManifest = new Manifest();
    pathingManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    // Mix file: URL with absolute path and relative path
    pathingManifest
        .getMainAttributes()
        .put(Attributes.Name.CLASS_PATH, "file:" + dep1.getAbsolutePath() + " " + dep2.getName());

    File pathingJar = new File(folder, "pathing.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(pathingJar), pathingManifest)) {}

    List<File> cp = StringCompiler.buildClasspathFiles(null, pathingJar.getAbsolutePath());
    assertTrue(
        "Manifest-only pathing jar should be omitted after expansion",
        !cp.contains(pathingJar.getAbsoluteFile()));
    assertTrue("Should resolve dep1 via file: URL", cp.contains(dep1.getAbsoluteFile()));
    assertTrue("Should resolve dep2 via relative path", cp.contains(dep2.getAbsoluteFile()));
  }

  @Test
  public void testBuildClasspathIncludesRowAndStringCompiler() throws Exception {
    List<File> cp = StringCompiler.buildClasspathFiles(null, "");
    // Code source of Row and StringCompiler must be included even with empty java.class.path
    URL rowLocation = Row.class.getProtectionDomain().getCodeSource().getLocation();
    URL compilerLocation = StringCompiler.class.getProtectionDomain().getCodeSource().getLocation();
    if (rowLocation != null) {
      File rowFile = new File(rowLocation.toURI()).getAbsoluteFile();
      assertTrue("Classpath should include Row.class location: " + rowFile, cp.contains(rowFile));
    }
    if (compilerLocation != null) {
      File compilerFile = new File(compilerLocation.toURI()).getAbsoluteFile();
      assertTrue(
          "Classpath should include StringCompiler.class location: " + compilerFile,
          cp.contains(compilerFile));
    }
  }

  @Test
  public void testCompileRowResolvesRowEvenWhenNotInInitialClasspath() throws Exception {
    File folder = tmp.newFolder("isolated_cp");
    File dummyJar = new File(folder, "dummy.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(dummyJar), new Manifest())) {}

    // When classpath contains only dummy.jar, javac cannot resolve Row and throws CompileException
    assertThrows(
        StringCompiler.CompileException.class,
        () ->
            StringCompiler.getClass(
                "RowIdentity", ROW_IDENTITY_SOURCE, Collections.singletonList(dummyJar)));

    // When classpath is built using buildClasspathFiles, Row.class is automatically resolved
    List<File> expandedClasspath =
        StringCompiler.buildClasspathFiles(null, dummyJar.getAbsolutePath());
    Class<?> clazz = StringCompiler.getClass("RowIdentity", ROW_IDENTITY_SOURCE, expandedClasspath);
    assertNotNull(clazz);
    Function<Row, Row> fn = (Function<Row, Row>) clazz.getDeclaredConstructor().newInstance();
    assertNotNull(fn);
  }

  @Test
  public void testResolveManifestEntryWithEncodedSpacesAndRelativePaths() {
    File parentDir = new File("/base/dir");
    // Percent-encoded relative path
    File f1 = StringCompiler.resolveManifestEntry(parentDir, "my%20lib.jar");
    assertEquals(new File(parentDir, "my lib.jar"), f1);

    // Percent-encoded nested relative path
    File f2 = StringCompiler.resolveManifestEntry(parentDir, "sub%20dir/dep%202.jar");
    assertEquals(new File(parentDir, "sub dir/dep 2.jar"), f2);

    // Percent-encoded file: URL
    File f3 = StringCompiler.resolveManifestEntry(parentDir, "file:/opt/beam/my%20lib.jar");
    assertEquals(new File("/opt/beam/my lib.jar"), f3);

    // Raw unencoded spaces fallback
    File f4 = StringCompiler.resolveManifestEntry(parentDir, "raw space.jar");
    assertEquals(new File(parentDir, "raw space.jar"), f4);

    // Invalid URI fallback
    File f5 = StringCompiler.resolveManifestEntry(parentDir, ":::invalid-uri:::");
    assertEquals(new File(parentDir, ":::invalid-uri:::"), f5);

    // Root-relative path without scheme
    File f6 = StringCompiler.resolveManifestEntry(parentDir, "/opt/beam/my%20lib.jar");
    assertEquals(new File("/opt/beam/my lib.jar"), f6);

    // Root-relative path with raw space
    File f7 = StringCompiler.resolveManifestEntry(parentDir, "/opt/beam/my lib.jar");
    assertEquals(new File("/opt/beam/my lib.jar"), f7);

    // Windows root-relative path with a single leading backslash (\opt\beam\my lib.jar)
    File fRootBackslash = StringCompiler.resolveManifestEntry(parentDir, "\\opt\\beam\\my lib.jar");
    assertEquals(new File("\\opt\\beam\\my lib.jar"), fRootBackslash);

    // Windows drive-letter absolute path with slash
    File f8 = StringCompiler.resolveManifestEntry(parentDir, "C:/opt/beam/my lib.jar");
    assertEquals(new File("C:/opt/beam/my lib.jar"), f8);

    // Windows drive-letter absolute path with encoded space
    File f9 = StringCompiler.resolveManifestEntry(parentDir, "C:/opt/beam/my%20lib.jar");
    assertEquals(new File("C:/opt/beam/my lib.jar"), f9);

    // Windows drive-letter absolute path with backslash
    File f10 = StringCompiler.resolveManifestEntry(parentDir, "C:\\opt\\beam\\my lib.jar");
    assertEquals(new File("C:\\opt\\beam\\my lib.jar"), f10);

    // Windows file: URL with drive letter
    File f11 = StringCompiler.resolveManifestEntry(parentDir, "file:/C:/opt/beam/my%20lib.jar");
    assertEquals(new File("C:/opt/beam/my lib.jar"), f11);

    // Windows drive-relative path without slash (e.g. C:folder/dep.jar) must NOT be treated as
    // absolute
    File f12 = StringCompiler.resolveManifestEntry(parentDir, "C:folder/dep.jar");
    assertEquals(new File(parentDir, "C:folder/dep.jar"), f12);

    // UNC path must NOT be resolved against parentDir
    File f13 = StringCompiler.resolveManifestEntry(parentDir, "\\\\server\\share\\dep.jar");
    assertEquals(new File("\\\\server\\share\\dep.jar"), f13);

    // Null and empty entry handling
    assertNull(StringCompiler.resolveManifestEntry(parentDir, null));
    assertNull(StringCompiler.resolveManifestEntry(parentDir, ""));

    // Null parentDir with relative entry
    File f14 = StringCompiler.resolveManifestEntry(null, "my%20lib.jar");
    assertEquals(new File("my lib.jar"), f14);
  }

  @Test
  public void testBuildClasspathWithPercentEncodedSpacesInManifest() throws Exception {
    File folder = tmp.newFolder("folder with spaces");
    File dep = new File(folder, "dep with spaces.jar");
    try (JarOutputStream os = new JarOutputStream(new FileOutputStream(dep), new Manifest())) {}

    Manifest pathingManifest = new Manifest();
    pathingManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    // Class-Path attribute with percent-encoded relative URL per JAR spec
    pathingManifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, "dep%20with%20spaces.jar");

    File pathingJar = new File(folder, "pathing.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(pathingJar), pathingManifest)) {}

    List<File> cp = StringCompiler.buildClasspathFiles(null, pathingJar.getAbsolutePath());
    assertTrue(
        "Should resolve percent-encoded dep with spaces", cp.contains(dep.getAbsoluteFile()));
  }

  @Test
  public void testBuildClasspathURLClassLoaderNormalPath() throws Exception {
    File folder = tmp.newFolder("ucl_normal");
    File childJar = new File(folder, "child.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(childJar), new Manifest())) {}

    Manifest parentManifest = new Manifest();
    parentManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    parentManifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, "child.jar");

    File parentJar = new File(folder, "parent.jar");
    createJarWithEntry(parentJar, parentManifest, "Dummy.class");

    try (URLClassLoader ucl = new URLClassLoader(new URL[] {parentJar.toURI().toURL()})) {
      List<File> cp = StringCompiler.buildClasspathFiles(ucl, "");
      assertTrue(
          "Should contain parent.jar from URLClassLoader",
          cp.contains(parentJar.getAbsoluteFile()));
      assertTrue(
          "Should expand child.jar from manifest in URLClassLoader",
          cp.contains(childJar.getAbsoluteFile()));
    }
  }

  @Test
  public void testBuildClasspathURLClassLoaderFallbackPath() throws Exception {
    // Create folder with space so that a raw file URL with unencoded space throws
    // URISyntaxException in url.toURI()
    File folder = tmp.newFolder("ucl fallback space");
    File childJar = new File(folder, "child.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(childJar), new Manifest())) {}

    Manifest parentManifest = new Manifest();
    parentManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    parentManifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, "child.jar");

    File parentJar = new File(folder, "parent.jar");
    createJarWithEntry(parentJar, parentManifest, "Dummy.class");

    // Construct a URL with unescaped space to intentionally trigger URISyntaxException in
    // url.toURI()
    URL unescapedUrl = new URL("file", "", parentJar.getAbsolutePath());
    assertThrows(Exception.class, unescapedUrl::toURI);

    try (URLClassLoader ucl = new URLClassLoader(new URL[] {unescapedUrl})) {
      List<File> cp = StringCompiler.buildClasspathFiles(ucl, "");
      assertTrue(
          "Should contain parent.jar via fallback", cp.contains(parentJar.getAbsoluteFile()));
      assertTrue(
          "Should expand child.jar from manifest via fallback",
          cp.contains(childJar.getAbsoluteFile()));
    }
  }

  @Test
  public void testBuildClasspathCyclicManifestReferences() throws Exception {
    File folder = tmp.newFolder("cyclic_test");
    File cycleA = new File(folder, "cycleA.jar");
    File cycleB = new File(folder, "cycleB.jar");

    Manifest manifestA = new Manifest();
    manifestA.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    manifestA.getMainAttributes().put(Attributes.Name.CLASS_PATH, "cycleB.jar");

    Manifest manifestB = new Manifest();
    manifestB.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    manifestB.getMainAttributes().put(Attributes.Name.CLASS_PATH, "cycleA.jar");

    createJarWithEntry(cycleA, manifestA, "DummyA.class");
    createJarWithEntry(cycleB, manifestB, "DummyB.class");

    List<File> cp = StringCompiler.buildClasspathFiles(null, cycleA.getAbsolutePath());
    assertTrue("Should contain cycleA.jar", cp.contains(cycleA.getAbsoluteFile()));
    assertTrue(
        "Should contain cycleB.jar without infinite loop", cp.contains(cycleB.getAbsoluteFile()));
  }

  @Test
  public void testBuildClasspathDeduplication() throws Exception {
    File folder = tmp.newFolder("dedup_test");
    File dep = new File(folder, "dep.jar");
    try (JarOutputStream os = new JarOutputStream(new FileOutputStream(dep), new Manifest())) {}

    Manifest pathingManifest = new Manifest();
    pathingManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    // Duplicate references in manifest
    pathingManifest
        .getMainAttributes()
        .put(Attributes.Name.CLASS_PATH, "dep.jar dep.jar file:" + dep.getAbsolutePath());

    File pathingJar = new File(folder, "pathing.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(pathingJar), pathingManifest)) {}

    // Pass duplicate in classPathProperty as well
    String classPathProp =
        pathingJar.getAbsolutePath()
            + File.pathSeparator
            + dep.getAbsolutePath()
            + File.pathSeparator
            + pathingJar.getAbsolutePath();

    List<File> cp = StringCompiler.buildClasspathFiles(null, classPathProp);
    assertEquals(
        "dep.jar should appear exactly once in classpath",
        1,
        Collections.frequency(cp, dep.getAbsoluteFile()));
    assertTrue(
        "Manifest-only pathing.jar should be omitted from classpath",
        !cp.contains(pathingJar.getAbsoluteFile()));
  }

  @Test
  public void testAddResourceLocation() throws Exception {
    File folder = tmp.newFolder("res_loc");
    File childJar = new File(folder, "child.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(childJar), new Manifest())) {}

    Manifest parentManifest = new Manifest();
    parentManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    parentManifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, "child.jar");

    File parentJar = new File(folder, "parent.jar");
    createJarWithEntry(parentJar, parentManifest, "Dummy.class");

    URL resourceUrl = new URL("jar:" + parentJar.toURI().toURL() + "!/dummy/resource.txt");
    ClassLoader customClassLoader =
        new ClassLoader(null) {
          @Override
          public URL getResource(String name) {
            if ("dummy/resource.txt".equals(name)) {
              return resourceUrl;
            }
            return null;
          }
        };

    Set<File> cp = new LinkedHashSet<>();
    Set<File> visitedJars = new HashSet<>();
    StringCompiler.addResourceLocation(customClassLoader, "dummy/resource.txt", cp, visitedJars);

    assertTrue(
        "Classpath should contain parent.jar from resource location",
        cp.contains(parentJar.getAbsoluteFile()));
    assertTrue(
        "Classpath should contain expanded child.jar from manifest",
        cp.contains(childJar.getAbsoluteFile()));
  }

  @Test
  public void testResolveManifestEntryFileUrlWithNullParent() {
    File f1 = StringCompiler.resolveManifestEntry(null, "file:/C:/opt/beam/my%20lib.jar");
    assertEquals(new File("C:/opt/beam/my lib.jar"), f1);

    File f2 = StringCompiler.resolveManifestEntry(null, "file:/opt/beam/my%20lib.jar");
    assertEquals(new File("/opt/beam/my lib.jar"), f2);

    File f3 = StringCompiler.resolveManifestEntry(null, "file:/C:/opt/beam/raw space.jar");
    assertEquals(new File("C:/opt/beam/raw space.jar"), f3);
  }

  @Test
  public void testCompilePrismPathingJarWithBracketsAndColons() throws Exception {
    // Skip on Windows where ':' is illegal in directory names on the filesystem
    org.junit.Assume.assumeFalse(
        System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win"));

    // Simulate PrismRunner / boot.go staging path containing '[', ']', and ':'
    Path prismStagedDir =
        tmp.getRoot().toPath().resolve("job-001[BeamApp-yaml]_external_1beam:env:docker:v1/staged");
    Files.createDirectories(prismStagedDir);

    File helperJar = prismStagedDir.resolve("prism-helper.jar").toFile();
    compileClassToJar(
        "org.apache.beam.prism.test.PrismHelper",
        "org/apache/beam/prism/test/PrismHelper.java",
        "package org.apache.beam.prism.test;\n"
            + "import org.apache.beam.sdk.values.Row;\n"
            + "public class PrismHelper {\n"
            + "  public static String describe(Row row) { return \"row:\" + row.getFieldCount(); }\n"
            + "}\n",
        helperJar);

    // Build pathing.jar identically to sdks/java/container/pathingjar.go:
    // unencoded "Class-Path: file:" + path
    Manifest pathingManifest = new Manifest();
    pathingManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    pathingManifest
        .getMainAttributes()
        .put(Attributes.Name.CLASS_PATH, "file:" + helperJar.getAbsolutePath());

    File pathingJar = tmp.newFile("pathing.jar");
    try (JarOutputStream os =
        new JarOutputStream(new FileOutputStream(pathingJar), pathingManifest)) {}

    List<File> cp = StringCompiler.buildClasspathFiles(null, pathingJar.getAbsolutePath());
    assertTrue(
        "Expanded staged helper jar with brackets and colons should be included",
        cp.contains(helperJar.getAbsoluteFile()));
    assertTrue(
        "Manifest-only pathing.jar should be excluded so javac does not fail parsing unencoded URI",
        !cp.contains(pathingJar.getAbsoluteFile()));

    String udfSource =
        "import java.util.function.Function;\n"
            + "import org.apache.beam.sdk.values.Row;\n"
            + "import org.apache.beam.prism.test.PrismHelper;\n"
            + "public class PrismUdf implements Function<Row, String> {\n"
            + "  public String apply(Row row) { return PrismHelper.describe(row); }\n"
            + "}\n";

    try (URLClassLoader runtimeCl =
        new URLClassLoader(
            new URL[] {helperJar.toURI().toURL()}, StringCompiler.class.getClassLoader())) {
      ClassLoader prevCl = Thread.currentThread().getContextClassLoader();
      Thread.currentThread().setContextClassLoader(runtimeCl);
      try {
        Class<?> compiled = StringCompiler.getClass("PrismUdf", udfSource, cp);
        assertNotNull(compiled);
        @SuppressWarnings("unchecked")
        Function<Row, String> fn =
            (Function<Row, String>) compiled.getDeclaredConstructor().newInstance();
        Row row =
            Row.withSchema(org.apache.beam.sdk.schemas.Schema.builder().addInt32Field("a").build())
                .addValue(1)
                .build();
        assertEquals("row:1", fn.apply(row));
      } finally {
        Thread.currentThread().setContextClassLoader(prevCl);
      }
    }
  }

  @Test
  public void testBuildClasspathAndCompileWithParentAndCustomClassLoaders() throws Exception {
    org.junit.Assume.assumeFalse(
        System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win"));

    Path base = tmp.getRoot().toPath().resolve("cl_chain[1]:v1");
    Path dirA = base.resolve("dep_a[1]:v1");
    Path dirB = base.resolve("dep_b[2]:v1");
    Files.createDirectories(dirA);
    Files.createDirectories(dirB);

    File jarA = dirA.resolve("helper-a.jar").toFile();
    File jarB = dirB.resolve("helper-b.jar").toFile();

    compileClassToJar(
        "org.apache.beam.cltest.HelperA",
        "org/apache/beam/cltest/HelperA.java",
        "package org.apache.beam.cltest;\n"
            + "public class HelperA { public static int val() { return 10; } }\n",
        jarA);
    compileClassToJar(
        "org.apache.beam.cltest.HelperB",
        "org/apache/beam/cltest/HelperB.java",
        "package org.apache.beam.cltest;\n"
            + "public class HelperB { public static int val() { return 32; } }\n",
        jarB);

    // Parent URLClassLoader has jarA; custom non-URLClassLoader child exposes jarB via
    // findResources
    try (URLClassLoader parentUcl =
            new URLClassLoader(
                new URL[] {jarA.toURI().toURL()}, StringCompiler.class.getClassLoader());
        URLClassLoader hiddenChildUcl =
            new URLClassLoader(new URL[] {jarB.toURI().toURL()}, null)) {
      ClassLoader customChildCl =
          new ClassLoader(parentUcl) {
            @Override
            protected URL findResource(String name) {
              return hiddenChildUcl.findResource(name);
            }

            @Override
            protected java.util.Enumeration<URL> findResources(String name) throws IOException {
              return hiddenChildUcl.findResources(name);
            }

            @Override
            protected Class<?> findClass(String name) throws ClassNotFoundException {
              String path = name.replace('.', '/') + ".class";
              URL res = hiddenChildUcl.findResource(path);
              if (res == null) {
                throw new ClassNotFoundException(name);
              }
              try (java.io.InputStream is = res.openStream()) {
                byte[] bytes = is.readAllBytes();
                return defineClass(name, bytes, 0, bytes.length);
              } catch (IOException e) {
                throw new ClassNotFoundException(name, e);
              }
            }
          };

      List<File> cp = StringCompiler.buildClasspathFiles(customChildCl, "");
      assertTrue("Should walk parent URLClassLoader for jarA", cp.contains(jarA.getAbsoluteFile()));
      assertTrue(
          "Should discover non-Row staged jarB from custom ClassLoader",
          cp.contains(jarB.getAbsoluteFile()));

      // Also test end-to-end StringCompiler.getClass(name, source) using Thread context ClassLoader
      String udfSource =
          "import java.util.function.Function;\n"
              + "import org.apache.beam.sdk.values.Row;\n"
              + "import org.apache.beam.cltest.HelperA;\n"
              + "import org.apache.beam.cltest.HelperB;\n"
              + "public class MultiDepUdf implements Function<Row, Integer> {\n"
              + "  public Integer apply(Row row) { return HelperA.val() + HelperB.val(); }\n"
              + "}\n";

      ClassLoader prevCl = Thread.currentThread().getContextClassLoader();
      Thread.currentThread().setContextClassLoader(customChildCl);
      try {
        @SuppressWarnings("unchecked")
        Function<Row, Integer> fn =
            (Function<Row, Integer>) StringCompiler.getInstance("MultiDepUdf", udfSource);
        assertEquals(Integer.valueOf(42), fn.apply(null));
      } finally {
        Thread.currentThread().setContextClassLoader(prevCl);
      }
    }
  }

  private static void createJarWithEntry(File jarFile, Manifest manifest, String entryName)
      throws IOException {
    try (JarOutputStream os = new JarOutputStream(new FileOutputStream(jarFile), manifest)) {
      os.putNextEntry(new JarEntry(entryName));
      os.write(new byte[] {1});
      os.closeEntry();
    }
  }

  private void compileClassToJar(String fqn, String relSourcePath, String source, File targetJar)
      throws Exception {
    Path workDir = tmp.newFolder("helper_build_" + fqn.replace('.', '_')).toPath();
    Path srcFile = workDir.resolve("src").resolve(relSourcePath);
    Path outDir = workDir.resolve("out");
    Files.createDirectories(srcFile.getParent());
    Files.createDirectories(outDir);
    Files.write(srcFile, source.getBytes(StandardCharsets.UTF_8));

    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    try (javax.tools.StandardJavaFileManager sfm =
        compiler.getStandardFileManager(null, null, null)) {
      sfm.setLocation(
          javax.tools.StandardLocation.CLASS_PATH,
          StringCompiler.buildClasspathFiles(
              StringCompilerTest.class.getClassLoader(), System.getProperty("java.class.path")));
      sfm.setLocation(
          javax.tools.StandardLocation.CLASS_OUTPUT, Collections.singletonList(outDir.toFile()));
      boolean ok =
          compiler
              .getTask(
                  null,
                  sfm,
                  null,
                  null,
                  null,
                  sfm.getJavaFileObjectsFromFiles(Collections.singletonList(srcFile.toFile())))
              .call();
      assertTrue("Helper compilation should succeed for " + fqn, ok);
    }

    String relClassPath = fqn.replace('.', '/') + ".class";
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(targetJar), manifest)) {
      jos.putNextEntry(new JarEntry(relClassPath));
      jos.write(Files.readAllBytes(outDir.resolve(relClassPath)));
      jos.closeEntry();
    }
  }
}
