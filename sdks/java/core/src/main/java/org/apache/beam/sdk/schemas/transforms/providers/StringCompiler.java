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

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.security.AccessController;
import java.security.CodeSource;
import java.security.PrivilegedAction;
import java.security.ProtectionDomain;
import java.security.SecureClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.jar.Attributes;
import java.util.jar.Manifest;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import javax.annotation.Nullable;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Splitter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StringCompiler {
  private static final Logger LOG = LoggerFactory.getLogger(StringCompiler.class);

  private static final class CachedClasspath {
    private final @Nullable WeakReference<ClassLoader> compilerClassLoader;
    private final @Nullable WeakReference<ClassLoader> contextClassLoader;
    private final @Nullable String javaClassPath;
    private final List<File> files;

    CachedClasspath(
        @Nullable ClassLoader compilerClassLoader,
        @Nullable ClassLoader contextClassLoader,
        @Nullable String javaClassPath,
        List<File> files) {
      this.compilerClassLoader =
          compilerClassLoader != null ? new WeakReference<>(compilerClassLoader) : null;
      this.contextClassLoader =
          contextClassLoader != null ? new WeakReference<>(contextClassLoader) : null;
      this.javaClassPath = javaClassPath;
      this.files = Collections.unmodifiableList(new ArrayList<>(files));
    }

    boolean matches(
        @Nullable ClassLoader compilerCl,
        @Nullable ClassLoader contextCl,
        @Nullable String currentJavaClassPath) {
      return Objects.equals(javaClassPath, currentJavaClassPath)
          && matchesRef(compilerClassLoader, compilerCl)
          && matchesRef(contextClassLoader, contextCl);
    }

    private static boolean matchesRef(
        @Nullable WeakReference<ClassLoader> ref, @Nullable ClassLoader loader) {
      return ref == null ? loader == null : loader != null && ref.get() == loader;
    }
  }

  private static final Object CLASSPATH_LOCK = new Object();
  private static volatile @Nullable CachedClasspath cachedClasspath;

  private static List<File> getClasspathFiles() {
    ClassLoader compilerCl = StringCompiler.class.getClassLoader();
    if (compilerCl == null) {
      compilerCl = ClassLoader.getSystemClassLoader();
    }
    ClassLoader contextCl = Thread.currentThread().getContextClassLoader();
    String javaClassPath = System.getProperty("java.class.path");

    CachedClasspath snapshot = cachedClasspath;
    if (snapshot != null && snapshot.matches(compilerCl, contextCl, javaClassPath)) {
      return snapshot.files;
    }

    synchronized (CLASSPATH_LOCK) {
      javaClassPath = System.getProperty("java.class.path");
      snapshot = cachedClasspath;
      if (snapshot != null && snapshot.matches(compilerCl, contextCl, javaClassPath)) {
        return snapshot.files;
      }
      List<ClassLoader> roots = new ArrayList<>();
      roots.add(compilerCl);
      if (contextCl != null && contextCl != compilerCl) {
        roots.add(contextCl);
      }
      List<File> files = buildClasspathFiles(roots, javaClassPath);
      cachedClasspath = new CachedClasspath(compilerCl, contextCl, javaClassPath, files);
      return cachedClasspath.files;
    }
  }

  @VisibleForTesting
  static List<File> buildClasspathFiles(
      @Nullable ClassLoader cl, @Nullable String classPathProperty) {
    List<ClassLoader> roots = cl != null ? Collections.singletonList(cl) : Collections.emptyList();
    return buildClasspathFiles(roots, classPathProperty);
  }

  private static List<File> buildClasspathFiles(
      List<ClassLoader> rootLoaders, @Nullable String classPathProperty) {
    Set<File> cp = new LinkedHashSet<>();
    Set<File> visitedJars = new HashSet<>();

    if (classPathProperty != null) {
      for (String entry :
          Splitter.on(File.pathSeparator).omitEmptyStrings().split(classPathProperty)) {
        addClasspathEntry(new File(entry), cp, visitedJars);
      }
    }

    Set<ClassLoader> visitedLoaders = new HashSet<>();
    for (ClassLoader root : rootLoaders) {
      for (ClassLoader cur = root; cur != null && visitedLoaders.add(cur); cur = cur.getParent()) {
        if (cur instanceof URLClassLoader) {
          for (URL url : ((URLClassLoader) cur).getURLs()) {
            File file = urlToFile(url);
            if (file != null) {
              addClasspathEntry(file, cp, visitedJars);
            }
          }
        }
      }

      addManifestLocations(root, cp, visitedJars);
      addResourceLocation(root, "org/apache/beam/sdk/values/Row.class", cp, visitedJars);
      addResourceLocation(
          root,
          "org/apache/beam/sdk/schemas/transforms/providers/StringCompiler.class",
          cp,
          visitedJars);
    }

    addClassLocation(Row.class, cp, visitedJars);
    addClassLocation(StringCompiler.class, cp, visitedJars);

    return new ArrayList<>(cp);
  }

  private static void addClasspathEntry(File file, Set<File> cp, Set<File> visitedJars) {
    if (!file.exists()) {
      return;
    }
    if (file.isDirectory()) {
      cp.add(file.getAbsoluteFile());
      return;
    }
    if (!file.isFile()) {
      return;
    }
    if (!isJarFile(file)) {
      cp.add(file.getAbsoluteFile());
      return;
    }

    File canonicalJar;
    try {
      canonicalJar = file.getCanonicalFile();
    } catch (IOException e) {
      canonicalJar = file.getAbsoluteFile();
    }
    if (!visitedJars.add(canonicalJar)) {
      return;
    }

    try (ZipFile zipFile = new ZipFile(file)) {
      ZipEntry manifestEntry = zipFile.getEntry("META-INF/MANIFEST.MF");
      if (manifestEntry != null) {
        try (InputStream is = zipFile.getInputStream(manifestEntry)) {
          if (is != null) {
            Manifest manifest = new Manifest(is);
            String classPathAttr =
                manifest.getMainAttributes().getValue(Attributes.Name.CLASS_PATH);
            if (classPathAttr != null) {
              // Manifest-only pathing JARs (such as container boot.go's pathing.jar) have no
              // classes of their own; omit them once expanded so javac does not re-parse their
              // Class-Path attribute (which can contain unencoded characters like '[' and ']').
              if (hasContentEntries(zipFile)) {
                cp.add(file.getAbsoluteFile());
              }
              for (String part :
                  Splitter.onPattern("\\s+").omitEmptyStrings().split(classPathAttr)) {
                File targetFile = resolveManifestEntry(file.getParentFile(), part);
                if (targetFile != null) {
                  addClasspathEntry(targetFile, cp, visitedJars);
                }
              }
              return;
            }
          }
        }
      }
    } catch (IOException exn) {
      LOG.warn("Failed to read manifest from jar: {}", file, exn);
    }

    cp.add(file.getAbsoluteFile());
  }

  private static boolean hasContentEntries(ZipFile zipFile) {
    Enumeration<? extends ZipEntry> entries = zipFile.entries();
    while (entries.hasMoreElements()) {
      ZipEntry entry = entries.nextElement();
      if (entry.isDirectory()) {
        continue;
      }
      String name = entry.getName().toUpperCase(Locale.ROOT);
      if (!name.startsWith("META-INF/") || name.startsWith("META-INF/VERSIONS/")) {
        return true;
      }
    }
    return false;
  }

  @VisibleForTesting
  static @Nullable File resolveManifestEntry(@Nullable File parentDir, @Nullable String entry) {
    if (entry == null || entry.isEmpty()) {
      return null;
    }
    try {
      String uriStr = entry;
      if (isWindowsAbsoluteDrivePath(uriStr)) {
        uriStr = "file:///" + uriStr.replace('\\', '/');
      }
      URI uri = URI.create(uriStr);
      String path = uri.getPath();
      if (path != null && !path.isEmpty()) {
        path = stripLeadingSlashBeforeWindowsDrive(path);
        File f = new File(path);
        if (isRootedOrAbsolute(path, f)) {
          return f;
        }
        return parentDir != null ? new File(parentDir, path) : f;
      }
    } catch (IllegalArgumentException e) {
      // Fallback if entry is not a valid URI (e.g. unencoded '[', ']', spaces, or raw Windows
      // path)
    }

    String rawPath = entry;
    if (rawPath.startsWith("file:///")) {
      rawPath = rawPath.substring("file://".length());
    } else if (rawPath.startsWith("file:")) {
      rawPath = rawPath.substring("file:".length());
    }
    rawPath = stripLeadingSlashBeforeWindowsDrive(rawPath);
    File f = new File(rawPath);
    if (isRootedOrAbsolute(rawPath, f)) {
      return f;
    }
    return parentDir != null ? new File(parentDir, rawPath) : f;
  }

  private static String stripLeadingSlashBeforeWindowsDrive(String path) {
    if (path.length() >= 3
        && path.charAt(0) == '/'
        && Character.isLetter(path.charAt(1))
        && path.charAt(2) == ':') {
      return path.substring(1);
    }
    return path;
  }

  private static boolean isRootedOrAbsolute(String path, File f) {
    if (f.isAbsolute()) {
      return true;
    }
    if (!path.isEmpty()) {
      char c0 = path.charAt(0);
      // Leading '/' (Unix root-relative or absolute) or '\' (Windows root-relative or UNC '\\')
      if (c0 == '/' || c0 == '\\') {
        return true;
      }
    }
    return isWindowsAbsoluteDrivePath(path);
  }

  private static boolean isWindowsAbsoluteDrivePath(String path) {
    return path.length() >= 3
        && Character.isLetter(path.charAt(0))
        && path.charAt(1) == ':'
        && (path.charAt(2) == '/' || path.charAt(2) == '\\');
  }

  private static boolean isJarFile(File file) {
    String name = file.getName().toLowerCase(Locale.ROOT);
    return name.endsWith(".jar") || name.endsWith(".zip");
  }

  private static @Nullable File urlToFile(URL url) {
    if (!"file".equalsIgnoreCase(url.getProtocol())) {
      return null;
    }
    try {
      return new File(url.toURI());
    } catch (Exception e) {
      return resolveManifestEntry(null, url.toExternalForm());
    }
  }

  private static void addClassLocation(Class<?> clazz, Set<File> cp, Set<File> visitedJars) {
    try {
      ProtectionDomain pd = clazz.getProtectionDomain();
      if (pd != null) {
        CodeSource cs = pd.getCodeSource();
        if (cs != null && cs.getLocation() != null) {
          File file = urlToFile(cs.getLocation());
          if (file != null) {
            addClasspathEntry(file, cp, visitedJars);
          }
        }
      }
    } catch (Exception e) {
      LOG.debug("Unable to determine code source location for {}", clazz, e);
    }
  }

  private static void addManifestLocations(ClassLoader cl, Set<File> cp, Set<File> visitedJars) {
    try {
      Enumeration<URL> urls = cl.getResources("META-INF/MANIFEST.MF");
      while (urls.hasMoreElements()) {
        addJarResourceUrl(urls.nextElement(), cp, visitedJars);
      }
    } catch (Exception e) {
      LOG.debug("Unable to enumerate manifest locations from {}", cl, e);
    }
  }

  @VisibleForTesting
  static void addResourceLocation(
      ClassLoader cl, String resourcePath, Set<File> cp, Set<File> visitedJars) {
    try {
      URL res = cl.getResource(resourcePath);
      if (res != null) {
        addJarResourceUrl(res, cp, visitedJars);
      }
    } catch (Exception e) {
      LOG.debug("Unable to determine resource location for {}", resourcePath, e);
    }
  }

  private static void addJarResourceUrl(URL res, Set<File> cp, Set<File> visitedJars) {
    if ("jar".equalsIgnoreCase(res.getProtocol())) {
      String path = res.getPath();
      int bang = path.indexOf("!/");
      if (bang != -1) {
        String jarPath = path.substring(0, bang);
        File jarFile = resolveManifestEntry(null, jarPath);
        if (jarFile != null) {
          addClasspathEntry(jarFile, cp, visitedJars);
        }
      }
    }
  }

  public static class CompileException extends Exception {
    private final DiagnosticCollector<?> diagnostics;

    public CompileException(DiagnosticCollector<?> diagnostics) {
      super(diagnostics.getDiagnostics().toString());
      this.diagnostics = diagnostics;
    }

    public DiagnosticCollector<?> getDiagnostics() {
      return diagnostics;
    }
  }

  // TODO(XXX): swap args?
  public static <T> Class<T> getClass(String name, String source)
      throws CompileException, ClassNotFoundException {
    return getClass(name, source, getClasspathFiles());
  }

  @VisibleForTesting
  static <T> Class<T> getClass(String name, String source, List<File> classpath)
      throws CompileException, ClassNotFoundException {
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    StandardJavaFileManager standardManager = compiler.getStandardFileManager(null, null, null);
    try {
      standardManager.setLocation(StandardLocation.CLASS_PATH, classpath);
    } catch (IOException e) {
      try {
        standardManager.close();
      } catch (IOException suppressed) {
        e.addSuppressed(suppressed);
      }
      throw new RuntimeException("Failed to configure compiler classpath", e);
    }

    try (InMemoryFileManager fileManager = new InMemoryFileManager(standardManager)) {
      DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
      JavaCompiler.CompilationTask task =
          compiler.getTask(
              null,
              fileManager,
              diagnostics,
              null,
              null,
              Collections.singletonList(new InMemoryFileManager.InputJavaFileObject(name, source)));
      boolean result = task.call();
      if (!result) {
        throw new CompileException(diagnostics);
      } else {
        return (Class<T>) fileManager.getClassLoader().loadClass(name);
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to close compiler file manager", e);
    }
  }

  public static Object getInstance(String name, String source)
      throws CompileException, ReflectiveOperationException {
    return getClass(name, source).getDeclaredConstructor().newInstance();
  }

  public static Type guessExpressionType(String expression, Map<String, Type> inputTypes)
      throws StringCompiler.CompileException, ClassNotFoundException {

    String expectedError = "cannot be converted to __TypeGuesserHelper__.BadReturnType";

    try {
      StringCompiler.getClass(
          "__TypeGuesserHelper__", typeGuesserSource(expression, inputTypes, "BadReturnType"));
      // Must have returned null.
      return Void.class;
    } catch (StringCompiler.CompileException exn) {
      // Use the error message to derive the actual type.
      for (Diagnostic<?> d : exn.getDiagnostics().getDiagnostics()) {
        String msg = d.getMessage(Locale.ROOT);
        int expectedErrorIndex = msg.indexOf(expectedError);
        if (expectedErrorIndex != -1) {
          String typeSource =
              msg.substring(
                  1 + "incompatible types: ".length() + msg.lastIndexOf('\n', expectedErrorIndex),
                  expectedErrorIndex);
          Class<?> clazz =
              StringCompiler.getClass(
                  "__TypeGuesserHelper__", typeGuesserSource(expression, inputTypes, typeSource));
          for (Method method : clazz.getMethods()) {
            if (method.getName().equals("method")) {
              return method.getGenericReturnType();
            }
          }
          // We should never get here.
          throw new RuntimeException("Unable to locate declared method.");
        }
      }
      // Must have been some other error.
      throw exn;
    }
  }

  private static String typeGuesserSource(
      String expression, Map<String, Type> inputTypes, String returnType) {
    StringBuilder source = new StringBuilder();
    source.append("class __TypeGuesserHelper__ {\n");
    source.append("  private static class BadReturnType { private BadReturnType() {} }\n");
    source.append("  public static " + returnType + " method(\n");
    boolean first = true;
    for (Map.Entry<String, Type> arg : inputTypes.entrySet()) {
      if (first) {
        first = false;
      } else {
        source.append(", ");
      }
      source.append(arg.getValue().getTypeName() + " " + arg.getKey());
    }
    source.append("    ) {\n");
    source.append("    return " + expression + ";\n");
    source.append("  }\n");
    source.append("}\n");
    return source.toString();
  }

  private static class InMemoryFileManager
      extends ForwardingJavaFileManager<StandardJavaFileManager> {

    private Map<String, OutputJavaFileObject> outputFileObjects = new HashMap<>();

    public InMemoryFileManager(StandardJavaFileManager standardManager) {
      super(standardManager);
    }

    @Override
    public JavaFileObject getJavaFileForOutput(
        Location location, String className, JavaFileObject.Kind kind, FileObject sibling) {

      OutputJavaFileObject classAsBytes = new OutputJavaFileObject(className, kind);
      outputFileObjects.put(className, classAsBytes);
      return classAsBytes;
    }

    public ClassLoader getClassLoader() {
      ClassLoader parent = Thread.currentThread().getContextClassLoader();
      if (parent == null) {
        parent = StringCompiler.class.getClassLoader();
      }
      if (parent == null) {
        parent = ClassLoader.getSystemClassLoader();
      }
      ClassLoader effectiveParent = parent;
      return AccessController.<ClassLoader>doPrivileged(
          (PrivilegedAction<ClassLoader>)
              () ->
                  new SecureClassLoader(effectiveParent) {
                    @Override
                    protected Class<?> findClass(String name) throws ClassNotFoundException {
                      OutputJavaFileObject fileObject = outputFileObjects.get(name);
                      if (fileObject == null) {
                        throw new ClassNotFoundException(name);
                      } else {
                        byte[] classBytes = fileObject.getBytes();
                        return defineClass(name, classBytes, 0, classBytes.length);
                      }
                    }
                  });
    }

    @Override
    public ClassLoader getClassLoader(Location location) {
      return getClassLoader();
    }

    private static class InputJavaFileObject extends SimpleJavaFileObject {
      private String source;

      public InputJavaFileObject(String name, String source) {
        super(
            URI.create("input:///" + name.replace('.', '/') + Kind.SOURCE.extension), Kind.SOURCE);
        this.source = source;
      }

      @Override
      public CharSequence getCharContent(boolean ignoreEncodingErrors) {
        return source;
      }
    }

    private static class OutputJavaFileObject extends SimpleJavaFileObject {

      private ByteArrayOutputStream content = new ByteArrayOutputStream();

      public OutputJavaFileObject(String name, Kind kind) {
        super(URI.create("output:///" + name.replace('.', '/') + kind.extension), kind);
      }

      public byte[] getBytes() {
        return content.toByteArray();
      }

      @Override
      public OutputStream openOutputStream() {
        return content;
      }
    }
  }
}
