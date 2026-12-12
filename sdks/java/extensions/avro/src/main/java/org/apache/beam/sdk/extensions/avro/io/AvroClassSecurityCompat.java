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
package org.apache.beam.sdk.extensions.avro.io;

import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.avro.Schema;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Reflective, version-straddling compatibility shim for Avro's {@code ClassSecurityValidator}
 * (AVRO-4189), introduced in Avro 1.12.2.
 *
 * <p>Beam's build currently compiles against an older Avro that has no knowledge of this class, and
 * Beam must continue to support users on Avro versions both before and after 1.12.2. This class
 * therefore never references {@code ClassSecurityValidator} directly; all access is via reflection,
 * and any failure to locate the class (older Avro) or its expected API shape (an unanticipated
 * future change) causes this shim to silently no-op rather than fail the pipeline.
 *
 * <p>When present, newly-registered classes are added to Avro's *global* trusted-class predicate,
 * composed together with the initially installed global predicate so that the JDK-core allowlist
 * and the {@code -Dorg.apache.avro.SERIALIZABLE_CLASSES} / {@code SERIALIZABLE_PACKAGES} system
 * property support (which backs {@link
 * org.apache.beam.sdk.options.SdkHarnessOptions#getAvroSerializableClasses()}) keep working
 * unchanged.
 */
public final class AvroClassSecurityCompat {

  private static final Logger LOG = Logger.getLogger(AvroClassSecurityCompat.class.getName());

  private static final String VALIDATOR_CLASS_NAME = "org.apache.avro.util.ClassSecurityValidator";
  private static final String PREDICATE_CLASS_NAME =
      "org.apache.avro.util.ClassSecurityValidator$ClassSecurityPredicate";
  private static final String BUILDER_CLASS_NAME =
      "org.apache.avro.util.ClassSecurityValidator$Builder";

  // Tri-state: null = not yet checked, TRUE/FALSE = cached availability result.
  private static volatile @Nullable Boolean available = null;

  // All classes Beam has asked to be trusted so far. Guarded by the class monitor; rebuilt into a
  // fresh composite predicate (against the initial global predicate) on every change, since
  // ClassSecurityValidator.composite(...) takes a fixed snapshot rather than being additive.
  private static final Set<String> REGISTERED = new LinkedHashSet<>();
  private static final Set<Class<?>> WALKED =
      java.util.Collections.newSetFromMap(new java.util.WeakHashMap<>());
  private static @org.checkerframework.checker.nullness.qual.Nullable Object initialPredicate;

  private AvroClassSecurityCompat() {}

  /**
   * Ensures {@code type} is trusted by Avro's global {@code ClassSecurityValidator}, if that class
   * is present on the runtime classpath (Avro 1.12.2+). No-ops on older Avro, and never throws: a
   * reflection failure here must not break pipeline construction or execution.
   */
  @SuppressWarnings("nullness") // ReflectData tolerates a null class loader
  static synchronized void trust(Class<?> type) {
    if (!isAvailable() || WALKED.contains(type)) {
      return;
    }
    // Top-level first, so that schema induction is allowed to load it.
    trustNames(java.util.Collections.singleton(type.getName()));
    try {
      trustSchema(new org.apache.avro.reflect.ReflectData(type.getClassLoader()).getSchema(type));
      if (REGISTERED.contains(type.getName())) {
        WALKED.add(type);
      }
    } catch (RuntimeException e) {
      LOG.log(Level.WARNING, "Could not derive an Avro schema to trust types nested in " + type, e);
    }
  }

  /**
   * Walks the full {@link Schema} graph (records, nested records, enums, fixed types, unions,
   * arrays, maps) and trusts the fully-qualified class name backing every RECORD, ENUM and FIXED
   * schema found. Avro resolves these independently of the top-level type passed to {@link
   * org.apache.beam.sdk.extensions.avro.coders.AvroCoder}, so the top-level class alone is not
   * sufficient to avoid {@code SecurityException}s on nested/referenced types.
   */
  public static void trustSchema(Schema schema) {
    if (!isAvailable()) {
      return;
    }
    Set<String> names = new LinkedHashSet<>();
    collectNames(schema, new HashSet<>(), names);
    trustNames(names);
  }

  /**
   * Returns the name to trust for {@code schema}: the schema's {@code java-class} property when
   * set, otherwise an attempt to resolve the real Java binary name by mimicking Avro's own
   * nested-class resolution (replacing namespace/name dots with {@code $} from the end, since
   * {@code ReflectData}-generated schemas for inner/static classes report a dotted {@link
   * Schema#getFullName()} that differs from the class's actual binary name). Falls back to the
   * dotted full name unchanged if no matching class can be loaded, so schemas backed by
   * dynamically-generated or non-Java types are still registered as a best effort.
   */
  private static String resolveBinaryName(Schema schema) {
    String javaClassProp = schema.getProp("java-class");
    if (javaClassProp != null) {
      return javaClassProp;
    }
    String dotted = schema.getFullName();
    if (dotted == null) {
      return schema.getName();
    }
    String candidate = dotted;
    int lastDot = candidate.length();
    while (true) {
      if (canLoad(candidate, Thread.currentThread().getContextClassLoader())
          || canLoad(candidate, AvroClassSecurityCompat.class.getClassLoader())) {
        return candidate;
      }
      lastDot = candidate.lastIndexOf('.', lastDot - 1);
      if (lastDot < 0) {
        return dotted;
      }
      candidate = candidate.substring(0, lastDot) + "$" + candidate.substring(lastDot + 1);
    }
  }

  private static boolean canLoad(
      String name, @org.checkerframework.checker.nullness.qual.Nullable ClassLoader loader) {
    if (loader == null) {
      return false;
    }
    try {
      Class.forName(name, false, loader);
      return true;
    } catch (ClassNotFoundException | LinkageError e) {
      return false;
    }
  }

  private static void collectNames(Schema schema, Set<Schema> visiting, Set<String> out) {
    if (!visiting.add(schema)) {
      return; // guard against recursive schemas
    }
    for (String prop : new String[] {"java-class", "java-key-class", "java-element-class"}) {
      String propClass = schema.getProp(prop);
      if (propClass != null) {
        out.add(propClass);
      }
    }
    // Avro attaches these properties to STRING/ARRAY/MAP schemas for @Stringable-annotated
    // types, custom Collection element types, and custom Map key types respectively; each is
    // resolved independently via ClassUtils.forName and must be trusted the same as a
    // RECORD/ENUM/FIXED's own name.
    for (String prop : new String[] {"java-class", "java-key-class", "java-element-class"}) {
      String propClass = schema.getProp(prop);
      if (propClass != null) {
        out.add(propClass);
      }
    }
    switch (schema.getType()) {
      case RECORD:
        out.add(resolveBinaryName(schema));
        for (Schema.Field field : schema.getFields()) {
          collectNames(field.schema(), visiting, out);
        }
        break;
      case ENUM:
      case FIXED:
        out.add(resolveBinaryName(schema));
        break;
      case UNION:
        for (Schema branch : schema.getTypes()) {
          collectNames(branch, visiting, out);
        }
        break;
      case ARRAY:
        collectNames(schema.getElementType(), visiting, out);
        break;
      case MAP:
        collectNames(schema.getValueType(), visiting, out);
        break;
      default:
        // primitives: nothing to register.
        break;
    }
    visiting.remove(schema);
  }

  private static synchronized void trustNames(Set<String> names) {
    if (!isAvailable()) {
      return;
    }
    Set<String> added = new LinkedHashSet<>();
    for (String name : names) {
      if (REGISTERED.add(name)) {
        added.add(name);
      }
    }
    if (added.isEmpty()) {
      return; // nothing new; avoid rebuilding/reinstalling the global predicate for nothing.
    }
    try {
      installComposite();
    } catch (ReflectiveOperationException | RuntimeException e) {
      REGISTERED.removeAll(added);
      LOG.log(
          Level.WARNING,
          "Failed to register "
              + names
              + " with Avro's ClassSecurityValidator via reflection;"
              + " continuing without updating the trusted-class allowlist.",
          e);
    }
  }

  @SuppressWarnings("nullness") // reflection results are known non-null here
  private static boolean isAvailable() {
    Boolean result = available;
    if (result == null) {
      try {
        Class.forName(VALIDATOR_CLASS_NAME);
        result = Boolean.TRUE;
      } catch (ClassNotFoundException e) {
        result = Boolean.FALSE;
      }
      available = result;
    }
    return result;
  }

  @SuppressWarnings("nullness") // reflection results are known non-null here
  private static void installComposite() throws ReflectiveOperationException {
    Class<?> validatorClass = Class.forName(VALIDATOR_CLASS_NAME);
    Class<?> predicateClass = Class.forName(PREDICATE_CLASS_NAME);
    Class<?> builderClass = Class.forName(BUILDER_CLASS_NAME);

    // Builder builder = ClassSecurityValidator.builder();
    Method builderMethod = validatorClass.getMethod("builder");
    Object builder = builderMethod.invoke(null);

    // builder.add(String) for every registered class name so far.
    Method addNameMethod = builderClass.getMethod("add", String.class);
    for (String name : REGISTERED) {
      builder = addNameMethod.invoke(builder, name);
    }

    // ClassSecurityPredicate beamPredicate = builder.build();
    Method buildMethod = builderClass.getMethod("build");
    Object beamPredicate = buildMethod.invoke(builder);

    // ClassSecurityPredicate initial = ClassSecurityValidator.getGlobal(); (first call only)
    if (initialPredicate == null) {
      initialPredicate = validatorClass.getMethod("getGlobal").invoke(null);
    }
    Object defaultPredicate = initialPredicate;

    // ClassSecurityPredicate composite = ClassSecurityValidator.composite(initial, beamPredicate);
    Object predicateArray = Array.newInstance(predicateClass, 2);
    Array.set(predicateArray, 0, defaultPredicate);
    Array.set(predicateArray, 1, beamPredicate);

    Class<?> predicateArrayClass = predicateArray.getClass();
    Method compositeMethod = validatorClass.getMethod("composite", predicateArrayClass);
    Object composite = compositeMethod.invoke(null, predicateArray);

    // ClassSecurityValidator.setGlobal(composite);
    Method setGlobalMethod = validatorClass.getMethod("setGlobal", predicateClass);
    setGlobalMethod.invoke(null, composite);
  }
}
