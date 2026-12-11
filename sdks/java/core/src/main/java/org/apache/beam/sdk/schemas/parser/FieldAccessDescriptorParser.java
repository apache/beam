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
package org.apache.beam.sdk.schemas.parser;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.collect.Lists;
import java.util.List;
import java.util.stream.Collectors;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.TokenStream;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.ListQualifier;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.MapQualifier;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.Qualifier;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationBaseVisitor;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationLexer;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.ArrayQualifierListContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.DotExpressionContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.FieldSpecifierContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.MapQualifierListContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.QualifiedComponentContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.QualifyComponentContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.SimpleIdentifierContext;
import org.apache.beam.sdk.schemas.parser.generated.FieldSpecifierNotationParser.WildcardContext;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Parser for textual field-access selector. */
@Internal
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class FieldAccessDescriptorParser {
  // Keep synchronized with the IDENTIFIER rule in FieldSpecifierNotation.g4.
  private static boolean isIdentifierChar(char c) {
    return (c >= 'a' && c <= 'z')
        || (c >= 'A' && c <= 'Z')
        || (c >= '0' && c <= '9')
        || c == '_'
        || c == '$';
  }

  /**
   * Returns {@code true} if {@code expr} matches the {@code IDENTIFIER} grammar rule ({@code
   * [a-zA-Z0-9_$]+} in {@code FieldSpecifierNotation.g4}) with no dot-separators, qualifiers,
   * wildcards, or whitespace.
   *
   * @param expr the selector string to inspect, or {@code null}
   * @return {@code true} if {@code expr} is a non-empty simple identifier
   */
  public static boolean isSimpleIdentifier(@Nullable String expr) {
    if (expr == null || expr.isEmpty()) {
      return false;
    }
    return isSimpleIdentifier(expr, 0, expr.length());
  }

  /**
   * Returns {@code true} if the slice {@code expr[start..end)} is a valid, non-empty {@code
   * IDENTIFIER} ({@code [a-zA-Z0-9_$]+} in {@code FieldSpecifierNotation.g4}). Returns {@code
   * false} for {@code null} inputs, empty/inverted ranges, or out-of-bounds indices.
   *
   * @param expr the string containing the slice, or {@code null}
   * @param start inclusive start index
   * @param end exclusive end index
   * @return {@code true} if {@code expr[start..end)} is non-empty, in bounds, and consists solely
   *     of identifier characters
   */
  public static boolean isSimpleIdentifier(@Nullable String expr, int start, int end) {
    if (expr == null || start < 0 || start >= end || end > expr.length()) {
      return false;
    }
    for (int i = start; i < end; i++) {
      if (!isIdentifierChar(expr.charAt(i))) {
        return false;
      }
    }
    return true;
  }

  /**
   * Returns the index of the first character in {@code expr} starting at {@code start} that is not
   * a valid {@code IDENTIFIER} character ({@code [a-zA-Z0-9_$]}), or {@code -1} if all remaining
   * characters are valid identifier characters.
   *
   * @param expr the selector string to scan
   * @param start inclusive start index in {@code [0, expr.length()]}
   * @return the index of the first non-identifier character, or {@code -1} if none is found
   */
  public static int firstNonIdentifierChar(String expr, int start) {
    int len = expr.length();
    for (int i = start; i < len; i++) {
      if (!isIdentifierChar(expr.charAt(i))) {
        return i;
      }
    }
    return -1;
  }

  private static @Nullable FieldAccessDescriptor tryParseSimpleDottedPath(
      String expr, int firstDot) {
    int len = expr.length();
    // Single-pass validation of segments after firstDot (expr[0..firstDot) was already verified
    // as non-empty identifier chars). Permits only a single terminal wildcard ("*"). Any other
    // token falls back to ANTLR4 for identical behavior and exception messages.
    int segStart = firstDot + 1;
    if (segStart >= len) {
      return null;
    }
    int lastDot = firstDot;
    for (int i = segStart; i < len; i++) {
      char c = expr.charAt(i);
      if (c == '.') {
        if (i == segStart) {
          return null;
        }
        lastDot = i;
        segStart = i + 1;
      } else if (c == '*') {
        // Only a lone terminal wildcard (".*") is supported without ANTLR4.
        if (i != segStart || i != len - 1) {
          return null;
        }
      } else if (!isIdentifierChar(c)) {
        return null;
      }
    }
    if (segStart >= len) {
      return null;
    }
    // Build nested FieldAccessDescriptor right-to-left matching BuildFieldAccessDescriptor.
    FieldAccessDescriptor descriptor =
        (len - lastDot == 2 && expr.charAt(lastDot + 1) == '*')
            ? FieldAccessDescriptor.withAllFields()
            : FieldAccessDescriptor.withFields(
                FieldDescriptor.builder().setFieldName(expr.substring(lastDot + 1)).build());
    int end = lastDot;
    while (end > 0) {
      int prevDot = expr.lastIndexOf('.', end - 1);
      String seg = expr.substring(prevDot + 1, end);
      descriptor = FieldAccessDescriptor.create().withNestedField(seg, descriptor);
      end = prevDot;
    }
    return descriptor;
  }

  public static FieldAccessDescriptor parse(String expr) {
    if (expr != null) {
      int len = expr.length();
      if (len > 0) {
        if (len == 1 && expr.charAt(0) == '*') {
          return FieldAccessDescriptor.withAllFields();
        }
        int nonIdent = firstNonIdentifierChar(expr, 0);
        if (nonIdent < 0) {
          return FieldAccessDescriptor.withFields(
              FieldDescriptor.builder().setFieldName(expr).build());
        }
        if (nonIdent > 0 && expr.charAt(nonIdent) == '.') {
          FieldAccessDescriptor fast = tryParseSimpleDottedPath(expr, nonIdent);
          if (fast != null) {
            return fast;
          }
        }
      }
    }
    CharStream charStream = CharStreams.fromString(expr);
    ThrowingErrorListener errorListener = new ThrowingErrorListener(expr);
    FieldSpecifierNotationLexer lexer = new FieldSpecifierNotationLexer(charStream);
    lexer.removeErrorListeners();
    lexer.addErrorListener(errorListener);
    TokenStream tokens = new CommonTokenStream(lexer);
    FieldSpecifierNotationParser parser = new FieldSpecifierNotationParser(tokens);
    parser.removeErrorListeners();
    parser.addErrorListener(errorListener);
    return new BuildFieldAccessDescriptor().visit(parser.dotExpression());
  }

  /**
   * Fails the parse on the first syntax error. ANTLR's default listener only logs syntax errors and
   * recovers, which left a partial parse tree that later failed with a {@link
   * NullPointerException}.
   */
  private static class ThrowingErrorListener extends BaseErrorListener {
    private final String expr;

    ThrowingErrorListener(String expr) {
      this.expr = expr;
    }

    @Override
    public void syntaxError(
        Recognizer<?, ?> recognizer,
        @Nullable Object offendingSymbol,
        int line,
        int charPositionInLine,
        String msg,
        @Nullable RecognitionException e) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid field access expression '%s' at position %d: %s",
              expr, charPositionInLine, msg),
          e);
    }
  }

  private static class BuildFieldAccessDescriptor
      extends FieldSpecifierNotationBaseVisitor<FieldAccessDescriptor> {

    @Override
    public FieldAccessDescriptor visitFieldSpecifier(FieldSpecifierContext ctx) {
      return ctx.dotExpression().accept(this);
    }

    @Override
    public FieldAccessDescriptor visitDotExpression(DotExpressionContext ctx) {
      List<FieldAccessDescriptor> components =
          ctx.dotExpressionComponent().stream()
              .map(dotE -> dotE.accept(this))
              .collect(Collectors.toList());

      // Walk backwards through the list to build up the nested FieldAccessDescriptor.
      checkArgument(!components.isEmpty());
      FieldAccessDescriptor fieldAccessDescriptor = components.get(components.size() - 1);
      for (int i = components.size() - 2; i >= 0; --i) {
        FieldAccessDescriptor component = components.get(i);
        if (component.getAllFields()) {
          throw new IllegalArgumentException(
              "We currently only support wildcards at terminal"
                  + " parts of selectors. 'x.*' is allowed, but x.*.y is not currently allowed.");
          // TODO: We should support expanding out x.*.y expressions.
        }
        FieldDescriptor fieldAccessed =
            component.getFieldsAccessed().stream()
                .findFirst()
                .orElseThrow(IllegalArgumentException::new);

        fieldAccessDescriptor =
            FieldAccessDescriptor.withFields()
                .withNestedField(fieldAccessed, fieldAccessDescriptor);
      }
      return fieldAccessDescriptor;
    }

    @Override
    public FieldAccessDescriptor visitQualifyComponent(QualifyComponentContext ctx) {
      return ctx.qualifiedComponent().accept(this);
    }

    @Override
    public FieldAccessDescriptor visitSimpleIdentifier(SimpleIdentifierContext ctx) {
      FieldDescriptor field =
          FieldDescriptor.builder().setFieldName(ctx.IDENTIFIER().getText()).build();
      return FieldAccessDescriptor.withFields(field);
    }

    @Override
    public FieldAccessDescriptor visitWildcard(WildcardContext ctx) {
      return FieldAccessDescriptor.withAllFields();
    }

    @Override
    public FieldAccessDescriptor visitQualifiedComponent(QualifiedComponentContext ctx) {
      QualifierVisitor qualifierVisitor = new QualifierVisitor();
      ctx.qualifierList().accept(qualifierVisitor);
      FieldDescriptor field =
          FieldDescriptor.builder()
              .setFieldName(ctx.IDENTIFIER().getText())
              .setQualifiers(qualifierVisitor.getQualifiers())
              .build();
      return FieldAccessDescriptor.withFields(field);
    }
  }

  private static class QualifierVisitor
      extends FieldSpecifierNotationBaseVisitor<FieldAccessDescriptor> {
    private final List<Qualifier> qualifiers = Lists.newArrayList();

    @Override
    public @Nullable FieldAccessDescriptor visitArrayQualifierList(ArrayQualifierListContext ctx) {
      // TODO: Change once we support slices and selectors.
      qualifiers.add(Qualifier.of(ListQualifier.ALL));
      ctx.qualifierList().forEach(subList -> subList.accept(this));
      return null;
    }

    @Override
    public @Nullable FieldAccessDescriptor visitMapQualifierList(MapQualifierListContext ctx) {
      // TODO: Change once we support slices and selectors.
      qualifiers.add(Qualifier.of(MapQualifier.ALL));
      ctx.qualifierList().forEach(subList -> subList.accept(this));
      return null;
    }

    public List<Qualifier> getQualifiers() {
      return qualifiers;
    }
  }
}
