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
package org.apache.beam.sdk.io;

import com.google.common.annotations.VisibleForTesting;
import java.util.regex.PatternSyntaxException;

public class FileSystemUtils {

  /**
   * Expands glob expressions to regular expressions.
   *
   * <p>This method is intended for internal usage and does not guarantee backwards compatibility.
   *
   * @param globExp the glob expression to expand
   * @return a string with the regular expression this glob expands to
   */
  @VisibleForTesting
  public static String wildcardToRegexp(String globExp) {
    StringBuilder dst = new StringBuilder();
    char[] src = globExp.replace("**/*", "**").toCharArray();
    int i = 0;
    while (i < src.length) {
      char c = src[i++];
      switch (c) {
        case '*':
          // One char lookahead for **
          if (i < src.length && src[i] == '*') {
            dst.append(".*");
            ++i;
          } else {
            dst.append("[^/]*");
          }
          break;
        case '?':
          dst.append("[^/]");
          break;
        case '[':
          i = appendCharacterClass(dst, src, i - 1, globExp);
          break;
        case '.':
        case '+':
        case '{':
        case '}':
        case '(':
        case ')':
        case '|':
        case '^':
        case '$':
          // These need to be escaped in regular expressions
          dst.append('\\').append(c);
          break;
        case '\\':
          dst.append("\\\\");
          break;
        default:
          dst.append(c);
          break;
      }
    }
    return dst.toString();
  }

  private static int appendCharacterClass(
      StringBuilder dst, char[] src, int openingBracket, String globExp) {
    int classStart = openingBracket + 1;
    boolean negated = classStart < src.length && src[classStart] == '!';
    if (negated) {
      classStart++;
    }

    boolean leadingCloseBracket = classStart < src.length && src[classStart] == ']';
    int closingBracket = findClosingBracket(src, leadingCloseBracket ? classStart + 1 : classStart);
    if (closingBracket < 0) {
      throw new PatternSyntaxException(
          "Invalid character class", globExp, originalIndex(globExp, openingBracket));
    }

    dst.append("[[^/]&&[");
    if (negated) {
      dst.append('^');
    }
    char rangeStart = '\0';
    boolean inRange = false;
    boolean rangeCompleted = false;
    for (int i = classStart; i < closingBracket; i++) {
      char classCharacter = src[i];

      if (inRange) {
        if (classCharacter < rangeStart) {
          throw new PatternSyntaxException(
              "Invalid character range", globExp, originalIndex(globExp, i));
        }
        rangeStart = '\0';
        inRange = false;
        rangeCompleted = true;
        if (classCharacter == '\\'
            || classCharacter == '['
            || classCharacter == ']'
            || classCharacter == '&'
            || (classCharacter == '^' && i == classStart)) {
          dst.append('\\');
        }
        dst.append(classCharacter);
        continue;
      }

      boolean rangeHyphen =
          classCharacter == '-' && i > classStart && i < closingBracket - 1 && rangeStart != '\0';
      if (rangeHyphen) {
        if (rangeCompleted) {
          throw new PatternSyntaxException(
              "Invalid character range", globExp, originalIndex(globExp, i));
        }
        inRange = true;
        dst.append('-');
        continue;
      }

      if (classCharacter == '-' && i > classStart && i < closingBracket - 1) {
        if (rangeCompleted) {
          throw new PatternSyntaxException(
              "Invalid character range", globExp, originalIndex(globExp, i));
        }
        if (i > classStart && src[i - 1] == '-') {
          throw new PatternSyntaxException(
              "Invalid character range", globExp, originalIndex(globExp, i));
        }
      }

      rangeCompleted = false;
      rangeStart =
          classCharacter == '-' || (classCharacter == '^' && i == classStart)
              ? '\0'
              : classCharacter;

      if (classCharacter == '\\'
          || classCharacter == '['
          || classCharacter == ']'
          || classCharacter == '&'
          || (classCharacter == '^' && i == classStart)
          || (classCharacter == '-' && !rangeHyphen)) {
        dst.append('\\');
      }
      dst.append(classCharacter);
    }
    dst.append("]]");
    return closingBracket + 1;
  }

  private static int findClosingBracket(char[] src, int start) {
    for (int i = start; i < src.length; i++) {
      if (src[i] == '/') {
        return -1;
      }
      if (src[i] == ']') {
        return i;
      }
    }
    return -1;
  }

  private static int originalIndex(String globExp, int normalizedIndex) {
    int originalPosition = 0;
    int normalizedPosition = 0;
    while (originalPosition < globExp.length()) {
      if (globExp.startsWith("**/*", originalPosition)) {
        if (normalizedPosition == normalizedIndex) {
          return originalPosition;
        }
        if (normalizedPosition + 1 == normalizedIndex) {
          return originalPosition + 1;
        }
        originalPosition += 4;
        normalizedPosition += 2;
      } else {
        if (normalizedPosition == normalizedIndex) {
          return originalPosition;
        }
        originalPosition++;
        normalizedPosition++;
      }
    }
    return originalPosition;
  }
}
