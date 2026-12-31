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

import static org.apache.beam.sdk.io.FileSystemUtils.wildcardToRegexp;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.regex.PatternSyntaxException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class FileSystemUtilsTest {

  @Test
  public void testGlobTranslation() {
    assertEquals("foo", wildcardToRegexp("foo"));
    assertEquals("fo[^/]*o", wildcardToRegexp("fo*o"));
    assertEquals("f[^/]*o\\.[^/]", wildcardToRegexp("f*o.?"));
    assertEquals("foo-[[^/]&&[0-9]][^/]*", wildcardToRegexp("foo-[0-9]*"));
    assertEquals("foo-[[^/]&&[0-9]].*", wildcardToRegexp("foo-[0-9]**"));
    assertEquals(".*foo", wildcardToRegexp("**/*foo"));
    assertEquals(".*foo", wildcardToRegexp("**foo"));
    assertEquals("foo/[^/]*", wildcardToRegexp("foo/*"));
    assertEquals("foo[^/]*", wildcardToRegexp("foo*"));
    assertEquals("foo/[^/]*/[^/]*/[^/]*", wildcardToRegexp("foo/*/*/*"));
    assertEquals("foo/[^/]*/.*", wildcardToRegexp("foo/*/**"));
    assertEquals("foo.*baz", wildcardToRegexp("foo**baz"));
    assertEquals("foo\\\\", wildcardToRegexp("foo\\"));
    assertEquals("foo/bar\\\\baz[^/]*", wildcardToRegexp("foo/bar\\baz*"));
  }

  @Test
  public void testGlobTranslationForCharacterClasses() {
    String literalAsterisk = wildcardToRegexp("[*]literal.txt");
    assertTrue("*literal.txt".matches(literalAsterisk));
    assertFalse("aliteral.txt".matches(literalAsterisk));

    String literalQuestionMark = wildcardToRegexp("[?]literal.txt");
    assertTrue("?literal.txt".matches(literalQuestionMark));
    assertFalse("aliteral.txt".matches(literalQuestionMark));

    String negatedClass = wildcardToRegexp("[!a]literal.txt");
    assertTrue("bliteral.txt".matches(negatedClass));
    assertFalse("aliteral.txt".matches(negatedClass));
    assertFalse("/literal.txt".matches(negatedClass));

    String leadingHyphen = wildcardToRegexp("[!-a]literal.txt");
    assertTrue("Aliteral.txt".matches(leadingHyphen));
    assertTrue("5literal.txt".matches(leadingHyphen));
    assertFalse("-literal.txt".matches(leadingHyphen));
    assertFalse("aliteral.txt".matches(leadingHyphen));

    String negatedHyphen = wildcardToRegexp("[!-*]literal.txt");
    assertTrue("bliteral.txt".matches(negatedHyphen));
    assertFalse("-literal.txt".matches(negatedHyphen));
    assertFalse("*literal.txt".matches(negatedHyphen));

    String range = wildcardToRegexp("[a-c]literal.txt");
    assertTrue("aliteral.txt".matches(range));
    assertTrue("cliteral.txt".matches(range));
    assertFalse("dliteral.txt".matches(range));

    String separatedRanges = wildcardToRegexp("[a-cx-z]literal.txt");
    assertTrue("aliteral.txt".matches(separatedRanges));
    assertTrue("cliteral.txt".matches(separatedRanges));
    assertTrue("xliteral.txt".matches(separatedRanges));
    assertTrue("zliteral.txt".matches(separatedRanges));
    assertFalse("mliteral.txt".matches(separatedRanges));

    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[z-a]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[2-1]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[a-c-f]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[a-cx-f]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[a--]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[--a]literal.txt"));

    String intersectingClass = wildcardToRegexp("[a&&b]literal.txt");
    assertTrue("aliteral.txt".matches(intersectingClass));
    assertTrue("&literal.txt".matches(intersectingClass));
    assertTrue("bliteral.txt".matches(intersectingClass));
    assertFalse("cliteral.txt".matches(intersectingClass));

    String literalCaret = wildcardToRegexp("[^a]literal.txt");
    assertTrue("^literal.txt".matches(literalCaret));
    assertTrue("aliteral.txt".matches(literalCaret));
    assertFalse("bliteral.txt".matches(literalCaret));

    String escapedLetter = wildcardToRegexp("[\\d]literal.txt");
    assertTrue("dliteral.txt".matches(escapedLetter));
    assertFalse("5literal.txt".matches(escapedLetter));
    assertTrue("\\literal.txt".matches(escapedLetter));

    String literalBackslash = wildcardToRegexp("[\\]literal.txt");
    assertTrue("\\literal.txt".matches(literalBackslash));
    assertFalse("aliteral.txt".matches(literalBackslash));
    assertFalse("/literal.txt".matches(literalBackslash));

    String letterOrBackslash = wildcardToRegexp("[a\\]literal.txt");
    assertTrue("aliteral.txt".matches(letterOrBackslash));
    assertTrue("\\literal.txt".matches(letterOrBackslash));
    assertFalse("bliteral.txt".matches(letterOrBackslash));
    assertFalse("/literal.txt".matches(letterOrBackslash));

    String adjacentClasses = wildcardToRegexp("[*][?]literal.txt");
    assertTrue("*?literal.txt".matches(adjacentClasses));
    assertFalse("a?literal.txt".matches(adjacentClasses));

    String trailingHyphen = wildcardToRegexp("[a-]literal.txt");
    assertTrue("aliteral.txt".matches(trailingHyphen));
    assertTrue("-literal.txt".matches(trailingHyphen));
    assertFalse("bliteral.txt".matches(trailingHyphen));

    String singleHyphen = wildcardToRegexp("[-]literal.txt");
    assertTrue("-literal.txt".matches(singleHyphen));
    assertFalse("aliteral.txt".matches(singleHyphen));

    String backslashBeforeClass = wildcardToRegexp("foo\\[*]literal.txt");
    assertTrue("foo\\*literal.txt".matches(backslashBeforeClass));
    assertFalse("foo\\aliteral.txt".matches(backslashBeforeClass));
    assertFalse("foo/*literal.txt".matches(backslashBeforeClass));

    String twoBackslashesBeforeClass = wildcardToRegexp("foo\\\\[*]literal.txt");
    assertTrue("foo\\\\*literal.txt".matches(twoBackslashesBeforeClass));
    assertFalse("foo\\*literal.txt".matches(twoBackslashesBeforeClass));

    String backslashBeforeNegatedClass = wildcardToRegexp("foo\\[!a]literal.txt");
    assertTrue("foo\\bliteral.txt".matches(backslashBeforeNegatedClass));
    assertFalse("foo\\aliteral.txt".matches(backslashBeforeNegatedClass));

    String leadingBracket = wildcardToRegexp("[[]literal.txt");
    assertTrue("[literal.txt".matches(leadingBracket));
    assertFalse("aliteral.txt".matches(leadingBracket));

    String leadingCloseBracket = wildcardToRegexp("[]*]literal.txt");
    assertTrue("]literal.txt".matches(leadingCloseBracket));
    assertTrue("*literal.txt".matches(leadingCloseBracket));
    assertFalse("aliteral.txt".matches(leadingCloseBracket));

    String negatedCloseBracket = wildcardToRegexp("[!]]literal.txt");
    assertTrue("bliteral.txt".matches(negatedCloseBracket));
    assertFalse("]literal.txt".matches(negatedCloseBracket));
    assertFalse("/literal.txt".matches(negatedCloseBracket));

    String slashInRange = wildcardToRegexp("[.-0]literal.txt");
    assertTrue(".literal.txt".matches(slashInRange));
    assertTrue("0literal.txt".matches(slashInRange));
    assertFalse("/literal.txt".matches(slashInRange));
  }

  @Test
  public void testEmptyGlobCharacterClassesAreRejected() {
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[]"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[!]"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("["));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[!"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[abc"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("[!]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("foo\\[]literal.txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("dir[]/file[0-9].txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("dir[!]/file[0-9].txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("dir[a/file[0-9].txt"));
    assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("dir[/]file"));
  }

  @Test
  public void testInvalidClassReportsOriginalPatternAndIndex() {
    PatternSyntaxException exception =
        assertThrows(PatternSyntaxException.class, () -> wildcardToRegexp("**/*/foo["));

    assertEquals("**/*/foo[", exception.getPattern());
    assertEquals(8, exception.getIndex());
  }
}
