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
package org.apache.beam.sdk.io.iceberg.maintenance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.TableIdentifierParser;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ResolveTablesTest {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testCanonicalizesDottedIdentifier() {
    assertEquals("db.table", ResolveTables.canonicalize("db.table"));
    assertEquals("a.b.table", ResolveTables.canonicalize("a.b.table"));
  }

  @Test
  public void testCanonicalizesJsonIdentifierToDottedForm() {
    String json = TableIdentifierParser.toJson(TableIdentifier.of("db", "table"));
    assertEquals("db.table", ResolveTables.canonicalize(json));
  }

  @Test
  public void testKeepsJsonFormWhenDottedFormIsAmbiguous() {
    // A namespace level containing a dot cannot be written in the dotted form.
    TableIdentifier identifier = TableIdentifier.of(Namespace.of("my.db"), "table");
    String canonical = ResolveTables.canonicalize(TableIdentifierParser.toJson(identifier));
    assertEquals(identifier, IcebergUtils.parseTableIdentifier(canonical));
  }

  @Test
  public void testKeepsJsonFormWhenDottedFormWouldParseAsJson() {
    // "{dogs}.{food}" would be parsed as JSON, so the dotted form cannot be used.
    TableIdentifier identifier = TableIdentifier.of("{dogs}", "{food}");
    String canonical = ResolveTables.canonicalize(TableIdentifierParser.toJson(identifier));
    assertEquals(identifier, IcebergUtils.parseTableIdentifier(canonical));
  }

  @Test
  public void testCanonicalizesJsonWithWhitespace() {
    assertEquals(
        "db.table",
        ResolveTables.canonicalize("  { \"namespace\" : [ \"db\" ], \"name\" : \"table\" }"));
  }

  @Test
  public void testCanonicalizesEmptyNamespace() {
    assertEquals("table", ResolveTables.canonicalize("table"));
    assertEquals(
        "table",
        ResolveTables.canonicalize(TableIdentifierParser.toJson(TableIdentifier.of("table"))));
  }

  @Test
  public void testRejectsInvalidIdentifier() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> ResolveTables.canonicalize(""));
    assertTrue(e.getMessage().contains("Invalid table identifier: ''"));

    // A JSON identifier without a name.
    String missingName = "{\"namespace\": [\"db\"]}";
    e = assertThrows(IllegalArgumentException.class, () -> ResolveTables.canonicalize(missingName));
    assertTrue(e.getMessage().contains(missingName));
  }

  @Test
  public void testRemovesDuplicatesAcrossForms() {
    String json = TableIdentifierParser.toJson(TableIdentifier.of("db", "table1"));
    PCollection<String> resolved =
        pipeline
            .apply(Create.of("db.table1", "db.table2", "db.table1", json))
            .apply(ResolveTables.create());
    PAssert.that(resolved).containsInAnyOrder("db.table1", "db.table2");
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testInvalidIdentifierFailsPipeline() {
    pipeline.apply(Create.of("db.table", "")).apply(ResolveTables.create());
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalArgumentException);
  }

  @Test
  public void testEmptyInput() {
    PCollection<String> resolved =
        pipeline.apply(Create.empty(StringUtf8Coder.of())).apply(ResolveTables.create());
    PAssert.that(resolved).empty();
    pipeline.run().waitUntilFinish();
  }
}
