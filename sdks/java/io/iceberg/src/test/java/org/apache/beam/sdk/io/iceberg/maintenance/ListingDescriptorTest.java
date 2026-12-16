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
import static org.junit.Assert.assertTrue;

import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.util.CoderUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ListingDescriptorTest {

  @Test
  public void testRoundTripsThroughSchemaCoder() throws Exception {
    ListingDescriptor descriptor =
        ListingDescriptor.of("default.table", "s3://bucket/warehouse/table", 1234L, true);
    ListingDescriptor decoded =
        CoderUtils.clone(
            SchemaRegistry.createDefault().getSchemaCoder(ListingDescriptor.class), descriptor);
    assertEquals(descriptor, decoded);
    assertEquals("default.table", decoded.getTableIdentifier());
    assertEquals("s3://bucket/warehouse/table", decoded.getLocation());
    assertEquals(1234L, decoded.getOlderThanMillis());
    assertTrue(decoded.getUsePrefixListing());
  }

  @Test
  public void testRemovesTrailingSlashes() {
    assertEquals(
        "s3://bucket/table",
        ListingDescriptor.of("t", "s3://bucket/table//", 1L, true).getLocation());
    assertEquals("/", ListingDescriptor.of("t", "/", 1L, false).getLocation());
    assertEquals(
        "s3://bucket/table/data",
        ListingDescriptor.of("t", "s3://bucket/table", 1L, false)
            .forSubdirectory("s3://bucket/table/data/")
            .getLocation());
  }

  @Test
  public void testForSubdirectoryKeepsTableCutoffAndMode() {
    ListingDescriptor descriptor =
        ListingDescriptor.of("default.table", "s3://bucket/warehouse/table", 1234L, false);
    assertEquals(
        ListingDescriptor.of("default.table", "s3://bucket/warehouse/table/data", 1234L, false),
        descriptor.forSubdirectory("s3://bucket/warehouse/table/data"));
  }
}
