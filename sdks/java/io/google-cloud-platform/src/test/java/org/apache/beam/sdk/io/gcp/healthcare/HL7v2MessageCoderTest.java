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
package org.apache.beam.sdk.io.gcp.healthcare;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;

import com.google.api.services.healthcare.v1.model.Message;
import com.google.api.services.healthcare.v1.model.ParsedData;
import com.google.api.services.healthcare.v1.model.Segment;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.testing.CoderProperties;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test case for {@link HL7v2MessageCoder} and the parsedData field of {@link HL7v2Message}. */
@RunWith(JUnit4.class)
public class HL7v2MessageCoderTest {

  private static ParsedData parsedData() {
    Map<String, String> fields = new HashMap<>();
    fields.put("1", "|");
    fields.put("3", "SendingApp");
    Segment segment = new Segment().setSegmentId("MSH").setFields(fields);
    return new ParsedData().setSegments(Collections.singletonList(segment));
  }

  private static HL7v2Message message(ParsedData parsedData) {
    return new HL7v2Message(
        "projects/p/locations/l/datasets/d/hl7V2Stores/s/messages/m",
        "ADT^A01",
        "2022-06-04T17:24:43Z",
        "2022-06-04T17:24:44Z",
        "MSH|^~\\&|SendingApp",
        "FacilityA",
        "{\"schematized\":true}",
        parsedData,
        Collections.singletonMap("k", "v"));
  }

  @Test
  public void testDecodeEncodeEqualWithParsedData() throws Exception {
    HL7v2Message value = message(parsedData());
    CoderProperties.coderDecodeEncodeEqual(HL7v2MessageCoder.of(), value);
  }

  @Test
  public void testDecodeEncodeEqualWithoutParsedData() throws Exception {
    HL7v2Message value = message(null);
    CoderProperties.coderDecodeEncodeEqual(HL7v2MessageCoder.of(), value);
    assertNull(HL7v2MessageCoder.of().decode(encode(value)).getParsedData());
  }

  @Test
  public void testParsedDataIsPartOfEquality() {
    assertNotEquals(message(null), message(parsedData()));
    assertEquals(message(parsedData()).hashCode(), message(parsedData()).hashCode());
  }

  @Test
  public void testEightArgumentConstructorLeavesParsedDataNull() {
    HL7v2Message value =
        new HL7v2Message("n", "ADT^A01", "s", "c", "data", "f", "schematized", null);
    assertNull(value.getParsedData());
    assertEquals("schematized", value.getSchematizedData());
  }

  @Test
  public void testFromModelAndToModelKeepParsedData() {
    Message model = new Message().setName("m").setParsedData(parsedData());
    HL7v2Message msg = HL7v2Message.fromModel(model);
    assertEquals("MSH", msg.getParsedData().getSegments().get(0).getSegmentId());
    assertEquals(parsedData(), msg.toModel().getParsedData());
  }

  private static InputStream encode(HL7v2Message value) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    HL7v2MessageCoder.of().encode(value, out);
    return new ByteArrayInputStream(out.toByteArray());
  }
}
