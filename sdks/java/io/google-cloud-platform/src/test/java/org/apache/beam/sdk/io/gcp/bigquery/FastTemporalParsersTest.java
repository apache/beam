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
package org.apache.beam.sdk.io.gcp.bigquery;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.WireFormat;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TimestampPicos;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for {@link FastTemporalParsers} and {@link CivilTimeEncoder} microsecond validation.
 */
@RunWith(JUnit4.class)
public class FastTemporalParsersTest {

  private static long referenceParseTimestampMicros(String value) {
    DateTimeFormatter utcFormatter = BigQueryUtils.TIMESTAMP_FORMATTER.withZone(ZoneOffset.UTC);
    try {
      Instant ts = Instant.from(BigQueryUtils.TIMESTAMP_FORMATTER.parse(value));
      return TableRowToStorageApiProto.toEpochMicros(ts);
    } catch (DateTimeException e) {
      try {
        Instant ts = Instant.from(utcFormatter.parse(value));
        return TableRowToStorageApiProto.toEpochMicros(ts);
      } catch (DateTimeParseException err) {
        return TableRowToStorageApiProto.toEpochMicros(Instant.ofEpochMilli(Long.parseLong(value)));
      }
    }
  }

  @Test
  public void testFastDateEpochDayParity() {
    // Exhaustively check leap/century/epoch boundaries plus daily sweep across 10 years.
    int[] years = {0, 1, 4, 100, 400, 1600, 1900, 1969, 1970, 1999, 2000, 2024, 2100, 2400, 9999};
    for (int y : years) {
      for (int m = 1; m <= 12; m++) {
        LocalDate first = LocalDate.of(y, m, 1);
        LocalDate last = first.withDayOfMonth(first.lengthOfMonth());
        assertEquals(
            first.toString(),
            first.toEpochDay(),
            FastTemporalParsers.parseDateEpochDay(first.toString()));
        assertEquals(
            last.toString(),
            last.toEpochDay(),
            FastTemporalParsers.parseDateEpochDay(last.toString()));
      }
    }
    LocalDate cursor = LocalDate.of(1968, 1, 1);
    LocalDate end = LocalDate.of(1975, 1, 1);
    while (!cursor.isAfter(end)) {
      String s = cursor.toString();
      assertEquals(s, cursor.toEpochDay(), FastTemporalParsers.parseDateEpochDay(s));
      cursor = cursor.plusDays(1);
    }
    for (String bad :
        new String[] {"1900-02-29", "2024-02-30", "2024-13-01", "2024-00-10", "bad"}) {
      assertThrows(
          bad, DateTimeParseException.class, () -> FastTemporalParsers.parseDateEpochDay(bad));
    }
  }

  @Test
  public void testFastTimestampMicrosParity() {
    String[] valid = {
      "1970-01-01T00:00:00Z",
      "1970-01-01T00:00:00.000043Z",
      "1969-12-31T23:59:59.000001Z",
      "1969-12-31T23:59:59.999999Z",
      "1969-12-31T23:59:59.000000100Z",
      "2024-06-15T12:34:56.1Z",
      "2024-06-15T12:34:56.123Z",
      "2024-06-15T12:34:56.123456Z",
      "2024-06-15T12:34:56.123456789Z",
      "2024-06-15T12:34Z",
      "2024-06-15 12:34:56.654321 UTC",
      "2024-06-15 12:34:56 UTC",
      "2024-06-15 12:34:56.000123",
      "2024-06-15T12:34:56",
      "2024-06-15T12:34",
      "1970-01-01T00:00:00.000+01:00",
      "1970-01-01T00:00:00.000+01",
      "1970-01-01T00:00:00.000-07:30",
      "1970-01-01T00:00:00.000+05:30:15",
      "1970-01-01T00:00:00-00:00",
      "2024-06-15T12:34:56+18:00",
      "2024-06-15T12:34:56-18:00",
      "1970-01-01 00:00:00.123456 America/New_York",
      "0",
      "-0",
      "1718454840123",
      "-12345",
      "2024-02-30T00:00:00Z", // SMART resolver fallback parity (clamps to 2024-02-29)
      "9999-12-31T23:59:59.999999Z",
      "0001-01-01T00:00:00Z"
    };
    for (String s : valid) {
      assertEquals(
          s, referenceParseTimestampMicros(s), FastTemporalParsers.parseTimestampMicros(s));
    }

    String[] invalid = {
      "",
      "not-a-timestamp",
      "2024-06-15T12:34.123Z",
      "2024-13-01T00:00:00Z",
      "2024-06-15T12:34:56+18:01",
      "2024-06-15T12:34:56.1234567890Z"
    };
    for (String s : invalid) {
      assertThrows(s, RuntimeException.class, () -> FastTemporalParsers.parseTimestampMicros(s));
    }
  }

  @Test
  public void testFastDatetimeAndTimeMicrosParity() {
    String[] datetimes = {
      "2024-06-15T12:34",
      "2024-06-15 12:34",
      "2024-06-15T12:34:56",
      "2024-06-15 12:34:56",
      "2024-06-15T12:34:56.1",
      "2024-06-15T12:34:56.123",
      "2024-06-15T12:34:56.123456",
      "2024-06-15 12:34:56.123456000",
      "0001-01-01T00:00:00",
      "9999-12-31 23:59:59.999999"
    };
    for (String s : datetimes) {
      LocalDateTime ldt =
          s.charAt(10) == ' '
              ? LocalDateTime.parse(s, BigQueryUtils.DATETIME_SPACE_FORMATTER)
              : LocalDateTime.parse(s);
      assertEquals(
          s,
          CivilTimeEncoder.encodePacked64DatetimeMicros(ldt),
          FastTemporalParsers.parseDatetimeMicros(s));
    }
    // SMART resolver fallback parity for out-of-month day via DATETIME_SPACE_FORMATTER.
    assertEquals(
        CivilTimeEncoder.encodePacked64DatetimeMicros(
            LocalDateTime.parse("2024-02-30T12:34:56", BigQueryUtils.DATETIME_SPACE_FORMATTER)),
        FastTemporalParsers.parseDatetimeMicros("2024-02-30T12:34:56"));
    assertThrows(
        IllegalArgumentException.class,
        () -> FastTemporalParsers.parseDatetimeMicros("2024-06-15T12:34:56.1234567"));
    assertThrows(
        DateTimeParseException.class,
        () -> FastTemporalParsers.parseDatetimeMicros("2024-13-01T12:34:56"));

    String[] times = {
      "00:00",
      "23:59",
      "00:00:00",
      "12:34:56",
      "12:34:56.1",
      "12:34:56.123",
      "12:34:56.123456",
      "23:59:59.999999000"
    };
    for (String s : times) {
      assertEquals(
          s,
          CivilTimeEncoder.encodePacked64TimeMicros(LocalTime.parse(s)),
          FastTemporalParsers.parseTimeMicros(s));
    }
    assertThrows(
        IllegalArgumentException.class,
        () -> FastTemporalParsers.parseTimeMicros("12:34:56.123456789"));
    assertThrows(
        DateTimeParseException.class, () -> FastTemporalParsers.parseTimeMicros("25:00:00"));
  }

  @Test
  public void testFastTimestampPicosWireParity() throws Exception {
    TableSchema schema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema()
                        .setName("ts_picos")
                        .setType("TIMESTAMP")
                        .setMode("NULLABLE")
                        .setTimestampPrecision(12L)));
    com.google.cloud.bigquery.storage.v1.TableSchema protoSchema =
        TableRowToStorageApiProto.schemaToProtoTableSchema(schema);
    Descriptor descriptor =
        TableRowToStorageApiProto.getDescriptorFromTableSchema(protoSchema, true, false);
    FieldDescriptor tsField = descriptor.findFieldByName("ts_picos");
    int wireTag =
        ProtoWireBuffer.makeTag(tsField.getNumber(), WireFormat.WIRETYPE_LENGTH_DELIMITED);

    String[] valid = {
      "1970-01-01T00:00:00Z",
      "1969-12-31T23:59:59.000000000001Z",
      "2024-01-15T10:30:45Z",
      "2024-01-15T10:30:45.1Z",
      "2024-01-15T10:30:45.123Z",
      "2024-01-15T10:30:45.123456789Z",
      "2024-01-15T10:30:45.123456789012Z",
      "2024-01-15 10:30:45 UTC",
      "2024-01-15 10:30:45.123456789 UTC",
      "2024-01-15T10:30:45.123 UTC"
    };
    for (String s : valid) {
      TimestampPicos ref = TimestampPicos.fromString(s);
      ProtoWireBuffer writer = new ProtoWireBuffer();
      FastTemporalParsers.writeTimestampPicosString(writer, wireTag, s);
      DynamicMessage parsed = DynamicMessage.parseFrom(descriptor, writer.finishToByteArray());
      DynamicMessage nested = (DynamicMessage) parsed.getField(tsField);
      assertEquals(
          s,
          ref.seconds,
          nested.getField(nested.getDescriptorForType().findFieldByName("seconds")));
      assertEquals(
          s,
          ref.picoseconds,
          nested.getField(nested.getDescriptorForType().findFieldByName("picoseconds")));
    }

    String[] invalid = {
      "2024-01-15 10:30:45Z",
      "2024-01-15T10:30:45.1234567890Z",
      "2024-01-15T10:30:45.12345678901Z",
      "2024-01-15 10:30:45.123456789012 UTC"
    };
    for (String s : invalid) {
      RuntimeException expected =
          assertThrows(s, RuntimeException.class, () -> TimestampPicos.fromString(s));
      ProtoWireBuffer writer = new ProtoWireBuffer();
      assertThrows(
          s,
          expected.getClass(),
          () -> FastTemporalParsers.writeTimestampPicosString(writer, wireTag, s));
    }
  }

  @Test
  public void testCivilTimeEncoderSubMicrosecondRejection() {
    LocalTime microTime = LocalTime.of(12, 34, 56, 123_456_000);
    LocalTime nanoTime = LocalTime.of(12, 34, 56, 123_456_789);
    assertEquals(
        CivilTimeEncoder.encodePacked64TimeMicros(microTime),
        FastTemporalParsers.parseTimeMicros("12:34:56.123456"));
    assertThrows(
        IllegalArgumentException.class, () -> CivilTimeEncoder.encodePacked64TimeMicros(nanoTime));

    LocalDateTime microDt = LocalDateTime.of(2024, 6, 15, 12, 34, 56, 123_456_000);
    LocalDateTime nanoDt = LocalDateTime.of(2024, 6, 15, 12, 34, 56, 123_456_001);
    assertEquals(
        CivilTimeEncoder.encodePacked64DatetimeMicros(microDt),
        FastTemporalParsers.parseDatetimeMicros("2024-06-15T12:34:56.123456"));
    assertThrows(
        IllegalArgumentException.class,
        () -> CivilTimeEncoder.encodePacked64DatetimeMicros(nanoDt));
  }
}
