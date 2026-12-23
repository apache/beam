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
package org.apache.beam.sdk.schemas;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosDuration;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.PassThroughLogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.Time;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.VariantLogicalType;
import org.apache.beam.sdk.schemas.variant.Variant;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.Row;
import org.joda.time.ReadableInstant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link SchemaCoderHelpers} logical-type coders and {@link SchemaCoder}. */
@RunWith(JUnit4.class)
public class SchemaCoderHelpersTest {

  private static final class RecordingObserver extends ElementByteSizeObserver {
    long total;

    @Override
    protected void reportElementSize(long elementByteSize) {
      total += elementByteSize;
    }
  }

  private static final class IdentityStringPassThrough extends PassThroughLogicalType<String> {
    IdentityStringPassThrough() {
      super("test:identity_str", FieldType.STRING, "", FieldType.STRING);
    }
  }

  private static final class DateTimePassThrough extends PassThroughLogicalType<ReadableInstant> {
    DateTimePassThrough() {
      super("test:dt_passthrough", FieldType.STRING, "", FieldType.DATETIME);
    }
  }

  private static final class OverridingStringPassThrough extends PassThroughLogicalType<String> {
    OverridingStringPassThrough() {
      super("test:override_str", FieldType.STRING, "", FieldType.STRING);
    }

    @Override
    public String toBaseType(String input) {
      return input;
    }

    @Override
    public String toInputType(String base) {
      return base;
    }
  }

  private static <T> void verifyDirectLogicalCoder(
      FieldType fieldType, T value, Coder<?> unequalOther) throws Exception {
    Coder<T> coder1 = SchemaCoderHelpers.coderForFieldType(fieldType);
    Coder<T> coder2 = SchemaCoderHelpers.coderForFieldType(fieldType);
    coder1.verifyDeterministic();
    assertTrue(coder1.consistentWithEquals());
    assertTrue(coder1.isRegisterByteSizeObserverCheap(value));
    assertEquals(coder1, coder2);
    assertEquals(coder1.hashCode(), coder2.hashCode());
    assertNotEquals(coder1, unequalOther);
    Object notACoder = "not-a-coder";
    assertNotEquals(coder1, notACoder);
    assertFalse(coder1.equals(null));

    byte[] encoded = CoderUtils.encodeToByteArray(coder1, value);
    assertEquals(value, CoderUtils.decodeFromByteArray(coder1, encoded));

    RecordingObserver obs = new RecordingObserver();
    coder1.registerByteSizeObserver(value, obs);
    obs.advance();
    assertEquals(encoded.length, obs.total);

    assertThrows(
        CoderException.class, () -> coder1.registerByteSizeObserver(null, new RecordingObserver()));
    assertThrows(CoderException.class, () -> CoderUtils.encodeToByteArray(coder1, null));
  }

  @Test
  public void testDirectLogicalTypeCoders() throws Exception {
    Coder<?> other = StringUtf8Coder.of();
    verifyDirectLogicalCoder(FieldType.logicalType(new Date()), LocalDate.of(2026, 5, 11), other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new Time()), LocalTime.of(14, 22, 33, 456_789_000), other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new DateTime()),
        LocalDateTime.of(2026, 5, 11, 14, 22, 33, 123_456_789),
        other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(DateTime.of(9)),
        LocalDateTime.of(2026, 5, 11, 14, 22, 33, 987_654_321),
        other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new UuidLogicalType()), UUID.randomUUID(), other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new VariantLogicalType()),
        Variant.of(new byte[] {0x01, 0x00, 0x00}, new byte[] {0x0c, 42}),
        other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new MicrosInstant()),
        Instant.ofEpochSecond(1_700_000_000L, 123_456_000),
        other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new NanosInstant()),
        Instant.ofEpochSecond(1_700_000_000L, 123_456_789),
        other);
    verifyDirectLogicalCoder(
        FieldType.logicalType(new NanosDuration()), Duration.ofSeconds(9876L, 543_210_987), other);

    Coder<Instant> ts0 =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(Timestamp.of(0)));
    Coder<Instant> ts3 =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(Timestamp.of(3)));
    Coder<Instant> ts6 =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(Timestamp.of(6)));
    Coder<Instant> ts9 =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(Timestamp.of(9)));
    verifyDirectLogicalCoder(
        FieldType.logicalType(Timestamp.of(0)), Instant.ofEpochSecond(100L, 0), ts3);
    verifyDirectLogicalCoder(
        FieldType.logicalType(Timestamp.of(3)), Instant.ofEpochSecond(100L, 123_000_000), ts0);
    verifyDirectLogicalCoder(
        FieldType.logicalType(Timestamp.of(6)), Instant.ofEpochSecond(100L, 123_456_000), ts9);
    verifyDirectLogicalCoder(
        FieldType.logicalType(Timestamp.of(9)), Instant.ofEpochSecond(100L, 123_456_789), ts6);

    EnumerationType enumA = EnumerationType.create("A", "B");
    EnumerationType enumB = EnumerationType.create("A", "C");
    Coder<EnumerationType.Value> enumBCoder =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(enumB));
    verifyDirectLogicalCoder(FieldType.logicalType(enumA), enumA.valueOf("B"), enumBCoder);
  }

  @Test
  public void testDateTimePrecisionFallbackAndPassThroughLogicalTypes() throws Exception {
    // DateTime precision < 9 falls back to LogicalTypeCoder (not direct coder) for validation.
    Coder<LocalDateTime> dt3Coder =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(DateTime.of(3)));
    assertFalse(dt3Coder.consistentWithEquals());
    LocalDateTime truncated = LocalDateTime.of(2026, 5, 11, 10, 20, 30, 123_000_000);
    byte[] dt3Bytes = CoderUtils.encodeToByteArray(dt3Coder, truncated);
    assertEquals(truncated, CoderUtils.decodeFromByteArray(dt3Coder, dt3Bytes));
    assertThrows(
        IllegalStateException.class,
        () ->
            CoderUtils.encodeToByteArray(
                dt3Coder, LocalDateTime.of(2026, 5, 11, 10, 20, 30, 123_456_000)));

    // Identity PassThroughLogicalType unwraps directly to base coder.
    Coder<String> idCoder =
        SchemaCoderHelpers.coderForFieldType(
            FieldType.logicalType(new IdentityStringPassThrough()));
    assertSame(StringUtf8Coder.of(), idCoder);

    // DATETIME PassThroughLogicalType keeps LogicalTypeCoder to coerce ReadableInstant -> Instant.
    Coder<ReadableInstant> dtPassCoder =
        SchemaCoderHelpers.coderForFieldType(FieldType.logicalType(new DateTimePassThrough()));
    org.joda.time.DateTime jodaDt = new org.joda.time.DateTime(123_456L);
    assertFalse(dtPassCoder.isRegisterByteSizeObserverCheap(jodaDt));
    byte[] encodedDt = CoderUtils.encodeToByteArray(dtPassCoder, jodaDt);
    assertEquals(jodaDt.toInstant(), CoderUtils.decodeFromByteArray(dtPassCoder, encodedDt));
    RecordingObserver dtObs = new RecordingObserver();
    dtPassCoder.registerByteSizeObserver(jodaDt, dtObs);
    dtObs.advance();
    assertEquals(encodedDt.length, dtObs.total);

    // Subclass overriding toBaseType/toInputType keeps LogicalTypeCoder and inherits false for
    // isRegisterByteSizeObserverCheap.
    Coder<String> overrideCoder =
        SchemaCoderHelpers.coderForFieldType(
            FieldType.logicalType(new OverridingStringPassThrough()));
    assertFalse(overrideCoder.consistentWithEquals());
    assertFalse(overrideCoder.isRegisterByteSizeObserverCheap("hello"));
    RecordingObserver strObs = new RecordingObserver();
    overrideCoder.registerByteSizeObserver("hello", strObs);
    strObs.advance();
    assertEquals(CoderUtils.encodeToByteArray(overrideCoder, "hello").length, strObs.total);
    assertEquals("hello", overrideCoder.structuralValue("hello"));
  }

  @Test
  public void testSchemaCoderAndRowCoderByteSizeObserverAndHashCode() throws Exception {
    Schema numericSchema = Schema.builder().addInt32Field("a").addInt64Field("b").build();
    SchemaCoder<Row> numericCoder = SchemaCoder.of(numericSchema);
    Row numericRow = Row.withSchema(numericSchema).addValues(1, 2L).build();
    assertFalse(numericCoder.isRegisterByteSizeObserverCheap(null));
    assertFalse(numericCoder.isRegisterByteSizeObserverCheap(numericRow));
    RecordingObserver obs = new RecordingObserver();
    numericCoder.registerByteSizeObserver(numericRow, obs);
    obs.advance();
    assertEquals(CoderUtils.encodeToByteArray(numericCoder, numericRow).length, obs.total);

    // SchemaCoder.isRegisterByteSizeObserverCheap returns false without invoking toRowFunction.
    SchemaCoder<String> lazyToRowCoder =
        SchemaCoder.of(
            numericSchema,
            org.apache.beam.sdk.values.TypeDescriptor.of(String.class),
            s -> {
              throw new AssertionError("toRowFunction must not be called by cheap check");
            },
            r -> "unused");
    assertFalse(lazyToRowCoder.isRegisterByteSizeObserverCheap("value"));

    Schema stringSchema = Schema.builder().addStringField("s").build();
    RowCoder rowCoder = RowCoder.of(stringSchema);
    assertEquals(31 + stringSchema.hashCode(), rowCoder.hashCode());
    Row shortRow = Row.withSchema(stringSchema).addValues("hello").build();
    assertFalse(rowCoder.isRegisterByteSizeObserverCheap(shortRow));
    RecordingObserver shortObs = new RecordingObserver();
    rowCoder.registerByteSizeObserver(shortRow, shortObs);
    shortObs.advance();
    assertEquals(CoderUtils.encodeToByteArray(rowCoder, shortRow).length, shortObs.total);
  }
}
