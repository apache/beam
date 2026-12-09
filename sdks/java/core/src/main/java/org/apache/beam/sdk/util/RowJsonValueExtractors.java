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
package org.apache.beam.sdk.util;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonParser.NumberType;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import org.apache.beam.sdk.util.RowJson.UnsupportedRowJsonException;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTime;
import org.joda.time.Instant;

/**
 * Contains utilities for extracting primitive values from streaming {@link JsonParser} tokens.
 *
 * <p>Performs validation and rejects values which are out of bounds.
 */
class RowJsonValueExtractors {

  private static final BigInteger MIN_INT = BigInteger.valueOf(Integer.MIN_VALUE);
  private static final BigInteger MAX_INT = BigInteger.valueOf(Integer.MAX_VALUE);
  private static final BigInteger MIN_LONG = BigInteger.valueOf(Long.MIN_VALUE);
  private static final BigInteger MAX_LONG = BigInteger.valueOf(Long.MAX_VALUE);

  @FunctionalInterface
  public interface ValueExtractor<V> {
    V extractValue(JsonParser parser, @Nullable DeserializationContext context) throws IOException;
  }

  private static UnsupportedRowJsonException outOfRangeException(JsonParser parser)
      throws IOException {
    return new UnsupportedRowJsonException(
        "Value \""
            + parser.getText()
            + "\" is out of range for the type of the field defined in the row schema.");
  }

  /**
   * Extracts an exact {@code int} from an integral JSON token, accepting widened {@link
   * NumberType#LONG} and {@link NumberType#BIG_INTEGER} tokens (e.g. from {@code
   * TreeTraversingParser}) when their value fits in {@code int}.
   */
  private static int extractInt(JsonParser parser) throws IOException {
    if (parser.currentToken() == JsonToken.VALUE_NUMBER_INT) {
      NumberType numberType = parser.getNumberType();
      if (numberType == NumberType.INT) {
        return parser.getIntValue();
      } else if (numberType == NumberType.LONG) {
        long value = parser.getLongValue();
        if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
          return (int) value;
        }
      } else if (numberType == NumberType.BIG_INTEGER) {
        BigInteger value = parser.getBigIntegerValue();
        if (value.compareTo(MIN_INT) >= 0 && value.compareTo(MAX_INT) <= 0) {
          return value.intValue();
        }
      }
    }
    throw outOfRangeException(parser);
  }

  /**
   * Extracts an exact {@code long} from an integral JSON token, accepting widened {@link
   * NumberType#BIG_INTEGER} tokens (e.g. from {@code TreeTraversingParser}) when their value fits
   * in {@code long}.
   */
  private static long extractLong(JsonParser parser) throws IOException {
    if (parser.currentToken() == JsonToken.VALUE_NUMBER_INT) {
      NumberType numberType = parser.getNumberType();
      if (numberType == NumberType.INT || numberType == NumberType.LONG) {
        return parser.getLongValue();
      } else if (numberType == NumberType.BIG_INTEGER) {
        BigInteger value = parser.getBigIntegerValue();
        if (value.compareTo(MIN_LONG) >= 0 && value.compareTo(MAX_LONG) <= 0) {
          return value.longValue();
        }
      }
    }
    throw outOfRangeException(parser);
  }

  /**
   * Extracts byte value from {@link JsonParser} if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Byte> byteValueExtractor() {
    return (parser, context) -> {
      int value = extractInt(parser);
      if (value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE) {
        return (byte) value;
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts short value from {@link JsonParser} if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Short> shortValueExtractor() {
    return (parser, context) -> {
      int value = extractInt(parser);
      if (value >= Short.MIN_VALUE && value <= Short.MAX_VALUE) {
        return (short) value;
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts int value from {@link JsonParser} if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Integer> intValueExtractor() {
    return (parser, context) -> extractInt(parser);
  }

  /**
   * Extracts long value from {@link JsonParser} if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Long> longValueExtractor() {
    return (parser, context) -> extractLong(parser);
  }

  /**
   * Extracts float value from {@link JsonParser} if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Float> floatValueExtractor() {
    return (parser, context) -> {
      JsonToken token = parser.currentToken();
      if (token == JsonToken.VALUE_NUMBER_FLOAT) {
        double d = parser.getDoubleValue();
        float f = (float) d;
        if (Double.isFinite(d) && d == (double) f) {
          return f;
        }
      } else if (token == JsonToken.VALUE_NUMBER_INT) {
        int i = extractInt(parser);
        float f = (float) i;
        // Widening both sides to double avoids int-saturation on out-of-range floats
        // (e.g. Integer.MAX_VALUE rounds to 2147483648f, which saturates back to
        // Integer.MAX_VALUE if narrowed to int).
        if ((double) f == (double) i) {
          return f;
        }
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts double value from {@link JsonParser} if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Double> doubleValueExtractor() {
    return (parser, context) -> {
      JsonToken token = parser.currentToken();
      if (token == JsonToken.VALUE_NUMBER_FLOAT) {
        double d = parser.getDoubleValue();
        if (Double.isFinite(d)) {
          // Match legacy JsonNode behavior: default ObjectMapper parses floats as DoubleNode
          // without BigDecimal round-trip checks; only verify exactness when BigDecimal floats are
          // requested or already materialized by the parser (e.g. DecimalNode via
          // TreeTraversingParser).
          boolean requireExactDecimal =
              (context != null
                      && context.isEnabled(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS))
                  || parser.getNumberType() == NumberType.BIG_DECIMAL;
          if (!requireExactDecimal
              || parser.getDecimalValue().compareTo(BigDecimal.valueOf(d)) == 0) {
            return d;
          }
        }
      } else if (token == JsonToken.VALUE_NUMBER_INT) {
        long l = extractLong(parser);
        double d = (double) l;
        // Narrowing an out-of-range double back to long saturates to Long.MAX_VALUE, so exclude
        // Long.MAX_VALUE explicitly (it rounds to 2^63 and cannot be represented exactly).
        if (l != Long.MAX_VALUE && (long) d == l) {
          return d;
        }
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts boolean value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a boolean.
   */
  static ValueExtractor<Boolean> booleanValueExtractor() {
    return (parser, context) -> {
      JsonToken token = parser.currentToken();
      if (token == JsonToken.VALUE_TRUE) {
        return Boolean.TRUE;
      } else if (token == JsonToken.VALUE_FALSE) {
        return Boolean.FALSE;
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts string value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a string.
   */
  static ValueExtractor<String> stringValueExtractor() {
    return (parser, context) -> {
      if (parser.currentToken() == JsonToken.VALUE_STRING) {
        return parser.getText();
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts {@link BigDecimal} value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a number.
   */
  static ValueExtractor<BigDecimal> decimalValueExtractor() {
    return (parser, context) -> {
      JsonToken token = parser.currentToken();
      if (token == JsonToken.VALUE_NUMBER_INT || token == JsonToken.VALUE_NUMBER_FLOAT) {
        return parser.getDecimalValue();
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts {@link Instant} value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a string.
   */
  static ValueExtractor<Instant> datetimeValueExtractor() {
    return (parser, context) -> {
      if (parser.currentToken() == JsonToken.VALUE_STRING) {
        String text = parser.getText();
        if (text.indexOf(' ') >= 0) {
          text = text.replace(' ', 'T');
        }
        return DateTime.parse(text).toInstant();
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts {@link LocalDate} value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a string.
   */
  static ValueExtractor<LocalDate> dateValueExtractor() {
    return (parser, context) -> {
      if (parser.currentToken() == JsonToken.VALUE_STRING) {
        return LocalDate.parse(parser.getText());
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts {@link LocalTime} value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a string.
   */
  static ValueExtractor<LocalTime> timeValueExtractor() {
    return (parser, context) -> {
      if (parser.currentToken() == JsonToken.VALUE_STRING) {
        return LocalTime.parse(parser.getText());
      }
      throw outOfRangeException(parser);
    };
  }

  /**
   * Extracts {@link LocalDateTime} value from {@link JsonParser}.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is not a string.
   */
  static ValueExtractor<LocalDateTime> localDatetimeValueExtractor() {
    return (parser, context) -> {
      if (parser.currentToken() == JsonToken.VALUE_STRING) {
        return LocalDateTime.parse(parser.getText());
      }
      throw outOfRangeException(parser);
    };
  }
}
