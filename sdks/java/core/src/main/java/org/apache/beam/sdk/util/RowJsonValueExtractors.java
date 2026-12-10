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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.auto.value.AutoValue;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.beam.sdk.util.RowJson.UnsupportedRowJsonException;
import org.joda.time.DateTime;
import org.joda.time.Instant;

/**
 * Contains utilities for extracting primitive values from JSON nodes.
 *
 * <p>Performs validation and rejects values which are out of bounds.
 */
class RowJsonValueExtractors {

  private static final long FAST_PARSE_FAILED = Long.MIN_VALUE;

  public interface ValueExtractor<V> {
    V extractValue(JsonNode value);
  }

  /**
   * Extracts byte value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Byte> byteValueExtractor() {
    return ValidatingValueExtractor.<Byte>builder()
        .setExtractor(jsonNode -> (byte) jsonNode.intValue())
        .setValidator(
            jsonNode ->
                jsonNode.isIntegralNumber()
                    && jsonNode.canConvertToInt()
                    && jsonNode.intValue() >= Byte.MIN_VALUE
                    && jsonNode.intValue() <= Byte.MAX_VALUE)
        .build();
  }

  /**
   * Extracts short value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Short> shortValueExtractor() {
    return ValidatingValueExtractor.<Short>builder()
        .setExtractor(jsonNode -> (short) jsonNode.intValue())
        .setValidator(
            jsonNode ->
                jsonNode.isIntegralNumber()
                    && jsonNode.canConvertToInt()
                    && jsonNode.intValue() >= Short.MIN_VALUE
                    && jsonNode.intValue() <= Short.MAX_VALUE)
        .build();
  }

  /**
   * Extracts int value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Integer> intValueExtractor() {
    return ValidatingValueExtractor.<Integer>builder()
        .setExtractor(JsonNode::intValue)
        .setValidator(jsonNode -> jsonNode.isIntegralNumber() && jsonNode.canConvertToInt())
        .build();
  }

  /**
   * Extracts long value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Long> longValueExtractor() {
    return ValidatingValueExtractor.<Long>builder()
        .setExtractor(JsonNode::longValue)
        .setValidator(jsonNode -> jsonNode.isIntegralNumber() && jsonNode.canConvertToLong())
        .build();
  }

  /**
   * Extracts float value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Float> floatValueExtractor() {
    return ValidatingValueExtractor.<Float>builder()
        .setExtractor(JsonNode::floatValue)
        .setValidator(
            jsonNode ->
                jsonNode.isFloat()

                    // Either floating number which allows lossless conversion to float
                    || (jsonNode.isFloatingPointNumber()
                        && jsonNode.doubleValue() == (double) (float) jsonNode.doubleValue())

                    // Or an integral number which allows lossless conversion to float.
                    // Compared through BigDecimal for the same reason as the double branch
                    // below: narrowing an out-of-range float back to int saturates rather than
                    // overflowing, so Integer.MAX_VALUE survives an int round-trip even though
                    // the float it went through is 2147483648.
                    || (jsonNode.isIntegralNumber()
                        && jsonNode.canConvertToInt()
                        && jsonNode
                                .decimalValue()
                                .compareTo(BigDecimal.valueOf(jsonNode.floatValue()))
                            == 0))
        .build();
  }

  /**
   * Extracts double value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Double> doubleValueExtractor() {
    return ValidatingValueExtractor.<Double>builder()
        .setExtractor(JsonNode::doubleValue)
        .setValidator(
            jsonNode ->
                jsonNode.isDouble()

                    // Either an integral number which allows lossless conversion to double.
                    // Compared through BigDecimal, the same way the decimal branch below is: a
                    // long round-trip cannot express this, because narrowing an out-of-range
                    // double back to long saturates rather than overflowing, so Long.MAX_VALUE
                    // would look like it survived the trip when it did not.
                    || (jsonNode.isIntegralNumber()
                        && jsonNode.canConvertToLong()
                        && jsonNode
                                .decimalValue()
                                .compareTo(BigDecimal.valueOf(jsonNode.doubleValue()))
                            == 0)

                    // Or a decimal number which allows lossless conversion to float
                    || (jsonNode.isFloatingPointNumber()
                        && jsonNode
                                .decimalValue()
                                .compareTo(BigDecimal.valueOf(jsonNode.doubleValue()))
                            == 0))
        .build();
  }

  /**
   * Extracts boolean value from JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Boolean> booleanValueExtractor() {
    return ValidatingValueExtractor.<Boolean>builder()
        .setExtractor(JsonNode::booleanValue)
        .setValidator(JsonNode::isBoolean)
        .build();
  }

  /**
   * Extracts string value from the JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<String> stringValueExtractor() {
    return ValidatingValueExtractor.<String>builder()
        .setExtractor(JsonNode::textValue)
        .setValidator(JsonNode::isTextual)
        .build();
  }

  /**
   * Extracts BigDecimal from the JsonNode if it is within bounds.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<BigDecimal> decimalValueExtractor() {
    return ValidatingValueExtractor.<BigDecimal>builder()
        .setExtractor(JsonNode::decimalValue)
        .setValidator(jsonNode -> jsonNode.isNumber())
        .build();
  }

  /**
   * Extracts Instant from the JsonNode (ISO 8601 format string) if it is valid.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<Instant> datetimeValueExtractor() {
    return ValidatingValueExtractor.<Instant>builder()
        .setExtractor(jsonNode -> parseIsoDateTimeToInstant(jsonNode.textValue()))
        .setValidator(JsonNode::isTextual)
        .build();
  }

  /**
   * Parses an ISO-8601 timestamp string into a Joda {@link Instant}.
   *
   * <p>Uses a zero-allocation fast path for standard {@code YYYY-MM-DD('T'|' ')HH:MM:SS(.f{1,9})?
   * (Z|[+-]HH:MM|[+-]HHMM)} timestamps (years 0001..9999) and falls back to Joda {@link
   * DateTime#parse(String)} for all other formats and invalid inputs.
   */
  static Instant parseIsoDateTimeToInstant(String text) {
    long millis = tryParseIsoDateTimeMillis(text);
    if (millis != FAST_PARSE_FAILED) {
      return new Instant(millis);
    }
    if (text.indexOf(' ') >= 0) {
      text = text.replace(' ', 'T');
    }
    return DateTime.parse(text).toInstant();
  }

  /**
   * Fixed-position ASCII fast path for RFC 3339 Section 5.6 date-time strings (plus ISO-8601 {@code
   * [+-]HHMM} offsets) with years {@code 0001..9999}. Returns {@link #FAST_PARSE_FAILED} for any
   * other format or invalid input so callers fall back to Joda {@link DateTime#parse(String)}.
   *
   * @see <a href="https://datatracker.ietf.org/doc/html/rfc3339#section-5.6">RFC 3339 Section
   *     5.6</a>
   */
  private static long tryParseIsoDateTimeMillis(String s) {
    int len = s.length();
    if (len < 20) {
      return FAST_PARSE_FAILED;
    }
    if (s.charAt(4) != '-' || s.charAt(7) != '-') {
      return FAST_PARSE_FAILED;
    }
    char sep = s.charAt(10);
    if (sep != 'T' && sep != ' ') {
      return FAST_PARSE_FAILED;
    }
    if (s.charAt(13) != ':' || s.charAt(16) != ':') {
      return FAST_PARSE_FAILED;
    }

    int yHi = parse2Digits(s.charAt(0), s.charAt(1));
    int yLo = parse2Digits(s.charAt(2), s.charAt(3));
    int month = parse2Digits(s.charAt(5), s.charAt(6));
    int day = parse2Digits(s.charAt(8), s.charAt(9));
    int hour = parse2Digits(s.charAt(11), s.charAt(12));
    int minute = parse2Digits(s.charAt(14), s.charAt(15));
    int second = parse2Digits(s.charAt(17), s.charAt(18));
    if ((yHi | yLo | month | day | hour | minute | second) < 0) {
      return FAST_PARSE_FAILED;
    }
    int year = yHi * 100 + yLo;
    if (year < 1
        || month < 1
        || month > 12
        || day < 1
        || day > daysInMonth(year, month)
        || hour > 23
        || minute > 59
        || second > 59) {
      return FAST_PARSE_FAILED;
    }

    int pos = 19;
    int millis = 0;
    if (s.charAt(pos) == '.') {
      pos++;
      int fracDigits = 0;
      while (pos < len) {
        int d = s.charAt(pos) - '0';
        if (d < 0 || d > 9) {
          break;
        }
        if (fracDigits == 0) {
          millis = d * 100;
        } else if (fracDigits == 1) {
          millis += d * 10;
        } else if (fracDigits == 2) {
          millis += d;
        } else if (fracDigits >= 9) {
          return FAST_PARSE_FAILED;
        }
        fracDigits++;
        pos++;
      }
      if (fracDigits == 0 || pos >= len) {
        return FAST_PARSE_FAILED;
      }
    }

    long offsetSeconds;
    char tz = s.charAt(pos);
    if (tz == 'Z') {
      if (pos + 1 != len) {
        return FAST_PARSE_FAILED;
      }
      offsetSeconds = 0L;
    } else if (tz == '+' || tz == '-') {
      int remaining = len - pos;
      int tzHour;
      int tzMin;
      if (remaining == 6 && s.charAt(pos + 3) == ':') {
        tzHour = parse2Digits(s.charAt(pos + 1), s.charAt(pos + 2));
        tzMin = parse2Digits(s.charAt(pos + 4), s.charAt(pos + 5));
      } else if (remaining == 5) {
        tzHour = parse2Digits(s.charAt(pos + 1), s.charAt(pos + 2));
        tzMin = parse2Digits(s.charAt(pos + 3), s.charAt(pos + 4));
      } else {
        return FAST_PARSE_FAILED;
      }
      if ((tzHour | tzMin) < 0 || tzHour > 23 || tzMin > 59) {
        return FAST_PARSE_FAILED;
      }
      offsetSeconds = tzHour * 3600L + tzMin * 60L;
      if (tz == '-') {
        offsetSeconds = -offsetSeconds;
      }
    } else {
      return FAST_PARSE_FAILED;
    }

    return toEpochMillis(year, month, day, hour, minute, second, millis, offsetSeconds);
  }

  private static long toEpochMillis(
      int year,
      int month,
      int day,
      int hour,
      int minute,
      int second,
      int millis,
      long offsetSeconds) {
    // Howard Hinnant's days_from_civil algorithm (proleptic Gregorian civil date to Unix epoch
    // day, matching Joda ISOChronology): shifts years to start on March 1 and subtracts 719468
    // (days from 0000-03-01 to 1970-01-01). Callers enforce year >= 1 so y >= 0 and Java's
    // truncating division matches floor division.
    // Reference: https://howardhinnant.github.io/date_algorithms.html#days_from_civil
    long y = (month <= 2) ? (year - 1L) : (long) year;
    long era = y / 400L;
    long yoe = y - era * 400L;
    long doy = (153L * (month + (month > 2 ? -3 : 9)) + 2L) / 5L + day - 1L;
    long doe = yoe * 365L + yoe / 4L - yoe / 100L + doy;
    long epochDay = era * 146097L + doe - 719468L;
    long epochSec = epochDay * 86400L + hour * 3600L + minute * 60L + second - offsetSeconds;
    return epochSec * 1000L + millis;
  }

  private static int parse2Digits(char c0, char c1) {
    int d0 = c0 - '0';
    int d1 = c1 - '0';
    if ((d0 | d1) < 0 || d0 > 9 || d1 > 9) {
      return -1;
    }
    return d0 * 10 + d1;
  }

  private static int daysInMonth(int year, int month) {
    switch (month) {
      case 2:
        return ((year & 3) == 0 && (year % 100 != 0 || year % 400 == 0)) ? 29 : 28;
      case 4:
      case 6:
      case 9:
      case 11:
        return 30;
      default:
        return 31;
    }
  }

  /**
   * Extracts LocalDate from the JsonNode (ISO 8601 format string) if it is valid.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<LocalDate> dateValueExtractor() {
    return ValidatingValueExtractor.<LocalDate>builder()
        .setExtractor(jsonNode -> LocalDate.parse(jsonNode.textValue()))
        .setValidator(JsonNode::isTextual)
        .build();
  }

  /**
   * Extracts LocalTime from the JsonNode (ISO 8601 format string) if it is valid.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<LocalTime> timeValueExtractor() {
    return ValidatingValueExtractor.<LocalTime>builder()
        .setExtractor(jsonNode -> LocalTime.parse(jsonNode.textValue()))
        .setValidator(JsonNode::isTextual)
        .build();
  }

  /**
   * Extracts LocalDateTime from the JsonNode (ISO 8601 format string) if it is valid.
   *
   * <p>Throws {@link UnsupportedRowJsonException} if value is out of bounds.
   */
  static ValueExtractor<LocalDateTime> localDatetimeValueExtractor() {
    return ValidatingValueExtractor.<LocalDateTime>builder()
        .setExtractor(jsonNode -> LocalDateTime.parse(jsonNode.textValue()))
        .setValidator(JsonNode::isTextual)
        .build();
  }

  @AutoValue
  public abstract static class ValidatingValueExtractor<W> implements ValueExtractor<W> {

    abstract Predicate<JsonNode> validator();

    abstract Function<JsonNode, W> extractor();

    static <T> Builder<T> builder() {
      return new AutoValue_RowJsonValueExtractors_ValidatingValueExtractor.Builder<>();
    }

    @Override
    public W extractValue(JsonNode value) {
      if (!validator().test(value)) {
        throw new UnsupportedRowJsonException(
            "Value \""
                + value.asText()
                + "\" "
                + "is out of range for the type of the field defined in the row schema.");
      }

      return extractor().apply(value);
    }

    @AutoValue.Builder
    abstract static class Builder<W> {
      abstract Builder<W> setValidator(Predicate<JsonNode> validator);

      abstract Builder<W> setExtractor(Function<JsonNode, W> extractor);

      abstract ValidatingValueExtractor<W> build();
    }
  }
}
