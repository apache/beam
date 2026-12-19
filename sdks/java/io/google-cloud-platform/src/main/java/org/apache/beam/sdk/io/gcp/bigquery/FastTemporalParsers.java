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

import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.DATETIME_SPACE_FORMATTER;
import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TIMESTAMP_FORMATTER;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryUtils.TimestampPicos;

/**
 * Zero-allocation, exception-free ASCII fast-path parsers for BigQuery {@code TIMESTAMP}, {@code
 * DATETIME}, {@code DATE}, {@code TIME}, and picosecond {@code TIMESTAMP} strings. Any unusual
 * format (such as IANA zone region IDs) or invalid input delegates to the existing {@code
 * java.time} / {@link TimestampPicos} fallback so parsing and error semantics remain identical.
 */
final class FastTemporalParsers {
  private static final long DAYS_0000_TO_1970 = 719528L;
  private static final DateTimeFormatter TIMESTAMP_FORMATTER_UTC =
      TIMESTAMP_FORMATTER.withZone(ZoneOffset.UTC);

  // Powers of 10 used to scale 1..9 fractional digits to nanoseconds.
  private static final int[] POW10_NANO = {
    1_000_000_000, 100_000_000, 10_000_000, 1_000_000, 100_000, 10_000, 1_000, 100, 10, 1
  };

  private FastTemporalParsers() {}

  private static boolean isLeapYear(int year) {
    return (year & 3) == 0 && (year % 100 != 0 || year % 400 == 0);
  }

  private static int daysInMonth(int year, int month) {
    switch (month) {
      case 2:
        return isLeapYear(year) ? 29 : 28;
      case 4:
      case 6:
      case 9:
      case 11:
        return 30;
      default:
        return 31;
    }
  }

  /** Computes epoch day using the exact Gregorian formula of {@link LocalDate#toEpochDay()}. */
  static long epochDayFromDate(int year, int month, int day) {
    long y = year;
    long m = month;
    long total = 365L * y;
    if (y >= 0) {
      total += (y + 3) / 4 - (y + 99) / 100 + (y + 399) / 400;
    } else {
      total -= y / -4 - y / -100 + y / -400;
    }
    total += (367L * m - 362L) / 12L;
    total += day - 1L;
    if (m > 2) {
      total--;
      if (!isLeapYear(year)) {
        total--;
      }
    }
    return total - DAYS_0000_TO_1970;
  }

  private static int parse2Digits(String s, int pos) {
    int d0 = s.charAt(pos) - '0';
    int d1 = s.charAt(pos + 1) - '0';
    if ((d0 | d1) < 0 || d0 > 9 || d1 > 9) {
      return -1;
    }
    return d0 * 10 + d1;
  }

  private static int parse4Digits(String s, int pos) {
    int d0 = s.charAt(pos) - '0';
    int d1 = s.charAt(pos + 1) - '0';
    int d2 = s.charAt(pos + 2) - '0';
    int d3 = s.charAt(pos + 3) - '0';
    if ((d0 | d1 | d2 | d3) < 0 || d0 > 9 || d1 > 9 || d2 > 9 || d3 > 9) {
      return -1;
    }
    return d0 * 1000 + d1 * 100 + d2 * 10 + d3;
  }

  static int parseDateEpochDay(String s) {
    if (s.length() == 10 && s.charAt(4) == '-' && s.charAt(7) == '-') {
      int year = parse4Digits(s, 0);
      int month = parse2Digits(s, 5);
      int day = parse2Digits(s, 8);
      if (year >= 0 && month >= 1 && month <= 12 && day >= 1 && day <= daysInMonth(year, month)) {
        return (int) epochDayFromDate(year, month, day);
      }
    }
    return (int) LocalDate.parse(s).toEpochDay();
  }

  static long parseTimeMicros(String s) {
    int len = s.length();
    if (len >= 5 && s.charAt(2) == ':') {
      int hour = parse2Digits(s, 0);
      int minute = parse2Digits(s, 3);
      if (hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59) {
        if (len == 5) {
          return ((long) ((hour << 12) | (minute << 6))) << 20;
        }
        if (len >= 8 && s.charAt(5) == ':') {
          int second = parse2Digits(s, 6);
          if (second >= 0 && second <= 59) {
            if (len == 8) {
              return ((long) ((hour << 12) | (minute << 6) | second)) << 20;
            }
            if (s.charAt(8) == '.' && len >= 10 && len <= 18) {
              int micros = parseFractionMicrosExact(s, 9, len);
              if (micros >= 0) {
                return (((long) ((hour << 12) | (minute << 6) | second)) << 20) | micros;
              }
            }
          }
        }
      }
    }
    return CivilTimeEncoder.encodePacked64TimeMicros(LocalTime.parse(s));
  }

  static long parseDatetimeMicros(String s) {
    int len = s.length();
    if (len >= 16
        && s.charAt(4) == '-'
        && s.charAt(7) == '-'
        && (s.charAt(10) == 'T' || s.charAt(10) == ' ')
        && s.charAt(13) == ':') {
      int year = parse4Digits(s, 0);
      int month = parse2Digits(s, 5);
      int day = parse2Digits(s, 8);
      int hour = parse2Digits(s, 11);
      int minute = parse2Digits(s, 14);
      if (year >= 1
          && year <= 9999
          && month >= 1
          && month <= 12
          && day >= 1
          && day <= daysInMonth(year, month)
          && hour >= 0
          && hour <= 23
          && minute >= 0
          && minute <= 59) {
        int second = 0;
        int micros = 0;
        boolean ok = false;
        if (len == 16) {
          ok = true;
        } else if (len >= 19 && s.charAt(16) == ':') {
          second = parse2Digits(s, 17);
          if (second >= 0 && second <= 59) {
            if (len == 19) {
              ok = true;
            } else if (s.charAt(19) == '.' && len >= 21 && len <= 29) {
              micros = parseFractionMicrosExact(s, 20, len);
              ok = micros >= 0;
            }
          }
        }
        if (ok) {
          long dtSec =
              ((long) year << 26)
                  | ((long) month << 22)
                  | ((long) day << 17)
                  | ((long) hour << 12)
                  | ((long) minute << 6)
                  | second;
          return (dtSec << 20) | micros;
        }
      }
    }
    if (len > 10 && s.charAt(10) == ' ') {
      return CivilTimeEncoder.encodePacked64DatetimeMicros(
          LocalDateTime.parse(s, DATETIME_SPACE_FORMATTER));
    }
    try {
      return CivilTimeEncoder.encodePacked64DatetimeMicros(LocalDateTime.parse(s));
    } catch (DateTimeParseException e2) {
      return CivilTimeEncoder.encodePacked64DatetimeMicros(
          LocalDateTime.parse(s, DATETIME_SPACE_FORMATTER));
    }
  }

  /**
   * Parses 1..9 fractional digits where digits 7..9 must be zero (matching {@link
   * CivilTimeEncoder}'s microsecond precision check). Returns {@code -1} on mismatch.
   */
  private static int parseFractionMicrosExact(String s, int start, int end) {
    int count = end - start;
    if (count < 1 || count > 9) {
      return -1;
    }
    int val = 0;
    int microDigits = Math.min(count, 6);
    for (int i = 0; i < microDigits; i++) {
      int d = s.charAt(start + i) - '0';
      if (d < 0 || d > 9) {
        return -1;
      }
      val = val * 10 + d;
    }
    for (int i = 6; i < count; i++) {
      if (s.charAt(start + i) != '0') {
        return -1;
      }
    }
    for (int i = microDigits; i < 6; i++) {
      val *= 10;
    }
    return val;
  }

  static long parseTimestampMicros(String s) {
    int len = s.length();
    if (len == 0) {
      return parseTimestampMicrosFallback(s);
    }

    // Fast path 1: pure integer epoch-millis string (e.g. "1718454840000", "-12345").
    char first = s.charAt(0);
    if (len < 16 || (first == '-' && len <= 16)) {
      int startIdx = (first == '-') ? 1 : 0;
      if (startIdx < len && len - startIdx <= 15) {
        long millis = 0L;
        boolean allDigits = true;
        for (int i = startIdx; i < len; i++) {
          int d = s.charAt(i) - '0';
          if (d < 0 || d > 9) {
            allDigits = false;
            break;
          }
          millis = millis * 10L + d;
        }
        if (allDigits) {
          if (first == '-') {
            millis = -millis;
          }
          return millis * 1_000L;
        }
      }
    }

    // Fast path 2: YYYY-MM-DD[T| ]HH:MM[:SS[.f{1,9}]][Z| UTC|±HH(:MM(:SS)?)?]
    if (len >= 16
        && s.charAt(4) == '-'
        && s.charAt(7) == '-'
        && (s.charAt(10) == 'T' || s.charAt(10) == ' ')
        && s.charAt(13) == ':') {
      int year = parse4Digits(s, 0);
      int month = parse2Digits(s, 5);
      int day = parse2Digits(s, 8);
      int hour = parse2Digits(s, 11);
      int minute = parse2Digits(s, 14);
      if (year >= 0
          && month >= 1
          && month <= 12
          && day >= 1
          && day <= daysInMonth(year, month)
          && hour >= 0
          && hour <= 23
          && minute >= 0
          && minute <= 59) {
        int idx = 16;
        int second = 0;
        int nanos = 0;
        boolean timeOk = true;
        if (idx < len && s.charAt(idx) == ':') {
          if (idx + 3 <= len) {
            second = parse2Digits(s, idx + 1);
            if (second >= 0 && second <= 59) {
              idx += 3;
              if (idx < len && s.charAt(idx) == '.') {
                idx++;
                int fracStart = idx;
                int fracVal = 0;
                while (idx < len) {
                  int d = s.charAt(idx) - '0';
                  if (d < 0 || d > 9) {
                    break;
                  }
                  fracVal = fracVal * 10 + d;
                  idx++;
                  if (idx - fracStart > 9) {
                    timeOk = false;
                    break;
                  }
                }
                int fracDigits = idx - fracStart;
                if (fracDigits == 0 || fracDigits > 9) {
                  timeOk = false;
                } else {
                  nanos = fracVal * POW10_NANO[fracDigits];
                }
              }
            } else {
              timeOk = false;
            }
          } else {
            timeOk = false;
          }
        }
        if (timeOk) {
          int offsetSec = parseTimestampZoneOffsetSeconds(s, idx, len);
          if (offsetSec != Integer.MIN_VALUE) {
            long epochSecond =
                epochDayFromDate(year, month, day) * 86400L
                    + hour * 3600L
                    + minute * 60L
                    + second
                    - offsetSec;
            return epochSecond * 1_000_000L + (nanos / 1000);
          }
        }
      }
    }

    return parseTimestampMicrosFallback(s);
  }

  /**
   * Parses trailing zone suffix for {@link #parseTimestampMicros(String)}: empty (UTC), {@code
   * "Z"}, {@code " UTC"}, or numeric offset {@code ±HH}, {@code ±HH:MM}, {@code ±HH:MM:SS}. Returns
   * {@link Integer#MIN_VALUE} if unrecognized (triggering formatter fallback).
   */
  private static int parseTimestampZoneOffsetSeconds(String s, int idx, int len) {
    int rem = len - idx;
    if (rem == 0) {
      return 0;
    }
    char c = s.charAt(idx);
    if (rem == 1 && c == 'Z') {
      return 0;
    }
    if (rem == 4
        && c == ' '
        && s.charAt(idx + 1) == 'U'
        && s.charAt(idx + 2) == 'T'
        && s.charAt(idx + 3) == 'C') {
      return 0;
    }
    if (c == '+' || c == '-') {
      int sign = (c == '-') ? -1 : 1;
      int offH;
      int offM = 0;
      int offS = 0;
      if (rem == 3) {
        // ±HH
        offH = parse2Digits(s, idx + 1);
      } else if (rem == 6 && s.charAt(idx + 3) == ':') {
        // ±HH:MM
        offH = parse2Digits(s, idx + 1);
        offM = parse2Digits(s, idx + 4);
      } else if (rem == 9 && s.charAt(idx + 3) == ':' && s.charAt(idx + 6) == ':') {
        // ±HH:MM:SS
        offH = parse2Digits(s, idx + 1);
        offM = parse2Digits(s, idx + 4);
        offS = parse2Digits(s, idx + 7);
      } else {
        return Integer.MIN_VALUE;
      }
      if (offH < 0 || offH > 18 || offM < 0 || offM > 59 || offS < 0 || offS > 59) {
        return Integer.MIN_VALUE;
      }
      if (offH == 18 && (offM != 0 || offS != 0)) {
        return Integer.MIN_VALUE;
      }
      return sign * (offH * 3600 + offM * 60 + offS);
    }
    return Integer.MIN_VALUE;
  }

  private static long parseTimestampMicrosFallback(String value) {
    try {
      Instant timestamp = Instant.from(TIMESTAMP_FORMATTER.parse(value));
      return TableRowToStorageApiProto.toEpochMicros(timestamp);
    } catch (DateTimeException e) {
      try {
        Instant timestamp = Instant.from(TIMESTAMP_FORMATTER_UTC.parse(value));
        return TableRowToStorageApiProto.toEpochMicros(timestamp);
      } catch (DateTimeParseException err) {
        Instant timestamp = Instant.ofEpochMilli(Long.parseLong(value));
        return TableRowToStorageApiProto.toEpochMicros(timestamp);
      }
    }
  }

  static void writeTimestampPicosString(ProtoWireBuffer writer, int wireTag, String s) {
    int len = s.length();
    if (len >= 20
        && s.charAt(4) == '-'
        && s.charAt(7) == '-'
        && s.charAt(13) == ':'
        && s.charAt(16) == ':') {
      char sep = s.charAt(10);
      boolean endsZ = s.charAt(len - 1) == 'Z';
      boolean endsSpaceUtc =
          !endsZ
              && len >= 23
              && s.charAt(len - 4) == ' '
              && s.charAt(len - 3) == 'U'
              && s.charAt(len - 2) == 'T'
              && s.charAt(len - 1) == 'C';
      if ((endsZ && sep == 'T') || (endsSpaceUtc && (sep == 'T' || sep == ' '))) {
        int year = parse4Digits(s, 0);
        int month = parse2Digits(s, 5);
        int day = parse2Digits(s, 8);
        int hour = parse2Digits(s, 11);
        int minute = parse2Digits(s, 14);
        int second = parse2Digits(s, 17);
        if (year >= 0
            && month >= 1
            && month <= 12
            && day >= 1
            && day <= daysInMonth(year, month)
            && hour >= 0
            && hour <= 23
            && minute >= 0
            && minute <= 59
            && second >= 0
            && second <= 59) {
          int suffixStart = endsZ ? len - 1 : len - 4;
          long picos = 0L;
          boolean fracOk = false;
          if (suffixStart == 19) {
            fracOk = true;
          } else if (s.charAt(19) == '.') {
            int fracDigits = suffixStart - 20;
            if (fracDigits >= 1 && (fracDigits <= 9 || (endsZ && fracDigits == 12))) {
              long val = 0L;
              fracOk = true;
              for (int i = 20; i < suffixStart; i++) {
                int d = s.charAt(i) - '0';
                if (d < 0 || d > 9) {
                  fracOk = false;
                  break;
                }
                val = val * 10L + d;
              }
              if (fracOk) {
                picos = fracDigits == 12 ? val : (val * POW10_NANO[fracDigits]) * 1_000L;
              }
            }
          }
          if (fracOk) {
            long epochSecond =
                epochDayFromDate(year, month, day) * 86400L + hour * 3600L + minute * 60L + second;
            writer.writeTimestampPicos(wireTag, epochSecond, picos);
            return;
          }
        }
      }
    }
    TimestampPicos parsed = TimestampPicos.fromString(s);
    writer.writeTimestampPicos(wireTag, parsed.seconds, parsed.picoseconds);
  }
}
