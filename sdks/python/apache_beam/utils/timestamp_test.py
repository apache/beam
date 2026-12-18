#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Unit tests for time utilities."""

# pytype: skip-file

import datetime
import unittest
import zoneinfo

import pytz
from google.protobuf import duration_pb2
from google.protobuf import timestamp_pb2

from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import MIN_TIMESTAMP
from apache_beam.utils.timestamp import DateTime
from apache_beam.utils.timestamp import Duration
from apache_beam.utils.timestamp import Timestamp

try:
  import pandas
except ImportError:
  pandas = None

try:
  import pyarrow
except ImportError:
  pyarrow = None


class TimestampTest(unittest.TestCase):
  def test_of(self):
    interval = Timestamp(123)
    self.assertEqual(id(interval), id(Timestamp.of(interval)))
    self.assertEqual(interval, Timestamp.of(123.0))
    with self.assertRaises(TypeError):
      Timestamp.of(Duration(10))

  def test_precision(self):
    self.assertEqual(Timestamp(10000000) % 0.1, 0)
    self.assertEqual(Timestamp(10000000) % 0.05, 0)
    self.assertEqual(Timestamp(10000000) % 0.000005, 0)
    self.assertEqual(Timestamp(10000000) % Duration(0.1), 0)
    self.assertEqual(Timestamp(10000000) % Duration(0.05), 0)
    self.assertEqual(Timestamp(10000000) % Duration(0.000005), 0)

  def test_utc_timestamp(self):
    self.assertEqual(Timestamp(10000000).to_rfc3339(), '1970-04-26T17:46:40Z')
    self.assertEqual(
        Timestamp(10000000.000001).to_rfc3339(), '1970-04-26T17:46:40.000001Z')
    self.assertEqual(
        Timestamp(1458343379.123456).to_rfc3339(),
        '2016-03-18T23:22:59.123456Z')

  def test_from_rfc3339(self):
    test_cases = [
        (10000000, '1970-04-26T17:46:40Z'),
        (10000000.000001, '1970-04-26T17:46:40.000001Z'),
        (1458343379.123456, '2016-03-18T23:22:59.123456Z'),
    ]
    for seconds_float, rfc3339_str in test_cases:
      self.assertEqual(
          Timestamp(seconds_float), Timestamp.from_rfc3339(rfc3339_str))
      self.assertEqual(
          rfc3339_str, Timestamp.from_rfc3339(rfc3339_str).to_rfc3339())

  def test_from_rfc3339_naive_iso8601(self):
    self.assertEqual(
        Timestamp(10000000), Timestamp.from_rfc3339('1970-04-26T17:46:40'))
    self.assertEqual(
        Timestamp(10000000, 123456789, 9),
        Timestamp.from_rfc3339('1970-04-26T17:46:40.123456789'))

  def test_from_rfc3339_with_timezone(self):
    test_cases = [
        (1458328979.123456, '2016-03-18T23:22:59.123456+04:00'),
        (1458357779.123456, '2016-03-18T23:22:59.123456-04:00'),
    ]
    for seconds_float, rfc3339_str in test_cases:
      self.assertEqual(
          Timestamp(seconds_float), Timestamp.from_rfc3339(rfc3339_str))

  def test_from_rfc3339_failure(self):
    with self.assertRaisesRegex(ValueError, 'parse'):
      Timestamp.from_rfc3339('not rfc3339')
    with self.assertRaisesRegex(ValueError, 'parse'):
      Timestamp.from_rfc3339('2016-03-18T23:22:59.123456Z unparseable')

  def test_from_utc_datetime(self):
    self.assertEqual(
        Timestamp.from_utc_datetime(
            datetime.datetime(1970, 1, 1, tzinfo=pytz.utc)),
        Timestamp(0))
    self.assertEqual(
        Timestamp.from_utc_datetime(
            datetime.datetime(1970, 1, 1, tzinfo=zoneinfo.ZoneInfo("UTC"))),
        Timestamp(0))
    with self.assertRaisesRegex(ValueError, r'UTC'):
      Timestamp.from_utc_datetime(
          datetime.datetime(1970, 1, 1, tzinfo=pytz.timezone('US/Eastern')))
    with self.assertRaisesRegex(ValueError, r'dt has no timezone info'):
      Timestamp.from_utc_datetime(datetime.datetime(1970, 1, 1, tzinfo=None))

  def test_from_to_utc_datetime(self):
    timestamp = Timestamp(seconds=1458343379.123456)
    dt = timestamp.to_utc_datetime(has_tz=True)
    self.assertEqual(timestamp, Timestamp.from_utc_datetime(dt))

  def test_to_utc_isoformat(self):
    self.assertEqual(Timestamp(100).to_utc_isoformat(), '1970-01-01T00:01:40')
    self.assertEqual(
        Timestamp(1458343379.123456).to_utc_isoformat(),
        '2016-03-18T23:22:59.123456')
    # datetime does not support the years of MIN_TIMESTAMP and MAX_TIMESTAMP.
    self.assertEqual(
        MIN_TIMESTAMP.to_utc_isoformat(), '-290308-12-21T19:59:05.225000')
    self.assertEqual(
        MAX_TIMESTAMP.to_utc_isoformat(), '294247-01-10T04:00:54.775000')
    # The first second after, the last second before, and the year before the
    # years that datetime supports.
    self.assertEqual(
        Timestamp(253402300800).to_utc_isoformat(), '10000-01-01T00:00:00')
    self.assertEqual(
        Timestamp(-62135596801).to_utc_isoformat(), '0000-12-31T23:59:59')
    self.assertEqual(
        Timestamp(-62167219201).to_utc_isoformat(), '-0001-12-31T23:59:59')
    with self.assertRaises(ValueError):
      Timestamp(1, 1, precision=9).to_utc_isoformat()

  def test_arithmetic(self):
    # Supported operations.
    self.assertEqual(Timestamp(123) + 456, 579)
    self.assertEqual(Timestamp(123) + Duration(456), 579)
    self.assertEqual(456 + Timestamp(123), 579)
    self.assertEqual(Duration(456) + Timestamp(123), 579)
    self.assertEqual(Timestamp(123) - 456, -333)
    self.assertEqual(Timestamp(123) - Duration(456), -333)
    self.assertEqual(Timestamp(1230) % 456, 318)
    self.assertEqual(Timestamp(1230) % Duration(456), 318)
    self.assertEqual(Timestamp(123) - Timestamp(100), 23)

    # Check that direct comparison of Timestamp and Duration is allowed.
    self.assertTrue(Duration(123) == Timestamp(123))
    self.assertTrue(Timestamp(123) == Duration(123))
    self.assertFalse(Duration(123) == Timestamp(1230))
    self.assertFalse(Timestamp(123) == Duration(1230))

    # Check return types.
    self.assertEqual((Timestamp(123) + 456).__class__, Timestamp)
    self.assertEqual((Timestamp(123) + Duration(456)).__class__, Timestamp)
    self.assertEqual((456 + Timestamp(123)).__class__, Timestamp)
    self.assertEqual((Duration(456) + Timestamp(123)).__class__, Timestamp)
    self.assertEqual((Timestamp(123) - 456).__class__, Timestamp)
    self.assertEqual((Timestamp(123) - Duration(456)).__class__, Timestamp)
    self.assertEqual((Timestamp(1230) % 456).__class__, Duration)
    self.assertEqual((Timestamp(1230) % Duration(456)).__class__, Duration)
    self.assertEqual((Timestamp(123) - Timestamp(100)).__class__, Duration)

    # Unsupported operations.
    with self.assertRaises(TypeError):
      self.assertEqual(Timestamp(123) * 456, 56088)
    with self.assertRaises(TypeError):
      self.assertEqual(Timestamp(123) * Duration(456), 56088)
    with self.assertRaises(TypeError):
      self.assertEqual(456 * Timestamp(123), 56088)
    with self.assertRaises(TypeError):
      self.assertEqual(Duration(456) * Timestamp(123), 56088)
    with self.assertRaises(TypeError):
      self.assertEqual(456 - Timestamp(123), 333)
    with self.assertRaises(TypeError):
      self.assertEqual(Duration(456) - Timestamp(123), 333)
    with self.assertRaises(TypeError):
      self.assertEqual(-Timestamp(123), -123)  # pylint: disable=invalid-unary-operand-type
    with self.assertRaises(TypeError):
      self.assertEqual(-Timestamp(123), -Duration(123))  # pylint: disable=invalid-unary-operand-type
    with self.assertRaises(TypeError):
      self.assertEqual(1230 % Timestamp(456), 318)
    with self.assertRaises(TypeError):
      self.assertEqual(Duration(1230) % Timestamp(456), 318)

  def test_sort_order(self):
    self.assertEqual([-63, Timestamp(-3), 2, 9, Timestamp(292.3), 500],
                     sorted([9, 2, Timestamp(-3), Timestamp(292.3), -63, 500]))
    self.assertEqual([4, 5, Timestamp(6), Timestamp(7), 8, 9],
                     sorted([9, 8, Timestamp(7), Timestamp(6), 5, 4]))

  def test_str(self):
    self.assertEqual('Timestamp(1.234567)', str(Timestamp(1.234567)))
    self.assertEqual('Timestamp(-1.234567)', str(Timestamp(-1.234567)))
    self.assertEqual(
        'Timestamp(-999999999.900000)', str(Timestamp(-999999999.9)))
    self.assertEqual('Timestamp(999999999)', str(Timestamp(999999999)))
    self.assertEqual('Timestamp(-999999999)', str(Timestamp(-999999999)))

  def test_now(self):
    now = Timestamp.now()
    self.assertTrue(isinstance(now, Timestamp))

  def test_from_proto(self):
    ts_proto = timestamp_pb2.Timestamp(seconds=1234, nanos=56000)
    actual_ts = Timestamp.from_proto(ts_proto)
    expected_ts = Timestamp(seconds=1234, micros=56)
    self.assertEqual(actual_ts, expected_ts)

  def test_from_proto_with_sub_micro_nanos(self):
    # Sub-microsecond protos produce a nanosecond-precision Timestamp
    # instead of losing precision (or raising, as this method used to).
    actual_ts = Timestamp.from_proto(
        timestamp_pb2.Timestamp(seconds=1234, nanos=56789))
    self.assertEqual(actual_ts.precision(), Timestamp.NANOS_PRECISION)
    self.assertEqual(actual_ts.nanos, 1234 * 10**9 + 56789)

  def test_to_proto(self):
    ts = Timestamp(seconds=1234, micros=56)
    actual_ts_proto = Timestamp.to_proto(ts)
    expected_ts_proto = timestamp_pb2.Timestamp(seconds=1234, nanos=56000)
    self.assertEqual(actual_ts_proto, expected_ts_proto)

  def test_equality(self):
    for min_val in (Timestamp(1), Duration(1), 1, 1.1):
      for max_val in (Timestamp(123), Duration(123), 123, 123.4):
        self.assertTrue(min_val < max_val, "%s < %s" % (min_val, max_val))
        self.assertTrue(min_val <= max_val, "%s <= %s" % (min_val, max_val))
        self.assertTrue(max_val > min_val, "%s > %s" % (max_val, min_val))
        self.assertTrue(max_val >= min_val, "%s >= %s" % (max_val, min_val))


class TimestampPrecisionTest(unittest.TestCase):
  def test_constructor(self):
    ts = Timestamp(seconds=1234, subseconds=123456789, precision=9)
    self.assertEqual(ts.seconds(), 1234)
    self.assertEqual(ts.subseconds(), 123456789)
    self.assertEqual(ts.precision(), 9)
    self.assertEqual(ts.nanos, 1234123456789)

    # Subseconds overflowing a second carry into seconds.
    ts = Timestamp(seconds=1, subseconds=1500, precision=3)
    self.assertEqual(ts.seconds(), 2)
    self.assertEqual(ts.subseconds(), 500)

    # Negative timestamps floor seconds so subseconds stay non-negative.
    ts = Timestamp(seconds=-2, subseconds=500000, precision=6)
    self.assertEqual(ts.seconds(), -2)
    self.assertEqual(ts.subseconds(), 500000)
    self.assertEqual(ts, Timestamp(-1.5))

  def test_constructor_float_rounds_to_nearest(self):
    # Float seconds that are not exactly representable must round to the
    # nearest subsecond unit rather than truncating one unit low.
    self.assertEqual(Timestamp(2.000002).micros, 2000002)
    self.assertEqual(Timestamp(1.000001).micros, 1000001)
    self.assertEqual(Timestamp.of(2.000002).micros, 2000002)
    # Rounding is symmetric about zero (truncation was not).
    self.assertEqual(Timestamp(-2.000002).micros, -2000002)
    self.assertEqual(Timestamp(-2.000002).micros, -Timestamp(2.000002).micros)
    # Exact values are unaffected.
    self.assertEqual(Timestamp(1.5).micros, 1500000)
    self.assertEqual(Timestamp(2).micros, 2000000)
    # Rounding at finer precisions.
    ts = Timestamp(1.234567895, precision=9)
    self.assertEqual(ts.nanos, 1234567895)

  def test_constructor_validation(self):
    with self.assertRaises(ValueError):
      Timestamp(0, 0, precision=10)
    with self.assertRaises(ValueError):
      Timestamp(0, 0, precision=-1)
    with self.assertRaises(TypeError):
      Timestamp(0, 0, precision=6.0)  # type: ignore[arg-type]
    # micros is an alias for subseconds at the default precision only.
    with self.assertRaises(ValueError):
      Timestamp(0, subseconds=1, micros=1)
    with self.assertRaises(ValueError):
      Timestamp(0, precision=9, micros=1)
    self.assertEqual(Timestamp(1, micros=500000), Timestamp(1.5))

  def test_default_precision_is_micros(self):
    self.assertEqual(Timestamp(1.5).precision(), Timestamp.MICROS_PRECISION)
    self.assertEqual(Timestamp.now().precision(), Timestamp.MICROS_PRECISION)

  def test_equality_across_precisions(self):
    self.assertEqual(
        Timestamp(seconds=1, subseconds=500, precision=3),
        Timestamp(seconds=1, subseconds=500000000, precision=9))
    self.assertEqual(
        hash(Timestamp(seconds=1, subseconds=500, precision=3)),
        hash(Timestamp(seconds=1, subseconds=500000000, precision=9)))
    # An equal Duration must hash equal too.
    self.assertEqual(hash(Timestamp(micros=5)), hash(Duration(micros=5)))
    self.assertNotEqual(
        Timestamp(seconds=1, subseconds=500000001, precision=9),
        Timestamp(seconds=1, subseconds=500000, precision=6))

  def test_comparison(self):
    self.assertLess(
        Timestamp(seconds=1, subseconds=500000000, precision=9),
        Timestamp(seconds=1, subseconds=500001, precision=6))
    self.assertGreater(
        Timestamp(seconds=1, subseconds=500000001, precision=9),
        Timestamp(seconds=1, subseconds=500000, precision=6))
    self.assertLess(Timestamp(2.1), Timestamp(3))
    self.assertGreater(Timestamp(3), Timestamp(2.1))

  def test_str(self):
    self.assertEqual('Timestamp(1.500)', str(Timestamp(1, 500, precision=3)))
    self.assertEqual(
        'Timestamp(1.123456789)', str(Timestamp(1, 123456789, precision=9)))
    self.assertEqual(
        'Timestamp(-1.500000000)', str(Timestamp(-1.5, precision=9)))
    self.assertEqual('Timestamp(1)', str(Timestamp(1, precision=9)))
    self.assertEqual('Timestamp(1)', str(Timestamp(1, precision=0)))

  def test_precision_conversion(self):
    ts = Timestamp(seconds=1, subseconds=123456789, precision=9)
    self.assertIs(ts.to_precision(9), ts)
    # Lossless upward conversion.
    up = Timestamp(1.5).to_precision(9)
    self.assertEqual(up.precision(), 9)
    self.assertEqual(up, Timestamp(1.5))
    # Lossy downward conversion requires explicit permission and floors.
    with self.assertRaises(ValueError):
      ts.to_precision(6)
    truncated = ts.to_precision(6, allow_lossy_conversion=True)
    self.assertEqual(truncated.precision(), 6)
    self.assertEqual(truncated.micros, 1123456)
    # A lossless downward conversion doesn't require the flag.
    self.assertEqual(Timestamp(1.5, precision=9).to_precision(3).precision(), 3)
    # Truncation of negative timestamps floors towards negative infinity.
    negative = Timestamp(
        seconds=-1, precision=9).predecessor().to_precision(
            6, allow_lossy_conversion=True)
    self.assertEqual(negative, Timestamp(-1) - Duration(micros=1))

  def test_micros_guard_rail(self):
    ts = Timestamp(seconds=1, subseconds=123456789, precision=9)
    with self.assertRaises(ValueError):
      _ = ts.micros
    self.assertEqual(ts.nanos, 1123456789)
    self.assertEqual(Timestamp(1, 500, precision=3).micros, 1500000)

  def test_predecessor_successor(self):
    ts = Timestamp(seconds=10, precision=9)
    self.assertEqual(ts.predecessor().nanos, 10 * 10**9 - 1)
    self.assertEqual(ts.successor().nanos, 10 * 10**9 + 1)
    self.assertEqual(ts.predecessor().precision(), 9)
    self.assertEqual(ts.successor().seconds(), 10)
    self.assertEqual(ts.predecessor().seconds(), 9)
    # Micros-precision timestamps keep their historical 1-micro step.
    self.assertEqual(Timestamp(10).predecessor().micros, 10 * 10**6 - 1)

  def test_to_utc_datetime_guard_rail(self):
    ts = Timestamp(seconds=1234, subseconds=123456789, precision=9)
    with self.assertRaises(ValueError):
      ts.to_utc_datetime()
    dt = ts.to_utc_datetime(allow_lossy_conversion=True)
    self.assertEqual(dt.microsecond, 123456)
    # Timestamps at or below microsecond precision convert freely.
    Timestamp(1.5).to_utc_datetime()

  def test_to_rfc3339_is_lossless(self):
    ts = Timestamp(seconds=1458343379, subseconds=123456789, precision=9)
    self.assertEqual(ts.to_rfc3339(), '2016-03-18T23:22:59.123456789Z')
    self.assertEqual(Timestamp.from_rfc3339(ts.to_rfc3339()), ts)
    # Whole seconds have no fractional digits, as before.
    self.assertEqual(
        Timestamp(1458343379, precision=9).to_rfc3339(), '2016-03-18T23:22:59Z')

  def test_from_rfc3339_with_nanos(self):
    ts = Timestamp.from_rfc3339('2016-03-18T23:22:59.123456789Z')
    self.assertEqual(ts.precision(), 9)
    self.assertEqual(ts.subseconds(), 123456789)
    # Precision matches the number of fractional digits (above 6).
    ts = Timestamp.from_rfc3339('2016-03-18T23:22:59.1234567Z')
    self.assertEqual(ts.precision(), 7)
    self.assertEqual(ts.subseconds(), 1234567)
    self.assertEqual(Timestamp.from_rfc3339(ts.to_rfc3339()), ts)
    self.assertEqual(
        Timestamp.from_rfc3339('2016-03-18T23:22:59.123Z').precision(), 6)
    with self.assertRaises(ValueError):
      Timestamp.from_rfc3339('2016-03-18T23:22:59.1234567891Z')

  def test_from_rfc3339_with_comma_separator(self):
    # ISO 8601 also allows ',' as the decimal separator.
    ts = Timestamp.from_rfc3339('2016-03-18T23:22:59,123456789Z')
    self.assertEqual(
        ts, Timestamp.from_rfc3339('2016-03-18T23:22:59.123456789Z'))
    self.assertEqual(ts.subseconds(), 123456789)

  def test_proto_round_trip_with_nanos(self):
    ts = Timestamp(seconds=1234, subseconds=123456789, precision=9)
    self.assertEqual(Timestamp.from_proto(ts.to_proto()), ts)
    # Negative timestamps use non-negative proto nanos.
    ts = Timestamp(-1.5, precision=9).predecessor()
    proto = ts.to_proto()
    self.assertEqual(proto.seconds, -2)
    self.assertEqual(proto.nanos, 499999999)
    self.assertEqual(Timestamp.from_proto(proto), ts)

  def test_arithmetic_preserves_precision(self):
    ts = Timestamp(seconds=1, subseconds=123456789, precision=9)
    self.assertEqual((ts + 1).nanos, ts.nanos + 10**9)
    self.assertEqual((ts + 1).precision(), 9)
    self.assertEqual((ts - Duration(micros=1)).nanos, ts.nanos - 1000)
    # Sub-micros precision arithmetic results are widened to micros.
    self.assertEqual((Timestamp(1, 500, precision=3) + 0.5).precision(), 6)

  def test_duration_arithmetic_guard_rail(self):
    ts = Timestamp(seconds=1, subseconds=123456789, precision=9)
    # Exact differences are representable as a (micros) Duration.
    self.assertEqual(ts - (ts - Duration(micros=3)), Duration(micros=3))
    self.assertEqual(ts + Duration(micros=5) - ts, Duration(micros=5))
    # Sub-microsecond differences are not.
    with self.assertRaises(ValueError):
      _ = ts - ts.predecessor()
    with self.assertRaises(ValueError):
      _ = ts % Duration(seconds=1)

  def test_from_rfc3339_fraction_is_exact(self):
    # Expected values are integers taken from the string, never
    # Timestamp(float): both sides would share the same lossy float path.
    # Seconds just above a power of two maximize float error.
    for rfc, want_sec, want_sub, want_p in [
        ('2038-01-19T03:14:08.510215590Z', 2147483648, 510215590, 9),
        ('2004-01-10T13:37:04.611178002Z', 1073741824, 611178002, 9),
        ('1970-01-01T00:00:00.1252641Z', 0, 1252641, 7),
        ('1970-01-01T00:00:00.254229935Z', 0, 254229935, 9),
        ('1969-12-31T23:59:59.746939251Z', -1, 746939251, 9),
        ('9999-12-31T23:59:59.389694109Z', 253402300799, 389694109, 9),
    ]:
      ts = Timestamp.from_rfc3339(rfc)
      self.assertEqual((ts.seconds(), ts.subseconds(), ts.precision()),
                       (want_sec, want_sub, want_p),
                       rfc)


class DurationTest(unittest.TestCase):
  def test_of(self):
    interval = Duration(123)
    self.assertEqual(id(interval), id(Duration.of(interval)))
    self.assertEqual(interval, Duration.of(123.0))
    with self.assertRaises(TypeError):
      Duration.of(Timestamp(10))

  def test_constructor_float_rounds_to_nearest(self):
    # Same float-to-micros conversion as Timestamp: truncating dropped a
    # microsecond whenever seconds * 1e6 landed just below the integer.
    self.assertEqual(Duration(2.000002).micros, 2000002)
    self.assertEqual(Duration(-2.000002).micros, -2000002)
    self.assertEqual(Duration.of(1.000001).micros, 1000001)
    self.assertEqual(Duration(1.5).micros, 1500000)
    for micros in (1056803002554, 544368929943, 33956373746):
      self.assertEqual(Duration(micros / 1000000).micros, micros)

  def test_precision(self):
    self.assertEqual(Duration(10000000) % 0.1, 0)
    self.assertEqual(Duration(10000000) % 0.05, 0)
    self.assertEqual(Duration(10000000) % 0.000005, 0)

  def test_arithmetic(self):
    self.assertEqual(Duration(123) + 456, 579)
    self.assertEqual(456 + Duration(123), 579)
    self.assertEqual(Duration(123) * 456, 56088)
    self.assertEqual(456 * Duration(123), 56088)
    self.assertEqual(Duration(123) - 456, -333)
    self.assertEqual(456 - Duration(123), 333)
    self.assertEqual(-Duration(123), -123)

  def test_sort_order(self):
    self.assertEqual([-63, Duration(-3), 2, 9, Duration(292.3), 500],
                     sorted([9, 2, Duration(-3), Duration(292.3), -63, 500]))
    self.assertEqual([4, 5, Duration(6), Duration(7), 8, 9],
                     sorted([9, 8, Duration(7), Duration(6), 5, 4]))

  def test_str(self):
    self.assertEqual('Duration(1.234567)', str(Duration(1.234567)))
    self.assertEqual('Duration(-1.234567)', str(Duration(-1.234567)))
    self.assertEqual('Duration(-999999999.900000)', str(Duration(-999999999.9)))
    self.assertEqual('Duration(999999999)', str(Duration(999999999)))
    self.assertEqual('Duration(-999999999)', str(Duration(-999999999)))

  def test_from_proto(self):
    dur_proto = duration_pb2.Duration(seconds=1234, nanos=56000)
    actual_dur = Duration.from_proto(dur_proto)
    expected_dur = Duration(seconds=1234, micros=56)
    self.assertEqual(actual_dur, expected_dur)

  def test_from_proto_fails_with_truncation(self):
    # TODO(https://github.com/apache/beam/issues/19922): Better define
    # durations.
    with self.assertRaises(ValueError):
      Duration.from_proto(duration_pb2.Duration(seconds=1234, nanos=56789))

  def test_to_proto(self):
    dur = Duration(seconds=1234, micros=56)
    actual_dur_proto = Duration.to_proto(dur)
    expected_dur_proto = duration_pb2.Duration(seconds=1234, nanos=56000)
    self.assertEqual(actual_dur_proto, expected_dur_proto)

  def test_to_proto_negative(self):
    # A Duration proto with a nonzero nanos must have nanos with the same sign
    # as seconds, and seconds=0 when the duration is under one second.
    for dur, seconds, nanos in [
        (Duration(micros=-1), 0, -1000),
        (Duration(micros=-1500000), -1, -500000000),
        (Duration(seconds=-1234, micros=-56), -1234, -56000),
        (Duration(seconds=-2), -2, 0),
    ]:
      with self.subTest(dur=dur):
        dur_proto = dur.to_proto()
        self.assertEqual(
            dur_proto, duration_pb2.Duration(seconds=seconds, nanos=nanos))
        # ToJsonString validates the proto and raises on a sign mismatch.
        dur_proto.ToJsonString()
        self.assertEqual(Duration.from_proto(dur_proto), dur)


class DateTimeTest(unittest.TestCase):
  def test_constructor(self):
    dt = DateTime(epoch_day=18487, time_of_day=51254123456789, precision=9)
    self.assertEqual((dt.epoch_day(), dt.time_of_day(), dt.precision()),
                     (18487, 51254123456789, 9))
    self.assertEqual(DateTime().precision(), DateTime.MICROS_PRECISION)

    # A time of day past midnight carries into the next day, and a negative
    # one borrows from the previous day.
    carried = DateTime(0, 86_400_500, 3)
    self.assertEqual((carried.epoch_day(), carried.time_of_day()), (1, 500))
    borrowed = DateTime(0, -1, 6)
    self.assertEqual((borrowed.epoch_day(), borrowed.time_of_day()),
                     (-1, 86_399_999_999))

    with self.assertRaises(ValueError):
      DateTime(0, 0, precision=10)
    with self.assertRaises(ValueError):
      DateTime(0, 0, precision=-1)
    with self.assertRaises(TypeError):
      DateTime(0, 1.5)  # type: ignore[arg-type]

  def test_equality_hash_and_order(self):
    self.assertEqual(DateTime(1, 500, 3), DateTime(1, 500_000_000, 9))
    self.assertEqual(
        hash(DateTime(1, 500, 3)), hash(DateTime(1, 500_000_000, 9)))
    self.assertNotEqual(DateTime(1, 1, 9), DateTime(1, 0, 6))
    self.assertGreater(DateTime(1, 1, 9), DateTime(1, 0, 6))
    self.assertLess(DateTime(-1, 86_399_999_999_999, 9), DateTime(0, 0, 0))
    # Comparing with a datetime.datetime takes an explicit conversion.
    self.assertNotEqual(DateTime(0), datetime.datetime(1970, 1, 1))

  def test_precision_conversion(self):
    self.assertEqual(
        DateTime(0, 123, 3).to_precision(9).time_of_day(), 123_000_000)
    nanos = DateTime(-1, 86_399_999_999_999, 9)
    with self.assertRaises(ValueError):
      nanos.to_precision(6)
    floored = nanos.to_precision(6, allow_lossy_conversion=True)
    self.assertEqual((floored.epoch_day(), floored.time_of_day()),
                     (-1, 86_399_999_999))
    with self.assertRaises(ValueError):
      nanos.to_precision(10)

  def test_datetime_conversions(self):
    for dt, expected in [
        (datetime.datetime(1970, 1, 1), DateTime(0, 0)),
        (datetime.datetime(1969, 12, 31, 23, 59, 59, 999999),
         DateTime(-1, 86_399_999_999)),
        (datetime.datetime.min, DateTime(-719162, 0)),
        (datetime.datetime.max, DateTime(2932896, 86_399_999_999)),
    ]:
      self.assertEqual(DateTime.from_datetime(dt), expected)
      self.assertEqual(DateTime.from_datetime(dt).precision(), 6)
      self.assertEqual(expected.to_datetime(), dt)

    with self.assertRaises(ValueError):
      DateTime.from_datetime(
          datetime.datetime(2020, 1, 1, tzinfo=datetime.timezone.utc))
    with self.assertRaises(TypeError):
      DateTime.from_datetime(datetime.date(2020, 1, 1))  # type: ignore[arg-type]

    nanos = DateTime(18487, 51254123456789, 9)
    with self.assertRaises(ValueError):
      nanos.to_datetime()
    self.assertEqual(
        nanos.to_datetime(allow_lossy_conversion=True),
        datetime.datetime(2020, 8, 13, 14, 14, 14, 123456))
    # Java can send year 10000, which datetime.datetime cannot hold.
    with self.assertRaises(ValueError):
      DateTime(2932897, 0).to_datetime()

  @unittest.skipIf(pandas is None, 'pandas is not installed')
  def test_from_datetime_keeps_pandas_nanoseconds(self):
    dt = DateTime.from_datetime(
        pandas.Timestamp('2020-08-13T14:14:14.123456789'))
    self.assertEqual(dt, DateTime(18487, 51254123456789, 9))
    self.assertEqual(dt.precision(), 9)

  @unittest.skipIf(pyarrow is None, 'pyarrow is not installed')
  def test_arrow_conversions(self):
    for dt, unit, value, back_precision in [
        (DateTime(18487, 51254, 0), 's', 1597328054, 0),
        (DateTime(18487, 51254123, 3), 'ms', 1597328054123, 3),
        (DateTime(18487, 512541234, 4), 'us', 1597328054123400, 6),
        (DateTime(18487, 51254123456, 6), 'us', 1597328054123456, 6),
        (DateTime(18487, 51254123456789, 9), 'ns', 1597328054123456789, 9),
    ]:
      scalar = dt.to_arrow()
      self.assertEqual(scalar.type, pyarrow.timestamp(unit))
      self.assertEqual(scalar.value, value)
      back = DateTime.from_arrow(scalar)
      self.assertEqual(back, dt)
      self.assertEqual(back.precision(), back_precision)

    self.assertEqual(
        DateTime.from_arrow(pyarrow.scalar(-1, type=pyarrow.timestamp('ns'))),
        DateTime(-1, 86_399_999_999_999, 9))
    # Past year 9999, so the error message mustn't format the value itself.
    with self.assertRaises(ValueError):
      DateTime.from_arrow(
          pyarrow.scalar(3 * 10**17, type=pyarrow.timestamp('us', tz='UTC')))
    with self.assertRaises(ValueError):
      DateTime.from_arrow(pyarrow.scalar(None, type=pyarrow.timestamp('us')))
    with self.assertRaises(TypeError):
      DateTime.from_arrow(pyarrow.scalar(1))
    # Arrow's nanosecond timestamps stop in 2262.
    with self.assertRaises(ValueError):
      DateTime(2932897, 0, 9).to_arrow()

  def test_repr(self):
    self.assertEqual(
        repr(DateTime(18487, 51254123456, 6)),
        'DateTime(2020-08-13T14:14:14.123456)')
    self.assertEqual(
        repr(DateTime(18487, 51254123, 3)), 'DateTime(2020-08-13T14:14:14.123)')
    self.assertEqual(
        repr(DateTime(18487, 51254 * 10**9, 9)),
        'DateTime(2020-08-13T14:14:14)')
    self.assertEqual(
        DateTime(-1, 86_399_999_999).isoformat(), '1969-12-31T23:59:59.999999')
    with self.assertRaises(ValueError):
      DateTime(2932897, 0).isoformat()
    self.assertEqual(
        repr(DateTime(2932897, 0)),
        'DateTime(epoch_day=2932897, time_of_day=0, precision=6)')


if __name__ == '__main__':
  unittest.main()
