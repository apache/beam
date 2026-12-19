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

"""Unit tests for pure parsing, validation, and reporting in run_ordered_list_ab_benchmark."""

from __future__ import annotations

import argparse
import io
import math
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import urllib.error

import run_ordered_list_ab_benchmark as bench


class RunOrderedListAbBenchmarkTest(unittest.TestCase):

  def test_parse_vcpus_per_worker(self):
    self.assertEqual(bench.parse_vcpus_per_worker("e2-standard-4"), 4)
    self.assertEqual(bench.parse_vcpus_per_worker("n2-highmem-16"), 16)
    self.assertEqual(bench.parse_vcpus_per_worker("n2-custom-8-32768"), 8)
    self.assertIsNone(bench.parse_vcpus_per_worker("f1-micro"))

  def test_find_worker_shadow_jar_excludes_unshaded_and_aux_jars(self):
    with tempfile.TemporaryDirectory() as tmp:
      libs = (
          Path(tmp)
          / "runners"
          / "google-cloud-dataflow-java"
          / "worker"
          / "build"
          / "libs"
      )
      libs.mkdir(parents=True)
      shaded = libs / "beam-runners-google-cloud-dataflow-java-legacy-worker-2.74.0-SNAPSHOT.jar"
      unshaded = libs / "beam-runners-google-cloud-dataflow-java-legacy-worker-2.74.0-SNAPSHOT-unshaded.jar"
      tests_unshaded = libs / "beam-runners-google-cloud-dataflow-java-legacy-worker-2.74.0-SNAPSHOT-tests-unshaded.jar"
      sources = libs / "beam-runners-google-cloud-dataflow-java-legacy-worker-2.74.0-SNAPSHOT-sources.jar"
      for p in (shaded, unshaded, tests_unshaded, sources):
        p.write_bytes(b"jar")
      # Make -unshaded.jar strictly newer than the shaded JAR to prove exclusion works.
      os.utime(shaded, (1000, 1000))
      os.utime(unshaded, (2000, 2000))
      os.utime(tests_unshaded, (3000, 3000))
      self.assertEqual(bench.find_worker_shadow_jar(Path(tmp)), shaded)

  def test_parse_metrics_snapshot_handles_proto3_strings_and_zero_count_distributions(self):
    raw_metrics = [
        {
            "name": {
                "name": "elements_processed",
                "origin": "user",
                "context": {
                    "namespace": "ordered_list_benchmark",
                    "step": "s1",
                    "tentative": "false",
                },
            },
            "scalar": "1250",
        },
        # Tentative user counter must be skipped.
        {
            "name": {
                "name": "elements_processed",
                "origin": "user",
                "context": {
                    "namespace": "ordered_list_benchmark",
                    "step": "s1",
                    "tentative": "true",
                },
            },
            "scalar": "9999",
        },
        # Non-empty distribution followed by a proto3 string "0"-count distribution.
        {
            "name": {
                "name": "ordered_list_read_latency_us",
                "origin": "user",
                "context": {"namespace": "ordered_list_benchmark", "step": "s1"},
            },
            "distribution": {"count": "10", "sum": "500", "min": "20", "max": "120"},
        },
        {
            "name": {
                "name": "ordered_list_read_latency_us",
                "origin": "user",
                "context": {"namespace": "ordered_list_benchmark", "step": "s1"},
            },
            "distribution": {"count": "0", "sum": "0", "min": "0", "max": "999999"},
        },
        {
            "name": {"name": "TotalStreamingDataProcessed", "origin": "dataflow/v1b3"},
            "scalar": "42.5",
        },
        {
            "name": {
                "name": "ExecutionTime_ProcessElement",
                "origin": "dataflow/v1b3",
                "context": {"step": "s1"},
            },
            "scalar": "300",
        },
    ]
    snap = bench.parse_metrics_snapshot(raw_metrics)
    self.assertEqual(snap["user_counters"]["elements_processed"], 1250.0)
    dist = snap["user_distributions"]["ordered_list_read_latency_us"]
    self.assertEqual(dist["count"], 10.0)
    self.assertEqual(dist["sum"], 500.0)
    self.assertEqual(dist["min"], 20.0)
    self.assertEqual(dist["max"], 120.0)
    self.assertEqual(snap["system_scalars"]["TotalStreamingDataProcessed"], 42.5)
    self.assertEqual(snap["stateful_process_msecs"], 300.0)

  def test_estimate_percentile_from_buckets_interpolation_and_overflow(self):
    self.assertIsNone(bench.estimate_percentile_from_buckets({}, 0.50))
    buckets = {
        "ordered_list_read_bucket_lt_100us": 50.0,
        "ordered_list_read_bucket_100us_500us": 40.0,
        "ordered_list_read_bucket_gt_50ms": 10.0,
    }
    self.assertAlmostEqual(
        bench.estimate_percentile_from_buckets(buckets, 0.50), 100.0
    )
    self.assertAlmostEqual(
        bench.estimate_percentile_from_buckets(buckets, 0.70), 300.0
    )
    self.assertTrue(
        math.isinf(bench.estimate_percentile_from_buckets(buckets, 0.95))
    )

  def test_compute_steady_state_summary_fmt_delta_and_markdown(self):
    t1 = {
        "timestamp_epoch": 100.0,
        "user_counters": {
            "elements_processed": 100.0,
            "ordered_list_read_range_calls": 100.0,
            "ordered_list_read_bucket_lt_100us": 10.0,
        },
        "user_distributions": {
            "ordered_list_read_latency_us": {"count": 10.0, "sum": 1000.0}
        },
        "system_scalars": {
            "TotalStreamingDataProcessed": 1.0,
            "TotalSeCuUsage": 2.0,
            "TotalMemoryUsage": 1024.0,
            "CurrentVcpuCount": 8.0,
        },
        "stateful_process_msecs": 100.0,
        "stateful_timer_msecs": 50.0,
    }
    t2 = {
        "timestamp_epoch": 110.0,
        "user_counters": {
            "elements_processed": 1100.0,
            "ordered_list_read_range_calls": 1100.0,
            "ordered_list_read_bucket_lt_100us": 90.0,
            "ordered_list_read_bucket_100us_500us": 20.0,
            "correctness_violations": 0.0,
        },
        "user_distributions": {
            "ordered_list_read_latency_us": {"count": 110.0, "sum": 11000.0}
        },
        "system_scalars": {
            "TotalStreamingDataProcessed": 11.0,
            "TotalSeCuUsage": 6.0,
            "TotalMemoryUsage": 5120.0,
            "CurrentVcpuCount": 8.0,
        },
        "stateful_process_msecs": 600.0,
        "stateful_timer_msecs": 150.0,
    }
    summary = bench.compute_steady_state_summary(
        t1, t2, {"cpu_utilization": {"mean": 0.25}}, {"SystemLag": [500_000.0], "DataLag": [1_500_000.0]}
    )
    self.assertAlmostEqual(summary["throughput_elem_per_sec"], 100.0)
    self.assertAlmostEqual(summary["read_latency_mean_us"], 100.0)
    self.assertAlmostEqual(summary["read_sub_500us_pct"], 100.0)
    self.assertAlmostEqual(summary["streaming_data_processed_gb_delta"], 10.0)
    self.assertAlmostEqual(summary["system_lag_mean_s"], 0.5)
    self.assertAlmostEqual(summary["data_lag_mean_s"], 1.5)
    self.assertEqual(bench.fmt_delta(100.0, 50.0, lower_is_better=True), "-50.0% (2.0x faster)")
    self.assertEqual(bench.fmt_delta(100.0, 150.0, lower_is_better=False), "+50.0% (1.50x)")
    self.assertEqual(bench.fmt_delta(0.0, 10.0, lower_is_better=True), "n/a")

    args = argparse.Namespace(
        project="proj",
        region="us-central1",
        num_workers=2,
        worker_machine_type="e2-standard-4",
        warmup_minutes=3.0,
        measure_minutes=8.0,
    )
    md = bench.render_markdown_report("sliding_window_join", args, "job-a", "job-b", summary, summary)
    self.assertIn("`sliding_window_join`", md)
    self.assertIn("| Correctness Violations (total) | 0 | 0 | OK |", md)

  def test_resolve_effective_preset_and_parse_args_validation(self):
    args = bench.parse_args([
        "--build-only",
        "--workloads=sliding_window_join",
        "--events-per-second=999",
        "--payload-bytes=2048",
    ])
    effective = bench.resolve_effective_preset(
        args, bench.WORKLOAD_PRESETS["sliding_window_join"]
    )
    self.assertEqual(effective["eventsPerSecond"], 999)
    self.assertEqual(effective["payloadBytes"], 2048)

    for bad_argv in (
        ["--build-only", "--workloads="],
        ["--build-only", "--workloads=,"],
        ["--build-only", "--workloads=bogus"],
        ["--build-only", "--num-workers=0"],
        ["--build-only", "--warmup-minutes=-1"],
        ["--build-only", "--measure-minutes=0"],
        ["--build-only", "--startup-timeout-minutes=0"],
    ):
      with self.assertRaises(SystemExit):
        bench.parse_args(bad_argv)

  def test_gcp_rest_json_refreshes_token_on_401_and_retries_503(self):
    class FakeResp:
      def __init__(self, payload: bytes):
        self._payload = payload

      def read(self) -> bytes:
        return self._payload

      def __enter__(self):
        return self

      def __exit__(self, *exc):
        return False

    err_401 = urllib.error.HTTPError("https://example", 401, "Unauthorized", {}, io.BytesIO(b"expired"))
    with mock.patch("urllib.request.urlopen", side_effect=[err_401, FakeResp(b'{"ok": true}')]) as m_open, \
        mock.patch.object(bench, "get_access_token", return_value="fresh-tok") as m_tok:
      out = bench.gcp_rest_json("https://example", "stale-tok", method="PUT", body={"a": 1})
      self.assertEqual(out, {"ok": True})
      m_tok.assert_called_once_with(force_refresh=True)
      self.assertEqual(m_open.call_count, 2)

    err_503 = urllib.error.HTTPError("https://example", 503, "Unavailable", {}, io.BytesIO(b"busy"))
    with mock.patch("urllib.request.urlopen", side_effect=[err_503, FakeResp(b'{"retried": 1}')]) as m_open, \
        mock.patch("time.sleep") as m_sleep:
      out = bench.gcp_rest_json("https://example", "tok", method="GET")
      self.assertEqual(out, {"retried": 1})
      m_sleep.assert_called_once()
      self.assertEqual(m_open.call_count, 2)


if __name__ == "__main__":
  unittest.main()
