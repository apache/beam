#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Production Dataflow Runner v1 A/B benchmark harness for OrderedListState caching.

Builds (or uses pre-built) Baseline (A) and Candidate (B) Dataflow Runner v1 legacy
worker shadow JARs, launches paired simultaneous streaming jobs on Google Cloud
Dataflow Streaming Engine with identical fixed worker pools, collects steady-state
(T2 - T1) Dataflow + Beam + Cloud Monitoring metrics, cancels both jobs cleanly,
and generates a side-by-side Markdown + JSON A/B comparison report.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

REPO_ROOT = Path(__file__).resolve().parents[5]
WORKER_JAR_GLOB = "runners/google-cloud-dataflow-java/worker/build/libs/beam-runners-google-cloud-dataflow-java-legacy-worker-*.jar"

# Tuned workload presets for 2 x e2-standard-4 Streaming Engine Runner v1 workers.
WORKLOAD_PRESETS: dict[str, dict[str, Any]] = {
    "sliding_window_join": {
        "workload": "SLIDING_WINDOW_JOIN",
        "eventsPerSecond": 6000,
        "numKeys": 2000,
        "keyDistribution": "SKEWED",
        "payloadBytes": 512,
        "jitterMs": 2000,
        "lookbackMs": 10000,
        "retentionMs": 60000,
        "gcIntervalMs": 5000,
    },
    "fifo_event_sorting": {
        "workload": "FIFO_EVENT_SORTING",
        "eventsPerSecond": 10000,
        "numKeys": 2000,
        "keyDistribution": "SKEWED",
        "payloadBytes": 512,
        "jitterMs": 5000,
        "drainIntervalMs": 1000,
    },
    "temporal_as_of_lookup": {
        "workload": "TEMPORAL_AS_OF_LOOKUP",
        "eventsPerSecond": 4000,
        "numKeys": 2000,
        "keyDistribution": "SKEWED",
        "payloadBytes": 512,
        "jitterMs": 2000,
        "lookbackMs": 5000,
        "farLookbackMs": 45000,
        "farWindowWidthMs": 5000,
        "retentionMs": 70000,
        "gcIntervalMs": 5000,
    },
    "large_state_edge_trim": {
        "workload": "LARGE_STATE_EDGE_TRIM",
        "eventsPerSecond": 1200,
        "numKeys": 150,
        "keyDistribution": "UNIFORM",
        "payloadBytes": 16384,
        "jitterMs": 1000,
        "lookbackMs": 5000,
        "farLookbackMs": 35000,
        "farWindowWidthMs": 2000,
        "retentionMs": 45000,
        "gcIntervalMs": 5000,
        "coldReadPercent": 5,
    },
    "multi_range_cache_gap": {
        "workload": "MULTI_RANGE_CACHE_GAP",
        "eventsPerSecond": 800,
        "numKeys": 50,
        "keyDistribution": "UNIFORM",
        "payloadBytes": 16384,
        "jitterMs": 500,
        "farLookbackMs": 42000,
        "farWindowWidthMs": 4000,
        "retentionMs": 55000,
        "gcIntervalMs": 5000,
    },
}

# Bounded buckets + open-ended overflow bucket (>50 ms uses hi=None so we never fabricate an upper
# bound when a quantile falls in the tail bucket).
LATENCY_BUCKETS: list[tuple[str, float, float | None]] = [
    ("ordered_list_read_bucket_lt_100us", 0.0, 100.0),
    ("ordered_list_read_bucket_100us_500us", 100.0, 500.0),
    ("ordered_list_read_bucket_500us_2ms", 500.0, 2000.0),
    ("ordered_list_read_bucket_2ms_10ms", 2000.0, 10000.0),
    ("ordered_list_read_bucket_10ms_50ms", 10000.0, 50000.0),
    ("ordered_list_read_bucket_gt_50ms", 50000.0, None),
]

_TOKEN_CACHE: dict[str, Any] = {"token": None, "expires_at": 0.0}
_TOKEN_TTL_SECONDS = 1800.0


def log(msg: str) -> None:
  ts = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")
  print(f"[{ts} UTC] {msg}", flush=True)


def run_cmd(
    cmd: list[str],
    cwd: Path | None = None,
    capture: bool = True,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
  return subprocess.run(
      cmd,
      cwd=str(cwd) if cwd else None,
      text=True,
      capture_output=capture,
      check=check,
  )


def sha256_file(path: Path) -> str:
  h = hashlib.sha256()
  with path.open("rb") as f:
    for chunk in iter(lambda: f.read(1 << 20), b""):
      h.update(chunk)
  return h.hexdigest()


def parse_vcpus_per_worker(machine_type: str) -> int | None:
  """Parses vCPU count from standard (e.g. e2-standard-4) or custom (n2-custom-4-16384) types."""
  custom_match = re.search(r"custom-(\d+)-\d+", machine_type)
  if custom_match:
    return int(custom_match.group(1))
  std_match = re.search(
      r"-(?:standard|highmem|highcpu|ultramem|megamem)-(\d+)$", machine_type
  )
  if std_match:
    return int(std_match.group(1))
  return None


def find_worker_shadow_jar(root: Path) -> Path:
  candidates = [
      p
      for p in root.glob(WORKER_JAR_GLOB)
      if not p.name.endswith((
          "-sources.jar",
          "-javadoc.jar",
          "-tests.jar",
          "-unshaded.jar",
      ))
  ]
  if not candidates:
    raise FileNotFoundError(
        f"No worker shadowJar found matching {root / WORKER_JAR_GLOB}"
    )
  candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
  return candidates[0]


def build_worker_jar(
    repo_dir: Path,
    dest_path: Path,
    java_home: str | None,
    skip_checker: bool,
) -> Path:
  cmd = ["./gradlew"]
  if java_home:
    cmd.append(f"-Dorg.gradle.java.home={java_home}")
  if skip_checker:
    cmd.append("-PskipCheckerFramework")
  cmd.append(":runners:google-cloud-dataflow-java:worker:shadowJar")
  log(f"Building worker shadowJar in {repo_dir} -> {dest_path}")
  res = run_cmd(cmd, cwd=repo_dir, capture=True, check=False)
  if res.returncode != 0:
    sys.stderr.write(res.stdout[-4000:] + "\n" + res.stderr[-4000:] + "\n")
    raise RuntimeError(
        f"Worker shadowJar build failed in {repo_dir} (exit {res.returncode})"
    )
  built = find_worker_shadow_jar(repo_dir)
  dest_path.parent.mkdir(parents=True, exist_ok=True)
  shutil.copy2(built, dest_path)
  log(
      f"Built {dest_path.name} ({dest_path.stat().st_size / (1 << 20):.1f} MB,"
      f" sha256={sha256_file(dest_path)[:12]})"
  )
  return dest_path


def validate_distinct_baseline_ref(args: argparse.Namespace) -> None:
  """Fails fast before building a worktree if baseline_ref equals clean HEAD."""
  if args.baseline_jar or args.candidate_jar or args.allow_identical_jars:
    return
  base_rev = run_cmd(
      ["git", "rev-parse", "--verify", args.baseline_ref], cwd=REPO_ROOT
  ).stdout.strip()
  head_rev = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT).stdout.strip()
  bundled_paths = [
      "runners/google-cloud-dataflow-java/worker/",
      "runners/core-java/",
      "runners/java-fn-execution/",
      "model/fn-execution/",
  ]
  worker_dirty = run_cmd(
      ["git", "status", "--porcelain", *bundled_paths],
      cwd=REPO_ROOT,
  ).stdout.strip()
  if base_rev == head_rev and not worker_dirty:
    raise RuntimeError(
        f"--baseline-ref '{args.baseline_ref}' resolves to HEAD ({head_rev[:10]}) "
        f"and bundled worker modules ({', '.join(bundled_paths)}) have no uncommitted changes. "
        "Pass an older --baseline-ref (e.g. github/master), explicit --baseline-jar, "
        "or --allow-identical-jars for an A/A calibration run."
    )


def prepare_ab_jars(args: argparse.Namespace, output_dir: Path) -> tuple[Path, Path]:
  validate_distinct_baseline_ref(args)

  if args.baseline_jar:
    baseline_jar = Path(args.baseline_jar).resolve()
    if not baseline_jar.is_file():
      raise FileNotFoundError(f"Baseline JAR not found: {baseline_jar}")
  else:
    baseline_jar = output_dir / "baseline-worker.jar"
    tmp_wt = Path(tempfile.mkdtemp(prefix="beam-ordered-list-ab-baseline-"))
    try:
      log(f"Creating detached git worktree at {args.baseline_ref} in {tmp_wt}")
      run_cmd(
          ["git", "worktree", "add", "--detach", str(tmp_wt), args.baseline_ref],
          cwd=REPO_ROOT,
      )
      build_worker_jar(
          tmp_wt, baseline_jar, args.java_home, args.skip_checker_framework
      )
    finally:
      log(f"Removing temporary worktree {tmp_wt}")
      run_cmd(
          ["git", "worktree", "remove", "--force", str(tmp_wt)],
          cwd=REPO_ROOT,
          check=False,
      )
      shutil.rmtree(tmp_wt, ignore_errors=True)

  if args.candidate_jar:
    candidate_jar = Path(args.candidate_jar).resolve()
    if not candidate_jar.is_file():
      raise FileNotFoundError(f"Candidate JAR not found: {candidate_jar}")
  else:
    candidate_jar = output_dir / "candidate-worker.jar"
    build_worker_jar(
        REPO_ROOT, candidate_jar, args.java_home, args.skip_checker_framework
    )

  base_sha = sha256_file(baseline_jar)
  cand_sha = sha256_file(candidate_jar)
  log(f"Baseline JAR:  {baseline_jar} (sha256={base_sha[:12]})")
  log(f"Candidate JAR: {candidate_jar} (sha256={cand_sha[:12]})")
  if base_sha == cand_sha and not args.allow_identical_jars:
    raise RuntimeError(
        "Baseline and Candidate worker JARs have identical SHA-256 hashes! "
        "Pass --allow-identical-jars to override for A/A calibration runs."
    )
  return baseline_jar, candidate_jar


def get_access_token(force_refresh: bool = False) -> str:
  """Obtains a cached OAuth2 access token from ADC first, falling back to gcloud CLI."""
  now = time.time()
  if (
      not force_refresh
      and _TOKEN_CACHE["token"]
      and now < _TOKEN_CACHE["expires_at"]
  ):
    return str(_TOKEN_CACHE["token"])

  for cmd in (
      ["gcloud", "auth", "application-default", "print-access-token"],
      ["gcloud", "auth", "print-access-token"],
  ):
    res = run_cmd(cmd, capture=True, check=False)
    if res.returncode == 0 and res.stdout.strip():
      token = res.stdout.strip()
      _TOKEN_CACHE["token"] = token
      _TOKEN_CACHE["expires_at"] = now + _TOKEN_TTL_SECONDS
      return token
  raise RuntimeError(
      "GCP credentials are expired or missing. Please run:\n"
      "  gcloud auth application-default login\n"
      "or:\n"
      "  gcloud auth login"
  )


_RETRYABLE_HTTP_CODES = {429, 500, 502, 503, 504}


def gcp_rest_json(
    url: str,
    access_token: str,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    timeout: int = 30,
    max_attempts: int = 3,
) -> dict[str, Any]:
  data_bytes: bytes | None = None
  if body is not None:
    data_bytes = json.dumps(body).encode("utf-8")

  token = access_token
  refreshed_on_401 = False
  retryable_method = method.upper() in ("GET", "PUT")
  attempts = max_attempts if retryable_method else 1

  attempt = 0
  while attempt < attempts:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if data_bytes is not None:
      headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        url, data=data_bytes, headers=headers, method=method
    )
    try:
      with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
      detail = ""
      try:
        detail = exc.read().decode("utf-8", errors="replace")[:500]
      except Exception:
        pass
      if exc.code == 401 and not refreshed_on_401:
        refreshed_on_401 = True
        token = get_access_token(force_refresh=True)
        continue
      if (
          retryable_method
          and exc.code in _RETRYABLE_HTTP_CODES
          and attempt + 1 < attempts
      ):
        time.sleep(float(2 ** attempt))
        attempt += 1
        continue
      raise RuntimeError(
          f"HTTP {exc.code} for {method} {url}: {detail}"
      ) from exc
    except (urllib.error.URLError, TimeoutError) as exc:
      if retryable_method and attempt + 1 < attempts:
        time.sleep(float(2 ** attempt))
        attempt += 1
        continue
      raise RuntimeError(f"Request error for {method} {url}: {exc}") from exc
  raise RuntimeError(f"Exhausted retries for {method} {url}")


def check_gcloud_auth(project: str, region: str) -> str:
  token = get_access_token(force_refresh=True)
  url = (
      f"https://dataflow.googleapis.com/v1b3/projects/{project}"
      f"/locations/{region}/jobs?pageSize=1"
  )
  try:
    gcp_rest_json(url, token, timeout=15)
  except Exception as exc:
    raise RuntimeError(
        f"Credentials valid but Dataflow API check failed for project={project},"
        f" region={region}: {exc}"
    ) from exc
  log(
      f"Verified active GCP credentials & Dataflow API access for"
      f" project={project}, region={region}"
  )
  return token


def resolve_effective_preset(
    args: argparse.Namespace, preset: dict[str, Any]
) -> dict[str, Any]:
  """Merges CLI workload overrides onto a static preset definition."""
  merged = dict(preset)
  if args.events_per_second is not None:
    merged["eventsPerSecond"] = args.events_per_second
  if args.num_keys is not None:
    merged["numKeys"] = args.num_keys
  if args.payload_bytes is not None:
    merged["payloadBytes"] = args.payload_bytes
  if args.key_distribution is not None:
    merged["keyDistribution"] = args.key_distribution
  return merged


def build_pipeline_args(
    args: argparse.Namespace,
    preset: dict[str, Any],
    job_name: str,
) -> list[str]:
  # Runner v1 Streaming Engine configuration (never enables Runner v2).
  experiments = ["disable_runner_v2"]
  if args.extra_experiments:
    for exp in args.extra_experiments.split(","):
      exp = exp.strip()
      if exp and exp not in experiments:
        experiments.append(exp)

  staging = args.staging_location.rstrip("/") + f"/{job_name}/staging"
  temp = args.temp_location.rstrip("/") + f"/{job_name}/temp"

  pipeline_args = [
      "--runner=DataflowRunner",
      f"--project={args.project}",
      f"--region={args.region}",
      f"--jobName={job_name}",
      f"--stagingLocation={staging}",
      f"--tempLocation={temp}",
      "--streaming=true",
      "--enableStreamingEngine",
      f"--experiments={','.join(experiments)}",
      f"--numWorkers={args.num_workers}",
      f"--maxNumWorkers={args.num_workers}",
      "--autoscalingAlgorithm=NONE",
      f"--workerMachineType={args.worker_machine_type}",
      "--waitUntilFinish=false",
  ]
  if args.sdk_container_image:
    pipeline_args.append(f"--sdkContainerImage={args.sdk_container_image}")
  if args.subnetwork:
    pipeline_args.append(f"--subnetwork={args.subnetwork}")
  if args.no_public_ips:
    pipeline_args.append("--usePublicIps=false")
  if args.service_account:
    pipeline_args.append(f"--serviceAccount={args.service_account}")
  if args.worker_cache_mb is not None:
    pipeline_args.append(f"--workerCacheMb={args.worker_cache_mb}")

  merged = resolve_effective_preset(args, preset)
  for key, val in merged.items():
    pipeline_args.append(f"--{key}={val}")

  return pipeline_args


def submit_dataflow_job(
    args: argparse.Namespace,
    preset: dict[str, Any],
    arm_label: str,
    worker_jar: Path,
    job_name: str,
) -> str:
  pipeline_args = build_pipeline_args(args, preset, job_name)
  cmd = ["./gradlew"]
  if args.java_home:
    cmd.append(f"-Dorg.gradle.java.home={args.java_home}")
  if args.skip_checker_framework:
    cmd.append("-PskipCheckerFramework")
  cmd.extend([
      ":sdks:java:testing:load-tests:run",
      "-Prunner=:runners:google-cloud-dataflow-java",
      f"-PdataflowWorkerJar={worker_jar}",
      "-PloadTest.mainClass=org.apache.beam.sdk.loadtests.OrderedListStateBenchmark",
      f"-PloadTest.args={' '.join(pipeline_args)}",
  ])
  log(f"[{arm_label}] Submitting Dataflow Runner v1 job '{job_name}'...")
  res = run_cmd(cmd, cwd=REPO_ROOT, capture=True, check=False)
  combined = res.stdout + "\n" + res.stderr
  if res.returncode != 0:
    sys.stderr.write(f"[{arm_label}] Submission failed:\n{combined[-5000:]}\n")
    raise RuntimeError(f"[{arm_label}] Failed to submit Dataflow job {job_name}")

  match = re.search(r"DATAFLOW_JOB_ID=([A-Za-z0-9_\-]+)", combined)
  if not match:
    token = get_access_token()
    url = (
        f"https://dataflow.googleapis.com/v1b3/projects/{args.project}"
        f"/locations/{args.region}/jobs?filter=ACTIVE&pageSize=50"
    )
    jobs_resp = gcp_rest_json(url, token)
    job_id = ""
    for j in jobs_resp.get("jobs", []):
      if j.get("name", "").lower() == job_name.lower():
        job_id = j.get("id", "")
        break
    if not job_id:
      raise RuntimeError(
          f"[{arm_label}] Could not parse DATAFLOW_JOB_ID for {job_name}"
      )
  else:
    job_id = match.group(1)

  log(
      f"[{arm_label}] Submitted job_id={job_id} "
      f"(https://console.cloud.google.com/dataflow/jobs/{args.region}/{job_id}?project={args.project})"
  )
  return job_id


def describe_job_state(project: str, region: str, job_id: str) -> str:
  token = get_access_token()
  url = (
      f"https://dataflow.googleapis.com/v1b3/projects/{project}"
      f"/locations/{region}/jobs/{job_id}"
  )
  data = gcp_rest_json(url, token)
  return str(data.get("currentState", "JOB_STATE_UNKNOWN"))


def cancel_job(project: str, region: str, job_id: str, arm_label: str) -> None:
  log(f"[{arm_label}] Cancelling job {job_id}...")
  try:
    token = get_access_token(force_refresh=True)
    url = (
        f"https://dataflow.googleapis.com/v1b3/projects/{project}"
        f"/locations/{region}/jobs/{job_id}"
    )
    gcp_rest_json(
        url, token, method="PUT", body={"requestedState": "JOB_STATE_CANCELLED"}
    )
  except Exception as exc:
    log(f"[{arm_label}] Warning: cancel request failed: {exc}")


def fetch_job_metrics(project: str, region: str, job_id: str) -> list[dict[str, Any]]:
  token = get_access_token()
  url = (
      f"https://dataflow.googleapis.com/v1b3/projects/{project}"
      f"/locations/{region}/jobs/{job_id}/metrics"
  )
  data = gcp_rest_json(url, token)
  return data.get("metrics", [])


def parse_metrics_snapshot(raw_metrics: list[dict[str, Any]]) -> dict[str, Any]:
  """Extracts Beam benchmark counters/distributions and Dataflow worker step metrics."""
  user_counters: dict[str, float] = {}
  user_distributions: dict[str, dict[str, float]] = {}
  system_scalars: dict[str, float] = {}
  stateful_steps: set[str] = set()
  step_process_msecs: dict[str, float] = {}
  step_timer_msecs: dict[str, float] = {}

  for m in raw_metrics:
    name_obj = m.get("name", {})
    name = name_obj.get("name", "")
    origin = name_obj.get("origin", "")
    context = name_obj.get("context", {})
    namespace = context.get("namespace", "")
    tentative = context.get("tentative", "false") == "true"
    if tentative:
      continue

    if origin == "user" and namespace == "ordered_list_benchmark":
      step = context.get("step", "")
      if step and name == "elements_processed":
        stateful_steps.add(step)
      if "scalar" in m and m["scalar"] is not None:
        user_counters[name] = user_counters.get(name, 0.0) + float(m["scalar"])
      elif "distribution" in m and m["distribution"] is not None:
        d = m["distribution"]
        prev = user_distributions.get(
            name, {"count": 0.0, "sum": 0.0, "min": float("inf"), "max": 0.0}
        )
        count_val = float(d.get("count", 0.0))
        prev["count"] += count_val
        prev["sum"] += float(d.get("sum", 0.0))
        if count_val > 0.0:
          prev["min"] = min(prev["min"], float(d.get("min", prev["min"])))
          prev["max"] = max(prev["max"], float(d.get("max", prev["max"])))
        user_distributions[name] = prev
    elif origin == "dataflow/v1b3":
      scalar = m.get("scalar")
      if scalar is None:
        continue
      val = float(scalar)
      if name in (
          "TotalVcpuTime",
          "TotalMemoryUsage",
          "TotalStreamingDataProcessed",
          "TotalSeCuUsage",
          "CurrentVcpuCount",
          "TotalPdUsage",
          "SystemLag",
          "DataLag",
      ):
        system_scalars[name] = val
      elif name == "ExecutionTime_ProcessElement":
        step = context.get("step", "")
        step_process_msecs[step] = step_process_msecs.get(step, 0.0) + val
      elif name == "ExecutionTime_ProcessTimers":
        step = context.get("step", "")
        step_timer_msecs[step] = step_timer_msecs.get(step, 0.0) + val

  stateful_process_msecs = sum(step_process_msecs.get(s, 0.0) for s in stateful_steps)
  stateful_timer_msecs = sum(step_timer_msecs.get(s, 0.0) for s in stateful_steps)
  return {
      "timestamp_epoch": time.time(),
      "user_counters": user_counters,
      "user_distributions": user_distributions,
      "system_scalars": system_scalars,
      "stateful_process_msecs": stateful_process_msecs,
      "stateful_timer_msecs": stateful_timer_msecs,
  }


def query_monitoring_metric(
    project: str,
    job_id: str,
    metric_type: str,
    filter_expr: str,
    start_iso: str,
    end_iso: str,
    access_token: str,
    extra_params: dict[str, str] | None = None,
) -> dict[str, float] | None:
  """Queries Cloud Monitoring v3 timeSeries for a Dataflow job metric."""
  flt = f'metric.type="{metric_type}" AND {filter_expr}'
  query_params: dict[str, str] = {
      "filter": flt,
      "interval.startTime": start_iso,
      "interval.endTime": end_iso,
  }
  if extra_params:
    query_params.update(extra_params)
  url = (
      f"https://monitoring.googleapis.com/v3/projects/{project}/timeSeries?"
      f"{urllib.parse.urlencode(query_params)}"
  )
  try:
    payload = gcp_rest_json(url, access_token, timeout=20)
  except RuntimeError as exc:
    log(f"Cloud Monitoring query skipped for {metric_type} ({job_id}): {exc}")
    return None

  values: list[float] = []
  for ts in payload.get("timeSeries", []):
    for pt in ts.get("points", []):
      val_obj = pt.get("value", {})
      if "doubleValue" in val_obj:
        values.append(float(val_obj["doubleValue"]))
      elif "int64Value" in val_obj:
        values.append(float(val_obj["int64Value"]))
  if not values:
    return None
  values.sort()
  return {
      "mean": sum(values) / len(values),
      "p95": values[min(len(values) - 1, int(0.95 * (len(values) - 1)))],
      "max": values[-1],
      "samples": float(len(values)),
  }


def estimate_percentile_from_buckets(
    bucket_counts: dict[str, float], quantile: float
) -> float | None:
  """Estimates a latency quantile from histogram buckets.

  Returns ``float("inf")`` when the quantile falls in the open-ended ``>50ms``
  overflow bucket rather than fabricating an artificial upper bound.
  """
  total = sum(bucket_counts.get(name, 0.0) for name, _, _ in LATENCY_BUCKETS)
  if total <= 0:
    return None
  target = total * quantile
  cumulative = 0.0
  for name, lo, hi in LATENCY_BUCKETS:
    cnt = bucket_counts.get(name, 0.0)
    if cumulative + cnt >= target and cnt > 0:
      if hi is None:
        return float("inf")
      frac = (target - cumulative) / cnt
      return lo + frac * (hi - lo)
    cumulative += cnt
  return float("inf")


def compute_steady_state_summary(
    t1: dict[str, Any],
    t2: dict[str, Any],
    monitoring: dict[str, dict[str, float] | None],
    lag_samples: dict[str, list[float]],
) -> dict[str, Any]:
  dt = max(1.0, t2["timestamp_epoch"] - t1["timestamp_epoch"])

  def d_counter(name: str) -> float:
    return max(
        0.0,
        t2["user_counters"].get(name, 0.0) - t1["user_counters"].get(name, 0.0),
    )

  def d_sys(name: str) -> float:
    return max(
        0.0,
        t2["system_scalars"].get(name, 0.0) - t1["system_scalars"].get(name, 0.0),
    )

  d_elems = d_counter("elements_processed")
  d_emitted = d_counter("elements_emitted")
  d_reads = d_counter("ordered_list_read_range_calls")
  d_entries_read = d_counter("ordered_list_entries_read")
  d_adds = d_counter("ordered_list_add_calls")
  d_clears = d_counter("ordered_list_clear_range_calls")
  total_violations = t2["user_counters"].get("correctness_violations", 0.0)

  d_dist_count = max(
      0.0,
      t2["user_distributions"].get("ordered_list_read_latency_us", {}).get("count", 0.0)
      - t1["user_distributions"].get("ordered_list_read_latency_us", {}).get("count", 0.0),
  )
  d_dist_sum = max(
      0.0,
      t2["user_distributions"].get("ordered_list_read_latency_us", {}).get("sum", 0.0)
      - t1["user_distributions"].get("ordered_list_read_latency_us", {}).get("sum", 0.0),
  )
  mean_read_us = (d_dist_sum / d_dist_count) if d_dist_count > 0 else None

  bucket_deltas = {name: d_counter(name) for name, _, _ in LATENCY_BUCKETS}
  total_bucket_reads = sum(bucket_deltas.values())
  sub_500us_pct = (
      (
          (
              bucket_deltas.get("ordered_list_read_bucket_lt_100us", 0.0)
              + bucket_deltas.get("ordered_list_read_bucket_100us_500us", 0.0)
          )
          * 100.0
          / total_bucket_reads
      )
      if total_bucket_reads > 0
      else None
  )
  p50_us = estimate_percentile_from_buckets(bucket_deltas, 0.50)
  p95_us = estimate_percentile_from_buckets(bucket_deltas, 0.95)
  p99_us = estimate_percentile_from_buckets(bucket_deltas, 0.99)

  d_stateful_proc_ms = max(
      0.0, t2["stateful_process_msecs"] - t1["stateful_process_msecs"]
  )
  d_stateful_timer_ms = max(
      0.0, t2["stateful_timer_msecs"] - t1["stateful_timer_msecs"]
  )
  d_stateful_total_ms = d_stateful_proc_ms + d_stateful_timer_ms
  current_vcpus = t2["system_scalars"].get("CurrentVcpuCount")

  sys_lags = lag_samples.get("SystemLag", [])
  data_lags = lag_samples.get("DataLag", [])
  # Dataflow v1b3 SystemLag and DataLag metrics are reported in microseconds.
  sys_lag_mean_s = (sum(sys_lags) / len(sys_lags) / 1_000_000.0) if sys_lags else None
  data_lag_mean_s = (sum(data_lags) / len(data_lags) / 1_000_000.0) if data_lags else None

  return {
      "window_sec": dt,
      "current_vcpu_count": current_vcpus,
      "elements_processed": d_elems,
      "throughput_elem_per_sec": d_elems / dt,
      "emitted_elem_per_sec": d_emitted / dt,
      "read_range_calls_per_sec": d_reads / dt,
      "entries_read_per_sec": d_entries_read / dt,
      "add_calls_per_sec": d_adds / dt,
      "clear_range_calls_per_sec": d_clears / dt,
      "read_latency_mean_us": mean_read_us,
      "read_latency_p50_us": None if p50_us == float("inf") else p50_us,
      "read_latency_p50_overflow": p50_us == float("inf"),
      "read_latency_p95_us": None if p95_us == float("inf") else p95_us,
      "read_latency_p95_overflow": p95_us == float("inf"),
      "read_latency_p99_us": None if p99_us == float("inf") else p99_us,
      "read_latency_p99_overflow": p99_us == float("inf"),
      "read_sub_500us_pct": sub_500us_pct,
      "read_latency_buckets": bucket_deltas,
      "stateful_process_msecs": d_stateful_proc_ms,
      "stateful_timer_msecs": d_stateful_timer_ms,
      "stateful_exec_total_msecs": d_stateful_total_ms,
      "total_vcpu_time_delta": d_sys("TotalVcpuTime"),
      "total_memory_usage_mb_sec_delta": d_sys("TotalMemoryUsage"),
      "streaming_data_processed_gb_delta": d_sys("TotalStreamingDataProcessed"),
      "streaming_engine_cu_delta": d_sys("TotalSeCuUsage"),
      "system_lag_mean_s": sys_lag_mean_s,
      "data_lag_mean_s": data_lag_mean_s,
      "correctness_violations": total_violations,
      "monitoring": monitoring,
  }


def fmt_num(val: float | None, decimals: int = 1, suffix: str = "") -> str:
  if val is None:
    return "n/a"
  return f"{val:,.{decimals}f}{suffix}"


def fmt_percentile(summary: dict[str, Any], pct_key: str) -> str:
  if summary.get(f"{pct_key}_overflow"):
    return ">50,000"
  return fmt_num(summary.get(f"{pct_key}_us"), 1)


def fmt_delta(
    base: float | None, cand: float | None, lower_is_better: bool
) -> str:
  if base is None or cand is None or base == 0:
    return "n/a"
  pct = ((cand - base) / base) * 100.0
  if lower_is_better:
    if cand > 0 and base / cand >= 1.5:
      return f"{pct:+.1f}% ({base / cand:.1f}x faster)"
    return f"{pct:+.1f}%"
  else:
    if cand / base >= 1.2:
      return f"{pct:+.1f}% ({cand / base:.2f}x)"
    return f"{pct:+.1f}%"


def render_markdown_report(
    workload_name: str,
    args: argparse.Namespace,
    job_a: str,
    job_b: str,
    sum_a: dict[str, Any],
    sum_b: dict[str, Any],
) -> str:
  def mon_val(summary: dict[str, Any], key: str, stat: str = "mean") -> float | None:
    m = summary.get("monitoring", {}).get(key)
    return m.get(stat) if isinstance(m, dict) else None

  rows = [
      (
          "Active Worker vCPUs",
          fmt_num(sum_a["current_vcpu_count"], 0),
          fmt_num(sum_b["current_vcpu_count"], 0),
          "MATCH"
          if sum_a["current_vcpu_count"] == sum_b["current_vcpu_count"]
          else "MISMATCH!",
      ),
      (
          "Throughput (elem/s)",
          fmt_num(sum_a["throughput_elem_per_sec"], 1),
          fmt_num(sum_b["throughput_elem_per_sec"], 1),
          fmt_delta(
              sum_a["throughput_elem_per_sec"],
              sum_b["throughput_elem_per_sec"],
              lower_is_better=False,
          ),
      ),
      (
          "OrderedList readRange/s",
          fmt_num(sum_a["read_range_calls_per_sec"], 1),
          fmt_num(sum_b["read_range_calls_per_sec"], 1),
          fmt_delta(
              sum_a["read_range_calls_per_sec"],
              sum_b["read_range_calls_per_sec"],
              lower_is_better=False,
          ),
      ),
      (
          "Sub-500us Cache-Hit Reads (%)",
          fmt_num(sum_a["read_sub_500us_pct"], 1, "%"),
          fmt_num(sum_b["read_sub_500us_pct"], 1, "%"),
          fmt_delta(
              sum_a["read_sub_500us_pct"],
              sum_b["read_sub_500us_pct"],
              lower_is_better=False,
          ),
      ),
      (
          "readRange Mean Latency (us)",
          fmt_num(sum_a["read_latency_mean_us"], 1),
          fmt_num(sum_b["read_latency_mean_us"], 1),
          fmt_delta(
              sum_a["read_latency_mean_us"],
              sum_b["read_latency_mean_us"],
              lower_is_better=True,
          ),
      ),
      (
          "readRange p50 Latency (us, est)",
          fmt_percentile(sum_a, "read_latency_p50"),
          fmt_percentile(sum_b, "read_latency_p50"),
          fmt_delta(
              sum_a["read_latency_p50_us"],
              sum_b["read_latency_p50_us"],
              lower_is_better=True,
          ),
      ),
      (
          "readRange p95 Latency (us, est)",
          fmt_percentile(sum_a, "read_latency_p95"),
          fmt_percentile(sum_b, "read_latency_p95"),
          fmt_delta(
              sum_a["read_latency_p95_us"],
              sum_b["read_latency_p95_us"],
              lower_is_better=True,
          ),
      ),
      (
          "readRange p99 Latency (us, est)",
          fmt_percentile(sum_a, "read_latency_p99"),
          fmt_percentile(sum_b, "read_latency_p99"),
          fmt_delta(
              sum_a["read_latency_p99_us"],
              sum_b["read_latency_p99_us"],
              lower_is_better=True,
          ),
      ),
      (
          "Stateful Step Exec Time (ms, delta)",
          fmt_num(sum_a["stateful_exec_total_msecs"], 0),
          fmt_num(sum_b["stateful_exec_total_msecs"], 0),
          fmt_delta(
              sum_a["stateful_exec_total_msecs"],
              sum_b["stateful_exec_total_msecs"],
              lower_is_better=True,
          ),
      ),
      (
          "Streaming Engine Data Processed (GB, delta)",
          fmt_num(sum_a["streaming_data_processed_gb_delta"], 3),
          fmt_num(sum_b["streaming_data_processed_gb_delta"], 3),
          fmt_delta(
              sum_a["streaming_data_processed_gb_delta"],
              sum_b["streaming_data_processed_gb_delta"],
              lower_is_better=True,
          ),
      ),
      (
          "Streaming Engine Compute Units (delta)",
          fmt_num(sum_a["streaming_engine_cu_delta"], 3),
          fmt_num(sum_b["streaming_engine_cu_delta"], 3),
          fmt_delta(
              sum_a["streaming_engine_cu_delta"],
              sum_b["streaming_engine_cu_delta"],
              lower_is_better=True,
          ),
      ),
      (
          "Total Worker Memory Provisioned (GB-s, delta)",
          fmt_num(sum_a["total_memory_usage_mb_sec_delta"] / 1024.0, 1),
          fmt_num(sum_b["total_memory_usage_mb_sec_delta"] / 1024.0, 1),
          fmt_delta(
              sum_a["total_memory_usage_mb_sec_delta"],
              sum_b["total_memory_usage_mb_sec_delta"],
              lower_is_better=True,
          ),
      ),
      (
          "System Lag Mean (s)",
          fmt_num(sum_a["system_lag_mean_s"], 2),
          fmt_num(sum_b["system_lag_mean_s"], 2),
          fmt_delta(
              sum_a["system_lag_mean_s"],
              sum_b["system_lag_mean_s"],
              lower_is_better=True,
          ),
      ),
      (
          "Data Watermark Lag Mean (s)",
          fmt_num(sum_a["data_lag_mean_s"], 2),
          fmt_num(sum_b["data_lag_mean_s"], 2),
          fmt_delta(
              sum_a["data_lag_mean_s"],
              sum_b["data_lag_mean_s"],
              lower_is_better=True,
          ),
      ),
      (
          "Worker CPU Utilization Mean (%)",
          fmt_num(
              mon_val(sum_a, "cpu_utilization", "mean") * 100.0
              if mon_val(sum_a, "cpu_utilization", "mean") is not None
              else None,
              1,
          ),
          fmt_num(
              mon_val(sum_b, "cpu_utilization", "mean") * 100.0
              if mon_val(sum_b, "cpu_utilization", "mean") is not None
              else None,
              1,
          ),
          fmt_delta(
              mon_val(sum_a, "cpu_utilization", "mean"),
              mon_val(sum_b, "cpu_utilization", "mean"),
              lower_is_better=True,
          ),
      ),
      (
          "Correctness Violations (total)",
          fmt_num(sum_a["correctness_violations"], 0),
          fmt_num(sum_b["correctness_violations"], 0),
          "OK"
          if sum_a["correctness_violations"] == 0
          and sum_b["correctness_violations"] == 0
          else "VIOLATION!",
      ),
  ]

  lines = [
      f"## OrderedListState Caching A/B Benchmark — `{workload_name}`",
      "",
      f"- **Project / Region:** `{args.project}` / `{args.region}`",
      f"- **Workers (fixed):** `{args.num_workers} x {args.worker_machine_type}` (Runner v1, Streaming Engine, `disable_runner_v2`)",
      f"- **Warmup / Steady-State Window:** `{args.warmup_minutes}m` warmup / `{args.measure_minutes}m` steady state",
      f"- **Baseline (A):** `{job_a}`",
      f"- **Candidate (B):** `{job_b}`",
      "",
      "| Metric | Baseline (A) | Candidate (B) | Delta (B vs A) |",
      "| :--- | ---: | ---: | ---: |",
  ]
  for metric, a_str, b_str, delta_str in rows:
    lines.append(f"| {metric} | {a_str} | {b_str} | {delta_str} |")
  lines.append("")
  return "\n".join(lines)


def wait_for_jobs_ready(
    args: argparse.Namespace, job_a: str, job_b: str
) -> None:
  """Waits until both jobs are RUNNING, processing elements, and at matching full vCPU count."""
  vcpus_per_worker = parse_vcpus_per_worker(args.worker_machine_type)
  if vcpus_per_worker is None:
    log(
        f"Warning: could not infer vCPU count from machine type '{args.worker_machine_type}'; "
        "matching on equal active vCPU counts > 0."
    )
    expected_vcpus = 1
  else:
    expected_vcpus = args.num_workers * vcpus_per_worker

  deadline = time.time() + args.startup_timeout_minutes * 60
  while True:
    state_a = describe_job_state(args.project, args.region, job_a)
    state_b = describe_job_state(args.project, args.region, job_b)
    log(f"Job states: Baseline-A={state_a}, Candidate-B={state_b}")
    for label, st in (("Baseline-A", state_a), ("Candidate-B", state_b)):
      if st in ("JOB_STATE_FAILED", "JOB_STATE_CANCELLED", "JOB_STATE_DRAINED"):
        raise RuntimeError(f"{label} entered terminal state {st} before measurement")
    if state_a == "JOB_STATE_RUNNING" and state_b == "JOB_STATE_RUNNING":
      snap_a = parse_metrics_snapshot(fetch_job_metrics(args.project, args.region, job_a))
      snap_b = parse_metrics_snapshot(fetch_job_metrics(args.project, args.region, job_b))
      elems_a = snap_a["user_counters"].get("elements_processed", 0.0)
      elems_b = snap_b["user_counters"].get("elements_processed", 0.0)
      vcpu_a = snap_a["system_scalars"].get("CurrentVcpuCount", 0.0)
      vcpu_b = snap_b["system_scalars"].get("CurrentVcpuCount", 0.0)
      log(
          f"Waiting for workers (target vcpus={expected_vcpus}): "
          f"A_elems={elems_a:.0f} (vcpus={vcpu_a:.0f}), "
          f"B_elems={elems_b:.0f} (vcpus={vcpu_b:.0f})"
      )
      if elems_a > 0 and elems_b > 0 and vcpu_a >= expected_vcpus and vcpu_a == vcpu_b:
        return
    if time.time() > deadline:
      raise TimeoutError(
          "Timed out waiting for both jobs to reach JOB_STATE_RUNNING with equal worker vCPUs"
      )
    time.sleep(20)


def record_lag_sample(
    snapshot: dict[str, Any], lag_samples: dict[str, list[float]]
) -> None:
  for lag_key in ("SystemLag", "DataLag"):
    if lag_key in snapshot["system_scalars"]:
      lag_samples[lag_key].append(snapshot["system_scalars"][lag_key])


def collect_monitoring_metrics(
    project: str, job_id: str, start_iso: str, end_iso: str, access_token: str
) -> dict[str, dict[str, float] | None]:
  return {
      "cpu_utilization": query_monitoring_metric(
          project,
          job_id,
          "compute.googleapis.com/instance/cpu/utilization",
          f'metadata.user_labels.dataflow_job_id="{job_id}"',
          start_iso,
          end_iso,
          access_token,
          extra_params={
              "aggregation.alignmentPeriod": "60s",
              "aggregation.perSeriesAligner": "ALIGN_MEAN",
          },
      ),
  }


def run_single_ab_pair(
    args: argparse.Namespace,
    workload_name: str,
    baseline_jar: Path,
    candidate_jar: Path,
    output_dir: Path,
) -> dict[str, Any]:
  preset = WORKLOAD_PRESETS[workload_name]
  effective_preset = resolve_effective_preset(args, preset)
  run_tag = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d-%H%M%S")
  safe_wl = workload_name.replace("_", "-")
  job_name_a = f"{args.job_prefix}-{safe_wl}-base-{run_tag}"
  job_name_b = f"{args.job_prefix}-{safe_wl}-cand-{run_tag}"

  job_a: str | None = None
  job_b: str | None = None
  try:
    job_a = submit_dataflow_job(args, preset, "Baseline-A", baseline_jar, job_name_a)
    job_b = submit_dataflow_job(args, preset, "Candidate-B", candidate_jar, job_name_b)
    wait_for_jobs_ready(args, job_a, job_b)

    log(f"Warming up for {args.warmup_minutes} minute(s)...")
    time.sleep(args.warmup_minutes * 60)

    t1_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t1_a = parse_metrics_snapshot(fetch_job_metrics(args.project, args.region, job_a))
    t1_b = parse_metrics_snapshot(fetch_job_metrics(args.project, args.region, job_b))
    log(
        f"T1 captured: A_elems={t1_a['user_counters'].get('elements_processed', 0):.0f} "
        f"(vcpus={t1_a['system_scalars'].get('CurrentVcpuCount', 0):.0f}), "
        f"B_elems={t1_b['user_counters'].get('elements_processed', 0):.0f} "
        f"(vcpus={t1_b['system_scalars'].get('CurrentVcpuCount', 0):.0f})"
    )

    lag_samples_a: dict[str, list[float]] = {"SystemLag": [], "DataLag": []}
    lag_samples_b: dict[str, list[float]] = {"SystemLag": [], "DataLag": []}
    record_lag_sample(t1_a, lag_samples_a)
    record_lag_sample(t1_b, lag_samples_b)

    log(f"Measuring steady state for {args.measure_minutes} minute(s)...")
    end_time = time.time() + args.measure_minutes * 60
    while time.time() < end_time:
      remaining = end_time - time.time()
      time.sleep(min(60.0, max(1.0, remaining)))
      st_a = describe_job_state(args.project, args.region, job_a)
      st_b = describe_job_state(args.project, args.region, job_b)
      if st_a != "JOB_STATE_RUNNING" or st_b != "JOB_STATE_RUNNING":
        raise RuntimeError(
            f"Job stopped running during steady state: A={st_a}, B={st_b}"
        )
      if time.time() < end_time:
        record_lag_sample(
            parse_metrics_snapshot(
                fetch_job_metrics(args.project, args.region, job_a)
            ),
            lag_samples_a,
        )
        record_lag_sample(
            parse_metrics_snapshot(
                fetch_job_metrics(args.project, args.region, job_b)
            ),
            lag_samples_b,
        )
      log(f"Steady-state heartbeat: remaining={max(0.0, end_time - time.time()):.0f}s")

    t2_iso = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t2_a = parse_metrics_snapshot(fetch_job_metrics(args.project, args.region, job_a))
    t2_b = parse_metrics_snapshot(fetch_job_metrics(args.project, args.region, job_b))
    record_lag_sample(t2_a, lag_samples_a)
    record_lag_sample(t2_b, lag_samples_b)
    log(
        f"T2 captured: A_elems={t2_a['user_counters'].get('elements_processed', 0):.0f}, "
        f"B_elems={t2_b['user_counters'].get('elements_processed', 0):.0f}"
    )

    access_token = get_access_token()
    mon_a = collect_monitoring_metrics(args.project, job_a, t1_iso, t2_iso, access_token)
    mon_b = collect_monitoring_metrics(args.project, job_b, t1_iso, t2_iso, access_token)

    sum_a = compute_steady_state_summary(t1_a, t2_a, mon_a, lag_samples_a)
    sum_b = compute_steady_state_summary(t1_b, t2_b, mon_b, lag_samples_b)

    report_md = render_markdown_report(workload_name, args, job_a, job_b, sum_a, sum_b)
    print("\n" + report_md, flush=True)

    result_obj = {
        "workload": workload_name,
        "preset": effective_preset,
        "job_a": job_a,
        "job_b": job_b,
        "t1_iso": t1_iso,
        "t2_iso": t2_iso,
        "baseline": sum_a,
        "candidate": sum_b,
        "report_markdown": report_md,
    }
    (output_dir / f"ab_{workload_name}_{run_tag}.json").write_text(
        json.dumps(result_obj, indent=2) + "\n", encoding="utf-8"
    )
    (output_dir / f"ab_{workload_name}_{run_tag}.md").write_text(
        report_md, encoding="utf-8"
    )
    return result_obj
  finally:
    if not args.no_cancel:
      if job_a:
        cancel_job(args.project, args.region, job_a, "Baseline-A")
      if job_b:
        cancel_job(args.project, args.region, job_b, "Candidate-B")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
  parser = argparse.ArgumentParser(
      description="Run paired Runner v1 Dataflow A/B benchmarks for OrderedListState caching."
  )
  parser.add_argument(
      "--project", default=None, help="GCP project ID (required unless --build-only)"
  )
  parser.add_argument("--region", default="us-central1", help="Dataflow region")
  parser.add_argument(
      "--staging-location",
      default=None,
      help="GCS base path for staging (e.g. gs://bucket/ordered-list-ab; required unless --build-only)",
  )
  parser.add_argument(
      "--temp-location",
      default=None,
      help="GCS base path for temp (defaults to --staging-location)",
  )
  parser.add_argument(
      "--workloads",
      default="sliding_window_join,fifo_event_sorting",
      help=(
          "Comma-separated workload presets to run, or 'all'. Choices: "
          + ", ".join(WORKLOAD_PRESETS.keys())
      ),
  )
  parser.add_argument("--job-prefix", default="ol-cache-ab", help="Dataflow job name prefix")
  parser.add_argument("--num-workers", type=int, default=2, help="Fixed worker count per job")
  parser.add_argument(
      "--worker-machine-type", default="e2-standard-4", help="GCE machine type"
  )
  parser.add_argument(
      "--sdk-container-image",
      default=None,
      help="Optional explicit Runner v1 streaming container image (e.g. gcr.io/cloud-dataflow/v1beta3/beam-java21-streaming:...)",
  )
  parser.add_argument("--subnetwork", default=None, help="Optional VPC subnetwork")
  parser.add_argument("--service-account", default=None, help="Optional worker service account")
  parser.add_argument("--no-public-ips", action="store_true", help="Pass --usePublicIps=false")
  parser.add_argument("--extra-experiments", default=None, help="Extra comma-separated experiments")
  parser.add_argument("--worker-cache-mb", type=int, default=None, help="Override --workerCacheMb")
  parser.add_argument("--events-per-second", type=int, default=None, help="Override preset rate")
  parser.add_argument("--num-keys", type=int, default=None, help="Override preset key count")
  parser.add_argument("--payload-bytes", type=int, default=None, help="Override preset payload bytes")
  parser.add_argument("--key-distribution", default=None, choices=["UNIFORM", "SKEWED"])
  parser.add_argument("--warmup-minutes", type=float, default=3.0, help="Warmup minutes before T1")
  parser.add_argument("--measure-minutes", type=float, default=8.0, help="Steady-state minutes (T1->T2)")
  parser.add_argument("--startup-timeout-minutes", type=float, default=15.0)
  parser.add_argument(
      "--baseline-ref",
      default="github/master",
      help="Git ref to build Baseline (A) worker JAR from (default: github/master)",
  )
  parser.add_argument("--baseline-jar", default=None, help="Pre-built Baseline (A) worker shadow JAR")
  parser.add_argument("--candidate-jar", default=None, help="Pre-built Candidate (B) worker shadow JAR")
  parser.add_argument("--allow-identical-jars", action="store_true", help="Allow A/A test with identical JARs")
  parser.add_argument("--java-home", default=os.environ.get("JAVA_HOME"), help="JDK home for Gradle")
  parser.add_argument(
      "--skip-checker-framework",
      action=argparse.BooleanOptionalAction,
      default=True,
      help="Pass -PskipCheckerFramework to Gradle builds (default: true)",
  )
  parser.add_argument("--output-dir", default="/tmp/ordered-list-ab-results", help="Directory for JARs & reports")
  parser.add_argument("--build-only", action="store_true", help="Build A/B worker JARs without submitting jobs")
  parser.add_argument("--no-cancel", action="store_true", help="Leave Dataflow jobs running after measurement")
  args = parser.parse_args(argv)
  if args.workloads.strip().lower() == "all":
    parsed_workloads = list(WORKLOAD_PRESETS.keys())
  else:
    parsed_workloads = [w.strip() for w in args.workloads.split(",") if w.strip()]
    if not parsed_workloads:
      parser.error("--workloads must specify at least one workload or 'all'")
    unknown = [w for w in parsed_workloads if w not in WORKLOAD_PRESETS]
    if unknown:
      parser.error(
          f"Unknown workload(s): {', '.join(unknown)}. "
          f"Valid choices: {', '.join(WORKLOAD_PRESETS.keys())}"
      )
  if args.num_workers <= 0:
    parser.error("--num-workers must be > 0")
  if args.warmup_minutes < 0:
    parser.error("--warmup-minutes must be >= 0")
  if args.measure_minutes <= 0:
    parser.error("--measure-minutes must be > 0")
  if args.startup_timeout_minutes <= 0:
    parser.error("--startup-timeout-minutes must be > 0")
  if not args.build_only:
    if not args.project:
      parser.error("--project is required unless --build-only is set")
    if not args.staging_location:
      parser.error("--staging-location is required unless --build-only is set")
  if args.temp_location is None:
    args.temp_location = args.staging_location
  args.parsed_workloads = parsed_workloads
  return args


def main() -> int:
  args = parse_args()
  output_dir = Path(args.output_dir).resolve()
  output_dir.mkdir(parents=True, exist_ok=True)
  workloads = args.parsed_workloads

  baseline_jar, candidate_jar = prepare_ab_jars(args, output_dir)
  if args.build_only:
    log("Build-only mode complete.")
    return 0

  check_gcloud_auth(args.project, args.region)

  all_reports: list[str] = []
  for wl in workloads:
    log(f"=== Starting A/B benchmark pair for workload '{wl}' ===")
    res = run_single_ab_pair(args, wl, baseline_jar, candidate_jar, output_dir)
    all_reports.append(res["report_markdown"])

  combined_md = output_dir / "ab_summary.md"
  combined_md.write_text("\n---\n\n".join(all_reports), encoding="utf-8")
  log(f"All A/B benchmarks complete! Combined report saved to {combined_md}")
  return 0


if __name__ == "__main__":
  sys.exit(main())
