#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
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

"""Unit tests for download_github_actions_artifacts.py."""

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import download_github_actions_artifacts as dl


class DownloadGithubActionsArtifactsTest(unittest.TestCase):

  def test_find_dispatch_run_by_metadata_picks_latest_valid_run(self):
    artifacts_resp = {
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 1001,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 1002,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
        ]
    }
    runs_by_id = {
        1001: {
            "id": 1001,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "status": "completed",
            "conclusion": "success",
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T10:00:00Z",
        },
        1002: {
            "id": 1002,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "status": "completed",
            "conclusion": "success",
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T12:00:00Z",
        },
    }

    with mock.patch.object(dl, "request_url", return_value=artifacts_resp), \
        mock.patch.object(
            dl,
            "get_single_workflow_run_data",
            side_effect=lambda run_id, repo, tok: runs_by_id[run_id],
        ):
      run_id = dl.get_last_run_id(
          999, "apache/beam", "v2.79.0-RC1", "abc123", "tok", poll_timeout_seconds=0
      )
      self.assertEqual(run_id, 1002)

  def test_find_dispatch_run_fails_closed_on_invalid_or_missing_identity_fields(self):
    artifacts_resp = {
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-other",  # mismatched name
                "expired": False,
                "workflow_run": {
                    "id": 10,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": True,
                "workflow_run": {
                    "id": 1,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 2,
                    "head_branch": "feature-branch",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 3,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 99999,  # fork
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 7,
                    "head_branch": "master",
                    "repository_id": None,  # missing repo id -> fail closed
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 8,
                    "head_branch": "master",
                    "repository_id": 42,
                    # missing head_repository_id -> fail closed
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 5,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 6,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 9,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
        ]
    }
    runs_by_id = {
        4: {  # wrong workflow
            "id": 4,
            "workflow_id": 111,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T12:00:00Z",
        },
        5: {  # pull_request event
            "id": 5,
            "workflow_id": 999,
            "event": "pull_request",
            "head_branch": "master",
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T12:00:00Z",
        },
        6: {  # fork full_name
            "id": 6,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": {"full_name": "attacker/beam"},
            "created_at": "2026-12-23T12:00:00Z",
        },
        9: {  # deleted fork (head_repository is null) -> fail closed
            "id": 9,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": None,
            "created_at": "2026-12-23T12:00:00Z",
        },
    }

    with mock.patch.object(dl, "request_url", return_value=artifacts_resp), \
        mock.patch.object(
            dl,
            "get_single_workflow_run_data",
            side_effect=lambda run_id, repo, tok: runs_by_id[run_id],
        ):
      result = dl.find_dispatch_run_by_metadata(
          999, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
      )
      self.assertIsNone(result)

  def test_find_dispatch_run_prefers_most_recent_run_started_at_on_rerun(self):
    artifacts_resp = {
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4001,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4002,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
        ]
    }
    runs_by_id = {
        4001: {  # older run re-run in-place later
            "id": 4001,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T10:00:00Z",
            "run_started_at": "2026-12-23T11:05:00Z",
        },
        4002: {  # newer dispatch that ran earlier than #4001's rerun
            "id": 4002,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T11:00:00Z",
            "run_started_at": "2026-12-23T11:00:00Z",
        },
    }
    with mock.patch.object(dl, "request_url", return_value=artifacts_resp), \
        mock.patch.object(
            dl,
            "get_single_workflow_run_data",
            side_effect=lambda run_id, repo, tok: runs_by_id[run_id],
        ):
      result = dl.find_dispatch_run_by_metadata(
          999, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
      )
      self.assertEqual(result["id"], 4001)

  def test_find_dispatch_run_deprioritizes_newer_cancelled_run(self):
    artifacts_resp = {
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4101,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4102,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
        ]
    }
    for older_status, older_conclusion, expected_id in (
        ("in_progress", None, 4101),
        ("completed", "success", 4101),
        ("completed", "cancelled", 4102),
    ):
      runs_by_id = {
          4101: {
              "id": 4101,
              "workflow_id": 999,
              "event": "workflow_dispatch",
              "head_branch": "master",
              "head_repository": {"full_name": "apache/beam"},
              "status": older_status,
              "conclusion": older_conclusion,
              "created_at": "2026-12-23T10:00:00Z",
              "run_started_at": "2026-12-23T10:00:00Z",
          },
          4102: {
              "id": 4102,
              "workflow_id": 999,
              "event": "workflow_dispatch",
              "head_branch": "master",
              "head_repository": {"full_name": "apache/beam"},
              "status": "completed",
              "conclusion": "cancelled",
              "created_at": "2026-12-23T11:00:00Z",
              "run_started_at": "2026-12-23T11:00:00Z",
          },
      }
      with mock.patch.object(dl, "request_url", return_value=artifacts_resp), \
          mock.patch.object(
              dl,
              "get_single_workflow_run_data",
              side_effect=lambda run_id, repo, tok, runs=runs_by_id: runs[run_id],
          ):
        result = dl.find_dispatch_run_by_metadata(
            999, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
        )
        self.assertEqual(result["id"], expected_id)

  def test_find_dispatch_run_prefers_newer_failure_over_older_success(self):
    artifacts_resp = {
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4201,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 4202,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            },
        ]
    }
    runs_by_id = {
        4201: {
            "id": 4201,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": {"full_name": "apache/beam"},
            "status": "completed",
            "conclusion": "success",
            "created_at": "2026-12-23T10:00:00Z",
            "run_started_at": "2026-12-23T10:00:00Z",
        },
        4202: {
            "id": 4202,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
            "head_repository": {"full_name": "apache/beam"},
            "status": "completed",
            "conclusion": "failure",
            "created_at": "2026-12-23T11:00:00Z",
            "run_started_at": "2026-12-23T11:00:00Z",
        },
    }
    with mock.patch.object(dl, "request_url", return_value=artifacts_resp), \
        mock.patch.object(
            dl,
            "get_single_workflow_run_data",
            side_effect=lambda run_id, repo, tok: runs_by_id[run_id],
        ):
      result = dl.find_dispatch_run_by_metadata(
          999, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
      )
      self.assertEqual(result["id"], 4202)

  def test_find_dispatch_run_paginates_past_rejected_artifacts(self):
    rejected_page = {
        "total_count": 101,
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 7000 + i,
                    "head_branch": "feature-fork",
                    "repository_id": 42,
                    "head_repository_id": 99999,
                },
            }
            for i in range(100)
        ],
    }
    valid_page = {
        "total_count": 101,
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 8001,
                    "head_branch": "master",
                    "repository_id": 42,
                    "head_repository_id": 42,
                },
            }
        ],
    }
    valid_run = {
        "id": 8001,
        "workflow_id": 999,
        "event": "workflow_dispatch",
        "head_branch": "master",
        "head_repository": {"full_name": "apache/beam"},
        "created_at": "2026-12-23T12:00:00Z",
    }

    def fake_request(url, token, params=None):
      page = (params or {}).get("page", 1)
      return rejected_page if page == 1 else valid_page

    with mock.patch.object(dl, "request_url", side_effect=fake_request) as req_mock, \
        mock.patch.object(dl, "get_single_workflow_run_data", return_value=valid_run):
      result = dl.find_dispatch_run_by_metadata(
          999, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
      )
      self.assertEqual(result["id"], 8001)
      self.assertEqual(req_mock.call_count, 2)

  def test_find_dispatch_run_raises_when_pagination_truncated_without_match(self):
    rejected_page = {
        "total_count": 250,
        "artifacts": [
            {
                "name": "rc-metadata-v2.79.0-RC1-abc123",
                "expired": False,
                "workflow_run": {
                    "id": 9000 + i,
                    "head_branch": "feature-fork",
                    "repository_id": 42,
                    "head_repository_id": 99999,
                },
            }
            for i in range(100)
        ],
    }
    with mock.patch.object(dl, "request_url", return_value=rejected_page):
      with self.assertRaisesRegex(RuntimeError, "--run-id"):
        dl.find_dispatch_run_by_metadata(
            999, "apache/beam", "v2.79.0-RC1", "abc123", "tok", max_pages=2
        )

  def test_has_active_master_dispatch_run(self):
    for status in ("queued", "in_progress", "waiting", "pending", "requested"):
      resp = {
          "workflow_runs": [{
              "id": 500,
              "status": status,
              "event": "workflow_dispatch",
              "head_branch": "master",
              "head_repository": {"full_name": "apache/beam"},
          }]
      }
      with mock.patch.object(dl, "request_url", return_value=resp):
        self.assertTrue(dl.has_active_master_dispatch_run(999, "apache/beam", "tok"))

    inactive_or_foreign = {
        "workflow_runs": [
            {
                "id": 501,
                "status": "completed",
                "event": "workflow_dispatch",
                "head_branch": "master",
                "head_repository": {"full_name": "apache/beam"},
            },
            {
                "id": 502,
                "status": "in_progress",
                "event": "workflow_dispatch",
                "head_branch": "master",
                "head_repository": {"full_name": "attacker/beam"},
            },
            {
                "id": 503,
                "status": "in_progress",
                "event": "workflow_dispatch",
                "head_branch": "release-2.79",
                "head_repository": {"full_name": "apache/beam"},
            },
        ]
    }
    with mock.patch.object(dl, "request_url", return_value=inactive_or_foreign):
      self.assertFalse(dl.has_active_master_dispatch_run(999, "apache/beam", "tok"))

  def test_get_last_run_id_polls_while_master_dispatch_starting(self):
    found_run = {
        "id": 3001,
        "event": "workflow_dispatch",
        "status": "in_progress",
        "conclusion": None,
        "created_at": "2026-12-23T14:00:00Z",
    }
    with mock.patch.object(
        dl, "find_dispatch_run_by_metadata", side_effect=[None, found_run]
    ), mock.patch.object(dl, "has_active_master_dispatch_run", return_value=True), \
        mock.patch.object(dl.time, "sleep"):
      run_id = dl.get_last_run_id(
          999,
          "apache/beam",
          "v2.79.0-RC1",
          "abc123",
          "tok",
          poll_timeout_seconds=30,
          poll_interval_seconds=1,
      )
      self.assertEqual(run_id, 3001)

  def test_get_last_run_id_polls_past_stale_cancelled_run_when_redispatch_active(self):
    stale_run = {
        "id": 4001,
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "cancelled",
        "created_at": "2026-12-23T13:00:00Z",
    }
    new_run = {
        "id": 4002,
        "event": "workflow_dispatch",
        "status": "in_progress",
        "conclusion": None,
        "created_at": "2026-12-23T14:00:00Z",
    }
    with mock.patch.object(
        dl, "find_dispatch_run_by_metadata", side_effect=[stale_run, stale_run, new_run]
    ), mock.patch.object(dl, "has_active_master_dispatch_run", return_value=True), \
        mock.patch.object(dl.time, "sleep"):
      run_id = dl.get_last_run_id(
          999,
          "apache/beam",
          "v2.79.0-RC1",
          "abc123",
          "tok",
          poll_timeout_seconds=30,
          poll_interval_seconds=1,
      )
      self.assertEqual(run_id, 4002)

  def test_get_last_run_id_handles_inplace_rerun_of_failed_run(self):
    failed_run = {
        "id": 4001,
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "failure",
        "created_at": "2026-12-23T13:00:00Z",
    }
    rerun_in_progress = {
        "id": 4001,
        "event": "workflow_dispatch",
        "status": "in_progress",
        "conclusion": None,
        "created_at": "2026-12-23T13:00:00Z",
    }
    with mock.patch.object(
        dl, "find_dispatch_run_by_metadata", side_effect=[failed_run, rerun_in_progress]
    ), mock.patch.object(dl, "has_active_master_dispatch_run", return_value=True), \
        mock.patch.object(dl.time, "sleep"):
      run_id = dl.get_last_run_id(
          999,
          "apache/beam",
          "v2.79.0-RC1",
          "abc123",
          "tok",
          poll_timeout_seconds=30,
          poll_interval_seconds=1,
      )
      self.assertEqual(run_id, 4001)

  def test_get_last_run_id_polls_past_intermediate_cancelled_run(self):
    cancelled_mid_poll = {
        "id": 4002,
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "cancelled",
        "created_at": "2026-12-23T13:30:00Z",
    }
    active_run = {
        "id": 4003,
        "event": "workflow_dispatch",
        "status": "in_progress",
        "conclusion": None,
        "created_at": "2026-12-23T14:00:00Z",
    }
    with mock.patch.object(
        dl,
        "find_dispatch_run_by_metadata",
        side_effect=[None, cancelled_mid_poll, active_run],
    ), mock.patch.object(dl, "has_active_master_dispatch_run", return_value=True), \
        mock.patch.object(dl.time, "sleep"):
      run_id = dl.get_last_run_id(
          999,
          "apache/beam",
          "v2.79.0-RC1",
          "abc123",
          "tok",
          poll_timeout_seconds=30,
          poll_interval_seconds=1,
      )
      self.assertEqual(run_id, 4003)

  def test_get_last_run_id_toctou_final_check_finds_just_completed_run(self):
    completed_run = {
        "id": 5001,
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "success",
        "created_at": "2026-12-23T14:05:00Z",
    }
    with mock.patch.object(
        dl, "find_dispatch_run_by_metadata", side_effect=[None, completed_run]
    ), mock.patch.object(dl, "has_active_master_dispatch_run", return_value=False):
      run_id = dl.get_last_run_id(
          999,
          "apache/beam",
          "v2.79.0-RC1",
          "abc123",
          "tok",
          poll_timeout_seconds=30,
          poll_interval_seconds=1,
      )
      self.assertEqual(run_id, 5001)

  def test_get_last_run_id_timeout_with_active_run_does_not_suggest_retrigger(self):
    failed_prior = {
        "id": 4010,
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "failure",
        "created_at": "2026-12-23T13:00:00Z",
    }
    with mock.patch.object(dl, "find_dispatch_run_by_metadata", return_value=failed_prior), \
        mock.patch.object(dl, "has_active_master_dispatch_run", return_value=True), \
        mock.patch.object(dl.time, "time", side_effect=[0, 5, 31]), \
        mock.patch.object(dl.time, "sleep"):
      with self.assertRaises(Exception) as ctx:
        dl.get_last_run_id(
            999,
            "apache/beam",
            "v2.79.0-RC1",
            "abc123",
            "tok",
            poll_timeout_seconds=30,
            poll_interval_seconds=5,
        )
      msg = str(ctx.exception)
      self.assertIn("Timed out", msg)
      self.assertIn("#4010", msg)
      self.assertIn("conclusion='failure'", msg)
      self.assertIn("https://github.com/apache/beam/actions/runs/4010", msg)
      self.assertIn("only trigger a new run if no active master dispatch for RC_TAG=v2.79.0-RC1", msg)
      self.assertNotIn("gh workflow run", msg)

  def test_get_last_run_id_raises_actionable_error_when_no_active_run(self):
    with mock.patch.object(dl, "find_dispatch_run_by_metadata", return_value=None), \
        mock.patch.object(
            dl, "has_active_master_dispatch_run", return_value=False
        ) as active_mock:
      with self.assertRaises(Exception) as ctx:
        dl.get_last_run_id(
            999,
            "apache/beam",
            "v2.79.0-RC1",
            "abc123",
            "tok",
            poll_timeout_seconds=30,
            poll_interval_seconds=1,
        )
      active_mock.assert_called_once()
      self.assertIn("gh workflow run build_wheels.yml", str(ctx.exception))
      self.assertIn("RC_TAG=v2.79.0-RC1", str(ctx.exception))

  def test_validate_run_waits_for_all_active_statuses(self):
    for status in ("queued", "in_progress", "waiting", "pending", "requested"):
      run_data = {"id": 6001, "status": status, "conclusion": None}
      with mock.patch.object(dl, "get_single_workflow_run_data", return_value=run_data), \
          mock.patch.object(dl, "wait_for_workflow_run_to_finish") as wait_mock:
        dl.validate_run(6001, "apache/beam", "tok")
        wait_mock.assert_called_once()

  def test_validate_overridden_run_checks_workflow_repo_branch_and_metadata(self):
    valid_dispatch = {
        "id": 7001,
        "workflow_id": 999,
        "event": "workflow_dispatch",
        "head_branch": "master",
        "head_repository": {"full_name": "apache/beam"},
        "artifacts_url": "https://api.github.com/repos/apache/beam/actions/runs/7001/artifacts",
    }
    with mock.patch.object(dl, "get_single_workflow_run_data", return_value=valid_dispatch):
      run_data = dl.validate_overridden_run(7001, 999, "apache/beam", "tok")
      self.assertEqual(run_data["id"], 7001)

    with mock.patch.object(
        dl,
        "request_url",
        return_value={
            "total_count": 1,
            "artifacts": [{"name": "rc-metadata-v2.79.0-RC1-abc123", "expired": False}],
        },
    ):
      dl.validate_overridden_run_metadata(
          7001, valid_dispatch, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
      )

    # Missing or expired metadata artifact fails closed with direct run URL
    for bad_artifacts in [
        [{"name": "rc-metadata-v2.79.0-RC2-def456", "expired": False}],
        [{"name": "rc-metadata-v2.79.0-RC1-abc123", "expired": True}],
    ]:
      with mock.patch.object(
          dl,
          "request_url",
          return_value={"total_count": 1, "artifacts": bad_artifacts},
      ):
        with self.assertRaises(ValueError) as ctx:
          dl.validate_overridden_run_metadata(
              7001, valid_dispatch, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
          )
        self.assertIn(
            "https://github.com/apache/beam/actions/runs/7001",
            str(ctx.exception),
        )

    # Truncated artifact list (total_count != len(artifacts)) fails closed
    with mock.patch.object(
        dl,
        "request_url",
        return_value={
            "total_count": 2,
            "artifacts": [{"name": "rc-metadata-v2.79.0-RC1-abc123", "expired": False}],
        },
    ):
      with self.assertRaises(RuntimeError):
        dl.validate_overridden_run_metadata(
            7001, valid_dispatch, "apache/beam", "v2.79.0-RC1", "abc123", "tok"
        )

    # Wrong workflow_id, wrong branch, fork repo, or non-dispatch event fail closed
    for bad_run in [
        {**valid_dispatch, "workflow_id": 123},
        {**valid_dispatch, "head_branch": "release-2.79"},
        {**valid_dispatch, "head_repository": {"full_name": "attacker/beam"}},
        {**valid_dispatch, "head_repository": None},
        {**valid_dispatch, "event": "pull_request"},
        {**valid_dispatch, "event": "push"},
    ]:
      with mock.patch.object(dl, "get_single_workflow_run_data", return_value=bad_run):
        with self.assertRaises(ValueError):
          dl.validate_overridden_run(7001, 999, "apache/beam", "tok")

  def test_fetch_github_artifacts_raises_when_no_matching_artifacts(self):
    run_data = {
        "artifacts_url": "https://api.github.com/repos/apache/beam/actions/runs/8001/artifacts"
    }
    artifacts_resp = {
        "total_count": 1,
        "artifacts": [{"name": "rc-metadata-v2.79.0-RC1-abc123"}],
    }
    with mock.patch.object(dl, "get_single_workflow_run_data", return_value=run_data), \
        mock.patch.object(dl, "request_url", return_value=artifacts_resp):
      with self.assertRaises(RuntimeError) as ctx:
        dl.fetch_github_artifacts(8001, "apache/beam", "/tmp/unused", "tok", "1")
      self.assertIn("No matching source or wheel artifacts", str(ctx.exception))

  def test_filter_artifacts_ignores_rc_metadata(self):
    artifacts = [
        {"name": "rc-metadata-v2.79.0-RC1-abc123"},
        {"name": "source_zip"},
        {"name": "source_zip_rc1"},
        {"name": "wheelhouse-ubuntu-24.04"},
        {"name": "wheelhouse-rc1-ubuntu-24.04"},
    ]
    self.assertEqual(
        [a["name"] for a in dl.filter_artifacts(artifacts, "1")],
        ["source_zip_rc1", "wheelhouse-rc1-ubuntu-24.04"],
    )
    self.assertEqual(
        [a["name"] for a in dl.filter_artifacts(artifacts, "")],
        ["source_zip", "wheelhouse-ubuntu-24.04"],
    )


if __name__ == "__main__":
  unittest.main()
