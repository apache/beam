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
            "head_repository": {"full_name": "apache/beam"},
            "created_at": "2026-12-23T10:00:00Z",
        },
        1002: {
            "id": 1002,
            "workflow_id": 999,
            "event": "workflow_dispatch",
            "head_branch": "master",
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

  def test_find_dispatch_run_rejects_expired_fork_non_master_wrong_workflow_or_pr(self):
    artifacts_resp = {
        "artifacts": [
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

  def test_get_last_run_id_falls_back_to_legacy_push_run(self):
    legacy_run = {
        "id": 2001,
        "event": "push",
        "head_sha": "abc123",
        "created_at": "2026-12-20T10:00:00Z",
    }
    with mock.patch.object(dl, "find_dispatch_run_by_metadata", return_value=None), \
        mock.patch.object(dl, "find_legacy_push_run", return_value=legacy_run):
      run_id = dl.get_last_run_id(
          999, "apache/beam", "v2.79.0-RC1", "abc123", "tok", poll_timeout_seconds=0
      )
      self.assertEqual(run_id, 2001)

  def test_get_last_run_id_polls_while_master_dispatch_starting(self):
    found_run = {
        "id": 3001,
        "event": "workflow_dispatch",
        "created_at": "2026-12-23T14:00:00Z",
    }
    with mock.patch.object(
        dl, "find_dispatch_run_by_metadata", side_effect=[None, found_run]
    ), mock.patch.object(dl, "find_legacy_push_run", return_value=None), \
        mock.patch.object(dl, "has_active_master_dispatch_run", return_value=True), \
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

  def test_get_last_run_id_raises_actionable_error_when_missing(self):
    with mock.patch.object(dl, "find_dispatch_run_by_metadata", return_value=None), \
        mock.patch.object(dl, "find_legacy_push_run", return_value=None), \
        mock.patch.object(dl, "has_active_master_dispatch_run", return_value=False):
      with self.assertRaises(Exception) as ctx:
        dl.get_last_run_id(
            999, "apache/beam", "v2.79.0-RC1", "abc123", "tok", poll_timeout_seconds=0
        )
      self.assertIn("gh workflow run build_wheels.yml", str(ctx.exception))
      self.assertIn("RC_TAG=v2.79.0-RC1", str(ctx.exception))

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
