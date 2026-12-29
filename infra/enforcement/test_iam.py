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

import logging
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
import yaml

import iam


class TestIAMPolicyComplianceChecker(unittest.TestCase):

    def setUp(self):
        self.logger = logging.getLogger("TestIAMLogger")
        self.logger.setLevel(logging.DEBUG)
        self.project_id = "apache-beam-testing"
        self.excluded = [
            "beam-release-runner@apache-beam-testing.iam.gserviceaccount.com",
            "beam-test-runner@apache-beam-testing.iam.gserviceaccount.com",
        ]

    def _make_policy(self):
        b1 = MagicMock(
            role="roles/viewer",
            members=[
                "serviceAccount:beam-release-runner@apache-beam-testing.iam.gserviceaccount.com",
                "serviceAccount:beam-test-runner@apache-beam-testing.iam.gserviceaccount.com",
                "serviceAccount:beam-github-actions@apache-beam-testing.iam.gserviceaccount.com",
            ],
        )
        b2 = MagicMock(
            role="roles/pubsub.editor",
            members=[
                "serviceAccount:BEAM-TEST-RUNNER@apache-beam-testing.iam.gserviceaccount.com",
            ],
        )
        return MagicMock(bindings=[b1, b2])

    def _write_users(self, path: Path, entries):
        path.write_text(yaml.safe_dump(entries))

    @patch("iam.resourcemanager_v3.ProjectsClient")
    def test_export_skips_excluded_users_case_and_whitespace(self, mock_client_cls):
        mock_client_cls.return_value.get_iam_policy.return_value = self._make_policy()
        checker = iam.IAMPolicyComplianceChecker(
            self.project_id,
            "unused.yml",
            self.logger,
            excluded_users=[
                "  BEAM-RELEASE-RUNNER@apache-beam-testing.iam.gserviceaccount.com ",
                "beam-test-runner@apache-beam-testing.iam.gserviceaccount.com",
            ],
        )
        exported = checker._export_project_iam()
        self.assertEqual(
            [u["email"] for u in exported],
            ["beam-github-actions@apache-beam-testing.iam.gserviceaccount.com"],
        )

    @patch("iam.resourcemanager_v3.ProjectsClient")
    def test_check_compliance_ignores_excluded_and_flags_duplicate_in_file(self, mock_client_cls):
        mock_client_cls.return_value.get_iam_policy.return_value = self._make_policy()
        with tempfile.TemporaryDirectory() as td:
            users_file = Path(td) / "users.yml"
            base_entry = {
                "username": "beam-github-actions",
                "email": "beam-github-actions@apache-beam-testing.iam.gserviceaccount.com",
                "member_type": "serviceAccount",
                "permissions": [{"role": "roles/viewer"}],
            }
            self._write_users(users_file, [base_entry])
            checker = iam.IAMPolicyComplianceChecker(
                self.project_id, str(users_file), self.logger, excluded_users=self.excluded
            )
            self.assertEqual(checker.check_compliance(), [])

            dup_entry = {
                "username": "beam-release-runner",
                "email": "beam-release-runner@APACHE-BEAM-TESTING.iam.gserviceaccount.com",
                "member_type": "serviceAccount",
                "permissions": [{"role": "roles/viewer"}],
            }
            self._write_users(users_file, [base_entry, dup_entry])
            diffs = checker.check_compliance()
            self.assertEqual(len(diffs), 1)
            self.assertIn("excluded_users", diffs[0])
            self.assertNotIn(iam.IAC_DRIFT_IAM_USER, diffs[0])

    @patch("iam.resourcemanager_v3.ProjectsClient")
    def test_check_compliance_flags_non_excluded_unauthorized_users(self, mock_client_cls):
        mock_client_cls.return_value.get_iam_policy.return_value = self._make_policy()
        with tempfile.TemporaryDirectory() as td:
            users_file = Path(td) / "users.yml"
            self._write_users(
                users_file,
                [{
                    "username": "beam-github-actions",
                    "email": "beam-github-actions@apache-beam-testing.iam.gserviceaccount.com",
                    "member_type": "serviceAccount",
                    "permissions": [{"role": "roles/viewer"}],
                }],
            )
            checker = iam.IAMPolicyComplianceChecker(self.project_id, str(users_file), self.logger)
            diffs = checker.check_compliance()
            self.assertTrue(
                any("beam-release-runner" in d and iam.IAC_DRIFT_IAM_USER in d for d in diffs)
            )
            self.assertTrue(
                any("beam-test-runner" in d and iam.IAC_DRIFT_IAM_USER in d for d in diffs)
            )

    @patch("iam.resourcemanager_v3.ProjectsClient")
    def test_init_validates_excluded_users(self, _mock_client_cls):
        for bad in (
            "user@apache-beam-testing.iam.gserviceaccount.com",
            b"user@example.com",
            {"user@example.com": False},
        ):
            with self.subTest(bad_type=bad):
                with self.assertRaises(TypeError):
                    iam.IAMPolicyComplianceChecker(
                        self.project_id, "unused.yml", self.logger, excluded_users=bad
                    )
        for bad in ([123], ["   "], ["serviceAccount:user@apache-beam-testing.iam.gserviceaccount.com"]):
            with self.subTest(bad_value=bad):
                with self.assertRaises(ValueError):
                    iam.IAMPolicyComplianceChecker(
                        self.project_id, "unused.yml", self.logger, excluded_users=bad
                    )

    @patch("iam.resourcemanager_v3.ProjectsClient")
    def test_generate_compliance_rewrites_on_single_diff(self, mock_client_cls):
        mock_client_cls.return_value.get_iam_policy.return_value = self._make_policy()
        with tempfile.TemporaryDirectory() as td:
            users_file = Path(td) / "users.yml"
            self._write_users(
                users_file,
                [
                    {
                        "username": "beam-github-actions",
                        "email": "beam-github-actions@apache-beam-testing.iam.gserviceaccount.com",
                        "member_type": "serviceAccount",
                        "permissions": [{"role": "roles/viewer"}],
                    },
                    {
                        "username": "beam-release-runner",
                        "email": "beam-release-runner@apache-beam-testing.iam.gserviceaccount.com",
                        "member_type": "serviceAccount",
                        "permissions": [{"role": "roles/viewer"}],
                    },
                ],
            )
            checker = iam.IAMPolicyComplianceChecker(
                self.project_id, str(users_file), self.logger, excluded_users=self.excluded
            )
            checker.generate_compliance()
            regenerated = yaml.safe_load(users_file.read_text())
            self.assertEqual(
                [u["email"] for u in regenerated],
                ["beam-github-actions@apache-beam-testing.iam.gserviceaccount.com"],
            )

    def test_config_process_excluded_users_validation(self):
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "config.yml"
            with patch.object(iam, "CONFIG_FILE", str(cfg_path)):
                for raw, expected in [
                    ("project_id: p\n", []),
                    ("project_id: p\nexcluded_users:\n", []),
                    ("project_id: p\nexcluded_users: []\n", []),
                    ("project_id: p\nexcluded_users:\n  - a@example.com\n", ["a@example.com"]),
                ]:
                    with self.subTest(valid=raw):
                        cfg_path.write_text(raw)
                        self.assertEqual(iam.config_process()["excluded_users"], expected)

                for raw in [
                    'project_id: p\nexcluded_users: ""\n',
                    "project_id: p\nexcluded_users: false\n",
                    "project_id: p\nexcluded_users: 0\n",
                    "project_id: p\nexcluded_users: {}\n",
                    "project_id: p\nexcluded_users: a@example.com\n",
                    "project_id: p\nexcluded_users: [123]\n",
                    'project_id: p\nexcluded_users: ["   "]\n',
                    'project_id: p\nexcluded_users: ["serviceAccount:a@example.com"]\n',
                ]:
                    with self.subTest(invalid=raw):
                        cfg_path.write_text(raw)
                        with self.assertRaises(ValueError):
                            iam.config_process()

        # Verify the checked-in config.yml parses cleanly and excludes all 4
        # Terraform-managed service accounts outside users.yml.
        repo_cfg = Path(__file__).resolve().parent / "config.yml"
        expected_repo_excluded = [
            "beam-release-runner@apache-beam-testing.iam.gserviceaccount.com",
            "beam-test-runner@apache-beam-testing.iam.gserviceaccount.com",
            "beam-impersonation-test@apache-beam-testing.iam.gserviceaccount.com",
            "beam-impersonation-worker@apache-beam-testing.iam.gserviceaccount.com",
        ]
        with patch.object(iam, "CONFIG_FILE", str(repo_cfg)):
            repo_config = iam.config_process()
            self.assertEqual(
                repo_config["excluded_users"], expected_repo_excluded
            )

        # Ensure none of the Terraform-managed excluded_users also appear in
        # the checked-in users.yml (case-insensitively).
        repo_users_path = (repo_cfg.parent / repo_config["users_file"]).resolve()
        repo_users = yaml.safe_load(repo_users_path.read_text()) or []
        repo_user_emails = {
            entry["email"].strip().lower()
            for entry in repo_users
            if isinstance(entry, dict) and isinstance(entry.get("email"), str)
        }
        self.assertTrue(
            repo_user_emails,
            f"Expected at least one user email in {repo_users_path}",
        )
        for excluded_email in expected_repo_excluded:
            self.assertNotIn(excluded_email.lower(), repo_user_emails)


if __name__ == "__main__":
    unittest.main()
