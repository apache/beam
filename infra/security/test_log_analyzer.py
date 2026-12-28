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

import importlib
import logging
import os
import sys
import types
import unittest
from email.message import EmailMessage
from pathlib import Path
from unittest import mock

# Allow running unit tests without GCP client libraries installed.
_THIS_DIR = str(Path(__file__).resolve().parent)
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

if "google.cloud" not in sys.modules:
    try:
        importlib.import_module("google.cloud.logging_v2")
        importlib.import_module("google.cloud.storage")
    except ImportError:
        google_mod = sys.modules.setdefault("google", types.ModuleType("google"))
        cloud_mod = types.ModuleType("google.cloud")
        cloud_mod.logging_v2 = mock.MagicMock()
        cloud_mod.storage = mock.MagicMock()
        google_mod.cloud = cloud_mod
        sys.modules["google.cloud"] = cloud_mod
        sys.modules["google.cloud.logging_v2"] = cloud_mod.logging_v2
        sys.modules["google.cloud.storage"] = cloud_mod.storage

import log_analyzer  # noqa: E402


class LogAnalyzerTest(unittest.TestCase):
    def setUp(self):
        self.analyzer = log_analyzer.LogAnalyzer(
            project_id="apache-beam-testing",
            gcp_bucket="beam-sec-analytics-and-logging",
            sinks=[],
            logger=logging.getLogger("test_log_analyzer"),
        )

    def test_load_repo_config_has_no_excluded_principals(self):
        cfg_path = Path(__file__).resolve().parent / "config.yml"
        cfg = log_analyzer.load_config_from_yaml(str(cfg_path))
        self.assertEqual(cfg["project_id"], "apache-beam-testing")
        self.assertEqual(
            {s.name for s in cfg["sinks"]},
            {"iam-policy-changes", "sa-key-management"},
        )
        for sink in cfg["sinks"]:
            self.assertEqual(sink.excluded_principals, [])

    def test_construct_filter_without_exclusions(self):
        sink = log_analyzer.SinkCls(
            name="iam-policy-changes",
            description="desc",
            filter_methods=["SetIamPolicy"],
            excluded_principals=[],
        )
        self.assertEqual(
            self.analyzer._construct_filter(sink),
            '(protoPayload.methodName="SetIamPolicy")',
        )

    def test_construct_filter_with_multiple_methods_and_exclusions(self):
        sink = log_analyzer.SinkCls(
            name="sa-key-management",
            description="desc",
            filter_methods=["CreateKey", "DeleteKey"],
            excluded_principals=["a@example.com"],
        )
        self.assertEqual(
            self.analyzer._construct_filter(sink),
            '(protoPayload.methodName="CreateKey" OR protoPayload.methodName="DeleteKey") '
            'AND (protoPayload.authenticationInfo.principalEmail != "a@example.com")',
        )

    def test_create_weekly_email_report_skips_when_empty(self):
        with mock.patch.object(self.analyzer, "get_event_logs", return_value=[]), \
             mock.patch.object(self.analyzer, "send_email") as mock_send:
            self.analyzer.create_weekly_email_report(dry_run=False)
            mock_send.assert_not_called()

    def test_create_weekly_email_report_dry_run_does_not_send(self):
        event = {
            "timestamp": "2026-12-28T00:00:00Z",
            "principal": "user@example.com",
            "method": "SetIamPolicy",
            "resource": "projects/apache-beam-testing",
            "project_id": "apache-beam-testing",
            "file_name": "blob.json",
        }
        with mock.patch.object(self.analyzer, "get_event_logs", return_value=[event]), \
             mock.patch.object(self.analyzer, "send_email") as mock_send:
            self.analyzer.create_weekly_email_report(dry_run=True)
            mock_send.assert_not_called()

    def test_create_weekly_email_report_sends_when_not_dry_run(self):
        event = {
            "timestamp": "2026-12-28T00:00:00Z",
            "principal": "user@example.com",
            "method": "SetIamPolicy",
            "resource": "projects/apache-beam-testing",
            "project_id": "apache-beam-testing",
            "file_name": "blob.json",
        }
        with mock.patch.object(self.analyzer, "get_event_logs", return_value=[event]), \
             mock.patch.object(self.analyzer, "send_email") as mock_send:
            self.analyzer.create_weekly_email_report(dry_run=False)
            mock_send.assert_called_once()

    def test_send_email_raises_on_missing_env(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError) as ctx:
                self.analyzer.send_email("Subj", "Body")
        for var in ("SMTP_SERVER", "SMTP_PORT", "EMAIL_RECIPIENT", "EMAIL_ADDRESS", "EMAIL_PASSWORD"):
            self.assertIn(var, str(ctx.exception))

    def test_send_email_uses_email_message_with_utf8_and_headers(self):
        env = {
            "SMTP_SERVER": "smtp.example.com",
            "SMTP_PORT": "465",
            "EMAIL_RECIPIENT": "dev@beam.apache.org",
            "EMAIL_ADDRESS": "sender@beam.apache.org",
            "EMAIL_PASSWORD": "secret",
        }
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch("smtplib.SMTP_SSL") as mock_smtp:
            server = mock_smtp.return_value.__enter__.return_value
            self.analyzer.send_email("Weekly Report", "Principal: café-user — IAM change")

            server.login.assert_called_once_with("sender@beam.apache.org", "secret")
            server.send_message.assert_called_once()
            msg = server.send_message.call_args[0][0]
            self.assertIsInstance(msg, EmailMessage)
            self.assertEqual(msg["From"], "sender@beam.apache.org")
            self.assertEqual(msg["To"], "dev@beam.apache.org")
            self.assertEqual(msg["Subject"], "Weekly Report")
            self.assertIn("café-user — IAM change", msg.get_content())

    def test_send_email_reraises_smtp_errors(self):
        env = {
            "SMTP_SERVER": "smtp.example.com",
            "SMTP_PORT": "465",
            "EMAIL_RECIPIENT": "dev@beam.apache.org",
            "EMAIL_ADDRESS": "sender@beam.apache.org",
            "EMAIL_PASSWORD": "secret",
        }
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch("smtplib.SMTP_SSL") as mock_smtp:
            mock_smtp.return_value.__enter__.return_value.login.side_effect = RuntimeError("auth failed")
            with self.assertRaises(RuntimeError):
                self.analyzer.send_email("Subj", "Body")


if __name__ == "__main__":
    unittest.main()
