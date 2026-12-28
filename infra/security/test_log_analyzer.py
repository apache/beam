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
import smtplib
import sys
import tempfile
import types
import unittest
from email.message import EmailMessage
from pathlib import Path
from unittest import mock

# Allow running unit tests without GCP client libraries installed.
_THIS_DIR = str(Path(__file__).resolve().parent)
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

for _submod in ("logging_v2", "storage"):
    _full_name = f"google.cloud.{_submod}"
    if _full_name in sys.modules:
        continue
    try:
        importlib.import_module(_full_name)
    except ImportError:
        google_mod = sys.modules.get("google")
        if google_mod is None:
            google_mod = types.ModuleType("google")
            google_mod.__path__ = []
            sys.modules["google"] = google_mod
        cloud_mod = sys.modules.get("google.cloud")
        if cloud_mod is None:
            cloud_mod = types.ModuleType("google.cloud")
            cloud_mod.__path__ = []
            google_mod.cloud = cloud_mod
            sys.modules["google.cloud"] = cloud_mod
        stub = mock.MagicMock()
        setattr(cloud_mod, _submod, stub)
        sys.modules[_full_name] = stub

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
            self.assertTrue(sink.filter_methods)
            self.assertEqual(sink.excluded_principals, [])

    def test_load_config_treats_null_excluded_principals_as_empty(self):
        yaml_text = (
            "project_id: test-proj\n"
            "bucket_name: test-bucket\n"
            "sinks:\n"
            "  - name: null-exclusions\n"
            "    description: desc\n"
            "    filter_methods:\n"
            "      - SetIamPolicy\n"
            "    excluded_principals:\n"
        )
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as tmp:
            tmp.write(yaml_text)
            tmp_path = tmp.name
        try:
            cfg = log_analyzer.load_config_from_yaml(tmp_path)
        finally:
            os.unlink(tmp_path)
        self.assertEqual(len(cfg["sinks"]), 1)
        self.assertEqual(cfg["sinks"][0].filter_methods, ["SetIamPolicy"])
        self.assertEqual(cfg["sinks"][0].excluded_principals, [])

    def test_load_config_strips_filter_entries(self):
        yaml_text = (
            "project_id: test-proj\n"
            "bucket_name: test-bucket\n"
            "sinks:\n"
            "  - name: padded\n"
            "    description: desc\n"
            "    filter_methods:\n"
            "      - '  SetIamPolicy  '\n"
            "    excluded_principals:\n"
            "      - ' ci@example.com '\n"
        )
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as tmp:
            tmp.write(yaml_text)
            tmp_path = tmp.name
        try:
            cfg = log_analyzer.load_config_from_yaml(tmp_path)
        finally:
            os.unlink(tmp_path)
        self.assertEqual(cfg["sinks"][0].filter_methods, ["SetIamPolicy"])
        self.assertEqual(cfg["sinks"][0].excluded_principals, ["ci@example.com"])

    def test_load_config_rejects_invalid_filter_methods(self):
        for label, field in (
            ("null", "    filter_methods:\n"),
            ("empty", "    filter_methods: []\n"),
            ("omitted", ""),
            ("scalar", "    filter_methods: SetIamPolicy\n"),
            ("null_item", "    filter_methods:\n      -\n"),
            ("blank_item", "    filter_methods:\n      - '   '\n"),
        ):
            with self.subTest(filter_methods=label):
                yaml_text = (
                    "project_id: test-proj\n"
                    "bucket_name: test-bucket\n"
                    "sinks:\n"
                    "  - name: bad-sink\n"
                    "    description: desc\n"
                    f"{field}"
                )
                with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as tmp:
                    tmp.write(yaml_text)
                    tmp_path = tmp.name
                try:
                    with self.assertRaises(ValueError):
                        log_analyzer.load_config_from_yaml(tmp_path)
                finally:
                    os.unlink(tmp_path)

    def test_load_config_rejects_invalid_excluded_principals(self):
        for label, field in (
            ("scalar", "    excluded_principals: ci@example.com\n"),
            ("null_item", "    excluded_principals:\n      -\n"),
            ("blank_item", "    excluded_principals:\n      - '   '\n"),
        ):
            with self.subTest(excluded_principals=label):
                yaml_text = (
                    "project_id: test-proj\n"
                    "bucket_name: test-bucket\n"
                    "sinks:\n"
                    "  - name: bad-sink\n"
                    "    description: desc\n"
                    "    filter_methods:\n"
                    "      - SetIamPolicy\n"
                    f"{field}"
                )
                with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as tmp:
                    tmp.write(yaml_text)
                    tmp_path = tmp.name
                try:
                    with self.assertRaises(ValueError):
                        log_analyzer.load_config_from_yaml(tmp_path)
                finally:
                    os.unlink(tmp_path)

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
            subject, body = mock_send.call_args[0]
            self.assertEqual(subject, log_analyzer.REPORT_SUBJECT)
            for expected in (
                "2026-12-28T00:00:00Z",
                "user@example.com",
                "SetIamPolicy",
                "projects/apache-beam-testing",
                "blob.json",
            ):
                self.assertIn(expected, body)

    def test_send_email_raises_on_missing_or_blank_env(self):
        env = {"SMTP_SERVER": "   ", "SMTP_PORT": "\t"}
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaises(ValueError) as ctx:
                self.analyzer.send_email("Subj", "Body")
        for var in ("SMTP_SERVER", "SMTP_PORT", "EMAIL_RECIPIENT", "EMAIL_ADDRESS", "EMAIL_PASSWORD"):
            self.assertIn(var, str(ctx.exception))

    def test_send_email_uses_email_message_with_utf8_and_headers(self):
        env = {
            "SMTP_SERVER": "  smtp.example.com  ",
            "SMTP_PORT": " 465 ",
            "EMAIL_RECIPIENT": " dev@beam.apache.org ",
            "EMAIL_ADDRESS": " sender@beam.apache.org ",
            "EMAIL_PASSWORD": " secret ",
        }
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch("smtplib.SMTP_SSL") as mock_smtp:
            server = mock_smtp.return_value.__enter__.return_value
            server.send_message.return_value = {}
            self.analyzer.send_email("Weekly Report", "Principal: café-user — IAM change")

            mock_smtp.assert_called_once_with(
                "smtp.example.com", 465, context=mock.ANY, timeout=30
            )
            server.login.assert_called_once_with("sender@beam.apache.org", " secret ")
            server.send_message.assert_called_once()
            msg = server.send_message.call_args[0][0]
            self.assertIsInstance(msg, EmailMessage)
            self.assertEqual(msg["From"], "sender@beam.apache.org")
            self.assertEqual(msg["To"], "dev@beam.apache.org")
            self.assertEqual(msg["Subject"], "Weekly Report")
            self.assertIn("café-user — IAM change", msg.get_content())

    def test_send_email_raises_on_partial_recipient_refusal(self):
        env = {
            "SMTP_SERVER": "smtp.example.com",
            "SMTP_PORT": "465",
            "EMAIL_RECIPIENT": "dev@beam.apache.org, bad@example.com",
            "EMAIL_ADDRESS": "sender@beam.apache.org",
            "EMAIL_PASSWORD": "secret",
        }
        refused = {"bad@example.com": (550, b"User unknown")}
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch("smtplib.SMTP_SSL") as mock_smtp:
            server = mock_smtp.return_value.__enter__.return_value
            server.send_message.return_value = refused
            with self.assertRaises(smtplib.SMTPRecipientsRefused) as ctx:
                self.analyzer.send_email("Subj", "Body")
        self.assertEqual(ctx.exception.recipients, refused)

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
