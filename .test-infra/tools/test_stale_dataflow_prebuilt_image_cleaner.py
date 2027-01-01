#!/usr/bin/env python3
#
#    Licensed to the Apache Software Foundation (ASF) under one
#    or more contributor license agreements.  See the NOTICE file
#    distributed with this work for additional information
#    regarding copyright ownership.  The ASF licenses this file
#    to you under the Apache License, Version 2.0 (the
#    "License"); you may not use this file except in compliance
#    with the License.  You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
#

import datetime
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import unittest


TOOLS_DIR = Path(__file__).resolve().parent
SCRIPT_PATH = TOOLS_DIR / "stale_dataflow_prebuilt_image_cleaner.sh"
POLICY_PATH = TOOLS_DIR / "gcr_io_cleanup_policy.json"

EXPECTED_POLICY_NAMES = [
    "delete-stale-ci-images",
    "keep-latest-ci-images",
    "keep-most-recent-ci-image",
]

# Directory prefixes keep a trailing "/"; top-level metrics packages omit it so
# Artifact Registry matches gcr.io/apache-beam-testing/<package>:<tag>.
EXPECTED_PACKAGE_NAME_PREFIXES = [
    "beam-sdk/",
    "beam-sdk-pr/",
    "beam_portability/",
    "beamgrafana",
    "beammetricssyncjenkins",
    "beammetricssyncgithub",
]


def _parse_bash_array(script_text, var_name):
    match = re.search(rf"^{var_name}=\(([^)]+)\)", script_text, re.MULTILINE)
    if not match:
        raise AssertionError(f"Could not find {var_name}=(...) in {SCRIPT_PATH}")
    return shlex.split(match.group(1))


class TestStaleDataflowPrebuiltImageCleaner(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.script_text = SCRIPT_PATH.read_text(encoding="utf-8")
        cls.public_repos = _parse_bash_array(cls.script_text, "PUBLIC_REPOSITORIES")
        cls.private_repos = _parse_bash_array(cls.script_text, "PRIVATE_REPOSITORIES")

    def _run_script(self, args, extra_gcloud=""):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            log_path = tmp_path / "gcloud.log"
            fake_gcloud = tmp_path / "gcloud"
            fake_gcloud.write_text(
                f"#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> {shlex.quote(str(log_path))}\n{extra_gcloud}",
                encoding="utf-8",
            )
            fake_gcloud.chmod(0o755)

            env = os.environ.copy()
            env["PATH"] = f"{tmpdir}{os.pathsep}{env.get('PATH', '')}"
            result = subprocess.run(
                [str(SCRIPT_PATH), *args],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            calls = (
                log_path.read_text(encoding="utf-8").splitlines()
                if log_path.exists()
                else []
            )
            return result, calls

    def test_cleanup_policy_prefixes_match_public_repositories(self):
        policies = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
        self.assertIsInstance(policies, list)
        self.assertEqual([p["name"] for p in policies], EXPECTED_POLICY_NAMES)

        prefix_lists = []
        for policy in policies:
            has_condition = "condition" in policy
            has_mrv = "mostRecentVersions" in policy
            if has_condition == has_mrv:
                self.fail(
                    f"Policy {policy['name']} must define exactly one of "
                    "condition or mostRecentVersions"
                )
            section = policy["condition"] if has_condition else policy["mostRecentVersions"]
            prefixes = section.get("packageNamePrefixes")
            self.assertIsInstance(prefixes, list)
            self.assertTrue(prefixes, f"Policy {policy['name']} has empty packageNamePrefixes")
            prefix_lists.append(prefixes)

        first = prefix_lists[0]
        for policy, prefixes in zip(policies[1:], prefix_lists[1:]):
            self.assertEqual(
                prefixes,
                first,
                f"Policy {policy['name']} packageNamePrefixes diverged from {policies[0]['name']}",
            )

        self.assertEqual(first, EXPECTED_PACKAGE_NAME_PREFIXES)
        self.assertEqual([p.rstrip("/") for p in first], self.public_repos)

        by_name = {p["name"]: p for p in policies}
        delete_rule = by_name["delete-stale-ci-images"]
        self.assertEqual(delete_rule["action"], {"type": "Delete"})
        self.assertEqual(
            {
                k: v
                for k, v in delete_rule["condition"].items()
                if k != "packageNamePrefixes"
            },
            {"tagState": "ANY", "olderThan": "42d"},
        )

        keep_latest = by_name["keep-latest-ci-images"]
        self.assertEqual(keep_latest["action"], {"type": "Keep"})
        self.assertEqual(
            {
                k: v
                for k, v in keep_latest["condition"].items()
                if k != "packageNamePrefixes"
            },
            {"tagState": "TAGGED", "tagPrefixes": ["latest"]},
        )

        keep_recent = by_name["keep-most-recent-ci-image"]
        self.assertEqual(keep_recent["action"], {"type": "Keep"})
        self.assertEqual(
            {
                k: v
                for k, v in keep_recent["mostRecentVersions"].items()
                if k != "packageNamePrefixes"
            },
            {"keepCount": 1},
        )

    def test_invalid_arguments_fail_without_invoking_gcloud(self):
        invalid_cases = [
            ["--scope"],
            ["--scope="],
            ["--scope", "bogus"],
            ["--scope=invalid"],
            ["--unknown"],
            ["private"],
        ]
        for args in invalid_cases:
            with self.subTest(args=args):
                result, calls = self._run_script(args)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Error:", result.stderr)
                self.assertEqual(calls, [])

    def test_scope_filters_queried_registries(self):
        private_expected = [
            f"us.gcr.io/apache-beam-testing/{repo}" for repo in self.private_repos
        ]
        public_expected = [
            f"gcr.io/apache-beam-testing/{repo}" for repo in self.public_repos
        ]
        cases = [
            (["--scope", "private"], private_expected),
            (["--scope=private"], private_expected),
            (["--scope", "public"], public_expected),
            (["--scope=public"], public_expected),
            (["--scope", "all"], private_expected + public_expected),
            (["--scope=all"], private_expected + public_expected),
            ([], private_expected + public_expected),
        ]
        for args, expected_repos in cases:
            with self.subTest(args=args):
                result, calls = self._run_script(args)
                self.assertEqual(result.returncode, 0, msg=result.stderr)
                listed = [
                    line.split("--repository=", 1)[1].split(" ", 1)[0]
                    for line in calls
                    if line.startswith("container images list --repository=")
                ]
                list_tags = [
                    line.split(" ", 4)[3]
                    for line in calls
                    if line.startswith("container images list-tags ")
                ]
                self.assertEqual(listed, expected_repos)
                self.assertEqual(list_tags, expected_repos)
                self.assertEqual(len(calls), len(listed) + len(list_tags))

    def test_private_scope_recurses_and_uses_private_cutoff(self):
        parent_repo = f"us.gcr.io/apache-beam-testing/{self.private_repos[0]}"
        child_repo = f"{parent_repo}/nested"
        extra_gcloud = (
            f'if [[ "$*" == "container images list --repository={parent_repo} "* ]]; then\n'
            f'  printf "%s\\n" "{child_repo}"\n'
            'elif [[ "$*" == *"--limit=1"* ]]; then\n'
            '  printf "sha256:newest\\n"\n'
            "fi\n"
        )
        now = datetime.datetime.now(datetime.timezone.utc)
        result, calls = self._run_script(["--scope", "private"], extra_gcloud=extra_gcloud)
        self.assertEqual(result.returncode, 0, msg=result.stderr)

        expected_repos = [
            f"us.gcr.io/apache-beam-testing/{repo}" for repo in self.private_repos
        ] + [child_repo]
        listed = [
            line.split("--repository=", 1)[1].split(" ", 1)[0]
            for line in calls
            if line.startswith("container images list --repository=")
        ]
        latest_queries = [
            line.split(" ", 4)[3]
            for line in calls
            if line.startswith("container images list-tags ") and "--limit=1" in line
        ]
        stale_calls = [
            line
            for line in calls
            if line.startswith("container images list-tags ")
            and "timestamp.datetime < " in line
        ]
        stale_targets = [line.split(" ", 4)[3] for line in stale_calls]

        self.assertEqual(listed, expected_repos)
        self.assertEqual(latest_queries, expected_repos)
        self.assertEqual(stale_targets, expected_repos)
        self.assertEqual(
            len(calls), len(listed) + len(latest_queries) + len(stale_calls)
        )

        for line in stale_calls:
            match = re.search(r"timestamp\.datetime < ([^\s\"]+)", line)
            self.assertIsNotNone(match, msg=f"Missing cutoff timestamp in: {line}")
            cutoff = datetime.datetime.fromisoformat(match.group(1))
            if cutoff.tzinfo is None:
                cutoff = cutoff.replace(tzinfo=datetime.datetime.now().astimezone().tzinfo)
            age_days = (now - cutoff.astimezone(datetime.timezone.utc)).total_seconds() / 86400.0
            self.assertTrue(2.5 < age_days < 3.5, msg=f"Expected ~3d private cutoff, got {age_days:.2f}d ({line})")


if __name__ == "__main__":
    unittest.main()
