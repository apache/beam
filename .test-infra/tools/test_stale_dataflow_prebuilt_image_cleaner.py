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

    def _run_script(self, args):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            log_path = tmp_path / "gcloud.log"
            fake_gcloud = tmp_path / "gcloud"
            fake_gcloud.write_text(
                f"#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> {shlex.quote(str(log_path))}\n",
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

        self.assertEqual([p.rstrip("/") for p in first], self.public_repos)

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
                self.assertEqual(listed, expected_repos)


if __name__ == "__main__":
    unittest.main()
