#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

"""Unit tests for bump_test_pool_digests.py."""

from __future__ import annotations

from pathlib import Path
import re
import sys
import tempfile
import unittest

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))

import bump_test_pool_digests as bumper

IMAGE_REPO = (
    "us-central1-docker.pkg.dev/apache-beam-testing/beam-github-actions/"
    "beam-arc-runner"
)
OLD_DIGEST = (
    "sha256:5df29cf8d6ff6e2350ba04b27d9c9a0a17e6ff45ea7a453d43e744c5ed0e1454"
)
NEW_DIGEST = (
    "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)
COMMIT_SHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
BUILT_DATE = "2026-12-30"
RUN_URL = "https://github.com/apache/beam/actions/runs/123456789"
REPO_BEAM_ENV = SCRIPT_DIR.parent / "environments" / "beam.env"

# Mirrors the Terraform regex in arc/variables.tf.
TF_PINNED_RE = re.compile(
    r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]*[a-zA-Z0-9]@sha256:[0-9a-f]{64}\Z"
)
TF_TAG_AND_DIGEST_RE = re.compile(r":[^/@]*@sha256:")


class BumpTestPoolDigestsTest(unittest.TestCase):

  def test_checked_in_beam_env_all_pools_are_digest_pinned(self):
    original = REPO_BEAM_ENV.read_text(encoding="utf-8")
    orig_blocks = bumper.parse_pool_blocks(original)
    self.assertEqual(
        [b.name for b in orig_blocks],
        [
            "main-runner-2404",
            "small-runner-2404",
            "highmem-runner-2404",
            "highmem-runner-22-2404",
            "release-runner-2404",
        ],
    )
    for block in orig_blocks:
      self.assertIsNotNone(block.runner_image)
      self.assertRegex(block.runner_image, TF_PINNED_RE)
      self.assertNotRegex(block.runner_image, TF_TAG_AND_DIGEST_RE)

  def test_bumps_repo_beam_env_test_pools_and_preserves_release_pool(self):
    original = REPO_BEAM_ENV.read_text(encoding="utf-8")
    updated, updates = bumper.bump_env_text(
        original,
        image_repo=IMAGE_REPO,
        digest=NEW_DIGEST,
        commit=COMMIT_SHA,
        built_date=BUILT_DATE,
    )

    self.assertEqual(
        [u.name for u in updates],
        [
            "main-runner-2404",
            "small-runner-2404",
            "highmem-runner-2404",
            "highmem-runner-22-2404",
        ],
    )
    self.assertEqual(
        updated.count(f'runner_image = "{IMAGE_REPO}@{NEW_DIGEST}"'), 4
    )
    self.assertEqual(
        updated.count(
            f"# Pinned to an immutable image digest (source commit: {COMMIT_SHA}, built {BUILT_DATE})."
        ),
        4,
    )

    # Release pool block must remain completely untouched.
    orig_release = [
        b
        for b in bumper.parse_pool_blocks(original)
        if b.name == "release-runner-2404"
    ][0]
    new_release = [
        b
        for b in bumper.parse_pool_blocks(updated)
        if b.name == "release-runner-2404"
    ][0]
    self.assertEqual(
        original.splitlines()[orig_release.start_line : orig_release.end_line + 1],
        updated.splitlines()[new_release.start_line : new_release.end_line + 1],
    )
    self.assertNotEqual(new_release.runner_image, f"{IMAGE_REPO}@{NEW_DIGEST}")

    # Every runner_image in the rewritten file must satisfy Terraform validation.
    for block in bumper.parse_pool_blocks(updated):
      self.assertIsNotNone(block.runner_image)
      self.assertRegex(block.runner_image, TF_PINNED_RE)
      self.assertNotRegex(block.runner_image, TF_TAG_AND_DIGEST_RE)

    # Idempotent re-run with the same digest produces no changes.
    second_text, second_updates = bumper.bump_env_text(
        updated,
        image_repo=IMAGE_REPO,
        digest=NEW_DIGEST,
        commit="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        built_date="2026-12-31",
    )
    self.assertEqual(second_updates, [])
    self.assertEqual(second_text, updated)

  def test_excludes_release_guard_and_release_label_pools_and_foreign_images(self):
    sample = f'''
main_runner = {{
    name = "main-runner-2404"
    runner_image = "{IMAGE_REPO}:latest"
    requests = {{
        name = "nested-ignored"
        cpu = "2"
    }}
    labels = ["self-hosted", "main"]
}}
additional_runner_pools = [{{
    name = "custom-guarded-pool"
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
    enable_release_job_guard = true
    labels = ["self-hosted", "custom"]
}},
{{
    name = "custom-release-labeled-pool"
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
    labels = [
        "self-hosted",
        "release",
    ]
}},
{{
    name = "upstream-ghcr-pool"
    runner_image = "ghcr.io/actions-runner-controller/actions-runner-controller/actions-runner@{OLD_DIGEST}"
    labels = ["self-hosted", "other"]
}},
{{
    /* block comment with {{ braces }} */
    name = "small-runner-2404" // inline comment with }}
    # Pinned to an immutable image digest (source commit: 0000000000000000000000000000000000000000, built 2026-01-01).
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
    labels = ["self-hosted", "small"]
}}]
'''
    updated, updates = bumper.bump_env_text(
        sample,
        image_repo=IMAGE_REPO,
        digest=NEW_DIGEST,
        commit=COMMIT_SHA,
        built_date=BUILT_DATE,
    )

    self.assertEqual(
        [u.name for u in updates], ["main-runner-2404", "small-runner-2404"]
    )
    # Inserted comment directly above main-runner-2404's runner_image (previously :latest).
    self.assertIn(
        f'    # Pinned to an immutable image digest (source commit: {COMMIT_SHA}, built {BUILT_DATE}).\n'
        f'    runner_image = "{IMAGE_REPO}@{NEW_DIGEST}"',
        updated,
    )
    # Protected and foreign-image pools remain untouched.
    self.assertEqual(updated.count(f'"{IMAGE_REPO}@{OLD_DIGEST}"'), 2)
    self.assertIn(
        f'"ghcr.io/actions-runner-controller/actions-runner-controller/actions-runner@{OLD_DIGEST}"',
        updated,
    )

  def test_hcl2_edge_cases_commas_block_comments_same_line_objects_and_label_strings(self):
    sample = f'''
additional_runner_pools = [{{
    name = "guarded-comma",
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}",
    enable_release_job_guard = true, /* trailing comma + block comment */
    labels = ["self-hosted", "custom"]
}}, {{
    name = "release-runner-2404", /* trailing comma on excluded name */
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{
    name = "hash-in-label-release"
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
    labels = ["pool#1", "http://example", "release"]
}}, {{
    name = "block-commented-release-label",
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}", /* keep comma & comment */
    labels = ["self-hosted", /* "release" */ "main"]
}}]
'''
    updated, updates = bumper.bump_env_text(
        sample,
        image_repo=IMAGE_REPO,
        digest=NEW_DIGEST,
        commit=COMMIT_SHA,
        built_date=BUILT_DATE,
    )

    # Only block-commented-release-label is a non-release test pool; all 3
    # protected pools (including those after same-line `}, {`) must remain untouched.
    self.assertEqual([u.name for u in updates], ["block-commented-release-label"])
    self.assertEqual(updated.count(f'"{IMAGE_REPO}@{OLD_DIGEST}"'), 3)
    self.assertIn(
        f'    runner_image = "{IMAGE_REPO}@{NEW_DIGEST}", /* keep comma & comment */',
        updated,
    )

  def test_comma_separated_attributes_leading_block_comments_and_same_line_pools(self):
    sample = f'''
additional_runner_pools = [{{
    name = "release-runner-2404", machine_type = "e2-standard-16"
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{
    name = "comma-guarded", enable_selector = true, enable_release_job_guard = true
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{
    name = "comma-release-label", enable_selector = true, labels = ["self-hosted", "release"]
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{
    name = "quoted-bool-guarded"
    enable_release_job_guard = "true"
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{
    name = "block-comment-looks-like-pin"
    /* multi-line comment ending on line resembling a pin comment:
    # Pinned to an immutable image digest (fake inside block comment) */
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{
    name = "leading-block-comment"
    /* multi-line note
     */ runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
}}, {{ name = "inline-1", runner_image = "{IMAGE_REPO}@{OLD_DIGEST}" }}, {{ name = "inline-2", runner_image = "{IMAGE_REPO}@{OLD_DIGEST}" }}]
'''
    updated, updates = bumper.bump_env_text(
        sample,
        image_repo=IMAGE_REPO,
        digest=NEW_DIGEST,
        commit=COMMIT_SHA,
        built_date=BUILT_DATE,
    )

    self.assertEqual(
        [u.name for u in updates],
        ["block-comment-looks-like-pin", "leading-block-comment", "inline-1", "inline-2"],
    )
    # All 4 protected pools (including quoted enable_release_job_guard = "true") remain untouched.
    self.assertEqual(updated.count(f'"{IMAGE_REPO}@{OLD_DIGEST}"'), 4)
    # All 4 test pools updated without clobbering each other; block-comment closing
    # `*/` is preserved intact and a fresh `# Pinned` line is inserted after it.
    self.assertEqual(updated.count(f'"{IMAGE_REPO}@{NEW_DIGEST}"'), 4)
    self.assertIn(
        "# Pinned to an immutable image digest (fake inside block comment) */\n"
        f"    # Pinned to an immutable image digest (source commit: {COMMIT_SHA}, built {BUILT_DATE}).\n"
        f'    runner_image = "{IMAGE_REPO}@{NEW_DIGEST}"',
        updated,
    )
    self.assertNotIn("*/ # Pinned", updated)
    # Re-parsing the updated output must still succeed cleanly.
    self.assertEqual(len(bumper.parse_pool_blocks(updated)), 8)

  def test_cli_writes_env_pr_body_and_github_output(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      tmp = Path(tmpdir)
      env_copy = tmp / "beam.env"
      pr_body = tmp / "pr_body.md"
      gh_out = tmp / "github_output.txt"
      env_copy.write_text(REPO_BEAM_ENV.read_text(encoding="utf-8"), encoding="utf-8")

      rc = bumper.main([
          "--env-file",
          str(env_copy),
          "--image-repo",
          IMAGE_REPO,
          "--digest",
          NEW_DIGEST,
          "--commit",
          COMMIT_SHA,
          "--date",
          BUILT_DATE,
          "--run-url",
          RUN_URL,
          "--pr-body-file",
          str(pr_body),
          "--github-output",
          str(gh_out),
      ])
      self.assertEqual(rc, 0)

      body_text = pr_body.read_text(encoding="utf-8")
      self.assertIn(f"<!-- arc-test-pool-digest: {NEW_DIGEST} -->", body_text)
      self.assertIn("-target='kubectl_manifest.arc_deployment'", body_text)
      self.assertIn(
          '-target=\'kubectl_manifest.arc_deployment_additional["small-runner-2404"]\'',
          body_text,
      )
      self.assertNotIn(
          'arc_deployment_additional["release-runner-2404"]', body_text
      )
      self.assertIn(RUN_URL, body_text)

      out_lines = dict(
          line.split("=", 1) for line in gh_out.read_text(encoding="utf-8").splitlines()
      )
      self.assertEqual(out_lines["changed"], "true")
      self.assertEqual(
          out_lines["updated_pools"],
          "main-runner-2404,small-runner-2404,highmem-runner-2404,highmem-runner-22-2404",
      )
      self.assertEqual(out_lines["short_digest"], "0123456789ab")

      # Second CLI run should be a clean no-op with changed=false.
      gh_out_2 = tmp / "github_output_2.txt"
      rc2 = bumper.main([
          "--env-file",
          str(env_copy),
          "--image-repo",
          IMAGE_REPO,
          "--digest",
          NEW_DIGEST,
          "--commit",
          COMMIT_SHA,
          "--date",
          BUILT_DATE,
          "--github-output",
          str(gh_out_2),
      ])
      self.assertEqual(rc2, 0)
      out_lines_2 = dict(
          line.split("=", 1) for line in gh_out_2.read_text(encoding="utf-8").splitlines()
      )
      self.assertEqual(out_lines_2["changed"], "false")
      self.assertEqual(out_lines_2["updated_pools"], "")

  def test_cli_check_dry_run_and_exclude_pool_override(self):
    with tempfile.TemporaryDirectory() as tmpdir:
      tmp = Path(tmpdir)
      env_copy = tmp / "beam.env"
      gh_out = tmp / "github_output.txt"
      original_text = REPO_BEAM_ENV.read_text(encoding="utf-8")
      env_copy.write_text(original_text, encoding="utf-8")

      # --check must report changed=true while leaving --env-file unmodified.
      rc = bumper.main([
          "--env-file",
          str(env_copy),
          "--image-repo",
          IMAGE_REPO,
          "--digest",
          NEW_DIGEST,
          "--commit",
          COMMIT_SHA,
          "--date",
          BUILT_DATE,
          "--exclude-pool",
          "release-runner-2404",
          "--exclude-pool",
          "highmem-runner-22-2404",
          "--github-output",
          str(gh_out),
          "--check",
      ])
      self.assertEqual(rc, 0)
      self.assertEqual(env_copy.read_text(encoding="utf-8"), original_text)

      out_lines = dict(
          line.split("=", 1) for line in gh_out.read_text(encoding="utf-8").splitlines()
      )
      self.assertEqual(out_lines["changed"], "true")
      self.assertEqual(
          out_lines["updated_pools"],
          "main-runner-2404,small-runner-2404,highmem-runner-2404",
      )

  def test_input_validation_rejects_malformed_values(self):
    # Registry port in host is allowed.
    bumper.validate_inputs(
        "registry.example.com:5000/org/beam-arc-runner",
        NEW_DIGEST,
        COMMIT_SHA,
        BUILT_DATE,
        RUN_URL,
    )

    with self.assertRaises(ValueError):
      bumper.validate_inputs(f"{IMAGE_REPO}:latest", NEW_DIGEST, COMMIT_SHA, BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(f"{IMAGE_REPO}@{NEW_DIGEST}", NEW_DIGEST, COMMIT_SHA, BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, "sha256:short", COMMIT_SHA, BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST.upper(), COMMIT_SHA, BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST, "not-a-sha", BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST, COMMIT_SHA, "2026-02-30")
    with self.assertRaises(ValueError):
      bumper.validate_inputs(
          IMAGE_REPO, NEW_DIGEST, COMMIT_SHA, BUILT_DATE, "https://evil.example/run/1"
      )
    # Trailing newlines must be rejected (\Z, not $).
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO + "\n", NEW_DIGEST, COMMIT_SHA, BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST + "\n", COMMIT_SHA, BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST, COMMIT_SHA + "\n", BUILT_DATE)
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST, COMMIT_SHA, BUILT_DATE + "\n")
    with self.assertRaises(ValueError):
      bumper.validate_inputs(
          IMAGE_REPO, NEW_DIGEST, COMMIT_SHA, BUILT_DATE, RUN_URL + "\n"
      )
    # Non-ASCII Unicode decimal digits must be rejected.
    with self.assertRaises(ValueError):
      bumper.validate_inputs(IMAGE_REPO, NEW_DIGEST, COMMIT_SHA, "\u0662\u0660\u0662\u0666-12-30")
    with self.assertRaises(ValueError):
      bumper.validate_inputs(
          IMAGE_REPO,
          NEW_DIGEST,
          COMMIT_SHA,
          BUILT_DATE,
          "https://github.com/apache/beam/actions/runs/\u0661\u0662\u0663",
      )

  def test_errors_when_zero_test_pools_match(self):
    sample = f'''
additional_runner_pools = [{{
    name = "release-runner-2404"
    runner_image = "{IMAGE_REPO}@{OLD_DIGEST}"
    enable_release_job_guard = true
}}]
'''
    with self.assertRaises(ValueError):
      bumper.bump_env_text(
          sample,
          image_repo=IMAGE_REPO,
          digest=NEW_DIGEST,
          commit=COMMIT_SHA,
          built_date=BUILT_DATE,
      )


if __name__ == "__main__":
  unittest.main()
