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

"""Bump pinned @sha256 runner_image digests for ARC test pools in beam.env.

Updates `main_runner` and non-release entries in `additional_runner_pools`
whose `runner_image` points to the target repository, while strictly leaving
release pools (`release-runner-2404`, any pool with
`enable_release_job_guard = true`, or any pool labeled `"release"`) untouched.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import datetime
from pathlib import Path
import re
import sys
from typing import Iterable, List, Optional, Sequence, Set, Tuple

DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# Allow registry[:port]/path/name without @digest or mutable :tag after the last '/'.
IMAGE_REPO_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]*[a-zA-Z0-9]$")
PIN_COMMENT_RE = re.compile(r"^(\s*)#\s*Pinned to an immutable image digest\b")
STRING_ASSIGN_RE = re.compile(
    r'^(\s*)([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*(?:(?:#|//).*)?$'
)
BOOL_ASSIGN_RE = re.compile(
    r'^(\s*)([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*(true|false|"(?:true|false)")\s*(?:(?:#|//).*)?$',
    re.IGNORECASE,
)

DEFAULT_ENV_FILE = (
    ".github/gh-actions-self-hosted-runners/arc/environments/beam.env"
)
DEFAULT_EXCLUDE_POOLS = ("release-runner-2404",)


@dataclass(frozen=True)
class PoolBlock:
  """Parsed top-level runner pool block in an ARC .env file."""

  kind: str  # "main_runner" or "additional_runner_pools"
  start_line: int  # 0-based inclusive
  end_line: int  # 0-based inclusive
  name: Optional[str]
  runner_image_line: Optional[int]
  runner_image_indent: str
  runner_image: Optional[str]
  enable_release_job_guard: bool
  labels: Tuple[str, ...]


@dataclass(frozen=True)
class PoolUpdate:
  """Record of a runner_image digest update for a single pool."""

  kind: str
  name: str
  old_image: str
  new_image: str


def validate_inputs(
    image_repo: str,
    digest: str,
    commit: str,
    built_date: str,
    run_url: Optional[str] = None,
) -> None:
  """Validate CLI arguments strictly before touching any file."""
  if (
      not IMAGE_REPO_RE.match(image_repo)
      or "@" in image_repo
      or ":" in image_repo.rsplit("/", 1)[-1]
  ):
    raise ValueError(
        f"Invalid --image-repo {image_repo!r}: expected an image repository "
        "without tag or digest."
    )
  if not DIGEST_RE.match(digest):
    raise ValueError(
        f"Invalid --digest {digest!r}: expected sha256:<64 lowercase hex>."
    )
  if not COMMIT_RE.match(commit):
    raise ValueError(
        f"Invalid --commit {commit!r}: expected a 40-char lowercase git SHA."
    )
  if not DATE_RE.match(built_date):
    raise ValueError(
        f"Invalid --date {built_date!r}: expected YYYY-MM-DD."
    )
  try:
    datetime.date.fromisoformat(built_date)
  except ValueError as exc:
    raise ValueError(f"Invalid calendar --date {built_date!r}: {exc}") from exc

  if run_url is not None and not re.match(
      r"^https://github\.com/[a-zA-Z0-9._-]+/[a-zA-Z0-9._-]+/actions/runs/\d+$",
      run_url,
  ):
    raise ValueError(
        f"Invalid --run-url {run_url!r}: expected a GitHub Actions run URL."
    )


def _strip_comments_and_strings(
    lines: Sequence[str],
) -> Tuple[List[str], List[int]]:
  """Return comment-stripped lines (with string contents blanked) for structural scanning.

  Preserves brace/bracket/newline structure while preventing braces inside
  string literals or comments (`#`, `//`, `/* ... */`) from skewing nesting depth.
  """
  cleaned: List[str] = []
  in_block_comment = False

  for line in lines:
    out: List[str] = []
    i = 0
    n = len(line)
    in_string = False
    while i < n:
      ch = line[i]
      nxt = line[i + 1] if i + 1 < n else ""
      if in_block_comment:
        if ch == "*" and nxt == "/":
          in_block_comment = False
          out.append("  ")
          i += 2
        else:
          out.append(" ")
          i += 1
      elif in_string:
        if ch == "\\" and i + 1 < n:
          out.append("  ")
          i += 2
        elif ch == '"':
          in_string = False
          out.append('"')
          i += 1
        else:
          out.append(" ")
          i += 1
      else:
        if ch == '"':
          in_string = True
          out.append('"')
          i += 1
        elif ch == "#":
          break
        elif ch == "/" and nxt == "/":
          break
        elif ch == "/" and nxt == "*":
          in_block_comment = True
          out.append("  ")
          i += 2
        else:
          out.append(ch)
          i += 1
    if in_string:
      raise ValueError(f"Unterminated string literal in line: {line!r}")
    cleaned.append("".join(out))

  if in_block_comment:
    raise ValueError("Unterminated /* ... */ block comment.")
  return cleaned, [len(line) for line in cleaned]


def _parse_pool_block(
    kind: str, lines: Sequence[str], cleaned: Sequence[str], start: int, end: int
) -> PoolBlock:
  """Extract top-level fields from a single `{ ... }` pool object block."""
  name: Optional[str] = None
  runner_image_line: Optional[int] = None
  runner_image_indent = ""
  runner_image: Optional[str] = None
  enable_release_job_guard = False
  labels_parts: List[str] = []
  in_labels_list = False
  labels_bracket_depth = 0

  brace_depth = 0
  for idx in range(start, end + 1):
    raw_line = lines[idx]
    clean_line = cleaned[idx]

    # Depth at the start of this line determines whether an assignment is at
    # top level of the pool object (depth == 1).
    line_depth = brace_depth
    if idx == start:
      # Opening '{' appears on start line; fields on subsequent lines are depth 1.
      first_brace = clean_line.find("{")
      if first_brace != -1:
        line_depth = 0

    if in_labels_list:
      labels_parts.append(raw_line)
      labels_bracket_depth += clean_line.count("[") - clean_line.count("]")
      if labels_bracket_depth <= 0:
        in_labels_list = False
    elif line_depth == 1:
      m_str = STRING_ASSIGN_RE.match(raw_line)
      if m_str:
        indent, key, val = m_str.group(1), m_str.group(2), m_str.group(3)
        if key == "name":
          name = val
        elif key == "runner_image":
          runner_image_line = idx
          runner_image_indent = indent
          runner_image = val
      else:
        m_bool = BOOL_ASSIGN_RE.match(raw_line)
        if m_bool and m_bool.group(2) == "enable_release_job_guard":
          raw_bool = m_bool.group(3).strip('"').lower()
          enable_release_job_guard = raw_bool == "true"
        elif re.match(r"^\s*labels\s*=\s*\[", clean_line):
          labels_parts.append(raw_line)
          labels_bracket_depth = clean_line.count("[") - clean_line.count("]")
          if labels_bracket_depth > 0:
            in_labels_list = True

    brace_depth += clean_line.count("{") - clean_line.count("}")

  labels: Tuple[str, ...] = ()
  if labels_parts:
    # Strip trailing comments per line before extracting quoted label values.
    stripped_labels = "\n".join(
        re.sub(r"(?:#|//).*$", "", part) for part in labels_parts
    )
    bracket_match = re.search(r"\[(.*)\]", stripped_labels, re.DOTALL)
    if bracket_match:
      labels = tuple(re.findall(r'"((?:[^"\\]|\\.)*)"', bracket_match.group(1)))

  return PoolBlock(
      kind=kind,
      start_line=start,
      end_line=end,
      name=name,
      runner_image_line=runner_image_line,
      runner_image_indent=runner_image_indent,
      runner_image=runner_image,
      enable_release_job_guard=enable_release_job_guard,
      labels=labels,
  )


def parse_pool_blocks(text: str) -> List[PoolBlock]:
  """Parse `main_runner` and `additional_runner_pools` blocks from an ARC .env file."""
  lines = text.splitlines()
  cleaned, _ = _strip_comments_and_strings(lines)

  blocks: List[PoolBlock] = []
  i = 0
  n = len(lines)

  while i < n:
    line = cleaned[i]
    if re.match(r"^\s*main_runner\s*=", line):
      # Find opening '{'
      start = i
      while start < n and "{" not in cleaned[start]:
        start += 1
      if start >= n:
        raise ValueError("Found main_runner assignment without opening '{'.")
      depth = 0
      end = start
      while end < n:
        depth += cleaned[end].count("{") - cleaned[end].count("}")
        if depth == 0:
          break
        end += 1
      if depth != 0:
        raise ValueError("Unclosed '{' in main_runner block.")
      blocks.append(_parse_pool_block("main_runner", lines, cleaned, start, end))
      i = end + 1
      continue

    if re.match(r"^\s*additional_runner_pools\s*=", line):
      # Find opening '['
      list_start = i
      while list_start < n and "[" not in cleaned[list_start]:
        list_start += 1
      if list_start >= n:
        raise ValueError(
            "Found additional_runner_pools assignment without opening '['."
        )
      bracket_depth = 0
      brace_depth = 0
      obj_start: Optional[int] = None
      j = list_start
      while j < n:
        cl = cleaned[j]
        for ch in cl:
          if ch == "[" and brace_depth == 0:
            bracket_depth += 1
          elif ch == "]" and brace_depth == 0:
            bracket_depth -= 1
            if bracket_depth < 0:
              raise ValueError("Unexpected ']' in additional_runner_pools.")
          elif ch == "{":
            if brace_depth == 0 and bracket_depth == 1:
              obj_start = j
            brace_depth += 1
          elif ch == "}":
            brace_depth -= 1
            if brace_depth < 0:
              raise ValueError("Unexpected '}' in additional_runner_pools.")
            if brace_depth == 0 and bracket_depth == 1 and obj_start is not None:
              blocks.append(
                  _parse_pool_block(
                      "additional_runner_pools", lines, cleaned, obj_start, j
                  )
              )
              obj_start = None
        if bracket_depth == 0 and brace_depth == 0:
          break
        j += 1
      if bracket_depth != 0 or brace_depth != 0:
        raise ValueError("Unclosed '[' or '{' in additional_runner_pools.")
      i = j + 1
      continue

    i += 1

  return blocks


def is_excluded_pool(block: PoolBlock, exclude_pools: Set[str]) -> bool:
  """Return True if a pool is a release/protected pool and must never be auto-bumped."""
  if block.name and block.name in exclude_pools:
    return True
  if block.enable_release_job_guard:
    return True
  if any(lbl.lower() == "release" for lbl in block.labels):
    return True
  return False


def matches_image_repo(runner_image: Optional[str], image_repo: str) -> bool:
  """Return True if runner_image references image_repo with a digest or tag."""
  if not runner_image:
    return False
  return runner_image.startswith(f"{image_repo}@") or runner_image.startswith(
      f"{image_repo}:"
  )


def bump_env_text(
    text: str,
    image_repo: str,
    digest: str,
    commit: str,
    built_date: str,
    exclude_pools: Iterable[str] = DEFAULT_EXCLUDE_POOLS,
) -> Tuple[str, List[PoolUpdate]]:
  """Return updated beam.env text and list of pool updates."""
  validate_inputs(image_repo, digest, commit, built_date)
  exclude_set = set(exclude_pools)
  blocks = parse_pool_blocks(text)
  if not blocks:
    raise ValueError("No runner pool blocks found in environment file.")

  lines = text.splitlines()
  trailing_newline = text.endswith("\n")

  excluded_snapshots = [
      (b.kind, b.name, lines[b.start_line : b.end_line + 1])
      for b in blocks
      if is_excluded_pool(b, exclude_set)
  ]

  target_image = f"{image_repo}@{digest}"
  comment_body = (
      f"# Pinned to an immutable image digest "
      f"(source commit: {commit}, built {built_date})."
  )

  matched_test_pools = 0
  # Collect per-line edits as (line_index, action) applied bottom-up so indices stay valid.
  # action: ("replace", new_line) or ("insert_before", new_line)
  edits: List[Tuple[int, str, str]] = []
  updates: List[PoolUpdate] = []

  for block in blocks:
    if is_excluded_pool(block, exclude_set):
      continue
    if not matches_image_repo(block.runner_image, image_repo):
      continue
    if block.runner_image_line is None or block.runner_image is None:
      continue

    matched_test_pools += 1
    if block.runner_image == target_image:
      continue

    pool_name = block.name or f"{block.kind}@L{block.start_line + 1}"
    updates.append(
        PoolUpdate(
            kind=block.kind,
            name=pool_name,
            old_image=block.runner_image,
            new_image=target_image,
        )
    )

    img_line = block.runner_image_line
    indent = block.runner_image_indent
    edits.append((img_line, "replace", f'{indent}runner_image = "{target_image}"'))

    prev_idx = img_line - 1
    if prev_idx >= block.start_line and PIN_COMMENT_RE.match(lines[prev_idx]):
      prev_indent = PIN_COMMENT_RE.match(lines[prev_idx]).group(1)
      edits.append((prev_idx, "replace", f"{prev_indent}{comment_body}"))
    else:
      edits.append((img_line, "insert_before", f"{indent}{comment_body}"))

  if matched_test_pools == 0:
    raise ValueError(
        f"No non-release runner pools referencing {image_repo!r} were found."
    )

  if not updates:
    return text, []

  new_lines = list(lines)
  # Apply edits in reverse line order; at the same line index, apply replace before insert_before.
  for line_idx, action, content in sorted(
      edits, key=lambda item: (item[0], 0 if item[1] == "insert_before" else 1), reverse=True
  ):
    if action == "replace":
      new_lines[line_idx] = content
    elif action == "insert_before":
      new_lines.insert(line_idx, content)

  new_text = "\n".join(new_lines) + ("\n" if trailing_newline else "")

  # Defense-in-depth self-check: verify every excluded pool block is byte-for-byte unchanged.
  post_blocks = parse_pool_blocks(new_text)
  post_lines = new_text.splitlines()
  post_excluded = [
      (pb.kind, pb.name, post_lines[pb.start_line : pb.end_line + 1])
      for pb in post_blocks
      if is_excluded_pool(pb, exclude_set)
  ]
  if post_excluded != excluded_snapshots:
    raise AssertionError(
        "Protected pool blocks were unexpectedly modified during rewrite."
    )

  return new_text, updates


def render_pr_body(
    updates: Sequence[PoolUpdate],
    image_repo: str,
    digest: str,
    commit: str,
    built_date: str,
    run_url: Optional[str] = None,
) -> str:
  """Generate a Markdown PR description for an automated test-pool digest bump."""
  short_digest = digest.split(":", 1)[1][:12]
  short_commit = commit[:12]

  rows = []
  tf_targets = []
  for upd in updates:
    old_ref = upd.old_image.split("/")[-1]
    new_ref = upd.new_image.split("/")[-1]
    rows.append(f"| `{upd.name}` | `{old_ref}` | `{new_ref}` |")
    if upd.kind == "main_runner":
      tf_targets.append("  -target='kubectl_manifest.arc_deployment'")
    else:
      tf_targets.append(
          f"  -target='kubectl_manifest.arc_deployment_additional[\"{upd.name}\"]'"
      )

  source_line = (
      f"- **Source commit:** `{commit}` (`{short_commit}`), built `{built_date}`"
  )
  if run_url:
    source_line += f" ([workflow run]({run_url}))"

  tf_target_block = " \\\n".join(tf_targets)

  return "\n".join([
      f"<!-- arc-test-pool-digest: {digest} -->",
      "## Summary",
      "",
      (
          "Automated PR opened by `build_runner_image.yml` to bump the pinned "
          f"`@sha256` digest of the ARC test runner pools to `@sha256:{short_digest}`."
      ),
      "",
      source_line,
      f"- **Pinned image:** `{image_repo}@{digest}`",
      (
          "- **Scope:** Updates test runner pools only. `release-runner-2404` "
          "(and any pool with `enable_release_job_guard = true`) is intentionally "
          "left untouched and must be rolled forward manually."
      ),
      "",
      "### Updated Pools",
      "",
      "| Pool | Previous image | New image |",
      "| --- | --- | --- |",
      *rows,
      "",
      "### Review & Rollout Steps",
      "",
      (
          "1. GitHub Actions does not automatically trigger `pull_request` "
          "workflows on PRs created with `GITHUB_TOKEN`. Close and reopen this "
          "PR (or push an empty commit) to run PR checks before merging."
      ),
      "2. Review the image changes from the source commit above and merge once checks pass.",
      "3. After merging, run a targeted Terraform plan/apply from `.github/gh-actions-self-hosted-runners/arc`:",
      "",
      "```bash",
      "terraform plan -var-file=environments/beam.env \\",
      tf_target_block,
      "terraform apply -var-file=environments/beam.env \\",
      tf_target_block,
      "```",
      "",
  ])


def main(argv: Optional[Sequence[str]] = None) -> int:
  parser = argparse.ArgumentParser(
      description="Bump @sha256 runner_image digests for ARC test pools in beam.env."
  )
  parser.add_argument(
      "--env-file",
      default=DEFAULT_ENV_FILE,
      help=f"Path to ARC environment file (default: {DEFAULT_ENV_FILE}).",
  )
  parser.add_argument(
      "--image-repo",
      required=True,
      help="Full container image repository without tag or digest.",
  )
  parser.add_argument(
      "--digest",
      required=True,
      help="Target immutable image digest (sha256:<64 lowercase hex>).",
  )
  parser.add_argument(
      "--commit",
      required=True,
      help="40-character source git commit SHA that built the image.",
  )
  parser.add_argument(
      "--date",
      default=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d"),
      help="UTC build date (YYYY-MM-DD, default: today UTC).",
  )
  parser.add_argument(
      "--exclude-pool",
      action="append",
      dest="exclude_pools",
      default=None,
      help="Pool name to exclude (repeatable; defaults to release-runner-2404).",
  )
  parser.add_argument(
      "--run-url",
      default=None,
      help="Optional GitHub Actions run URL to include in the generated PR body.",
  )
  parser.add_argument(
      "--pr-body-file",
      default=None,
      help="Optional path to write the Markdown PR body when changes are made.",
  )
  parser.add_argument(
      "--github-output",
      default=None,
      help="Optional path to append GitHub Actions step outputs.",
  )
  parser.add_argument(
      "--check",
      action="store_true",
      help="Dry-run mode: do not write --env-file.",
  )
  args = parser.parse_args(argv)

  validate_inputs(
      args.image_repo, args.digest, args.commit, args.date, args.run_url
  )
  exclude_pools = (
      tuple(args.exclude_pools)
      if args.exclude_pools is not None
      else DEFAULT_EXCLUDE_POOLS
  )

  env_path = Path(args.env_file)
  original_text = env_path.read_text(encoding="utf-8")
  updated_text, updates = bump_env_text(
      original_text,
      image_repo=args.image_repo,
      digest=args.digest,
      commit=args.commit,
      built_date=args.date,
      exclude_pools=exclude_pools,
  )

  changed = bool(updates)
  short_digest = args.digest.split(":", 1)[1][:12]
  updated_pool_names = ",".join(u.name for u in updates)

  if changed:
    if not args.check:
      env_path.write_text(updated_text, encoding="utf-8")
    if args.pr_body_file:
      body = render_pr_body(
          updates=updates,
          image_repo=args.image_repo,
          digest=args.digest,
          commit=args.commit,
          built_date=args.date,
          run_url=args.run_url,
      )
      Path(args.pr_body_file).write_text(body, encoding="utf-8")
    print(f"Updated {len(updates)} test runner pool(s): {updated_pool_names}")
  else:
    print(f"All test runner pools already pinned to {args.digest}; no changes.")

  if args.github_output:
    with open(args.github_output, "a", encoding="utf-8") as fh:
      fh.write(f"changed={'true' if changed else 'false'}\n")
      fh.write(f"updated_pools={updated_pool_names}\n")
      fh.write(f"short_digest={short_digest}\n")

  return 0


if __name__ == "__main__":
  sys.exit(main())
