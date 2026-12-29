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
from collections import defaultdict
from dataclasses import dataclass
import datetime
from pathlib import Path
import re
import sys
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

# Use \Z (not $) so trailing newlines are strictly rejected.
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}\Z")
DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
# Allow registry[:port]/path/name without @digest or mutable :tag after the last '/'.
IMAGE_REPO_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]*[a-zA-Z0-9]\Z")
RUN_URL_RE = re.compile(
    r"^https://github\.com/[a-zA-Z0-9._-]+/[a-zA-Z0-9._-]+/actions/runs/[0-9]+\Z"
)
PIN_COMMENT_RE = re.compile(r"^([ \t]*)#\s*Pinned to an immutable image digest\b")
# Matched against comment-stripped individual top-level attribute segments.
STRING_ASSIGN_RE = re.compile(
    r'^(\s*)([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*\Z'
)
BOOL_ASSIGN_RE = re.compile(
    r'^(\s*)([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*(true|false|"(?:true|false)")\s*\Z',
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
  start_line: int  # 0-based inclusive line of opening '{'
  start_col: int  # 0-based column of opening '{'
  end_line: int  # 0-based inclusive line of closing '}'
  end_col: int  # 0-based column of closing '}'
  name: Optional[str]
  runner_image_line: Optional[int]
  runner_image_indent: str
  runner_image_can_insert_comment: bool
  runner_image_value_span: Optional[Tuple[int, int]]  # (start_col, end_col) inside quotes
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

  if run_url is not None and not RUN_URL_RE.match(run_url):
    raise ValueError(
        f"Invalid --run-url {run_url!r}: expected a GitHub Actions run URL."
    )


def _strip_comments(
    lines: Sequence[str],
) -> Tuple[List[str], List[str], List[bool]]:
  """Return column-preserving (no_comments, struct_only, starts_in_block_comment) views.

  - `no_comments` replaces `#`, `//`, and `/* ... */` comments outside string
    literals with spaces while preserving string literals verbatim.
  - `struct_only` additionally replaces characters inside string literals with
    spaces so structural scanning for `{`, `}`, `[`, `]` never matches braces
    or brackets inside strings or comments.
  - `starts_in_block_comment[i]` is True when line `i` begins inside an open
    multi-line `/* ... */` block comment.

  All returned views preserve exact 1-to-1 line and column indices with `lines`.
  """
  no_comments: List[str] = []
  struct_only: List[str] = []
  starts_in_block_comment: List[bool] = []
  in_block_comment = False

  for line in lines:
    starts_in_block_comment.append(in_block_comment)
    nc_out: List[str] = []
    st_out: List[str] = []
    i = 0
    n = len(line)
    in_string = False
    while i < n:
      ch = line[i]
      nxt = line[i + 1] if i + 1 < n else ""
      if in_block_comment:
        if ch == "*" and nxt == "/":
          in_block_comment = False
          nc_out.append("  ")
          st_out.append("  ")
          i += 2
        else:
          nc_out.append(" ")
          st_out.append(" ")
          i += 1
      elif in_string:
        if ch == "\\" and i + 1 < n:
          nc_out.append(line[i : i + 2])
          st_out.append("  ")
          i += 2
        elif ch == '"':
          in_string = False
          nc_out.append('"')
          st_out.append('"')
          i += 1
        else:
          nc_out.append(ch)
          st_out.append(" ")
          i += 1
      else:
        if ch == '"':
          in_string = True
          nc_out.append('"')
          st_out.append('"')
          i += 1
        elif ch == "#":
          rest = " " * (n - i)
          nc_out.append(rest)
          st_out.append(rest)
          break
        elif ch == "/" and nxt == "/":
          rest = " " * (n - i)
          nc_out.append(rest)
          st_out.append(rest)
          break
        elif ch == "/" and nxt == "*":
          in_block_comment = True
          nc_out.append("  ")
          st_out.append("  ")
          i += 2
        else:
          nc_out.append(ch)
          st_out.append(ch)
          i += 1
    if in_string:
      raise ValueError(f"Unterminated string literal in line: {line!r}")
    no_comments.append("".join(nc_out))
    struct_only.append("".join(st_out))

  if in_block_comment:
    raise ValueError("Unterminated /* ... */ block comment.")
  return no_comments, struct_only, starts_in_block_comment


def _slice_block_text(
    lines: Sequence[str],
    start_line: int,
    start_col: int,
    end_line: int,
    end_col: int,
) -> str:
  """Return exact source text for a `{ ... }` block from opening `{` to closing `}`."""
  if start_line == end_line:
    return lines[start_line][start_col : end_col + 1]
  parts = [lines[start_line][start_col:]]
  for idx in range(start_line + 1, end_line):
    parts.append(lines[idx])
  parts.append(lines[end_line][: end_col + 1])
  return "\n".join(parts)


def _split_top_level_items(
    code_seg: str,
    struct_seg: str,
    base_col: int,
    brace_depth: int,
    bracket_depth: int,
) -> Tuple[List[Tuple[str, str, int, int, int]], int, int]:
  """Split a line segment on commas at pool top-level (brace=1, bracket=0).

  Returns `(items, end_brace_depth, end_bracket_depth)` where each item is
  `(item_code, item_struct, item_base_col, item_start_brace_depth, item_start_bracket_depth)`.
  """
  items: List[Tuple[str, str, int, int, int]] = []
  seg_start = 0
  item_brace = brace_depth
  item_bracket = bracket_depth

  for pos, ch in enumerate(struct_seg):
    if ch == "," and brace_depth == 1 and bracket_depth == 0:
      items.append((
          code_seg[seg_start:pos],
          struct_seg[seg_start:pos],
          base_col + seg_start,
          item_brace,
          item_bracket,
      ))
      seg_start = pos + 1
      item_brace = brace_depth
      item_bracket = bracket_depth
    elif ch == "{":
      brace_depth += 1
    elif ch == "}":
      brace_depth -= 1
    elif ch == "[":
      bracket_depth += 1
    elif ch == "]":
      bracket_depth -= 1

  if seg_start < len(struct_seg):
    items.append((
        code_seg[seg_start:],
        struct_seg[seg_start:],
        base_col + seg_start,
        item_brace,
        item_bracket,
    ))
  return items, brace_depth, bracket_depth


def _parse_pool_block(
    kind: str,
    lines: Sequence[str],
    no_comments: Sequence[str],
    struct_only: Sequence[str],
    start_line: int,
    start_col: int,
    end_line: int,
    end_col: int,
) -> PoolBlock:
  """Extract top-level fields from a single `{ ... }` pool object block."""
  name: Optional[str] = None
  runner_image_line: Optional[int] = None
  runner_image_indent = ""
  runner_image_can_insert_comment = False
  runner_image_value_span: Optional[Tuple[int, int]] = None
  runner_image: Optional[str] = None
  enable_release_job_guard = False
  labels_parts: List[str] = []
  in_labels_list = False
  labels_bracket_depth = 0

  # Start immediately after the opening '{' at (start_line, start_col), so
  # top-level attributes inside this pool object are at brace_depth == 1,
  # bracket_depth == 0.
  brace_depth = 1
  bracket_depth = 0
  for idx in range(start_line, end_line + 1):
    col_lo = start_col + 1 if idx == start_line else 0
    col_hi = end_col if idx == end_line else len(lines[idx])
    code_seg = no_comments[idx][col_lo:col_hi]
    struct_seg = struct_only[idx][col_lo:col_hi]

    items, brace_depth, bracket_depth = _split_top_level_items(
        code_seg, struct_seg, col_lo, brace_depth, bracket_depth
    )
    for item_code, item_struct, item_col, start_bd, start_kd in items:
      if in_labels_list:
        labels_parts.append(item_code)
        labels_bracket_depth += item_struct.count("[") - item_struct.count("]")
        if labels_bracket_depth <= 0:
          in_labels_list = False
        continue

      if start_bd != 1 or start_kd != 0:
        continue

      m_str = STRING_ASSIGN_RE.match(item_code)
      if m_str:
        key, val = m_str.group(2), m_str.group(3)
        if key == "name":
          name = val
          continue
        if key == "runner_image":
          runner_image_line = idx
          # Extract strictly leading horizontal whitespace (never comment text).
          lead_ws = re.match(r"^[ \t]*", lines[idx]).group(0)
          runner_image_indent = lead_ws
          key_start_col = item_col + m_str.start(2)
          # Only insert/rewrite a preceding `# Pinned ...` line when
          # `runner_image` starts on its own line inside the block with nothing
          # but horizontal whitespace before it (no `{`, `/* ... */`, `*/`, or
          # prior comma-separated attribute on the same line).
          runner_image_can_insert_comment = (
              idx > start_line and lines[idx][:key_start_col].strip() == ""
          )
          runner_image_value_span = (
              item_col + m_str.start(3),
              item_col + m_str.end(3),
          )
          runner_image = val
          continue

      m_bool = BOOL_ASSIGN_RE.match(item_code)
      if m_bool and m_bool.group(2) == "enable_release_job_guard":
        raw_bool = m_bool.group(3).strip('"').lower()
        enable_release_job_guard = raw_bool == "true"
        continue

      if re.match(r"^\s*labels\s*=\s*\[", item_struct):
        labels_parts.append(item_code)
        labels_bracket_depth = item_struct.count("[") - item_struct.count("]")
        if labels_bracket_depth > 0:
          in_labels_list = True

  labels: Tuple[str, ...] = ()
  if labels_parts:
    # `labels_parts` comes from `no_comments`, so `#`, `//`, and `/* ... */`
    # comments outside string literals are already removed while string values
    # containing `#` or `//` remain intact.
    bracket_match = re.search(r"\[(.*)\]", "\n".join(labels_parts), re.DOTALL)
    if bracket_match:
      labels = tuple(re.findall(r'"((?:[^"\\]|\\.)*)"', bracket_match.group(1)))

  return PoolBlock(
      kind=kind,
      start_line=start_line,
      start_col=start_col,
      end_line=end_line,
      end_col=end_col,
      name=name,
      runner_image_line=runner_image_line,
      runner_image_indent=runner_image_indent,
      runner_image_can_insert_comment=runner_image_can_insert_comment,
      runner_image_value_span=runner_image_value_span,
      runner_image=runner_image,
      enable_release_job_guard=enable_release_job_guard,
      labels=labels,
  )


def parse_pool_blocks(text: str) -> List[PoolBlock]:
  """Parse `main_runner` and `additional_runner_pools` blocks from an ARC .env file."""
  lines = text.splitlines()
  no_comments, struct_only, _ = _strip_comments(lines)

  blocks: List[PoolBlock] = []
  i = 0
  n = len(lines)

  while i < n:
    line = struct_only[i]
    m_main = re.match(r"^\s*main_runner\s*=", line)
    if m_main:
      # Find opening '{' after '='.
      start_line = i
      start_col = struct_only[start_line].find("{", m_main.end())
      while start_col == -1:
        start_line += 1
        if start_line >= n:
          raise ValueError("Found main_runner assignment without opening '{'.")
        start_col = struct_only[start_line].find("{")

      depth = 0
      end_line = start_line
      end_col = -1
      while end_line < n:
        c_start = start_col if end_line == start_line else 0
        seg = struct_only[end_line]
        for col in range(c_start, len(seg)):
          ch = seg[col]
          if ch == "{":
            depth += 1
          elif ch == "}":
            depth -= 1
            if depth == 0:
              end_col = col
              break
        if end_col != -1:
          break
        end_line += 1
      if depth != 0 or end_col == -1:
        raise ValueError("Unclosed '{' in main_runner block.")
      blocks.append(
          _parse_pool_block(
              "main_runner",
              lines,
              no_comments,
              struct_only,
              start_line,
              start_col,
              end_line,
              end_col,
          )
      )
      i = end_line + 1
      continue

    m_add = re.match(r"^\s*additional_runner_pools\s*=", line)
    if m_add:
      # Find opening '[' after '='.
      list_line = i
      list_col = struct_only[list_line].find("[", m_add.end())
      while list_col == -1:
        list_line += 1
        if list_line >= n:
          raise ValueError(
              "Found additional_runner_pools assignment without opening '['."
          )
        list_col = struct_only[list_line].find("[")

      bracket_depth = 0
      brace_depth = 0
      obj_start: Optional[Tuple[int, int]] = None
      j = list_line
      done = False
      while j < n and not done:
        c_start = list_col if j == list_line else 0
        seg = struct_only[j]
        for col in range(c_start, len(seg)):
          ch = seg[col]
          if ch == "[" and brace_depth == 0:
            bracket_depth += 1
          elif ch == "]" and brace_depth == 0:
            bracket_depth -= 1
            if bracket_depth < 0:
              raise ValueError("Unexpected ']' in additional_runner_pools.")
            if bracket_depth == 0:
              done = True
              break
          elif ch == "{":
            if brace_depth == 0 and bracket_depth == 1:
              obj_start = (j, col)
            brace_depth += 1
          elif ch == "}":
            brace_depth -= 1
            if brace_depth < 0:
              raise ValueError("Unexpected '}' in additional_runner_pools.")
            if brace_depth == 0 and bracket_depth == 1 and obj_start is not None:
              blocks.append(
                  _parse_pool_block(
                      "additional_runner_pools",
                      lines,
                      no_comments,
                      struct_only,
                      obj_start[0],
                      obj_start[1],
                      j,
                      col,
                  )
              )
              obj_start = None
        if not done:
          j += 1
      if not done or bracket_depth != 0 or brace_depth != 0:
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
  _, _, starts_in_block_comment = _strip_comments(lines)
  trailing_newline = text.endswith("\n")

  excluded_snapshots = [
      (
          b.kind,
          b.name,
          _slice_block_text(lines, b.start_line, b.start_col, b.end_line, b.end_col),
      )
      for b in blocks
      if is_excluded_pool(b, exclude_set)
  ]

  target_image = f"{image_repo}@{digest}"
  comment_body = (
      f"# Pinned to an immutable image digest "
      f"(source commit: {commit}, built {built_date})."
  )

  matched_test_pools = 0
  # Group value-span replacements by line so multiple pools sharing a line compose cleanly.
  span_replacements: Dict[int, List[Tuple[int, int, str]]] = defaultdict(list)
  # Line-level comment edits: (line_index, "replace" | "insert_before", content).
  comment_edits: List[Tuple[int, str, str]] = []
  updates: List[PoolUpdate] = []

  for block in blocks:
    if is_excluded_pool(block, exclude_set):
      continue
    if not matches_image_repo(block.runner_image, image_repo):
      continue
    if (
        block.runner_image_line is None
        or block.runner_image is None
        or block.runner_image_value_span is None
    ):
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
    val_start, val_end = block.runner_image_value_span
    span_replacements[img_line].append((val_start, val_end, target_image))

    if block.runner_image_can_insert_comment:
      prev_idx = img_line - 1
      prev_match = (
          PIN_COMMENT_RE.match(lines[prev_idx])
          if prev_idx >= block.start_line
          and not starts_in_block_comment[prev_idx]
          else None
      )
      if prev_match:
        prev_indent = prev_match.group(1)
        comment_edits.append((prev_idx, "replace", f"{prev_indent}{comment_body}"))
      else:
        comment_edits.append(
            (img_line, "insert_before", f"{block.runner_image_indent}{comment_body}")
        )

  if matched_test_pools == 0:
    raise ValueError(
        f"No non-release runner pools referencing {image_repo!r} were found."
    )

  if not updates:
    return text, []

  new_lines = list(lines)

  # Apply span replacements right-to-left per line so indentation, trailing
  # commas, inline comments, and multiple pools on a single line are preserved.
  for line_idx, spans in span_replacements.items():
    line_text = new_lines[line_idx]
    for val_start, val_end, replacement in sorted(
        spans, key=lambda item: item[0], reverse=True
    ):
      line_text = line_text[:val_start] + replacement + line_text[val_end:]
    new_lines[line_idx] = line_text

  # Apply comment edits bottom-up so earlier line indices remain valid.
  for line_idx, action, content in sorted(
      comment_edits,
      key=lambda item: (item[0], 0 if item[1] == "insert_before" else 1),
      reverse=True,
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
      (
          pb.kind,
          pb.name,
          _slice_block_text(
              post_lines, pb.start_line, pb.start_col, pb.end_line, pb.end_col
          ),
      )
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
