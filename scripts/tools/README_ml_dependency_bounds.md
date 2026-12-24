<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Automatic ML dependency bound updates

`update_ml_dependency_bounds.py` raises exclusive upper bounds for selected ML
packages when PyPI has a newer stable release, then a GitHub Actions workflow
opens a pull request. Nothing is merged automatically.

## What the script changes

For each site in `ml_dependency_bounds.yaml` it:

1. Reads the current requirement text from the real file (`setup.py`,
   `tox.ini`, and a few related pins).
2. Fetches the latest non-yanked, non-prerelease version from PyPI.
3. Rewrites **only the version number** inside that requirement string.

Examples:

- `torch>=2.3.0,<2.15.0` → `torch>=2.3.0,<2.16.0` (only `<2.15.0` moves)
- `transformers>=4.41.0,!=4.56.*,<5.21.0` → `...!=4.56.*,<5.24.0`
  (`!=4.56.*` stays)
- Nearby comments, quotes, and other pins are left alone

It does **not**:

- Regenerate `base_image_requirements.txt` (see
  `update_python_dependencies.yml`)
- Rewrite whole requirement lines or extras blocks
- Cross a major version boundary unless the site sets `allow_major: true`
- Raise past `max_exclusive` ceilings (for example torch `<2.12` next to
  TensorFlow, or tokenizers below `0.22` / `0.23`)

Tox “high” windows and matching Gradle task names are renamed together when
the high factor is a version number (for example `pytorch-214` →
`pytorch-215`). Names that stay `latest` are not renamed.

## Holds

When a site cannot move, the PR body lists it under **Held** with the reason
from the config (or a generated major-cap / major-crossing reason).

The TensorFlow high tox window also waits for `tf-keras`. A `tf-keras` 2.N
release usually lands days after TensorFlow 2.N and requires that TensorFlow
minor, so the window (and its tox/Gradle names) stays until PyPI has the
matching `tf-keras` minor.

`tokenizers` is capped because the CLIP tokenizer still passes `cls=` into
`RobertaProcessing` (see the comment in `sdks/python/setup.py`). It shares
`ml_base_core` with `transformers`. If a transformers bump would need a newer
tokenizers, hold the transformers bump instead of raising the tokenizers cap.

The `torch` extra is capped below `2.16` because PyTorch 2.16 removed
`torch.jit.script`, and Beam still uses TorchScript in
`pytorch_inference.py` / `pytorch_inference_test.py`.

## Workflow

`.github/workflows/update_ml_dependency_bounds.yml` runs weekly (and on
`workflow_dispatch`), only on `apache/beam`. It runs the unit tests, then the
script. If the script changed dependency files, the workflow increments the
Python PostCommit trigger files for the same suite set previously dispatched
(all active workflows whose name contains "Python" and "PostCommit", except
the "With RC" pre-release job, including the three Python XVR workflows).
Those trigger-file edits make the PostCommit suites run as `pull_request`
checks on the generated PR. The workflow does not dispatch those PostCommit
jobs, so they are not started twice. It then opens one PR titled
`Update ML dependency bounds` and tries to dispatch a Gemini review. GitHub
may require a maintainer to approve workflow runs on that bot-created PR.
If such a PR is already open, the run is skipped so reviewer edits on that
branch are not overwritten. Trigger files are not changed when there are no
dependency updates.

## Local commands

```bash
python -m pytest scripts/tools/update_ml_dependency_bounds_test.py
python scripts/tools/update_ml_dependency_bounds.py --dry-run
```

## Example generated PR body

```text
This PR was created by automation and has not been reviewed by a human yet.
The workflow updates the Python PostCommit trigger files so those suites run
on this pull request and appear on the Checks tab. GitHub may require a
maintainer to approve workflow runs for bot-created pull requests.
To review: (1) check the bound changes look right, (2) approve workflow runs
if GitHub asks, (3) approve/merge only if the PostCommit and PreCommit checks
pass.

How this bot edits requirements:
https://github.com/apache/beam/blob/master/scripts/tools/README_ml_dependency_bounds.md

Review is required. Do not merge this PR while tests are failing.

Bumped bounds:
- setup_torch_torch_extra (sdks/python/setup.py): torch>=2.3.0,<2.15.0 -> torch>=2.3.0,<2.16.0
- renamed pytorch factor 214 -> 215

Held:
- setup_torch_ml_base_core: torch 2.12 requires triton 3.7, which aborts when imported after tensorflow, and ml_base_core installs tensorflow.

tokenizers is capped below 0.22/0.23 in ml_base_core because the CLIP tokenizer still passes cls= (see setup.py). transformers is installed in the same list, so if a transformers bump needs a newer tokenizers, hold the transformers bump instead of raising the tokenizers cap.
```
