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

> **PLEASE update this file if you add a new tool or update an existing one**

## Tools

- [Python installer](#python-installer)
- [Stale GCS test bucket cleaner](#stale-gcs-test-bucket-cleaner)
- [Stale prebuilt SDK container image cleaner](#stale-prebuilt-sdk-container-image-cleaner)

### Stale GCS test bucket cleaner

`stale_gcs_buckets_cleaner.py` deletes buckets in the `apache-beam-testing`
project whose names match `apache-beam-temp-bucket-<UUID>` and are older than
24 hours. These buckets are created by `GcsUtil` integration tests and can be
left behind when a test is interrupted before teardown. The cleaner removes
objects from eligible buckets before deleting them.

The cleaner performs a dry run by default:

```bash
python3 stale_gcs_buckets_cleaner.py
```

The scheduled `Clean Up GCP Resources` workflow runs the cleaner through the
`removeStaleGcsBuckets` Gradle task, which passes the explicit `--delete` flag.

### Stale prebuilt SDK container image cleaner

`stale_dataflow_prebuilt_image_cleaner.sh` removes stale container images older
than 3 days in `us.gcr.io/apache-beam-testing/` (`private` scope:
`java-postcommit-it`, `python-postcommit-it`, `jenkins`, `github-actions`) and
older than 6 weeks in `gcr.io/apache-beam-testing/` (`public` scope: `beam-sdk`,
`beam-sdk-pr`, `beam_portability`, `beamgrafana`, `beammetricssyncjenkins`,
`beammetricssyncgithub`).

Pass `--scope all|private|public` (defaults to `all`), or forward it through
Gradle with `-PcleanupScope`:

```bash
./gradlew :beam-test-tools:removeStaleSDKContainerImages -PcleanupScope=private
```

The daily `Clean Up Prebuilt SDK Images` workflow runs with
`-PcleanupScope=private` so shared CI runners only delete from `us.gcr.io` and
never need delete permissions on `gcr.io`.

#### `gcr.io` Artifact Registry cleanup policy

Retention for those six `gcr.io/apache-beam-testing/` prefixes is managed via
`gcr_io_cleanup_policy.json` on Artifact Registry repository `gcr.io`
(project `apache-beam-testing`, location `us`). It deletes versions older than
42 days while keeping `latest`-prefixed tags (such as `latest` and
`latest-flink*`), the 1 most recent version per package, and any untagged child
manifests referenced by a kept multi-arch manifest. Other packages in `gcr.io`
(such as `updated_released_container_images`) are not matched and remain
untouched.

Before applying the policy:

1. Verify that Data Access `DATA_WRITE` audit logs are enabled for
   `artifactregistry.googleapis.com` in project `apache-beam-testing`. Dry-run
   evaluations only emit Cloud Audit Log entries when `DATA_WRITE` logging is
   enabled; otherwise dry-run silently produces no log entries and can appear
   to match nothing.
2. List any pre-existing cleanup policies on `gcr.io`, because
   `set-cleanup-policies` **replaces all** existing cleanup policies on the
   repository rather than updating them additively:

   ```bash
   gcloud artifacts repositories list-cleanup-policies gcr.io \
     --location=us \
     --project=apache-beam-testing
   ```

Apply in dry-run mode first and inspect Artifact Registry `DATA_WRITE` audit
logs before enabling live deletion:

```bash
gcloud artifacts repositories set-cleanup-policies gcr.io \
  --location=us \
  --project=apache-beam-testing \
  --policy=.test-infra/tools/gcr_io_cleanup_policy.json \
  --dry-run
```

Once verified, re-run with `--no-dry-run` to enforce the policy.

**Retention caveats vs. `stale_dataflow_prebuilt_image_cleaner.sh`:**

- **`2.*.0` tags:** The shell script exempts `2.*.0` tags, whereas Artifact
  Registry `tagPrefixes` only supports literal prefix matching (adding `"2."`
  would also retain `2.xx.0.dev` and `2.xx.0-SNAPSHOT` tags indefinitely).
  Before disabling dry-run, inspect dry-run logs specifically for `2.*.0`-tagged
  images older than 42 days (for example,
  `beam-sdk/beam_java_expansion_service:2.72.0`) and preserve or migrate any
  that are still needed. Note that permanent republished release images live
  under `updated_released_container_images` (outside this policy).
- **Prefix overlap:** `beamgrafana`, `beammetricssyncjenkins`, and
  `beammetricssyncgithub` lack trailing `/` and match as prefixes, so they also
  cover suffixed packages such as `beamgrafana-test` and
  `beammetricssyncgithub-test`; `keepCount: 1` still preserves each package's
  newest version.

### Python installer

It is a tool that installs pyenv and its dependencies, as well as different
versions of python through pyenv. This tool installs pyenv and the different
versions of python only for the user running the script.

#### Use

To use the tool, they only have to download the script and execute it with the
following command.

```bash
bash ./python_installer.sh
```

#### Modification

If you want to modify the python versions to install, you must add/remove the
versions within that are defined within the `python_versions_arr` variable.
Example:

- Original

```bash
python_versions_arr=("3.8.16" "3.9.16" "3.10.10" "3.11.4")
```

- Change

```bash
python_versions_arr=("3.8.10" "3.9.0" "3.10.2")
```
