<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
-->

# Actions Runner Controller

# About
Check out the docs at https://github.com/actions/actions-runner-controller/blob/master/docs/about-arc.md

# Installing
1. Create a bucket for terraform state, making sure you disable public access and allow your account to access it. (or reuse existing that is noted in the environment file)

2. Create a Github App in your account and install it in the repo you want to provide runners for.
All is explained in : https://github.com/actions/actions-runner-controller/blob/master/docs/authenticating-to-the-github-api.md

3. In your Google Cloud Project create the secrets for
- Github App ID
- Github App Installation ID
- Github App PEM key
All are created in the step before

4. Create a file called `environment_name.env` in the folder `environments` with the following contents:
```
project_id = "PROJECT_ID"                                     # google PROJECT_ID that you want to deploy in
region = "gcp_region"                                         # GCP region for the network
zone = "europe-west3-c"                                       # GCP zone for the nodes
main_runner = {
    name = "main-runner"                                      # Main runner pool name
    machine_type = "e2-standard-16"                           # Main runner pool machine type
    runner_image = "gcr.io/someimage@sha256:<64-hex-digest>"  # Required digest-pinned image (no :latest or mutable tags)
    min_node_count = "1"                                      # Main runner pool minimal node count
    max_node_count = "5"                                      # Main runner pool maximal node count
    min_replicas = "5"                                        # Min number of runner PODs in the main pool . Do not confuse with Nodes
    max_replicas = "20"                                       # Max number of runner PODs in the main pool . Do not confuse with Nodes
    webhook_scaling = true                                    # Enable webhook scaling for main pool
}
environment = "environment_name"                              # Name of the environment. Used as a prefix like dev- stag- anything-
ingress_domain = "fqdn"                                       # FQDN for webhook ingress
organization = "org"                                          # Github Organization to use runners in
repository = "repo"                                           # Repository to use runners in
github_app_id_secret_name = "app_id_secret_name"              # Google secret name for app id
github_app_install_id_secret_name = "install_id_secret_name"  # Google secret name for install_id
github_private_key_secret_name = "pem_file_secret_name"       # Google secret name for pem file
deploy_webhook = "false"                                      # Terraform to deploy the scaling webhook
#state_bucket_name = "state_bucket_name"                      # Not used by terraform. This is just to reference what bucket is used for others
```
If you want to create additonal pools you can use the `additional_runner_pools` which is a list of objects. Example:
```
additional_runner_pools = [
{
name = "test-runner"                      # Pool name
machine_type = "e2-standard-2"            # Macihne type for the pool
min_node_count = 1                        # Minimal node count
max_node_count = 2                        # Maximal node count
min_replicas = 1                          # Minimal replica count
max_replicas = 2                          # Maximal replica count
webhook_scaling = true                    # Enable webhook based scaling
runner_image = "gcr.io/someimage@sha256:<64-hex-digest>" # Digest-pinned image (no :latest or mutable tags)
labels = ["self-hosted", "testrunner"]    # Label set for runner pool. Used in `on`
enable_selector = "true"                  # Enables NodeSelector, forcing runners to this pool
enable_taint = "true"                     # Enables Taints. Prevents other runner pods to run in this pool.
requests = {                              # K8s cpu and memory requests
  cpu = "500m"                            #
  memory = "500mi"}                       #
limits = {                                # K8s cpu and memory limits
    cpu = "2"                             #
    memory = "2Gi"}}]                     #

```



5. Make sure you set the bucket name in the comment in the environment file for documentation purposes

6.  From this directory, login to your gcloud account that you created the bucket with and  init terraform with:
```
gcloud auth login
gcloud auth application-default login
terraform init -backend-config="bucket=bucket_name"
```
7. Terraform apply
```
terraform apply -var-file=environments/environment_name.env
```

# Updating
If you need to update the configuration (e.g. upgrading the github runner image, changing resource settings, etc), follow the steps below:

1. From this directory, login to your gcloud account that you created the bucket with and init terraform. Replace bucket_name with the bucket for storing terraform state, e.g. `beam-arc-state`.
```
gcloud auth login
gcloud auth application-default login
terraform init -backend-config="bucket=bucket_name"
```

2. Terraform plan. Replace environment_name.env with the file under environments, e.g. `beam.env`. Fix config problems if any.
```
terraform plan -var-file=environments/environment_name.env
```

3. Terraform apply. Replace environment_name.env with the file under environments, e.g. `beam.env`.
```
terraform apply -var-file=environments/environment_name.env
```

## Updating Pinned Runner Images

All ARC runner pools (both `release-runner-2404` and the test pools) pin `runner_image` in `environments/beam.env` to an immutable Artifact Registry digest (`@sha256:...`).

- **Test pools (`main-runner-2404`, `small-runner-2404`, `highmem-runner-2404`, `highmem-runner-22-2404`):** When `.github/workflows/build_runner_image.yml` publishes a new `beam-arc-runner` image from `master`, its `open-test-pool-bump-pr` job automatically runs `scripts/bump_test_pool_digests.py` and opens a PR updating the 4 test-pool digests in `environments/beam.env` (superseding any older unmerged automated bump PR). After merging, apply the targeted Terraform commands listed in the PR description.
- **Release pool (`release-runner-2404`):** Intentionally excluded from automated bump PRs (by pool name, `enable_release_job_guard = true`, and `"release"` label) and rolled forward manually:

1. Obtain the target image digest either from the `Print pinned image reference` summary of a `master` run of `.github/workflows/build_runner_image.yml`, or by querying the audited `<COMMIT_SHA>` tag directly (avoiding `:latest` so the recorded source commit and digest cannot drift out of sync):
```
gcloud artifacts docker images describe \
  us-central1-docker.pkg.dev/apache-beam-testing/beam-github-actions/beam-arc-runner:<COMMIT_SHA> \
  --project=apache-beam-testing \
  --format='value(image_summary.fully_qualified_digest)'
```
2. Open a PR updating `runner_image` (and the accompanying source-commit comment) for the target pool(s) in `environments/beam.env`.
3. After the PR is merged, run a targeted `terraform plan` and `terraform apply` for the updated deployment(s) so unrelated state drift is not touched (for `main-runner-2404`, target `kubectl_manifest.arc_deployment`), then verify new pods run the expected digest:
```
terraform plan -var-file=environments/beam.env \
  -target='kubectl_manifest.arc_deployment_additional["release-runner-2404"]'
terraform apply -var-file=environments/beam.env \
  -target='kubectl_manifest.arc_deployment_additional["release-runner-2404"]'
kubectl -n arc get pods -l runner-deployment-name=release-runner-2404 \
  -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.containers[?(@.name=="runner")].image}{"\n"}{end}'
```

> **Note:** If Artifact Registry cleanup policies are enabled on `beam-github-actions` in the future, ensure all currently pinned runner digests (both release and test pools) are exempted from deletion so scale-up pods can always pull them.

### Validating Variable Constraints Locally

With Terraform `>= 1.7.0` (required for `mock_provider`), run the variable-validation test suite from this directory without GCP credentials:

```
terraform init -backend=false
terraform test
```

# Maintanance

- To access the ARC k8s cluster call the `get_kubeconfig_command` terraform output and run the command
