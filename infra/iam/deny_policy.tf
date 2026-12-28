#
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
#

# Project-level IAM Deny Policy guardrail for beam-test-runner.
#
# GCP IAM Deny Policy denialCondition does not support resource.name; it only
# supports Resource Manager tags (resource.matchTagId). We tag protected release
# and infrastructure resources under projects/<number>/beam-runner-access and
# attach google_iam_deny_policy at the project level as defense-in-depth.
#
# Note: Only beam-test-runner is listed here for now. Legacy beam-github-actions
# still executes live release and privileged workflows until GKE node-pool SA
# cutover completes. Applying google_iam_deny_policy also requires
# roles/iam.denyAdmin (not included in roles/owner).

locals {
  write_restricted_buckets = {
    "beam-python-nightly-snapshots" = "us"
    "beam-wheels-staging"           = "us-central1"
  }

  write_restricted_ar_repos = {
    "us/gcr.io"                        = { location = "us", repository = "gcr.io" }
    "us-central1/beam-github-actions"  = { location = "us-central1", repository = "beam-github-actions" }
    "us-central1/beam-postrelease-sdk" = { location = "us-central1", repository = "beam-postrelease-sdk" }
  }

  no_access_buckets = {
    "beam-arc-state"                            = "us"
    "beam-terraform-infra-state"                = "us"
    "github-actions-self-hosted-tfstate"        = "us"
    "artifacts.apache-beam-testing.appspot.com" = "us"
  }

  no_access_gke_clusters = {
    "beam-prod-actions-runner-gke" = "us-central1-b"
    "dev-actions-runner-gke"       = "us-central1-b"
  }

  no_access_secrets = toset([
    "SSH_DEPLOY_KEY",
    "gemini-api-key",
    "gh-app_id",
    "gh-app_installation_id",
    "gh-client_id",
    "gh-client_secret",
    "gh-pem_key",
    "gh-project-id",
    "gh-repository-org",
    "github_actions_workflows_db_host",
    "github_actions_workflows_db_name",
    "github_actions_workflows_db_pass",
    "github_actions_workflows_db_port",
    "github_actions_workflows_db_user",
    "github_pat_playground_deployment",
    "looker-api-credentials",
    "secret-cloudbuild-triggers-webhook",
    "self-hosted-backend-conf",
    "self-hosted-dockerfile",
    "self-hosted-kubernetes-deployment",
    "self-hosted-kubernetes-secrets",
    "self-hosted-terraform-tfvars",
  ])

  deny_policy_principals = [
    "principal://iam.googleapis.com/projects/-/serviceAccounts/${google_service_account.beam_test_runner.email}",
  ]
}

resource "google_tags_tag_key" "beam_runner_access" {
  parent      = "projects/${data.google_project.current.number}"
  short_name  = "beam-runner-access"
  description = "Classifies release and infrastructure resources for the beam-test-runner IAM Deny Policy."
}

resource "google_tags_tag_value" "write_restricted" {
  parent      = google_tags_tag_key.beam_runner_access.id
  short_name  = "write-restricted"
  description = "Resources beam-test-runner may read/pull but must never write, delete, or mutate IAM on."
}

resource "google_tags_tag_value" "no_access" {
  parent      = google_tags_tag_key.beam_runner_access.id
  short_name  = "no-access"
  description = "Sensitive infrastructure resources beam-test-runner must never read or mutate."
}

# --- write-restricted tag bindings ---

resource "google_tags_location_tag_binding" "write_restricted_buckets" {
  for_each = local.write_restricted_buckets

  parent    = "//storage.googleapis.com/projects/_/buckets/${each.key}"
  location  = each.value
  tag_value = google_tags_tag_value.write_restricted.id
}

resource "google_tags_location_tag_binding" "write_restricted_ar_repos" {
  for_each = local.write_restricted_ar_repos

  parent    = "//artifactregistry.googleapis.com/projects/${var.project_id}/locations/${each.value.location}/repositories/${each.value.repository}"
  location  = each.value.location
  tag_value = google_tags_tag_value.write_restricted.id
}

# --- no-access tag bindings ---

resource "google_tags_location_tag_binding" "no_access_buckets" {
  for_each = local.no_access_buckets

  parent    = "//storage.googleapis.com/projects/_/buckets/${each.key}"
  location  = each.value
  tag_value = google_tags_tag_value.no_access.id
}

resource "google_tags_location_tag_binding" "no_access_gke_clusters" {
  for_each = local.no_access_gke_clusters

  parent    = "//container.googleapis.com/projects/${data.google_project.current.number}/locations/${each.value}/clusters/${each.key}"
  location  = each.value
  tag_value = google_tags_tag_value.no_access.id
}

resource "google_tags_tag_binding" "no_access_secrets" {
  for_each = local.no_access_secrets

  parent    = "//secretmanager.googleapis.com/projects/${data.google_project.current.number}/secrets/${each.value}"
  tag_value = google_tags_tag_value.no_access.id
}

# --- IAM Deny Policy ---

resource "google_iam_deny_policy" "beam_test_runner_guardrail" {
  parent       = urlencode("cloudresourcemanager.googleapis.com/projects/${data.google_project.current.number}")
  name         = "beam-test-runner-guardrail"
  display_name = "Beam test runner isolation guardrail"

  # Rule 1: Unconditional IAM and VM SSH-metadata privilege-escalation guardrail.
  # Does not deny iam.googleapis.com/serviceAccounts.actAs because beam-test-runner
  # needs scoped actAs on the default Compute Engine test worker SA.
  # Note: If a stripped-down allows-impersonation SA is later re-enabled for
  # impersonation tests, exempt that SA with a denial_condition tag check.
  rules {
    description = "Prevent IAM mutations, key creation, token impersonation, and SSH metadata injection."
    deny_rule {
      denied_principals = local.deny_policy_principals
      denied_permissions = [
        "cloudresourcemanager.googleapis.com/projects.setIamPolicy",
        "compute.googleapis.com/instances.setMetadata",
        "compute.googleapis.com/projects.setCommonInstanceMetadata",
        "iam.googleapis.com/roles.create",
        "iam.googleapis.com/roles.delete",
        "iam.googleapis.com/roles.undelete",
        "iam.googleapis.com/roles.update",
        "iam.googleapis.com/serviceAccountKeys.create",
        "iam.googleapis.com/serviceAccountKeys.delete",
        "iam.googleapis.com/serviceAccountKeys.update",
        "iam.googleapis.com/serviceAccountKeys.upload",
        "iam.googleapis.com/serviceAccounts.create",
        "iam.googleapis.com/serviceAccounts.delete",
        "iam.googleapis.com/serviceAccounts.disable",
        "iam.googleapis.com/serviceAccounts.enable",
        "iam.googleapis.com/serviceAccounts.getAccessToken",
        "iam.googleapis.com/serviceAccounts.getOpenIdToken",
        "iam.googleapis.com/serviceAccounts.setIamPolicy",
        "iam.googleapis.com/serviceAccounts.signBlob",
        "iam.googleapis.com/serviceAccounts.signJwt",
        "iam.googleapis.com/serviceAccounts.update",
      ]
    }
  }

  # Rule 2: Block writes, deletes, and IAM mutations on write-restricted release
  # buckets and Artifact Registry repositories (reads/pulls remain permitted).
  rules {
    description = "Deny writes, deletes, and IAM changes on write-restricted GCS buckets and AR repositories."
    deny_rule {
      denied_principals = local.deny_policy_principals
      denied_permissions = [
        "artifactregistry.googleapis.com/files.delete",
        "artifactregistry.googleapis.com/files.update",
        "artifactregistry.googleapis.com/files.upload",
        "artifactregistry.googleapis.com/packages.delete",
        "artifactregistry.googleapis.com/packages.update",
        "artifactregistry.googleapis.com/repositories.create",
        "artifactregistry.googleapis.com/repositories.delete",
        "artifactregistry.googleapis.com/repositories.deleteArtifacts",
        "artifactregistry.googleapis.com/repositories.setIamPolicy",
        "artifactregistry.googleapis.com/repositories.update",
        "artifactregistry.googleapis.com/repositories.uploadArtifacts",
        "artifactregistry.googleapis.com/rules.create",
        "artifactregistry.googleapis.com/rules.delete",
        "artifactregistry.googleapis.com/rules.update",
        "artifactregistry.googleapis.com/tags.create",
        "artifactregistry.googleapis.com/tags.delete",
        "artifactregistry.googleapis.com/tags.update",
        "artifactregistry.googleapis.com/versions.delete",
        "artifactregistry.googleapis.com/versions.update",
        "storage.googleapis.com/buckets.delete",
        "storage.googleapis.com/buckets.setIamPolicy",
        "storage.googleapis.com/buckets.update",
        "storage.googleapis.com/objects.create",
        "storage.googleapis.com/objects.delete",
        "storage.googleapis.com/objects.setIamPolicy",
        "storage.googleapis.com/objects.update",
      ]
      denial_condition {
        title       = "beam-runner-access-write-restricted"
        description = "Applies to resources tagged beam-runner-access=write-restricted."
        expression  = "resource.matchTagId('${google_tags_tag_key.beam_runner_access.id}', '${google_tags_tag_value.write_restricted.id}')"
      }
    }
  }

  # Rule 3: Block reads and mutations on Terraform state buckets, sensitive
  # secrets, and ARC GKE clusters. Note: GKE cluster permissions enforce the
  # Cluster API layer; Kubernetes API access is separately prevented by not
  # granting project-level roles/container.developer to beam-test-runner.
  rules {
    description = "Deny read and write access to no-access state buckets, secrets, and ARC GKE clusters."
    deny_rule {
      denied_principals = local.deny_policy_principals
      denied_permissions = [
        "container.googleapis.com/clusters.connect",
        "container.googleapis.com/clusters.delete",
        "container.googleapis.com/clusters.get",
        "container.googleapis.com/clusters.getCredentials",
        "container.googleapis.com/clusters.update",
        "secretmanager.googleapis.com/secrets.delete",
        "secretmanager.googleapis.com/secrets.get",
        "secretmanager.googleapis.com/secrets.getIamPolicy",
        "secretmanager.googleapis.com/secrets.setIamPolicy",
        "secretmanager.googleapis.com/secrets.update",
        "secretmanager.googleapis.com/versions.access",
        "secretmanager.googleapis.com/versions.add",
        "secretmanager.googleapis.com/versions.destroy",
        "secretmanager.googleapis.com/versions.disable",
        "secretmanager.googleapis.com/versions.enable",
        "secretmanager.googleapis.com/versions.get",
        "secretmanager.googleapis.com/versions.list",
        "storage.googleapis.com/buckets.delete",
        "storage.googleapis.com/buckets.get",
        "storage.googleapis.com/buckets.getIamPolicy",
        "storage.googleapis.com/buckets.setIamPolicy",
        "storage.googleapis.com/buckets.update",
        "storage.googleapis.com/objects.create",
        "storage.googleapis.com/objects.delete",
        "storage.googleapis.com/objects.get",
        "storage.googleapis.com/objects.list",
        "storage.googleapis.com/objects.setIamPolicy",
        "storage.googleapis.com/objects.update",
      ]
      denial_condition {
        title       = "beam-runner-access-no-access"
        description = "Applies to resources tagged beam-runner-access=no-access."
        expression  = "resource.matchTagId('${google_tags_tag_key.beam_runner_access.id}', '${google_tags_tag_value.no_access.id}')"
      }
    }
  }

  depends_on = [
    google_tags_location_tag_binding.write_restricted_buckets,
    google_tags_location_tag_binding.write_restricted_ar_repos,
    google_tags_location_tag_binding.no_access_buckets,
    google_tags_location_tag_binding.no_access_gke_clusters,
    google_tags_tag_binding.no_access_secrets,
  ]
}
