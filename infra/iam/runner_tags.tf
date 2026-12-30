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

# Resource Manager tags and bindings classifying protected release and
# infrastructure resources for a project-level GCP IAM Deny Policy guardrail.
#
# GCP IAM Deny Policy denialCondition does not support resource.name; it only
# supports Resource Manager tags (resource.matchTag / resource.matchTagId).
# Because roles/iam.denyAdmin can only be granted at the GCP organization level
# (not the project level), the google_iam_deny_policy resource itself cannot be
# applied by project owners and is managed separately outside this module.
# Keeping the tags and bindings here lets new protected resources be tagged in
# Terraform without modifying the organization-managed deny policy.

locals {
  write_restricted_buckets = {
    "beam-python-nightly-snapshots" = "us"
    "beam-wheels-staging"           = "us-central1"
  }

  write_restricted_ar_repos = {
    "us/gcr.io"                       = { location = "us", repository = "gcr.io" }
    "us-central1/beam-github-actions" = { location = "us-central1", repository = "beam-github-actions" }
    # Empty Python repository with no runner SA bindings in runner_service_accounts.tf;
    # tagged write-restricted to protect against writes without granting either SA access
    # unless a workflow adopts it.
    "us-central1/beam-postrelease-sdk" = { location = "us-central1", repository = "beam-postrelease-sdk" }
  }

  no_access_buckets = {
    "beam-arc-state"                            = "us"
    "beam-terraform-infra-state"                = "us"
    "github-actions-self-hosted-tfstate"        = "us"
    "artifacts.apache-beam-testing.appspot.com" = "us"
    "beam-sec-analytics-and-logging"            = "us"
    "b507e468-52e9-4e72-83e5-ecbf563eda12"      = "us"
  }

  no_access_gke_clusters = {
    "beam-prod-actions-runner-gke" = "us-central1-b"
    "dev-actions-runner-gke"       = "us-central1-b"
    "metrics"                      = "us-central1-a"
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

resource "google_tags_tag_value" "impersonatable" {
  parent      = google_tags_tag_key.beam_runner_access.id
  short_name  = "impersonatable"
  description = "Minimal-privilege test service accounts that beam-test-runner may impersonate for integration tests."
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

  parent    = "//artifactregistry.googleapis.com/projects/${data.google_project.current.number}/locations/${each.value.location}/repositories/${each.value.repository}"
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

  # GCP canonicalizes GKE cluster tag-binding parents using the project ID
  # (rather than project number); using var.project_id avoids a ForceNew permadiff.
  parent    = "//container.googleapis.com/projects/${var.project_id}/locations/${each.value}/clusters/${each.key}"
  location  = each.value
  tag_value = google_tags_tag_value.no_access.id
}

resource "google_tags_tag_binding" "no_access_secrets" {
  for_each = local.no_access_secrets

  parent    = "//secretmanager.googleapis.com/projects/${data.google_project.current.number}/secrets/${each.value}"
  tag_value = google_tags_tag_value.no_access.id
}

# --- Outputs for referencing these tags in an org-managed IAM Deny Policy ---

output "runner_access_tag_key" {
  description = "Resource Manager tag key ID and namespaced name for beam-runner-access."
  value = {
    id              = google_tags_tag_key.beam_runner_access.id
    namespaced_name = google_tags_tag_key.beam_runner_access.namespaced_name
  }
}

output "runner_access_tag_value_write_restricted" {
  description = "Tag value ID and namespaced name for beam-runner-access=write-restricted."
  value = {
    id              = google_tags_tag_value.write_restricted.id
    namespaced_name = google_tags_tag_value.write_restricted.namespaced_name
  }
}

output "runner_access_tag_value_no_access" {
  description = "Tag value ID and namespaced name for beam-runner-access=no-access."
  value = {
    id              = google_tags_tag_value.no_access.id
    namespaced_name = google_tags_tag_value.no_access.namespaced_name
  }
}

output "runner_access_tag_value_impersonatable" {
  description = "Tag value ID and namespaced name for beam-runner-access=impersonatable."
  value = {
    id              = google_tags_tag_value.impersonatable.id
    namespaced_name = google_tags_tag_value.impersonatable.namespaced_name
  }
}
