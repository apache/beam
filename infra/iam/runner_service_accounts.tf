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

# Dedicated least-privilege GCP service accounts for the ARC GKE runner pools.
# Managed here rather than in users.yml so Terraform can enforce service account
# creation ordering, rich IAM Conditions, and resource-level bindings (GCS,
# Artifact Registry, and service account actAs) cleanly.

data "google_project" "current" {
  project_id = var.project_id
}

locals {
  # Buckets excluded from beam-test-runner's conditional project-level storage role,
  # derived from runner_tags.tf (plus the isolated impersonation test bucket in
  # impersonation_test.tf) so exclusions stay in sync with Resource Manager tags.
  protected_buckets = toset(concat(
    keys(local.write_restricted_buckets),
    keys(local.no_access_buckets),
    [local.impersonation_test_bucket],
  ))

  # Secret Manager name prefixes created/used by Beam integration tests.
  test_secret_prefixes = [
    "HsmGeneratedSecret_",
    "gbekit_",
    "gbek_",
    "gbek-test",
    "xlang_jdbc_test_secret_",
    "yaml_jdbc_sm_it_",
    "jdbcio-test-secret",
  ]

  test_secret_condition = join(" || ", [
    for prefix in local.test_secret_prefixes :
    "resource.name.startsWith('projects/${data.google_project.current.number}/secrets/${prefix}')"
  ])

  # Strictly sorted for deterministic CEL output. Uses De Morgan's form so N
  # buckets take N logical operators (1 '!' + (N - 1) '||') instead of 2N - 1
  # (9 buckets = 9 operators, staying within GCP's 12-operator limit per IAM
  # Condition). startsWith without a trailing '/' stays within the operator
  # budget and conservatively excludes any bucket sharing a protected prefix.
  test_storage_exclude_condition = "!(${join(" || ", [
    for bucket in sort(tolist(local.protected_buckets)) :
    "resource.name.startsWith('projects/_/buckets/${bucket}')"
  ])})"

  # Minimal project-level predefined roles exercised by beam-test-runner suites
  # (seeded from the 90-day IAM Recommender snapshot for beam-github-actions).
  # Intentionally excludes broad admin/editor, project-wide IAM, project/instance
  # metadata write, project-wide Secret Manager/Storage/Artifact Registry/GKE
  # roles, and service account impersonation.
  test_runner_project_roles = toset([
    "roles/aiplatform.user",
    "roles/alloydb.client",
    "roles/automlrecommendations.editor",
    "roles/biglake.editor",
    # Uses dataOwner (rather than dataEditor) for bigquery.datasets.delete so
    # beam_CleanUpGCPResources.yml (stale_bq_datasets_cleaner.sh) can clean up
    # Dataflow worker-created and legacy temporary BigQuery datasets.
    "roles/bigquery.dataOwner",
    "roles/bigquery.readSessionUser",
    "roles/bigquery.user",
    "roles/bigtable.admin",
    "roles/cloudkms.cryptoKeyEncrypterDecrypter",
    "roles/cloudkms.viewer",
    "roles/cloudsql.client",
    "roles/compute.viewer",
    "roles/container.defaultNodeServiceAccount",
    "roles/datacatalog.viewer",
    "roles/dataflow.developer",
    "roles/dataproc.editor",
    "roles/datastore.user",
    "roles/healthcare.dicomEditor",
    "roles/healthcare.dicomStoreAdmin",
    "roles/healthcare.fhirResourceEditor",
    "roles/healthcare.fhirStoreAdmin",
    "roles/healthcare.hl7V2Editor",
    "roles/healthcare.hl7V2StoreAdmin",
    "roles/managedkafka.admin",
    "roles/managedkafka.client",
    "roles/monitoring.viewer",
    "roles/pubsub.editor",
    "roles/serviceusage.serviceUsageConsumer",
    # Required for Spanner instance create/delete integration tests (also a
    # strict superset of roles/spanner.databaseAdmin).
    "roles/spanner.admin",
  ])

  # Zonal clusters managed by master-only release-pool workflows (monthly
  # credential rotation on io-datastores and metrics, plus daily metrics
  # deployment via beam_Publish_BeamMetrics.yml).
  release_managed_gke_clusters = {
    io-datastores = "us-central1-a"
    metrics       = "us-central1-a"
  }

  # Test clusters referenced by setup-k8s-access and stale_k8s_workload_cleaner.sh.
  # metrics (us-central1-a) is intentionally excluded and tagged no-access in
  # runner_tags.tf.
  test_runner_gke_clusters = {
    io-datastores   = { location = "us-central1-a", is_zonal = true }
    kafka-workflows = { location = "us-central1", is_zonal = false }
  }
}

# ------------------------------------------------------------------------------
# Release runner service account (release-runner-2404)
# ------------------------------------------------------------------------------

resource "google_service_account" "beam_release_runner" {
  project      = var.project_id
  account_id   = "beam-release-runner"
  display_name = "Beam Release ARC Runner"
  description  = "Least-privilege GKE node SA for the release-runner-2404 ARC pool (master-only release, snapshot, metrics-deploy, and credential-rotation workflows)."
}

resource "google_project_iam_member" "release_runner_node_baseline" {
  project = var.project_id
  role    = "roles/container.defaultNodeServiceAccount"
  member  = google_service_account.beam_release_runner.member
}

# Allows polling async GKE cluster/node-pool operations during credential rotation
# without adding a resource.type != Cluster fallback on container.clusterAdmin.
resource "google_project_iam_member" "release_runner_gke_operation_viewer" {
  project = var.project_id
  role    = module.beam_roles.role_names["beam_gke_operation_viewer"]
  member  = google_service_account.beam_release_runner.member
}

resource "google_storage_bucket_iam_member" "release_runner_python_nightly_snapshots" {
  bucket = "beam-python-nightly-snapshots"
  role   = "roles/storage.objectUser"
  member = google_service_account.beam_release_runner.member
}

# Uses objectAdmin until UBLA + allUsers:objectViewer is enabled and
# --predefined-acl=publicRead is removed from build_wheels.yml (then narrow to objectUser).
resource "google_storage_bucket_iam_member" "release_runner_wheels_staging" {
  bucket = "beam-wheels-staging"
  role   = "roles/storage.objectAdmin"
  member = google_service_account.beam_release_runner.member
}

# Artifact Registry does not support resource.name in IAM Allow Conditions, so
# grants are scoped directly at the repository level. writer includes reader.
resource "google_artifact_registry_repository_iam_member" "release_runner_ar_writer" {
  for_each = {
    "us/gcr.io"                       = { location = "us", repository = "gcr.io" }
    "us-central1/beam-github-actions" = { location = "us-central1", repository = "beam-github-actions" }
  }

  project    = var.project_id
  location   = each.value.location
  repository = each.value.repository
  role       = "roles/artifactregistry.writer"
  member     = google_service_account.beam_release_runner.member
}

# Strictly scoped to io-datastores and metrics Cluster API operations (never
# beam-prod-actions-runner-gke). Intentionally omits resource.type != Cluster
# so this binding never falls open onto Kubernetes API calls on other clusters;
# in-cluster kubectl permissions required by beam_Publish_BeamMetrics.yml
# (deployment/beamgrafana in the default namespace) must be granted via
# in-cluster Kubernetes RBAC solely inside the metrics cluster before cutover.
resource "google_project_iam_member" "release_runner_gke_cluster_admin" {
  for_each = local.release_managed_gke_clusters

  project = var.project_id
  role    = "roles/container.clusterAdmin"
  member  = google_service_account.beam_release_runner.member

  condition {
    title       = "gke-cluster-${each.key}"
    description = "Restrict container.clusterAdmin strictly to ${each.key} in ${each.value}."
    expression  = "resource.service == 'container.googleapis.com' && resource.type == 'container.googleapis.com/Cluster' && (resource.name == 'projects/${var.project_id}/zones/${each.value}/clusters/${each.key}' || resource.name == 'projects/${var.project_id}/locations/${each.value}/clusters/${each.key}')"
  }
}

# ------------------------------------------------------------------------------
# Test runner service account (main/small/highmem/highmem22-runner-2404)
# ------------------------------------------------------------------------------

resource "google_service_account" "beam_test_runner" {
  project      = var.project_id
  account_id   = "beam-test-runner"
  display_name = "Beam Test ARC Runner"
  description  = "Least-privilege GKE node SA for shared ARC test runner pools (main, small, highmem, highmem22)."
}

resource "google_project_iam_member" "test_runner_project_roles" {
  for_each = local.test_runner_project_roles

  project = var.project_id
  role    = each.value
  member  = google_service_account.beam_test_runner.member
}

# secretmanager.secrets.create is evaluated against the parent project and
# cannot be scoped with resource.name.startsWith; value access and mutations
# are restricted strictly to test_secret_prefixes below.
resource "google_project_iam_member" "test_runner_secret_creator" {
  project = var.project_id
  role    = module.beam_roles.role_names["beam_secret_creator"]
  member  = google_service_account.beam_test_runner.member
}

resource "google_project_iam_member" "test_runner_test_secret_roles" {
  for_each = {
    secretAccessor     = "roles/secretmanager.secretAccessor"
    secretVersionAdder = "roles/secretmanager.secretVersionAdder"
    secretTestEditor   = module.beam_roles.role_names["beam_secret_test_editor"]
  }

  project = var.project_id
  role    = each.value
  member  = google_service_account.beam_test_runner.member

  condition {
    title       = "test-secret-prefixes"
    description = "Restrict secret access, version writes, and cleanup to integration-test secret prefixes."
    expression  = local.test_secret_condition
  }
}

# Tests create and tear down temporary buckets, so storage.admin is granted
# strictly on buckets outside protected_buckets (also tagged via runner_tags.tf
# and impersonation_test.tf for the organization-managed IAM Deny Policy).
resource "google_project_iam_member" "test_runner_storage_non_protected" {
  project = var.project_id
  role    = "roles/storage.admin"
  member  = google_service_account.beam_test_runner.member

  condition {
    title       = "exclude-protected-buckets"
    description = "Exclude release, Terraform state, legacy GCR, and isolated impersonation test buckets from test runner storage access."
    expression  = local.test_storage_exclude_condition
  }
}

# Read-only access to public release/snapshot buckets.
resource "google_storage_bucket_iam_member" "test_runner_release_bucket_reader" {
  for_each = toset([
    "beam-python-nightly-snapshots",
    "beam-wheels-staging",
  ])

  bucket = each.value
  role   = "roles/storage.objectViewer"
  member = google_service_account.beam_test_runner.member
}

# repoAdmin includes artifact/tag deletion needed by us.gcr.io PR cleanup,
# without granting repositories.setIamPolicy or repositories.delete.
resource "google_artifact_registry_repository_iam_member" "test_runner_ar_repo_admin" {
  for_each = {
    "us/us.gcr.io" = { location = "us", repository = "us.gcr.io" }
    "us/beam-temp" = { location = "us", repository = "beam-temp" }
  }

  project    = var.project_id
  location   = each.value.location
  repository = each.value.repository
  role       = "roles/artifactregistry.repoAdmin"
  member     = google_service_account.beam_test_runner.member
}

# Pull-only access for ARC runner images and published SDK/portability images.
resource "google_artifact_registry_repository_iam_member" "test_runner_ar_reader" {
  for_each = {
    "us-central1/beam-github-actions" = { location = "us-central1", repository = "beam-github-actions" }
    "us/gcr.io"                       = { location = "us", repository = "gcr.io" }
  }

  project    = var.project_id
  location   = each.value.location
  repository = each.value.repository
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.beam_test_runner.member
}

# Allows gcloud container clusters get-credentials strictly for the test clusters.
# In-cluster kubectl permissions are intentionally omitted here because GKE IAM
# conditions do not scope Kubernetes API sub-resource checks; grant those via
# in-cluster Kubernetes RBAC solely inside io-datastores and kafka-workflows so
# beam-test-runner never gains kubectl access to beam-prod-actions-runner-gke.
resource "google_project_iam_member" "test_runner_gke_cluster_viewer" {
  for_each = local.test_runner_gke_clusters

  project = var.project_id
  role    = "roles/container.clusterViewer"
  member  = google_service_account.beam_test_runner.member

  condition {
    title       = "gke-cluster-${each.key}"
    description = "Restrict container.clusterViewer strictly to ${each.key} in ${each.value.location}."
    expression = each.value.is_zonal ? (
      "resource.service == 'container.googleapis.com' && resource.type == 'container.googleapis.com/Cluster' && (resource.name == 'projects/${var.project_id}/zones/${each.value.location}/clusters/${each.key}' || resource.name == 'projects/${var.project_id}/locations/${each.value.location}/clusters/${each.key}')"
      ) : (
      "resource.service == 'container.googleapis.com' && resource.type == 'container.googleapis.com/Cluster' && resource.name == 'projects/${var.project_id}/locations/${each.value.location}/clusters/${each.key}'"
    )
  }
}

# Scoped actAs strictly on the default Compute Engine test worker SA (never
# beam-release-runner or project-wide service accounts).
resource "google_service_account_iam_member" "test_runner_act_as_compute_default" {
  service_account_id = "projects/${var.project_id}/serviceAccounts/${data.google_project.current.number}-compute@developer.gserviceaccount.com"
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.beam_test_runner.member
}

# Allow ARC runner pods using GKE Workload Identity in arc-release-runners and
# arc-test-runners to impersonate their dedicated GCP runner service accounts.
resource "google_service_account_iam_member" "release_runner_workload_identity_user" {
  service_account_id = google_service_account.beam_release_runner.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[arc-release-runners/beam-release-runner]"
}

resource "google_service_account_iam_member" "test_runner_workload_identity_user" {
  service_account_id = google_service_account.beam_test_runner.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[arc-test-runners/beam-test-runner]"
}
