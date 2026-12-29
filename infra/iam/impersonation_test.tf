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

# Isolated, least-privilege service accounts and staging bucket for Dataflow
# service account impersonation integration tests. Managed separately from
# users.yml so Terraform can enforce resource-level IAM and Resource Manager
# tag bindings.

locals {
  impersonation_test_bucket = "${var.project_id}-impersonation-test"

  impersonation_accounts = {
    caller = google_service_account.beam_impersonation_test.member
    worker = google_service_account.beam_impersonation_worker.member
  }

  impersonation_bucket_roles = {
    caller_object_user = {
      member = google_service_account.beam_impersonation_test.member
      role   = "roles/storage.objectUser"
    }
    caller_bucket_reader = {
      member = google_service_account.beam_impersonation_test.member
      role   = "roles/storage.legacyBucketReader"
    }
    worker_object_user = {
      member = google_service_account.beam_impersonation_worker.member
      role   = "roles/storage.objectUser"
    }
    worker_bucket_reader = {
      member = google_service_account.beam_impersonation_worker.member
      role   = "roles/storage.legacyBucketReader"
    }
  }
}

resource "google_service_account" "beam_impersonation_test" {
  project      = var.project_id
  account_id   = "beam-impersonation-test"
  display_name = "Beam Impersonation Test Caller"
  description  = "Least-privilege service account impersonated by beam-test-runner during Dataflow impersonation integration tests."
}

resource "google_service_account" "beam_impersonation_worker" {
  project      = var.project_id
  account_id   = "beam-impersonation-worker"
  display_name = "Beam Impersonation Test Worker"
  description  = "Least-privilege Dataflow worker service account used exclusively by Dataflow impersonation integration tests."
}

resource "google_storage_bucket" "beam_impersonation_test" {
  project                     = var.project_id
  name                        = local.impersonation_test_bucket
  location                    = "US"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }
}

# Tagged no-access (and excluded from beam-test-runner's project-level storage
# grant) so beam-test-runner can only touch this bucket by impersonating
# beam-impersonation-test.
resource "google_tags_location_tag_binding" "impersonation_test_bucket_no_access" {
  parent    = "//storage.googleapis.com/projects/_/buckets/${google_storage_bucket.beam_impersonation_test.name}"
  location  = "us"
  tag_value = google_tags_tag_value.no_access.id
}

# Tagged impersonatable so the organization-managed IAM Deny Policy can permit
# iam.googleapis.com/serviceAccounts.getAccessToken solely on this account while
# denying impersonation of all other service accounts.
resource "google_tags_tag_binding" "impersonation_test_sa" {
  parent    = "//iam.googleapis.com/projects/${data.google_project.current.number}/serviceAccounts/${google_service_account.beam_impersonation_test.unique_id}"
  tag_value = google_tags_tag_value.impersonatable.id
}

resource "google_service_account_iam_member" "test_runner_impersonate_test_sa" {
  service_account_id = google_service_account.beam_impersonation_test.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.beam_test_runner.member
}

resource "google_project_iam_member" "impersonation_test_project_roles" {
  for_each = toset([
    "roles/dataflow.developer",
    "roles/serviceusage.serviceUsageConsumer",
  ])

  project = var.project_id
  role    = each.value
  member  = google_service_account.beam_impersonation_test.member
}

resource "google_service_account_iam_member" "impersonation_test_act_as_worker" {
  service_account_id = google_service_account.beam_impersonation_worker.name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.beam_impersonation_test.member
}

resource "google_project_iam_member" "impersonation_worker_role" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = google_service_account.beam_impersonation_worker.member
}

resource "google_artifact_registry_repository_iam_member" "impersonation_worker_ar_reader" {
  for_each = {
    "us/us.gcr.io" = { location = "us", repository = "us.gcr.io" }
    "us/gcr.io"    = { location = "us", repository = "gcr.io" }
  }

  project    = var.project_id
  location   = each.value.location
  repository = each.value.repository
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.beam_impersonation_worker.member
}

resource "google_storage_bucket_iam_member" "impersonation_test_bucket_access" {
  for_each = local.impersonation_bucket_roles

  bucket = google_storage_bucket.beam_impersonation_test.name
  role   = each.value.role
  member = each.value.member
}

# Python wordcount_it_test writes --output shards under the shared IT scratch
# bucket (from beam-impersonation-worker) while keeping temp_location and
# staging_location in beam_impersonation_test. Both accounts need objectUser
# until the follow-up test-cutover PR redirects --output into
# beam_impersonation_test: unittest doCleanups() calls FileSystems.delete(),
# which re-uses FileSystems._pipeline_options (retaining
# impersonate_service_account after auth._Credentials._credentials_init is
# reset) and therefore deletes shards as beam-impersonation-test.
resource "google_storage_bucket_iam_member" "impersonation_shared_it_output" {
  for_each = local.impersonation_accounts

  bucket = "temp-storage-for-end-to-end-tests"
  role   = "roles/storage.objectUser"
  member = each.value
}
