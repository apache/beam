/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Bind minimally permissive IAM roles to the service account.
// On apache-beam-testing, roles are sourced from infra/iam/users.yml and
// intersected with canonical_allowed_roles so shared SAs (e.g.,
// beam-github-actions) never leak unrelated CI/admin roles into GKE state.
// Other projects fall back to the least-privilege GKE default_roles below.
// See https://cloud.google.com/kubernetes-engine/docs/how-to/hardening-your-cluster#use_least_privilege_sa
module "sa_roles" {
  source     = "../../../../infra/iam/sa_roles"
  project_id = var.project

  service_accounts = {
    gke_node = {
      account_id = var.service_account_id
      default_roles = [
        "roles/artifactregistry.reader",
        "roles/container.defaultNodeServiceAccount",
      ]
    }
  }

  # Permit both legacy GKE node/telemetry roles currently in users.yml and
  # consolidated roles/container.defaultNodeServiceAccount during migration,
  # while excluding unrelated CI/admin roles on shared SAs.
  canonical_allowed_roles = {
    gke_node = [
      "roles/artifactregistry.reader",
      "roles/autoscaling.metricsWriter",
      "roles/container.defaultNodeServiceAccount",
      "roles/container.nodeServiceAccount",
      "roles/logging.logWriter",
      "roles/monitoring.metricWriter",
      "roles/monitoring.viewer",
      "roles/stackdriver.resourceMetadata.writer",
    ]
  }
}

resource "google_project_iam_member" "assign_gke_iam" {
  for_each = module.sa_roles.roles["gke_node"]
  member   = "serviceAccount:${data.google_service_account.default.email}"
  project  = var.project
  role     = each.key
}
