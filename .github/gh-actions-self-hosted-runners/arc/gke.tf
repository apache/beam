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
resource "google_container_cluster" "actions-runner-gke" {
  name                     = "${var.environment}-actions-runner-gke"
  project                  = var.project_id
  location                 = var.zone
  initial_node_count       = 1
  network                  = data.google_compute_network.actions-runner-network.id
  subnetwork               = google_compute_subnetwork.actions-runner-subnetwork.id
  remove_default_node_pool = true

  addons_config {
    network_policy_config {
      disabled = !var.enable_network_policy
    }
  }

  network_policy {
    enabled  = var.enable_network_policy
    provider = var.enable_network_policy ? "CALICO" : "PROVIDER_UNSPECIFIED"
  }

  dynamic "workload_identity_config" {
    for_each = var.enable_workload_identity ? [1] : []
    content {
      workload_pool = "${var.project_id}.svc.id.goog"
    }
  }
}

resource "google_container_node_pool" "system_pool" {
  count    = var.system_pool != null ? 1 : 0
  name     = var.system_pool.name
  cluster  = google_container_cluster.actions-runner-gke.name
  location = google_container_cluster.actions-runner-gke.location
  autoscaling {
    min_node_count = var.system_pool.min_node_count
    max_node_count = var.system_pool.max_node_count
  }
  initial_node_count = var.system_pool.min_node_count
  management {
    auto_repair  = true
    auto_upgrade = true
  }
  node_config {
    disk_size_gb = var.system_pool.disk_size_gb
    disk_type    = var.system_pool.disk_type
    machine_type = var.system_pool.machine_type
    oauth_scopes = [
      "https://www.googleapis.com/auth/cloud-platform"
    ]
    # Changing service_account or metadata forces a GKE node pool replacement (-/+).
    # Because system_pool uses a static name without create_before_destroy,
    # replacing it while runner pools are tainted performs a destroy-before-create
    # outage of the sole untainted node pool (evicting cluster system pods,
    # cert-manager, and the ARC controller/webhook) and requires a planned
    # maintenance window or a temporary untainted pool during cutover.
    metadata = merge(
      {
        "disable-legacy-endpoints" = "true"
      },
      var.system_pool.block_project_ssh_keys == true ? {
        "block-project-ssh-keys" = "true"
      } : {},
    )
    service_account = var.system_pool.service_account != null ? data.google_service_account.pool_service_accounts[var.system_pool.service_account].email : data.google_service_account.service_account[0].email
    tags            = ["actions-runner-pool"]

    dynamic "workload_metadata_config" {
      for_each = var.system_pool.workload_metadata_mode != null ? [var.system_pool.workload_metadata_mode] : []
      content {
        mode = workload_metadata_config.value
      }
    }
  }
  lifecycle {
    ignore_changes = [
      initial_node_count,
      node_config[0].resource_labels,
    ]
    precondition {
      condition     = var.system_pool.workload_metadata_mode != "GKE_METADATA" || var.enable_workload_identity
      error_message = "enable_workload_identity must be true when system_pool.workload_metadata_mode is \"GKE_METADATA\"."
    }
  }
}

resource "google_container_node_pool" "main-actions-runner-pool" {
  name       = var.main_runner.name
  cluster    = google_container_cluster.actions-runner-gke.name
  location   = google_container_cluster.actions-runner-gke.location
  autoscaling {
    min_node_count = var.main_runner.min_node_count
    max_node_count = var.main_runner.max_node_count
   }
   initial_node_count = var.main_runner.min_node_count
  management {
    auto_repair  = "true"
    auto_upgrade = "true"
   }
  node_config {
    disk_size_gb = var.main_runner.disk_size_gb
    machine_type = var.main_runner.machine_type
    oauth_scopes = [
      "https://www.googleapis.com/auth/cloud-platform"
    ]
    # Changing service_account or metadata forces a GKE node pool replacement (-/+).
    metadata = merge(
      {
        "disable-legacy-endpoints" = "true"
      },
      var.main_runner.block_project_ssh_keys == true ? {
        "block-project-ssh-keys" = "true"
      } : {},
    )
    service_account = var.main_runner.service_account != null ? data.google_service_account.pool_service_accounts[var.main_runner.service_account].email : data.google_service_account.service_account[0].email
    tags = ["actions-runner-pool"]
    labels = {
      "runner-pool" = var.main_runner.name
    }

    dynamic "taint" {
      for_each = var.main_runner.enable_taint == true ? [1] : []
      content {
        key    = "runner-pool"
        value  = var.main_runner.name
        effect = "NO_SCHEDULE"
      }
    }

    dynamic "workload_metadata_config" {
      for_each = var.main_runner.workload_metadata_mode != null ? [var.main_runner.workload_metadata_mode] : []
      content {
        mode = workload_metadata_config.value
      }
    }
   }
  lifecycle {
    ignore_changes = [
      initial_node_count,
      node_config[0].resource_labels,
    ]
    precondition {
      condition     = var.main_runner.enable_taint != true || var.system_pool != null
      error_message = "system_pool must be configured when main_runner.enable_taint is true so cluster system, cert-manager, and ARC pods have untainted nodes."
    }
    precondition {
      condition     = var.main_runner.workload_metadata_mode != "GKE_METADATA" || var.enable_workload_identity
      error_message = "enable_workload_identity must be true when main_runner.workload_metadata_mode is \"GKE_METADATA\"."
    }
  }
}

resource "google_container_node_pool" "additional_runner_pools" {
  for_each = {
    for index, runner_pool in var.additional_runner_pools : runner_pool.name => runner_pool
  }

  name       = each.value.name
  cluster    = google_container_cluster.actions-runner-gke.name
  location   = google_container_cluster.actions-runner-gke.location
  autoscaling {
    min_node_count = each.value.min_node_count
    max_node_count = each.value.max_node_count
   }
   initial_node_count = each.value.min_node_count
  management {
    auto_repair  = "true"
    auto_upgrade = "true"
   }
  node_config {
    disk_size_gb = each.value.disk_size_gb
    machine_type    = each.value.machine_type
    oauth_scopes = [
      "https://www.googleapis.com/auth/cloud-platform"
    ]
    # Changing service_account or metadata forces a GKE node pool replacement (-/+).
    metadata = merge(
      {
        "disable-legacy-endpoints" = "true"
      },
      each.value.block_project_ssh_keys == true ? {
        "block-project-ssh-keys" = "true"
      } : {},
    )
    service_account = each.value.service_account != null ? data.google_service_account.pool_service_accounts[each.value.service_account].email : data.google_service_account.service_account[0].email
    tags = ["actions-runner-pool"]
    labels = {
      "runner-pool" = each.value.name
    }
   
    dynamic "taint" {
      for_each = each.value.enable_taint == true ? [1] : []
      content {
        key    = "runner-pool"
        value  = each.value.name
        effect = "NO_SCHEDULE"
        }
      }

    dynamic "workload_metadata_config" {
      for_each = each.value.workload_metadata_mode != null ? [each.value.workload_metadata_mode] : []
      content {
        mode = workload_metadata_config.value
      }
    }
    }
  lifecycle {
    ignore_changes = [
      initial_node_count,
      node_config[0].resource_labels,
    ]
    precondition {
      condition     = each.value.workload_metadata_mode != "GKE_METADATA" || var.enable_workload_identity
      error_message = "enable_workload_identity must be true when additional_runner_pools[*].workload_metadata_mode is \"GKE_METADATA\"."
    }
  }
}


resource "google_compute_global_address" "actions-runner-ip" {
  count = var.deploy_webhook == "true" && var.existing_ip_name == "" ? 1 : 0
  name  = "${var.environment}-actions-runner-ip"
}

data "google_compute_global_address" "actions-runner-ip" {
  count = var.deploy_webhook == "true" ? 1 : 0
  name  = var.existing_ip_name == "" ? google_compute_global_address.actions-runner-ip[0].name : var.existing_ip_name
}

resource "google_compute_ssl_policy" "actions-runner-ssl-policy" {
  count           = var.deploy_webhook != "false" ? 1 : 0
  name            = "${var.environment}-actions-runner-ssl-policy"
  profile         = "MODERN"
  min_tls_version = "TLS_1_2"
}

locals {
  pool_service_account_overrides = toset(compact(concat(
    var.system_pool != null ? [var.system_pool.service_account] : [],
    [var.main_runner.service_account],
    [for pool in var.additional_runner_pools : pool.service_account],
  )))

  # Use a ternary for system_pool because HCL2 && does not short-circuit.
  uses_default_service_account = (
    (var.system_pool != null ? var.system_pool.service_account == null : false) ||
    var.main_runner.service_account == null ||
    anytrue([for pool in var.additional_runner_pools : pool.service_account == null])
  )
}

data "google_service_account" "service_account" {
  count      = local.uses_default_service_account ? 1 : 0
  account_id = var.service_account_id

  lifecycle {
    precondition {
      condition     = var.service_account_id != null ? can(regex("^[[:graph:]]+$", var.service_account_id)) : false
      error_message = "service_account_id must be a non-empty service account identifier without whitespace when any pool omits service_account."
    }
  }
}

data "google_service_account" "pool_service_accounts" {
  for_each   = local.pool_service_account_overrides
  account_id = each.value
}