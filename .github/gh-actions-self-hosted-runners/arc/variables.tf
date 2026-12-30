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

variable "project_id" {
    description = "Google Project ID to use for deployment"
    
}
variable "region" {
    description = "Google Region to use for deployment"
}
variable "zone" {
    description = "Google Zone to use for deployment"
}
variable "environment" {
    description = "name of environment"
    default = ""
}
variable "ingress_domain" {
    description = "Domain to use for ingress"
    default = ""
}
variable "state_bucket" {
    description = "State bucket to use for terraform state"
    default = ""
}
variable "organization" {
    description = "Github Organization to use for runners"
}
variable "repository" {
    description = "Respository to attach the runners to"
}
variable "github_app_id_secret_name" {
    description = "Secret Name for Github App ID"
}
variable "github_app_install_id_secret_name" {
    description = "Secret Name for Github App Installation ID"
}
variable "github_private_key_secret_name" {
    description = "Secret Name for Github App Private Key"
}
variable "deploy_webhook" {
    description = "Enable Github Webhook deployment. use this if the Github App has permissions to create webhooks"
    default = "false"
}
variable "existing_vpc_name" {
    description = "Name of existing VPC to use for deployment"
    default = ""
}
variable "existing_ip_name" {
    description = "Name of existing IP to use for ingress"
    default = ""
}
variable "subnetwork_cidr_range" { 
    description = "CIDR range for subnetwork"
    default = "10.128.0.0/20"
  
}
variable "service_account_id" {
    description = "ID of service account to use for deployment. This can be Name, full Email or Fully Qualified Path"
    default = ""
}
variable "runner_group" {
  description = "value for the runner group label"
  default = ""
}
variable "enable_network_policy" {
  description = "Enable Calico NetworkPolicy enforcement on the GKE cluster and apply runner/controller isolation policies."
  type        = bool
  default     = false
  nullable    = false
}
variable "enable_workload_identity" {
  description = "Enable GKE Workload Identity Federation (PROJECT_ID.svc.id.goog) on the cluster."
  type        = bool
  default     = false
  nullable    = false
}

variable "system_pool" {
    description = "Dedicated untainted GKE node pool for cluster system, cert-manager, and ARC controller/webhook pods"
    type = object({
      name = optional(string, "system-pool")
      machine_type = optional(string, "e2-standard-4")
      min_node_count = optional(number, 2)
      max_node_count = optional(number, 4)
      disk_size_gb = optional(number, 100)
      disk_type = optional(string, "pd-balanced")
      # Optional GCP service account (ID, email, or resource name) overriding var.service_account_id.
      service_account = optional(string, null)
      # Always manages GKE node metadata with disable-legacy-endpoints = "true" (which may force node-pool replacement if existing pools carry other metadata); when true, also sets block-project-ssh-keys = "true".
      block_project_ssh_keys = optional(bool, false)
      # Optional GKE workload metadata mode ("GKE_METADATA" or "GCE_METADATA").
      workload_metadata_mode = optional(string, null)
    })
    default = null

    validation {
      condition = var.system_pool == null ? true : (
        var.system_pool.service_account == null ? true : can(regex("^[[:graph:]]+$", var.system_pool.service_account))
      )
      error_message = "system_pool.service_account must be null or a non-empty service account identifier without whitespace."
    }

    validation {
      condition = var.system_pool == null ? true : (
        var.system_pool.workload_metadata_mode == null ? true : contains(["GCE_METADATA", "GKE_METADATA"], var.system_pool.workload_metadata_mode)
      )
      error_message = "system_pool.workload_metadata_mode must be null, \"GCE_METADATA\", or \"GKE_METADATA\"."
    }
}

variable "main_runner" {
    nullable = false
    type = object({
      name = string
      machine_type = optional(string, "e2-standard-2")
      min_node_count = optional(number, 1)
      max_node_count = optional(number, 1)
      min_replicas = optional(number, 1)
      max_replicas = optional(number, 1)
      disk_size_gb = optional(number, 100)
      webhook_scaling = optional(bool, false)
      scale_up_adjustment = optional(number, 0)
      runner_image = string
      labels = optional(list(string), ["self-hosted", "ubuntu-24.04","main"])
      enable_selector = optional(bool, false)
      enable_taint = optional(bool, false)
      # Kubernetes namespace for this pool's RunnerDeployment and HorizontalRunnerAutoscaler.
      namespace = optional(string, "arc")
      # Optional Kubernetes ServiceAccount name (annotated for GKE Workload Identity).
      service_account_name = optional(string, null)
      # Optional GCP service account (ID, email, or resource name) overriding var.service_account_id.
      service_account = optional(string, null)
      # Always manages GKE node metadata with disable-legacy-endpoints = "true" (which may force node-pool replacement if existing pools carry other metadata); when true, also sets block-project-ssh-keys = "true".
      block_project_ssh_keys = optional(bool, false)
      # Optional GKE workload metadata mode ("GKE_METADATA" or "GCE_METADATA").
      workload_metadata_mode = optional(string, null)
      requests = optional(object({
        cpu = string
        memory = string
        }), { cpu = "500m",
              memory = "500Mi" 
        })
      limits = optional(object({
        cpu = optional(string)
        memory = optional(string)
        }), {
            cpu = "",
            memory = ""
        })
    })

    validation {
      condition = var.main_runner.runner_image != null ? (
        can(regex("^[a-zA-Z0-9][a-zA-Z0-9._:/-]*[a-zA-Z0-9]@sha256:[0-9a-f]{64}$", var.main_runner.runner_image)) &&
        !can(regex(":[^/@]*@sha256:", var.main_runner.runner_image))
      ) : false
      error_message = "main_runner.runner_image must be pinned to an immutable @sha256 digest without surrounding whitespace, :latest, or mutable tags."
    }

    validation {
      condition = var.main_runner.service_account == null ? true : can(regex("^[[:graph:]]+$", var.main_runner.service_account))
      error_message = "main_runner.service_account must be null or a non-empty service account identifier without whitespace."
    }

    validation {
      condition = var.main_runner.namespace != null && length(var.main_runner.namespace) <= 63 && can(regex("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$", var.main_runner.namespace))
      error_message = "main_runner.namespace must be a valid Kubernetes DNS label (lowercase alphanumeric and '-', up to 63 chars)."
    }

    validation {
      condition = var.main_runner.service_account_name == null ? true : (length(var.main_runner.service_account_name) <= 253 && can(regex("^[a-z0-9]([-.a-z0-9]*[a-z0-9])?$", var.main_runner.service_account_name)))
      error_message = "main_runner.service_account_name must be null or a valid Kubernetes ServiceAccount name."
    }

    validation {
      condition = var.main_runner.workload_metadata_mode == null ? true : contains(["GCE_METADATA", "GKE_METADATA"], var.main_runner.workload_metadata_mode)
      error_message = "main_runner.workload_metadata_mode must be null, \"GCE_METADATA\", or \"GKE_METADATA\"."
    }
}
variable "additional_runner_pools" {
    nullable = false
    type = list(object({
      name = string
      machine_type = optional(string, "e2-standard-2")
      min_node_count = optional(number, 1)
      max_node_count = optional(number, 1)
      min_replicas = optional(number, 1)
      max_replicas = optional(number, 1)
      disk_size_gb = optional(number, 100)
      webhook_scaling = optional(bool, false)
      scale_up_adjustment = optional(number, 0)
      runner_image = string
      labels = optional(list(string), ["self-hosted", "ubuntu-24.04","changeme"])
      # Injects BEAM_ENABLE_RELEASE_JOB_GUARD="true" for ARC's
      # /etc/arc/hooks/job-started.d/00-beam-release-job-guard drop-in hook.
      # Only enable when runner_image is a beam-arc-runner image that bakes in
      # /etc/arc/hooks/job-started.d/00-beam-release-job-guard and
      # /opt/beam/release-job-guard.sh; images without the drop-in hook will
      # ignore BEAM_ENABLE_RELEASE_JOB_GUARD.
      enable_release_job_guard = optional(bool, false)
      enable_selector = optional(bool, true)
      enable_taint = optional(bool, true)
      # Kubernetes namespace for this pool's RunnerDeployment and HorizontalRunnerAutoscaler.
      namespace = optional(string, "arc")
      # Optional Kubernetes ServiceAccount name (annotated for GKE Workload Identity).
      service_account_name = optional(string, null)
      # Optional GCP service account (ID, email, or resource name) overriding var.service_account_id.
      service_account = optional(string, null)
      # Always manages GKE node metadata with disable-legacy-endpoints = "true" (which may force node-pool replacement if existing pools carry other metadata); when true, also sets block-project-ssh-keys = "true".
      block_project_ssh_keys = optional(bool, false)
      # Optional GKE workload metadata mode ("GKE_METADATA" or "GCE_METADATA").
      workload_metadata_mode = optional(string, null)
      requests = optional(object({
        cpu = string
        memory = string
        }), { cpu = "500m",
              memory = "500Mi" 
        })
      limits = optional(object({
        cpu = optional(string)
        memory = optional(string)
        }), {
            cpu = "",
            memory = ""
        })
    }))
    default = []

    validation {
      condition = alltrue([
        for pool in var.additional_runner_pools :
        pool == null ? false : (
          pool.runner_image != null ? (
            can(regex("^[a-zA-Z0-9][a-zA-Z0-9._:/-]*[a-zA-Z0-9]@sha256:[0-9a-f]{64}$", pool.runner_image)) &&
            !can(regex(":[^/@]*@sha256:", pool.runner_image))
          ) : false
        )
      ])
      error_message = "additional_runner_pools[*].runner_image must be pinned to an immutable @sha256 digest without surrounding whitespace, :latest, or mutable tags."
    }

    validation {
      condition = alltrue([
        for pool in var.additional_runner_pools :
        pool == null ? false : (
          pool.enable_release_job_guard != true ? true : (
            pool.runner_image != null ? (
              trimspace(pool.runner_image) != "" &&
              !startswith(lower(trimspace(pool.runner_image)), "ghcr.io/actions-runner-controller/")
            ) : false
          )
        )
      ])
      error_message = "enable_release_job_guard requires a custom beam-arc-runner image containing /etc/arc/hooks/job-started.d/00-beam-release-job-guard and /opt/beam/release-job-guard.sh (cannot be used with an empty image or an upstream ghcr.io/actions-runner-controller/ image)."
    }

    validation {
      condition = alltrue([
        for pool in var.additional_runner_pools :
        pool == null ? false : (
          pool.service_account == null ? true : can(regex("^[[:graph:]]+$", pool.service_account))
        )
      ])
      error_message = "additional_runner_pools[*].service_account must be null or a non-empty service account identifier without whitespace."
    }

    validation {
      condition = alltrue([
        for pool in var.additional_runner_pools :
        pool == null ? false : (
          pool.namespace != null && length(pool.namespace) <= 63 && can(regex("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$", pool.namespace))
        )
      ])
      error_message = "additional_runner_pools[*].namespace must be a valid Kubernetes DNS label (lowercase alphanumeric and '-', up to 63 chars)."
    }

    validation {
      condition = alltrue([
        for pool in var.additional_runner_pools :
        pool == null ? false : (
          pool.service_account_name == null ? true : (length(pool.service_account_name) <= 253 && can(regex("^[a-z0-9]([-.a-z0-9]*[a-z0-9])?$", pool.service_account_name)))
        )
      ])
      error_message = "additional_runner_pools[*].service_account_name must be null or a valid Kubernetes ServiceAccount name."
    }

    validation {
      condition = alltrue([
        for pool in var.additional_runner_pools :
        pool == null ? false : (
          pool.workload_metadata_mode == null ? true : contains(["GCE_METADATA", "GKE_METADATA"], pool.workload_metadata_mode)
        )
      ])
      error_message = "additional_runner_pools[*].workload_metadata_mode must be null, \"GCE_METADATA\", or \"GKE_METADATA\"."
    }
}