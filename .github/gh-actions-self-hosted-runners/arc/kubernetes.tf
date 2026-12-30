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
locals {
  all_runner_pools = concat(
    [
      {
        name                 = var.main_runner.name
        namespace            = var.main_runner.namespace
        service_account_name = var.main_runner.service_account_name
        service_account      = var.main_runner.service_account
      }
    ],
    [
      for pool in var.additional_runner_pools : {
        name                 = pool.name
        namespace            = pool.namespace
        service_account_name = pool.service_account_name
        service_account      = pool.service_account
      }
    ],
  )

  # Dedicated runner namespaces managed outside the ARC controller namespace ("arc").
  runner_namespaces = toset([
    for pool in local.all_runner_pools : pool.namespace
    if pool.namespace != "arc"
  ])

  # Deduplicated Kubernetes ServiceAccounts annotated for GKE Workload Identity.
  # Keys are derived strictly from variables so for_each is known at plan time.
  runner_service_accounts_grouped = {
    for pool in local.all_runner_pools :
    "${pool.namespace}/${pool.service_account_name}" => {
      namespace       = pool.namespace
      name            = pool.service_account_name
      service_account = pool.service_account
    }...
    if pool.service_account_name != null && pool.service_account_name != ""
  }
}

resource "kubernetes_namespace_v1" "runner_namespaces" {
  for_each = local.runner_namespaces

  metadata {
    name = each.value
    labels = {
      "beam.apache.org/managed-by" = "terraform"
    }
  }

  depends_on = [helm_release.arc]
}

resource "kubernetes_service_account_v1" "runner_service_accounts" {
  for_each = local.runner_service_accounts_grouped

  automount_service_account_token = false

  metadata {
    name      = each.value[0].name
    namespace = each.value[0].namespace
    annotations = {
      "iam.gke.io/gcp-service-account" = (
        each.value[0].service_account != null
        ? data.google_service_account.pool_service_accounts[each.value[0].service_account].email
        : data.google_service_account.service_account[0].email
      )
    }
  }

  lifecycle {
    precondition {
      condition = length(distinct([
        for entry in each.value : (
          entry.service_account != null
          ? data.google_service_account.pool_service_accounts[entry.service_account].email
          : data.google_service_account.service_account[0].email
        )
      ])) == 1
      error_message = "Pools sharing Kubernetes ServiceAccount ${each.key} must resolve to the same GCP service account."
    }
  }

  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
  ]
}

resource "kubectl_manifest" "arc_deployment" {
  yaml_body          = templatefile("config/arc_deployment.tpl", { organization = var.organization, group = var.runner_group, name = var.main_runner.name, image = var.main_runner.runner_image, labels = var.main_runner.labels, selector = var.main_runner.enable_selector, taint = var.main_runner.enable_taint, enable_release_job_guard = false, service_account_name = var.main_runner.service_account_name, requests = var.main_runner.requests, limits = var.main_runner.limits })
  override_namespace = var.main_runner.namespace
  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
    kubernetes_service_account_v1.runner_service_accounts,
  ]
}
resource "kubectl_manifest" "arc_autoscaler" {
  yaml_body          = templatefile("config/arc_autoscaler.tpl", { name = var.main_runner.name, min_runners = var.main_runner.min_replicas, max_runners = var.main_runner.max_replicas, webhook_scaling = var.main_runner.webhook_scaling, scale_up_adjustment = var.main_runner.scale_up_adjustment })
  override_namespace = var.main_runner.namespace
  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
  ]
}
resource "kubectl_manifest" "arc_webhook_certificate" {
  count              = var.deploy_webhook != "false" ? 1 : 0
  yaml_body          = templatefile("config/arc_certificate.tpl", { ingress_domain = var.ingress_domain })
  override_namespace = "arc"
  depends_on         = [helm_release.arc]
}
resource "kubectl_manifest" "arc_webhook_frontend_config" {
  count              = var.deploy_webhook != "false" ? 1 : 0
  yaml_body          = templatefile("config/arc_frontend_config.tpl", { ssl_policy = google_compute_ssl_policy.actions-runner-ssl-policy[0].name })
  override_namespace = "arc"
  depends_on         = [helm_release.arc]
}


resource "kubectl_manifest" "arc_deployment_additional" {
  for_each = {
    for index, runner_pool in var.additional_runner_pools : runner_pool.name => runner_pool
  }
  yaml_body          = templatefile("config/arc_deployment.tpl", { organization = var.organization, group = var.runner_group, name = each.value.name, image = each.value.runner_image, labels = each.value.labels, selector = each.value.enable_selector, taint = each.value.enable_taint, enable_release_job_guard = each.value.enable_release_job_guard, service_account_name = each.value.service_account_name, requests = each.value.requests, limits = each.value.limits })
  override_namespace = each.value.namespace
  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
    kubernetes_service_account_v1.runner_service_accounts,
  ]
}
resource "kubectl_manifest" "arc_autoscaler_additional" {
  for_each = {
    for index, runner_pool in var.additional_runner_pools : runner_pool.name => runner_pool
  }
  yaml_body          = templatefile("config/arc_autoscaler.tpl", { name = each.value.name, min_runners = each.value.min_replicas, max_runners = each.value.max_replicas, webhook_scaling = each.value.webhook_scaling, scale_up_adjustment = each.value.scale_up_adjustment })
  override_namespace = each.value.namespace
  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
  ]
}

# Isolate the ARC controller and GitHub webhook server in namespace "arc" from
# all pods in other workload namespaces (e.g. arc-test-runners,
# arc-release-runners) while still allowing intra-namespace traffic,
# kube-system (konnectivity-agent / GKE control-plane admission webhooks), and
# external GCE Load Balancer webhook/health-check traffic.
resource "kubernetes_network_policy_v1" "arc_controller_isolation" {
  count = var.enable_network_policy ? 1 : 0

  metadata {
    name      = "arc-controller-ingress-isolation"
    namespace = "arc"
  }

  spec {
    pod_selector {}
    policy_types = ["Ingress"]

    ingress {
      from {
        pod_selector {}
      }
      from {
        namespace_selector {
          match_labels = {
            "kubernetes.io/metadata.name" = "kube-system"
          }
        }
      }
      from {
        ip_block {
          cidr   = "0.0.0.0/0"
          except = [google_container_cluster.actions-runner-gke.cluster_ipv4_cidr]
        }
      }
    }
  }

  depends_on = [helm_release.arc]
}

# Isolate dedicated runner namespaces (arc-test-runners, arc-release-runners):
# - Default-deny all ingress (no pod-to-pod access to/between runners).
# - Egress allows kube-dns, GCE/GKE Workload Identity metadata endpoints
#   (169.254.169.254:80 and Calico gke-metadata-server 169.254.169.252:988),
#   and external/GCP/peer-VPC endpoints while blocking cluster Pod/Service and
#   GKE node subnetwork CIDRs.
resource "kubernetes_network_policy_v1" "runner_namespace_isolation" {
  for_each = var.enable_network_policy ? local.runner_namespaces : toset([])

  metadata {
    name      = "runner-namespace-isolation"
    namespace = each.value
  }

  spec {
    pod_selector {}
    policy_types = ["Ingress", "Egress"]

    egress {
      to {
        namespace_selector {
          match_labels = {
            "kubernetes.io/metadata.name" = "kube-system"
          }
        }
        pod_selector {
          match_labels = {
            "k8s-app" = "kube-dns"
          }
        }
      }
      ports {
        protocol = "UDP"
        port     = "53"
      }
      ports {
        protocol = "TCP"
        port     = "53"
      }
    }

    egress {
      to {
        ip_block {
          cidr = "169.254.169.254/32"
        }
      }
      ports {
        protocol = "TCP"
        port     = "80"
      }
    }

    egress {
      to {
        ip_block {
          cidr = "169.254.169.252/32"
        }
      }
      ports {
        protocol = "TCP"
        port     = "988"
      }
    }

    egress {
      to {
        ip_block {
          cidr = "0.0.0.0/0"
          except = compact(distinct([
            google_container_cluster.actions-runner-gke.cluster_ipv4_cidr,
            google_container_cluster.actions-runner-gke.services_ipv4_cidr,
            google_compute_subnetwork.actions-runner-subnetwork.ip_cidr_range,
            "169.254.0.0/16",
          ]))
        }
      }
    }
  }

  depends_on = [kubernetes_namespace_v1.runner_namespaces]
}
