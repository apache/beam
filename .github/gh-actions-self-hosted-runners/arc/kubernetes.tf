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
  all_runner_namespaces = concat(
    [var.main_runner.namespace],
    [for pool in var.additional_runner_pools : pool.namespace],
  )

  # Dedicated runner namespaces managed outside the ARC controller namespace ("arc").
  runner_namespaces = toset([
    for ns in local.all_runner_namespaces : ns
    if ns != "arc"
  ])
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

resource "kubectl_manifest" "arc_deployment" {
  yaml_body          = templatefile("config/arc_deployment.tpl", { organization = var.organization, group = var.runner_group, name = var.main_runner.name, image = var.main_runner.runner_image, labels = var.main_runner.labels, selector = var.main_runner.enable_selector, taint = var.main_runner.enable_taint, enable_release_job_guard = false, requests = var.main_runner.requests, limits = var.main_runner.limits })
  override_namespace = var.main_runner.namespace

  lifecycle {
    precondition {
      condition     = !var.enable_network_policy || var.main_runner.namespace != "arc"
      error_message = "main_runner.namespace must be a dedicated runner namespace (not \"arc\") when enable_network_policy is true so runners are isolated from the ARC controller/webhook."
    }
  }

  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
    kubernetes_network_policy_v1.arc_controller_isolation,
    kubernetes_network_policy_v1.arc_webhook_ingress,
    kubernetes_network_policy_v1.runner_namespace_isolation,
  ]
}
resource "kubectl_manifest" "arc_autoscaler" {
  yaml_body          = templatefile("config/arc_autoscaler.tpl", { name = var.main_runner.name, min_runners = var.main_runner.min_replicas, max_runners = var.main_runner.max_replicas, webhook_scaling = var.main_runner.webhook_scaling, scale_up_adjustment = var.main_runner.scale_up_adjustment })
  override_namespace = var.main_runner.namespace

  lifecycle {
    precondition {
      condition     = !var.enable_network_policy || var.main_runner.namespace != "arc"
      error_message = "main_runner.namespace must be a dedicated runner namespace (not \"arc\") when enable_network_policy is true so runner autoscalers match their isolated runner namespace."
    }
  }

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
  yaml_body          = templatefile("config/arc_deployment.tpl", { organization = var.organization, group = var.runner_group, name = each.value.name, image = each.value.runner_image, labels = each.value.labels, selector = each.value.enable_selector, taint = each.value.enable_taint, enable_release_job_guard = each.value.enable_release_job_guard, requests = each.value.requests, limits = each.value.limits })
  override_namespace = each.value.namespace

  lifecycle {
    precondition {
      condition     = !var.enable_network_policy || each.value.namespace != "arc"
      error_message = "additional_runner_pools[*].namespace must be a dedicated runner namespace (not \"arc\") when enable_network_policy is true so runners are isolated from the ARC controller/webhook."
    }
  }

  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
    kubernetes_network_policy_v1.arc_controller_isolation,
    kubernetes_network_policy_v1.arc_webhook_ingress,
    kubernetes_network_policy_v1.runner_namespace_isolation,
  ]
}
resource "kubectl_manifest" "arc_autoscaler_additional" {
  for_each = {
    for index, runner_pool in var.additional_runner_pools : runner_pool.name => runner_pool
  }
  yaml_body          = templatefile("config/arc_autoscaler.tpl", { name = each.value.name, min_runners = each.value.min_replicas, max_runners = each.value.max_replicas, webhook_scaling = each.value.webhook_scaling, scale_up_adjustment = each.value.scale_up_adjustment })
  override_namespace = each.value.namespace

  lifecycle {
    precondition {
      condition     = !var.enable_network_policy || each.value.namespace != "arc"
      error_message = "additional_runner_pools[*].namespace must be a dedicated runner namespace (not \"arc\") when enable_network_policy is true so runner autoscalers match their isolated runner namespace."
    }
  }

  depends_on = [
    helm_release.arc,
    kubernetes_namespace_v1.runner_namespaces,
  ]
}

# Isolate all pods in namespace "arc" (ARC controller and GitHub webhook server)
# from other workload namespaces and from arbitrary VPC peers (e.g., Dataflow /
# Dataproc VMs in the shared default VPC), allowing only intra-namespace traffic
# and kube-system (konnectivity-agent / GKE control-plane admission webhooks).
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
    }
  }

  depends_on = [helm_release.arc]
}

# Allow external GCE Load Balancer webhook and health-check traffic (and GKE
# node-subnet NodePort SNAT) strictly to the ARC GitHub webhook server pod on
# its HTTP port (8000), never to the ARC controller pod or metrics/admission ports.
resource "kubernetes_network_policy_v1" "arc_webhook_ingress" {
  count = var.enable_network_policy && var.deploy_webhook != "false" ? 1 : 0

  metadata {
    name      = "arc-webhook-ingress"
    namespace = "arc"
  }

  spec {
    pod_selector {
      match_labels = {
        "app.kubernetes.io/name"     = "actions-runner-controller"
        "app.kubernetes.io/instance" = "arc-github-webhook-server"
      }
    }
    policy_types = ["Ingress"]

    ingress {
      from {
        ip_block {
          cidr = "35.191.0.0/16"
        }
      }
      from {
        ip_block {
          cidr = "130.211.0.0/22"
        }
      }
      from {
        ip_block {
          cidr = google_compute_subnetwork.actions-runner-subnetwork.ip_cidr_range
        }
      }
      ports {
        protocol = "TCP"
        port     = "8000"
      }
    }
  }

  depends_on = [helm_release.arc]
}

# Isolate dedicated runner namespaces (arc-test-runners, arc-release-runners):
# - Default-deny all ingress (no pod-to-pod access to/between runners).
# - Egress allows kube-dns, GCE metadata (169.254.169.254:80), and external/GCP
#   endpoints while blocking cluster Pod/Service CIDRs, the GKE node subnetwork,
#   the ARC cluster's own Kubernetes API endpoint, and other link-local ranges.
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
          cidr = "0.0.0.0/0"
          except = compact(distinct([
            google_container_cluster.actions-runner-gke.cluster_ipv4_cidr,
            google_container_cluster.actions-runner-gke.services_ipv4_cidr,
            google_compute_subnetwork.actions-runner-subnetwork.ip_cidr_range,
            google_container_cluster.actions-runner-gke.endpoint != null && google_container_cluster.actions-runner-gke.endpoint != "" ? "${google_container_cluster.actions-runner-gke.endpoint}/32" : "",
            "169.254.0.0/16",
          ]))
        }
      }
    }
  }

  depends_on = [kubernetes_namespace_v1.runner_namespaces]
}
