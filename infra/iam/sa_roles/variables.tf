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

variable "project_id" {
  description = "Target GCP project ID."
  type        = string
  nullable    = false
}

variable "service_accounts" {
  description = "Map of logical key to service account ID (short ID, full email, or projects/<project>/serviceAccounts/<email> resource name) and default_roles (used directly outside canonical_project_id, and as the default intersection cap on canonical_project_id unless overridden in canonical_allowed_roles)."
  type = map(object({
    account_id    = string
    default_roles = set(string)
  }))
  nullable = false
}

variable "canonical_allowed_roles" {
  description = "Optional per-key role allowlist cap intersected with infra/iam/users.yml on canonical_project_id (defaults to each entry's default_roles). Use this to permit both current and replacement roles during transitions without exposing legacy roles to external projects."
  type        = map(set(string))
  default     = {}
  nullable    = false
}

variable "canonical_project_id" {
  description = "GCP project ID whose service account roles are sourced from infra/iam/users.yml (intersected with canonical_allowed_roles or default_roles)."
  type        = string
  default     = "apache-beam-testing"
  nullable    = false
}

variable "users_yaml_path" {
  description = "Optional path override for users.yml (defaults to infra/iam/users.yml; intended for unit tests)."
  type        = string
  default     = ""
  nullable    = false
}
