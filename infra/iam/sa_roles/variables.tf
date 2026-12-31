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
}

variable "service_accounts" {
  description = "Map of logical key to service account ID (or full email) and fallback least-privilege roles used outside canonical_project_id."
  type = map(object({
    account_id    = string
    default_roles = set(string)
  }))
}

variable "canonical_project_id" {
  description = "GCP project ID whose project-level service account roles are sourced directly from infra/iam/users.yml."
  type        = string
  default     = "apache-beam-testing"
}
