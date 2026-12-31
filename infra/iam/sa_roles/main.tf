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

# Resolves project-level IAM roles for service accounts from infra/iam/users.yml
# when targeting apache-beam-testing so separate Terraform modules cannot drift
# from the canonical IAM definition. Results on apache-beam-testing are
# intersected with each caller's default_roles cap so a module never adopts
# unrelated roles from a shared service account (e.g., beam-github-actions).
# External projects skip parsing users.yml and use default_roles directly.
locals {
  use_canonical_users = var.project_id == var.canonical_project_id
  users               = local.use_canonical_users ? yamldecode(file("${path.module}/../users.yml")) : []

  sa_roles_grouped = {
    for user in(local.users == null ? [] : local.users) :
    user.email => [
      for perm in(try(user.permissions, null) != null ? try(user.permissions, []) : []) :
      replace(perm.role, "PROJECT-ID", var.project_id)
      # Skip roles/owner (not managed by Terraform) and conditional expiry_date
      # bindings (caller modules create unconditional google_project_iam_member
      # bindings and must not convert temporary grants into permanent ones).
      if try(perm.role, null) != null &&
      try(perm.role, "") != "roles/owner" &&
      (try(perm.expiry_date, null) == null || try(perm.expiry_date, "") == "")
    ]...
    if try(user.member_type, null) == "serviceAccount" &&
    try(user.email, null) != null
  }

  sa_roles_by_email = {
    for email, role_lists in local.sa_roles_grouped :
    email => toset(flatten(role_lists))
  }

  resolved_roles = {
    for k, sa in var.service_accounts :
    k => (
      local.use_canonical_users
      ? setintersection(
        lookup(
          local.sa_roles_by_email,
          can(regex("@", sa.account_id)) ? sa.account_id : "${sa.account_id}@${var.project_id}.iam.gserviceaccount.com",
          toset([])
        ),
        sa.default_roles
      )
      : sa.default_roles
    )
  }
}
