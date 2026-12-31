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
# from the canonical IAM definition. External projects fall back to each
# module's least-privilege default_roles.
locals {
  users = yamldecode(file("${path.module}/../users.yml"))

  sa_roles_by_email = {
    for user in(local.users == null ? [] : local.users) :
    user.email => toset([
      for perm in(user.permissions == null ? [] : user.permissions) :
      replace(perm.role, "PROJECT-ID", var.project_id)
      if perm != null &&
      lookup(perm, "role", null) != null &&
      perm.role != "roles/owner" &&
      (lookup(perm, "expiry_date", null) == null || lookup(perm, "expiry_date", "") == "")
    ])
    if user != null && lookup(user, "member_type", null) == "serviceAccount"
  }

  use_canonical_users = var.project_id == var.canonical_project_id

  resolved_roles = {
    for k, sa in var.service_accounts :
    k => (
      local.use_canonical_users
      ? lookup(
        local.sa_roles_by_email,
        can(regex("@", sa.account_id)) ? sa.account_id : "${sa.account_id}@${var.project_id}.iam.gserviceaccount.com",
        toset([])
      )
      : sa.default_roles
    )
  }
}
