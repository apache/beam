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

run "canonical_project_reads_users_yml" {
  command = plan

  variables {
    project_id = "apache-beam-testing"
    service_accounts = {
      playground = {
        account_id    = "prod-playground-sa"
        default_roles = ["roles/viewer"]
      }
      retired = {
        account_id    = "does-not-exist-in-users-yml"
        default_roles = ["roles/editor"]
      }
    }
  }

  assert {
    condition     = contains(output.roles["playground"], "roles/datastore.viewer")
    error_message = "Canonical project lookup should return roles from infra/iam/users.yml."
  }

  assert {
    condition     = length(output.roles["retired"]) == 0
    error_message = "Service accounts absent from infra/iam/users.yml should resolve to an empty role set in apache-beam-testing."
  }
}

run "external_project_uses_default_roles" {
  command = plan

  variables {
    project_id = "custom-external-project"
    service_accounts = {
      playground = {
        account_id    = "prod-playground-sa"
        default_roles = ["roles/datastore.viewer", "roles/artifactregistry.reader"]
      }
    }
  }

  assert {
    condition     = output.roles["playground"] == toset(["roles/datastore.viewer", "roles/artifactregistry.reader"])
    error_message = "Non-canonical projects should fall back to default_roles."
  }
}
